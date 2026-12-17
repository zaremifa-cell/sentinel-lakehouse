"""Structured LLM enrichment pipeline for customer payment disputes.

Reads raw dispute narratives from `bronze.disputes_raw`, classifies them via
`LakehouseLLMClient` (OpenAI-compatible API or deterministic offline fallback), enforces
Pydantic schema validation, and writes `gold.disputes_enriched`.

Note: On Databricks SQL / DBR 15+, the equivalent native warehouse pushdown using
`ai_query()` is also provided in `sql/analytics/ai_query_disputes.sql`.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from sentinel_lakehouse.ai.llm_client import LakehouseLLMClient
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, write_delta

ENRICHED_DISPUTE_SCHEMA = StructType(
    [
        StructField("dispute_id", StringType(), False),
        StructField("transaction_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("filed_at", StringType(), False),
        StructField("disputed_amount_eur", DoubleType(), False),
        StructField("narrative", StringType(), False),
        StructField("reason_code", StringType(), False),
        StructField("is_suspected_fraud", BooleanType(), False),
        StructField("urgency", StringType(), False),
        StructField("confidence", DoubleType(), False),
        StructField("recommended_action", StringType(), False),
        StructField("rationale", StringType(), False),
        StructField("llm_provider", StringType(), False),
    ]
)


def enrich_disputes_with_llm(
    spark: SparkSession,
    config: LakehouseConfig,
) -> int:
    """Classify unstructured dispute narratives and persist `gold.disputes_enriched`."""
    bronze_disputes = read_delta(spark, config, layer="bronze", table="disputes_raw")
    rows = bronze_disputes.select(
        "dispute_id",
        "transaction_id",
        "customer_id",
        "filed_at",
        "disputed_amount_eur",
        "narrative",
    ).collect()

    client = LakehouseLLMClient(config)
    enriched_records = []

    for row in rows[: config.llm_max_items_per_run]:
        classification = client.classify_dispute(
            narrative=str(row["narrative"]),
            amount_eur=float(row["disputed_amount_eur"]),
        )
        enriched_records.append(
            {
                "dispute_id": row["dispute_id"],
                "transaction_id": row["transaction_id"],
                "customer_id": row["customer_id"],
                "filed_at": row["filed_at"],
                "disputed_amount_eur": float(row["disputed_amount_eur"]),
                "narrative": row["narrative"],
                "reason_code": classification.reason_code,
                "is_suspected_fraud": classification.is_suspected_fraud,
                "urgency": classification.urgency,
                "confidence": classification.confidence,
                "recommended_action": classification.recommended_action,
                "rationale": classification.rationale,
                "llm_provider": client.provider_label,
            }
        )

    enriched_df = spark.createDataFrame(
        enriched_records, schema=ENRICHED_DISPUTE_SCHEMA
    ).withColumn("_enriched_at", F.current_timestamp())
    write_delta(enriched_df, config, layer="gold", table="disputes_enriched", mode="overwrite")
    return len(enriched_records)
