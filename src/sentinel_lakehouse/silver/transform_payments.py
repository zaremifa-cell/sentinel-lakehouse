"""Silver layer payment transformation with declarative DQ, Quarantine routing & FX normalization."""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, write_delta
from sentinel_lakehouse.quality.expectations import (
    Expectation,
    QualityReport,
    evaluate_expectations,
    persist_quality_metrics,
)
from sentinel_lakehouse.quality.quarantine import write_quarantine

FX_RATES_TO_EUR: list[tuple[str, float]] = [
    ("EUR", 1.0000),
    ("USD", 0.9200),
    ("GBP", 1.1700),
    ("BGN", 0.5113),  # Fixed EUR/BGN currency board peg
    ("CHF", 1.0600),
]

PAYMENT_EXPECTATIONS: list[Expectation] = [
    Expectation(
        name="non_null_transaction_id",
        sql_expr="transaction_id IS NOT NULL AND length(trim(transaction_id)) > 0",
        description="Primary key transaction_id must be present.",
    ),
    Expectation(
        name="non_null_customer_id",
        sql_expr="customer_id IS NOT NULL AND length(trim(customer_id)) > 0",
        description="Foreign key customer_id must be present.",
    ),
    Expectation(
        name="positive_amount",
        sql_expr="amount IS NOT NULL AND amount > 0",
        description="Transaction authorization amount must be strictly positive.",
    ),
    Expectation(
        name="supported_currency",
        sql_expr="currency IN ('EUR', 'USD', 'GBP', 'BGN', 'CHF')",
        description="ISO currency code must belong to supported settlement currencies.",
    ),
    Expectation(
        name="valid_auth_status",
        sql_expr="auth_status IN ('APPROVED', 'DECLINED', 'REVIEW')",
        description="Authorization status must be a valid processor enum.",
    ),
    Expectation(
        name="valid_event_timestamp",
        sql_expr="event_ts IS NOT NULL",
        description="ISO-8601 event_time must parse cleanly into a UTC timestamp.",
    ),
    Expectation(
        name="no_corrupt_json",
        sql_expr="_corrupt_record IS NULL",
        description="Raw payload must parse without corrupt JSON artifacts.",
    ),
]


def transform_payments_silver(
    spark: SparkSession,
    config: LakehouseConfig,
    run_id: str,
) -> QualityReport:
    """Clean, validate, deduplicate, and FX-normalize `bronze.payments_raw` into Silver.

    - Valid rows -> `silver.payments` (partitioned by `event_date`)
    - Invalid rows -> `silver.payments_quarantine` (with `_failed_rules` diagnostics)
    - Run DQ metrics -> `ops.dq_metrics`
    """
    bronze_df = read_delta(spark, config, layer="bronze", table="payments_raw")

    parsed_df = bronze_df.withColumn("event_ts", F.to_timestamp(F.col("event_time")))

    valid_df, quarantined_df, dq_report = evaluate_expectations(
        df=parsed_df,
        expectations=PAYMENT_EXPECTATIONS,
        dataset="silver.payments",
        run_id=run_id,
    )

    # Persist Quarantine and DQ Metrics first for auditability even if downstream fails
    write_quarantine(quarantined_df, config, table_name="payments_quarantine", mode="overwrite")
    persist_quality_metrics(spark, config, dq_report)

    # Deduplicate at-least-once deliveries on transaction_id
    dedup_win = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").asc())
    deduped_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_corrupt_record")
    )

    # Broadcast small FX reference table to avoid shuffle join
    fx_df = spark.createDataFrame(FX_RATES_TO_EUR, schema=["currency", "rate_to_eur"])

    enriched_df = (
        deduped_df.join(F.broadcast(fx_df), on="currency", how="left")
        .withColumn("amount_eur", F.round(F.col("amount") * F.col("rate_to_eur"), 2))
        .withColumn("event_date", F.to_date(F.col("event_ts")))
        .withColumn("is_high_value", F.col("amount_eur") >= F.lit(500.0))
        .withColumn(
            "is_unauthenticated_ecom",
            (F.col("channel") == F.lit("ECOM"))
            & (~F.coalesce(F.col("is_3ds_authenticated"), F.lit(False))),
        )
        .withColumn("_silver_processed_at", F.current_timestamp())
    )

    write_delta(
        enriched_df,
        config,
        layer="silver",
        table="payments",
        mode="overwrite",
        partition_by=["event_date"],
    )
    return dq_report
