"""Bronze layer ingestion for streaming payment authorizations and dispute narratives."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import write_delta
from sentinel_lakehouse.schemas import DISPUTE_EVENT_SCHEMA, PAYMENT_EVENT_SCHEMA


def ingest_payments_bronze(
    spark: SparkSession,
    config: LakehouseConfig,
    batch_id: str,
    source_dir: Path | None = None,
    mode: str = "overwrite",
) -> int:
    """Ingest raw payment authorization JSON events into `bronze.payments_raw`."""
    landing = source_dir or (config.landing_path / "streaming" / "payments")
    raw_df = (
        spark.read.schema(PAYMENT_EVENT_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(str(landing))
    )

    bronze_df = (
        raw_df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    write_delta(bronze_df, config, layer="bronze", table="payments_raw", mode=mode)
    return bronze_df.count()


def ingest_disputes_bronze(
    spark: SparkSession,
    config: LakehouseConfig,
    batch_id: str,
    source_dir: Path | None = None,
    mode: str = "overwrite",
) -> int:
    """Ingest unstructured customer dispute filings into `bronze.disputes_raw`."""
    landing = source_dir or (config.landing_path / "disputes")
    raw_df = spark.read.schema(DISPUTE_EVENT_SCHEMA).option("mode", "PERMISSIVE").json(str(landing))

    bronze_df = (
        raw_df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
    )

    write_delta(bronze_df, config, layer="bronze", table="disputes_raw", mode=mode)
    return bronze_df.count()
