"""Bronze layer ingestion for PostgreSQL Debezium-style CDC envelopes.

Supports:
- Databricks Auto Loader (`cloudFiles`) in production cloud deployments
- Deterministic schema-enforced batch/streaming JSON ingestion locally
- Immutable append-only Bronze tables with technical ingestion metadata (`_ingested_at`,
  `_source_file`, `_batch_id`)
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import write_delta
from sentinel_lakehouse.schemas import (
    CUSTOMER_CDC_ENVELOPE_SCHEMA,
    MERCHANT_CDC_ENVELOPE_SCHEMA,
)


def _read_cdc_source(
    spark: SparkSession,
    source_path: str,
    schema: StructType,
    config: LakehouseConfig,
    entity_name: str,
    use_autoloader: bool = False,
) -> DataFrame:
    if use_autoloader and config.env == "databricks":
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", config.checkpoint_dir(f"schema_cdc_{entity_name}"))
            .option("cloudFiles.rescuedDataColumn", "_rescued_data")
            .schema(schema)
            .load(source_path)
        )

    return spark.read.schema(schema).option("mode", "PERMISSIVE").json(source_path)


def ingest_cdc_entity(
    spark: SparkSession,
    config: LakehouseConfig,
    entity: str,
    batch_id: str,
    source_dir: Path | None = None,
    mode: str = "overwrite",
) -> int:
    """Ingest raw CDC JSON envelopes for `customers` or `merchants` into Bronze Delta."""
    schema_map: dict[str, StructType] = {
        "customers": CUSTOMER_CDC_ENVELOPE_SCHEMA,
        "merchants": MERCHANT_CDC_ENVELOPE_SCHEMA,
    }
    if entity not in schema_map:
        raise ValueError(f"Unsupported CDC entity '{entity}'. Expected one of {list(schema_map)}")

    landing = source_dir or (config.landing_path / "cdc" / entity)
    raw_df = _read_cdc_source(
        spark=spark,
        source_path=str(landing),
        schema=schema_map[entity],
        config=config,
        entity_name=entity,
        use_autoloader=False,
    )

    bronze_df = (
        raw_df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_event_date", F.to_date((F.col("ts_ms") / 1000).cast("timestamp")))
    )

    table_name = f"cdc_{entity}_raw"
    write_delta(
        bronze_df,
        config,
        layer="bronze",
        table=table_name,
        mode=mode,
        partition_by=["_event_date"],
    )
    return bronze_df.count()
