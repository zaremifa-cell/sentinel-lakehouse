"""Databricks Lakeflow Declarative Pipeline (DLT) reference implementation using AUTO CDC.

Demonstrates native Databricks Lakehouse declarative engineering alongside the portable
PySpark + Delta Lake implementation in `src/sentinel_lakehouse/`:
- Auto Loader (`cloudFiles`) streaming tables for Bronze CDC ingestion
- Declarative `@dlt.expect_or_drop` / quarantine expectations
- `dlt.apply_changes` / `AUTO CDC` (`stored_as_scd_type = 2`) with WAL LSN sequence ordering
- Liquid Clustering (`cluster_by`) on Delta tables for zero-maintenance pruning
"""

from __future__ import annotations

try:
    import dlt  # type: ignore[import-not-found]
except ImportError:  # pragma: no cover - only available inside Databricks Lakeflow runtime
    dlt = None  # type: ignore[assignment]

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def register_lakeflow_pipeline(spark: SparkSession) -> None:
    """Register DLT tables when running inside Databricks Lakeflow Declarative Pipelines."""
    if dlt is None:
        return

    landing_uri = spark.conf.get("sentinel.landing_s3_uri", "s3://sentinel-lakehouse-dev-landing/")

    @dlt.table(
        name="bronze_cdc_customers_stream",
        comment="Raw Debezium PostgreSQL CDC envelopes ingested via Databricks Auto Loader.",
        table_properties={"quality": "bronze", "pipelines.reset.allowed": "false"},
    )
    def bronze_cdc_customers_stream() -> DataFrame:
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .load(f"{landing_uri.rstrip('/')}/cdc/customers/")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )

    @dlt.view(name="silver_cdc_customers_staged")
    @dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
    @dlt.expect_or_drop("valid_lsn", "lsn IS NOT NULL AND lsn > 0")
    def silver_cdc_customers_staged() -> DataFrame:
        raw = dlt.read_stream("bronze_cdc_customers_stream")
        return raw.select(
            F.coalesce(F.col("after.customer_id"), F.col("before.customer_id")).alias(
                "customer_id"
            ),
            F.col("op"),
            F.col("source.lsn").cast("long").alias("lsn"),
            F.coalesce(F.col("after.full_name"), F.col("before.full_name")).alias("full_name"),
            F.coalesce(F.col("after.email"), F.col("before.email")).alias("email"),
            F.coalesce(F.col("after.country_code"), F.col("before.country_code")).alias(
                "country_code"
            ),
            F.coalesce(F.col("after.kyc_tier"), F.col("before.kyc_tier")).alias("kyc_tier"),
            F.coalesce(F.col("after.risk_segment"), F.col("before.risk_segment")).alias(
                "risk_segment"
            ),
            F.coalesce(F.col("after.is_pep"), F.col("before.is_pep")).alias("is_pep"),
            F.coalesce(F.col("after.account_status"), F.col("before.account_status")).alias(
                "account_status"
            ),
        )

    dlt.create_streaming_table(
        name="silver_customers_scd2_dlt",
        comment="SCD Type 2 customer dimension maintained automatically via Lakeflow AUTO CDC.",
        cluster_by=["customer_id", "risk_segment"],
        table_properties={"delta.enableChangeDataFeed": "true"},
    )

    dlt.apply_changes(
        target="silver_customers_scd2_dlt",
        source="silver_cdc_customers_staged",
        keys=["customer_id"],
        sequence_by=F.col("lsn"),
        apply_as_deletes=F.expr("op = 'd'"),
        except_column_list=["op", "lsn"],
        stored_as_scd_type=2,
    )


if dlt is not None:  # pragma: no cover
    register_lakeflow_pipeline(SparkSession.getActiveSession())  # type: ignore[arg-type]
