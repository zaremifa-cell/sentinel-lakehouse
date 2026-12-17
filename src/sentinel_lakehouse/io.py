"""Storage abstraction supporting local Delta paths and Databricks Unity Catalog tables."""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from sentinel_lakehouse.config import LakehouseConfig


def table_exists(spark: SparkSession, config: LakehouseConfig, layer: str, table: str) -> bool:
    """Check whether a Delta table exists in Unity Catalog or local filesystem."""
    if config.env == "databricks":
        return spark.catalog.tableExists(config.uc_table_name(layer, table))
    path = config.table_path(layer, table)
    return Path(path).exists() and DeltaTable.isDeltaTable(spark, path)


def read_delta(spark: SparkSession, config: LakehouseConfig, layer: str, table: str) -> DataFrame:
    """Read a Delta table from Unity Catalog or local filesystem."""
    if config.env == "databricks":
        return spark.read.table(config.uc_table_name(layer, table))
    return spark.read.format("delta").load(config.table_path(layer, table))


def get_delta_table(
    spark: SparkSession, config: LakehouseConfig, layer: str, table: str
) -> DeltaTable:
    """Return a DeltaTable handle for MERGE / OPTIMIZE operations."""
    if config.env == "databricks":
        return DeltaTable.forName(spark, config.uc_table_name(layer, table))
    return DeltaTable.forPath(spark, config.table_path(layer, table))


def write_delta(
    df: DataFrame,
    config: LakehouseConfig,
    layer: str,
    table: str,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
    merge_schema: bool = True,
) -> None:
    """Write DataFrame as a Delta table (UC managed table in Databricks, Delta path locally)."""
    writer = df.write.format("delta").mode(mode)
    if merge_schema:
        writer = writer.option("mergeSchema", "true")
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)

    if config.env == "databricks":
        writer.saveAsTable(config.uc_table_name(layer, table))
    else:
        writer.save(config.table_path(layer, table))
