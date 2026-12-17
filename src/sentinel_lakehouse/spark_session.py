"""SparkSession factory configured for Delta Lake locally and Databricks Runtime in cloud."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

if TYPE_CHECKING:
    from sentinel_lakehouse.config import LakehouseConfig


def is_databricks_runtime() -> bool:
    """Detect whether code is executing inside a Databricks Runtime cluster."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def _ensure_compatible_java_home() -> None:
    """Prefer OpenJDK 17 on macOS Homebrew if JAVA_HOME is unset (PySpark 3.5 requirement)."""
    if os.environ.get("JAVA_HOME"):
        return
    for candidate in (
        "/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
        "/usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home",
    ):
        if os.path.isdir(candidate):
            os.environ["JAVA_HOME"] = candidate
            os.environ["PATH"] = f"{candidate}/bin:{os.environ.get('PATH', '')}"
            break


def build_spark_session(
    app_name: str = "sentinel-lakehouse",
    config: LakehouseConfig | None = None,
    shuffle_partitions: int = 4,
) -> SparkSession:
    """Return an active Databricks SparkSession or create a local Delta-enabled SparkSession."""
    if is_databricks_runtime():
        return SparkSession.builder.appName(app_name).getOrCreate()

    _ensure_compatible_java_home()

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "2g")
    )

    if config is not None:
        warehouse_dir = str((config.base_path / "spark-warehouse").resolve())
        builder = builder.config("spark.sql.warehouse.dir", warehouse_dir)

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
