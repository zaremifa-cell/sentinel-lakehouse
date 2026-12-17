"""Structured Streaming fraud velocity & cross-border anomaly detector.

Uses PySpark Structured Streaming with:
- Event-time watermarking (`15 minutes`) to bound state store memory and handle late events
- Sliding 10-minute / 5-minute window aggregations per `customer_id`
- `trigger(availableNow=True)` for cost-efficient incremental micro-batching in local demos
  and scheduled Databricks Workflows (can switch to `processingTime='30 seconds'` for 24/7)
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, write_delta


def _write_velocity_batch(
    batch_df: DataFrame,
    batch_id: int,
    config: LakehouseConfig,
) -> None:
    if batch_df.isEmpty():
        return
    enriched = batch_df.withColumn("_stream_batch_id", F.lit(batch_id)).withColumn(
        "_detected_at", F.current_timestamp()
    )
    write_delta(enriched, config, layer="silver", table="fraud_velocity_alerts", mode="overwrite")


def run_streaming_velocity_detector(
    spark: SparkSession,
    config: LakehouseConfig,
    continuous: bool = False,
) -> int:
    """Run Structured Streaming velocity anomaly detection reading from `silver.payments` Delta."""
    if config.env == "databricks":
        stream_df = spark.readStream.table(config.uc_table_name("silver", "payments"))
    else:
        stream_df = spark.readStream.format("delta").load(config.table_path("silver", "payments"))

    windowed_df = (
        stream_df.withWatermark("event_ts", f"{config.watermark_delay_minutes} minutes")
        .groupBy(
            F.col("customer_id"),
            F.window(
                F.col("event_ts"),
                f"{config.velocity_window_minutes} minutes",
                "5 minutes",
            ).alias("time_window"),
        )
        .agg(
            F.count("transaction_id").alias("tx_count"),
            F.round(F.sum("amount_eur"), 2).alias("window_amount_eur"),
            F.approx_count_distinct("device_country").alias("distinct_device_countries"),
            F.sum(F.when(F.col("is_unauthenticated_ecom"), 1).otherwise(0)).alias(
                "unauth_ecom_count"
            ),
            F.collect_set("merchant_id").alias("merchants_hit"),
        )
        .filter(
            (F.col("tx_count") >= F.lit(config.velocity_tx_threshold))
            | (F.col("window_amount_eur") >= F.lit(config.velocity_amount_eur_threshold))
        )
        .select(
            "customer_id",
            F.col("time_window.start").alias("window_start"),
            F.col("time_window.end").alias("window_end"),
            "tx_count",
            "window_amount_eur",
            "distinct_device_countries",
            "unauth_ecom_count",
            "merchants_hit",
            F.when(
                (F.col("tx_count") >= F.lit(5)) & (F.col("unauth_ecom_count") >= F.lit(3)),
                F.lit("CRITICAL"),
            )
            .when(
                F.col("window_amount_eur") >= F.lit(config.velocity_amount_eur_threshold),
                F.lit("HIGH"),
            )
            .otherwise(F.lit("MEDIUM"))
            .alias("alert_severity"),
        )
    )

    writer = (
        windowed_df.writeStream.outputMode("complete")
        .option("checkpointLocation", config.checkpoint_dir("fraud_velocity_alerts"))
        .foreachBatch(lambda df, bid: _write_velocity_batch(df, bid, config))
    )

    query = (
        writer.trigger(processingTime="30 seconds").start()
        if continuous
        else writer.trigger(availableNow=True).start()
    )
    query.awaitTermination()

    try:
        return read_delta(spark, config, layer="silver", table="fraud_velocity_alerts").count()
    except Exception:
        return 0
