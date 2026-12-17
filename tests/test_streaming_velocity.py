"""Tests for Structured Streaming sliding-window fraud velocity alerts."""

from __future__ import annotations

from pyspark.sql import SparkSession

from sentinel_lakehouse.bronze.ingest_payments import ingest_payments_bronze
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.io import read_delta
from sentinel_lakehouse.silver.streaming_velocity import run_streaming_velocity_detector
from sentinel_lakehouse.silver.transform_payments import transform_payments_silver


def test_streaming_velocity_detector_catches_injected_fraud_bursts(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=42, num_customers=20, num_normal_payments=80
    )
    ingest_payments_bronze(spark, lakehouse_config, batch_id="b-stream")
    transform_payments_silver(spark, lakehouse_config, run_id="run-stream")

    alert_count = run_streaming_velocity_detector(spark, lakehouse_config, continuous=False)
    assert alert_count >= 2

    alerts = read_delta(spark, lakehouse_config, layer="silver", table="fraud_velocity_alerts")
    flagged_customers = {
        row["customer_id"] for row in alerts.select("customer_id").distinct().collect()
    }
    assert "CUST-0001" in flagged_customers
    assert "CUST-0002" in flagged_customers

    severities = {
        row["alert_severity"] for row in alerts.select("alert_severity").distinct().collect()
    }
    assert "CRITICAL" in severities
