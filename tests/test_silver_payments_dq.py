"""Tests for Silver payments Data Quality expectations, Quarantine routing & FX normalization."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.bronze.ingest_payments import ingest_payments_bronze
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.io import read_delta
from sentinel_lakehouse.silver.transform_payments import transform_payments_silver


def test_payments_dq_quarantines_bad_rows_deduplicates_and_normalizes_fx(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    summary = generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=42, num_customers=20, num_normal_payments=80
    )
    ingest_payments_bronze(spark, lakehouse_config, batch_id="b-dq")

    report = transform_payments_silver(spark, lakehouse_config, run_id="run-dq-001")

    assert report.total_records == summary.payment_events
    assert report.quarantined_records == summary.injected_bad_payments
    assert report.valid_records == summary.payment_events - summary.injected_bad_payments
    assert report.rule_failure_counts["positive_amount"] == 2
    assert report.rule_failure_counts["non_null_customer_id"] == 1
    assert report.rule_failure_counts["supported_currency"] == 1
    assert report.rule_failure_counts["non_null_transaction_id"] == 1

    silver_pay = read_delta(spark, lakehouse_config, layer="silver", table="payments")
    # 2 duplicate valid payments were injected; Silver must contain strictly unique transaction_ids
    total_silver = silver_pay.count()
    distinct_tx = silver_pay.select("transaction_id").distinct().count()
    assert total_silver == distinct_tx
    assert total_silver == report.valid_records - 2

    # All Silver amounts must be strictly positive EUR values
    assert (
        silver_pay.filter((F.col("amount_eur").isNull()) | (F.col("amount_eur") <= 0)).count() == 0
    )

    # Quarantine & ops.dq_metrics tables must be populated
    quarantine_df = read_delta(spark, lakehouse_config, layer="silver", table="payments_quarantine")
    assert quarantine_df.count() == summary.injected_bad_payments
    dq_metrics_df = read_delta(spark, lakehouse_config, layer="ops", table="dq_metrics")
    assert dq_metrics_df.filter(F.col("run_id") == "run-dq-001").count() > 0
