"""Tests for Bronze CDC & payment ingestion audit columns and schema contracts."""

from __future__ import annotations

from pyspark.sql import SparkSession

from sentinel_lakehouse.bronze.ingest_cdc import ingest_cdc_entity
from sentinel_lakehouse.bronze.ingest_payments import (
    ingest_disputes_bronze,
    ingest_payments_bronze,
)
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.io import read_delta


def test_bronze_ingestion_preserves_raw_counts_and_audit_metadata(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    summary = generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=7, num_customers=15, num_normal_payments=50
    )

    cust_cnt = ingest_cdc_entity(spark, lakehouse_config, entity="customers", batch_id="b-001")
    mch_cnt = ingest_cdc_entity(spark, lakehouse_config, entity="merchants", batch_id="b-001")
    pay_cnt = ingest_payments_bronze(spark, lakehouse_config, batch_id="b-001")
    dsp_cnt = ingest_disputes_bronze(spark, lakehouse_config, batch_id="b-001")

    assert cust_cnt == summary.customers_cdc_events
    assert mch_cnt == summary.merchants_cdc_events
    assert pay_cnt == summary.payment_events
    assert dsp_cnt == summary.dispute_events

    bronze_cust = read_delta(spark, lakehouse_config, layer="bronze", table="cdc_customers_raw")
    for col_name in ("_ingested_at", "_source_file", "_batch_id", "_event_date"):
        assert col_name in bronze_cust.columns
    assert bronze_cust.filter("_batch_id = 'b-001'").count() == cust_cnt
