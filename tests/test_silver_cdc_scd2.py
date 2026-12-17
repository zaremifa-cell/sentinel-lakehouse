"""Tests for Silver CDC SCD Type 2: LSN ordering, out-of-order events, deletes & idempotency."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.bronze.ingest_cdc import ingest_cdc_entity
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.io import read_delta
from sentinel_lakehouse.silver.cdc_scd2 import build_customers_scd2, build_merchants_silver


def test_customers_scd2_handles_updates_deletes_out_of_order_and_idempotency(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=42, num_customers=20, num_normal_payments=40
    )
    ingest_cdc_entity(spark, lakehouse_config, entity="customers", batch_id="b-scd")
    ingest_cdc_entity(spark, lakehouse_config, entity="merchants", batch_id="b-scd")

    first_count = build_customers_scd2(spark, lakehouse_config)
    # Re-run exact same CDC merge to prove full Delta MERGE idempotency
    second_count = build_customers_scd2(spark, lakehouse_config)
    assert first_count == second_count

    scd2 = read_delta(spark, lakehouse_config, layer="silver", table="customers_scd2")

    # Every customer must have exactly 1 active `is_current = True` version
    current_counts = (
        scd2.filter(F.col("is_current"))
        .groupBy("customer_id")
        .count()
        .filter(F.col("count") != 1)
        .count()
    )
    assert current_counts == 0

    # CUST-0001 received an initial snapshot, a Day-2 risk escalation to HIGH, AND a stale
    # out-of-order event with an older LSN (10050). Ordering by LSN guarantees current state is HIGH.
    cust1_current = (
        scd2.filter((F.col("customer_id") == "CUST-0001") & F.col("is_current"))
        .select("risk_segment", "kyc_tier", "effective_to")
        .collect()[0]
    )
    assert cust1_current["risk_segment"] == "HIGH"
    assert cust1_current["effective_to"] is None

    # CUST-0020 (last customer) received a logical DELETE (`op == 'd'`)
    cust_del = (
        scd2.filter((F.col("customer_id") == "CUST-0020") & F.col("is_current"))
        .select("is_deleted", "account_status")
        .collect()[0]
    )
    assert cust_del["is_deleted"] is True
    assert cust_del["account_status"] == "CLOSED"

    # Merchants Silver SCD1 should reflect PixelForge Gaming upgraded to HIGH risk
    mch_cnt = build_merchants_silver(spark, lakehouse_config)
    assert mch_cnt == 8
    merchants = read_delta(spark, lakehouse_config, layer="silver", table="merchants")
    pixelforge = merchants.filter(F.col("merchant_id") == "MCH-007").collect()[0]
    assert pixelforge["risk_tier"] == "HIGH"
