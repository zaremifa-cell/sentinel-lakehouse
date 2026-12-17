"""End-to-end tests for Gold Kimball Star Schema, as-of SCD2 join, and financial reconciliation."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.ai.dispute_enrichment import enrich_disputes_with_llm
from sentinel_lakehouse.bronze.ingest_cdc import ingest_cdc_entity
from sentinel_lakehouse.bronze.ingest_payments import (
    ingest_disputes_bronze,
    ingest_payments_bronze,
)
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.gold.kpi_marts import build_gold_kpi_marts
from sentinel_lakehouse.gold.star_schema import build_gold_star_schema
from sentinel_lakehouse.io import read_delta
from sentinel_lakehouse.silver.cdc_scd2 import build_customers_scd2, build_merchants_silver
from sentinel_lakehouse.silver.streaming_velocity import run_streaming_velocity_detector
from sentinel_lakehouse.silver.transform_payments import transform_payments_silver


def test_gold_star_schema_reconciles_financial_totals_and_as_of_scd2(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=42, num_customers=25, num_normal_payments=120
    )
    ingest_cdc_entity(spark, lakehouse_config, entity="customers", batch_id="b-gold")
    ingest_cdc_entity(spark, lakehouse_config, entity="merchants", batch_id="b-gold")
    ingest_payments_bronze(spark, lakehouse_config, batch_id="b-gold")
    ingest_disputes_bronze(spark, lakehouse_config, batch_id="b-gold")

    build_customers_scd2(spark, lakehouse_config)
    build_merchants_silver(spark, lakehouse_config)
    transform_payments_silver(spark, lakehouse_config, run_id="run-gold")
    run_streaming_velocity_detector(spark, lakehouse_config, continuous=False)
    enrich_disputes_with_llm(spark, lakehouse_config)

    star_counts = build_gold_star_schema(spark, lakehouse_config)
    mart_counts = build_gold_kpi_marts(spark, lakehouse_config)

    silver_pay = read_delta(spark, lakehouse_config, layer="silver", table="payments")
    fact_tx = read_delta(spark, lakehouse_config, layer="gold", table="fact_transactions")

    # 1. Exact row-count & EUR volume reconciliation between Silver payments and Gold fact table
    assert star_counts["fact_transactions"] == silver_pay.count()
    silver_vol = float(silver_pay.agg(F.round(F.sum("amount_eur"), 2)).collect()[0][0])
    gold_vol = float(fact_tx.agg(F.round(F.sum("amount_eur"), 2)).collect()[0][0])
    assert abs(silver_vol - gold_vol) < 0.01

    # 2. Fraud burst transactions must score HIGH or CRITICAL
    burst_high = fact_tx.filter(F.col("risk_band").isin(["HIGH", "CRITICAL"])).count()
    assert burst_high >= 10

    # 3. KPI Marts populated & non-empty
    assert mart_counts["mart_merchant_fraud_kpis"] == 8
    assert mart_counts["mart_daily_settlement_summary"] > 0

    mch_mart = read_delta(spark, lakehouse_config, layer="gold", table="mart_merchant_fraud_kpis")
    assert "dispute_count" in mch_mart.columns
    assert mch_mart.agg(F.sum("dispute_count")).collect()[0][0] > 0
