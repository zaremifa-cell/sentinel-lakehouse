"""Gold analytical KPI marts for fraud operations and treasury settlement reporting."""

from __future__ import annotations

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, table_exists, write_delta


def build_gold_kpi_marts(spark: SparkSession, config: LakehouseConfig) -> dict[str, int]:
    """Build `gold.mart_merchant_fraud_kpis` and `gold.mart_daily_settlement_summary`."""
    fact_tx = read_delta(spark, config, layer="gold", table="fact_transactions")
    dim_mch = read_delta(spark, config, layer="gold", table="dim_merchants")

    # 1. Merchant Fraud & Risk KPI Mart (incorporating enriched disputes if available)
    tx_by_merchant = fact_tx.groupBy("merchant_id").agg(
        F.count("transaction_id").alias("total_transactions"),
        F.sum(F.when(F.col("auth_status") == "APPROVED", 1).otherwise(0)).alias(
            "approved_tx_count"
        ),
        F.round(
            F.sum(F.when(F.col("auth_status") == "APPROVED", F.col("amount_eur")).otherwise(0.0)), 2
        ).alias("approved_volume_eur"),
        F.sum(F.when(F.col("risk_band").isin(["HIGH", "CRITICAL"]), 1).otherwise(0)).alias(
            "high_risk_tx_count"
        ),
        F.sum(F.when(F.col("is_velocity_alert"), 1).otherwise(0)).alias(
            "velocity_flagged_tx_count"
        ),
        F.round(F.avg("fraud_risk_score"), 2).alias("avg_fraud_risk_score"),
    )

    merchant_kpis = (
        dim_mch.select("merchant_id", "merchant_name", "mcc_code", "mcc_category", "risk_tier")
        .join(tx_by_merchant, on="merchant_id", how="left")
        .fillna(
            {
                "total_transactions": 0,
                "approved_tx_count": 0,
                "approved_volume_eur": 0.0,
                "high_risk_tx_count": 0,
                "velocity_flagged_tx_count": 0,
                "avg_fraud_risk_score": 0.0,
            }
        )
        .withColumn(
            "approval_rate_pct",
            F.when(
                F.col("total_transactions") > 0,
                F.round((F.col("approved_tx_count") / F.col("total_transactions")) * 100.0, 2),
            ).otherwise(0.0),
        )
        .withColumn(
            "high_risk_rate_bps",
            F.when(
                F.col("total_transactions") > 0,
                F.round((F.col("high_risk_tx_count") / F.col("total_transactions")) * 10_000.0, 1),
            ).otherwise(0.0),
        )
    )

    if table_exists(spark, config, layer="gold", table="disputes_enriched"):
        disputes_agg = (
            read_delta(spark, config, layer="gold", table="disputes_enriched")
            .join(
                fact_tx.select("transaction_id", "merchant_id"),
                on="transaction_id",
                how="left",
            )
            .groupBy("merchant_id")
            .agg(
                F.count("dispute_id").alias("dispute_count"),
                F.round(F.sum("disputed_amount_eur"), 2).alias("disputed_volume_eur"),
            )
        )
        merchant_kpis = merchant_kpis.join(disputes_agg, on="merchant_id", how="left").fillna(
            {"dispute_count": 0, "disputed_volume_eur": 0.0}
        )

    write_delta(
        merchant_kpis, config, layer="gold", table="mart_merchant_fraud_kpis", mode="overwrite"
    )

    # 2. Daily Settlement Summary with 3-day rolling moving average (Window Function)
    daily_base = (
        fact_tx.filter(F.col("auth_status") == "APPROVED")
        .groupBy("event_date", "channel", "card_network")
        .agg(
            F.count("transaction_id").alias("settled_tx_count"),
            F.round(F.sum("amount_eur"), 2).alias("settled_volume_eur"),
            F.round(F.avg("amount_eur"), 2).alias("avg_ticket_eur"),
        )
    )

    rolling_win = (
        Window.partitionBy("channel", "card_network").orderBy("event_date").rowsBetween(-2, 0)
    )
    daily_settlement = daily_base.withColumn(
        "rolling_3d_avg_volume_eur",
        F.round(F.avg("settled_volume_eur").over(rolling_win), 2),
    )

    write_delta(
        daily_settlement,
        config,
        layer="gold",
        table="mart_daily_settlement_summary",
        mode="overwrite",
    )

    return {
        "mart_merchant_fraud_kpis": merchant_kpis.count(),
        "mart_daily_settlement_summary": daily_settlement.count(),
    }
