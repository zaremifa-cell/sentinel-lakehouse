"""Kimball Star Schema builder with point-in-time (as-of) SCD Type 2 fact-dimension joins.

Gold tables:
- `gold.dim_customers_scd2`: Conformed customer dimension with surrogate keys and validity ranges
- `gold.dim_merchants`: Conformed merchant dimension with MCC category & risk tier
- `gold.dim_date`: Calendar dimension for BI/SQL slice-and-dice
- `gold.fact_transactions`: Enriched payment fact table joined AS-OF transaction `event_ts`
  against `dim_customers_scd2`, plus composite risk scoring and velocity alert flags
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, table_exists, write_delta


def build_gold_star_schema(spark: SparkSession, config: LakehouseConfig) -> dict[str, int]:
    """Build Gold dimensional tables and `fact_transactions` with point-in-time SCD2 join."""
    customers_scd2 = read_delta(spark, config, layer="silver", table="customers_scd2")
    merchants = read_delta(spark, config, layer="silver", table="merchants")
    payments = read_delta(spark, config, layer="silver", table="payments")

    # 1. Conformed Dimensions
    write_delta(customers_scd2, config, layer="gold", table="dim_customers_scd2", mode="overwrite")
    write_delta(merchants, config, layer="gold", table="dim_merchants", mode="overwrite")

    # 2. Calendar Dimension (dim_date) derived from payment date bounds
    date_bounds = payments.agg(
        F.min("event_date").alias("min_d"),
        F.max("event_date").alias("max_d"),
    ).collect()[0]

    min_d = date_bounds["min_d"]
    max_d = date_bounds["max_d"]

    dim_date = (
        spark.sql(
            f"SELECT explode(sequence(DATE '{min_d}', DATE '{max_d}', INTERVAL 1 DAY)) AS full_date"
        )
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week", F.dayofweek("full_date"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin([1, 7]))
    )
    write_delta(dim_date, config, layer="gold", table="dim_date", mode="overwrite")

    # 3. Point-in-time (As-Of) SCD Type 2 join:
    # Links each transaction to the exact customer KYC/risk version active at `event_ts`,
    # falling back to earliest known snapshot if an event precedes initial CDC snapshot.
    p = payments.alias("p")
    c = customers_scd2.alias("c")
    m = merchants.alias("m")

    as_of_cond = (
        (F.col("p.customer_id") == F.col("c.customer_id"))
        & (F.col("p.event_ts") >= F.col("c.effective_from"))
        & (F.col("c.effective_to").isNull() | (F.col("p.event_ts") < F.col("c.effective_to")))
    )

    joined = p.join(c, on=as_of_cond, how="left").join(
        F.broadcast(m), on=F.col("p.merchant_id") == F.col("m.merchant_id"), how="left"
    )

    # Optional left join with streaming velocity alert flags per customer
    if table_exists(spark, config, layer="silver", table="fraud_velocity_alerts"):
        alerts = (
            read_delta(spark, config, layer="silver", table="fraud_velocity_alerts")
            .select(
                F.col("customer_id").alias("alert_customer_id"),
                F.col("window_start"),
                F.col("window_end"),
                F.lit(True).alias("_velocity_hit"),
            )
            .alias("a")
        )
        vel_cond = (
            (F.col("p.customer_id") == F.col("a.alert_customer_id"))
            & (F.col("p.event_ts") >= F.col("a.window_start"))
            & (F.col("p.event_ts") <= F.col("a.window_end"))
        )
        # Collapse any overlapping sliding window matches back to 1 row per transaction_id
        joined = (
            joined.join(alerts, on=vel_cond, how="left")
            .withColumn("is_velocity_alert", F.coalesce(F.col("_velocity_hit"), F.lit(False)))
            .drop("alert_customer_id", "window_start", "window_end", "_velocity_hit")
            .dropDuplicates(["transaction_id"])
        )
    else:
        joined = joined.withColumn("is_velocity_alert", F.lit(False))

    # Deterministic composite fraud risk score (0-100) for downstream BI & ML features
    is_cross_border = F.col("p.device_country") != F.coalesce(
        F.col("c.country_code"), F.col("p.device_country")
    )
    risk_score = F.least(
        F.lit(100),
        F.when(F.col("is_velocity_alert"), 40).otherwise(0)
        + F.when(F.col("p.is_unauthenticated_ecom"), 25).otherwise(0)
        + F.when(is_cross_border, 15).otherwise(0)
        + F.when(F.col("m.risk_tier") == F.lit("HIGH"), 15).otherwise(0)
        + F.when(F.col("c.risk_segment") == F.lit("HIGH"), 10).otherwise(0)
        + F.when(F.col("p.amount_eur") >= F.lit(700.0), 10).otherwise(0),
    )

    fact_transactions = joined.select(
        F.col("p.transaction_id"),
        F.date_format(F.col("p.event_date"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("p.event_date"),
        F.col("p.event_ts"),
        F.col("p.customer_id"),
        F.col("c.customer_sk"),
        F.col("p.merchant_id"),
        F.col("m.mcc_category"),
        F.col("m.risk_tier").alias("merchant_risk_tier"),
        F.col("c.kyc_tier").alias("customer_kyc_tier_at_tx"),
        F.col("c.risk_segment").alias("customer_risk_segment_at_tx"),
        F.col("p.currency"),
        F.col("p.amount").alias("original_amount"),
        F.col("p.amount_eur"),
        F.col("p.card_network"),
        F.col("p.channel"),
        F.col("p.device_country"),
        F.col("p.auth_status"),
        F.col("p.is_3ds_authenticated"),
        is_cross_border.alias("is_cross_border"),
        F.col("is_velocity_alert"),
        risk_score.alias("fraud_risk_score"),
        F.when(risk_score >= 75, F.lit("CRITICAL"))
        .when(risk_score >= 45, F.lit("HIGH"))
        .when(risk_score >= 20, F.lit("MEDIUM"))
        .otherwise(F.lit("LOW"))
        .alias("risk_band"),
    )

    write_delta(
        fact_transactions,
        config,
        layer="gold",
        table="fact_transactions",
        mode="overwrite",
        partition_by=["event_date"],
    )

    return {
        "dim_customers_scd2": customers_scd2.count(),
        "dim_merchants": merchants.count(),
        "dim_date": dim_date.count(),
        "fact_transactions": fact_transactions.count(),
    }
