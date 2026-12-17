# Databricks notebook source
# MAGIC %md
# MAGIC # Sentinel Lakehouse — Interactive Medallion & Fraud Exploration
# MAGIC
# MAGIC This notebook runs directly in Databricks (Serverless or DBR 15.4+ LTS) to verify:
# MAGIC 1. **SCD Type 2 customer version history** built from out-of-order CDC streams
# MAGIC 2. **Silver Quarantine (DLQ)** isolation & Data Quality metrics
# MAGIC 3. **Gold Kimball Star Schema** point-in-time joins & fraud risk scoring
# MAGIC 4. **LLM-enriched disputes** & **AI Data Quality Incident Triage**

# COMMAND ----------

dbutils.widgets.text("catalog", "sentinel_dev", "Unity Catalog")
catalog = dbutils.widgets.get("catalog")
spark.sql(f"USE CATALOG {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Verify SCD Type 2 History (Point-in-Time Auditability)

# COMMAND ----------

display(
    spark.sql("""
        SELECT
            customer_id,
            kyc_tier,
            risk_segment,
            account_status,
            is_deleted,
            effective_from,
            effective_to,
            is_current
        FROM silver.customers_scd2
        WHERE customer_id IN ('CUST-0001', 'CUST-0002', 'CUST-0040')
        ORDER BY customer_id, effective_from
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. High-Risk Merchant & Fraud Velocity KPI Mart

# COMMAND ----------

display(
    spark.sql("""
        SELECT
            merchant_id,
            merchant_name,
            mcc_category,
            risk_tier,
            total_transactions,
            approved_volume_eur,
            high_risk_tx_count,
            velocity_flagged_tx_count,
            high_risk_rate_bps,
            dispute_count,
            disputed_volume_eur
        FROM gold.mart_merchant_fraud_kpis
        ORDER BY high_risk_rate_bps DESC
    """)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Latest AI Data Quality Incident Triage Brief

# COMMAND ----------

display(
    spark.sql("""
        SELECT
            run_id,
            dataset,
            severity,
            ROUND(pass_rate * 100, 2) AS pass_rate_pct,
            quarantined_records,
            provider_used,
            executive_summary,
            _generated_at
        FROM ops.dq_triage_reports
        ORDER BY _generated_at DESC
        LIMIT 5
    """)
)
