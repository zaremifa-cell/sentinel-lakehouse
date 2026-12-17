-- =============================================================================
-- Advanced Analytical SQL (Databricks SQL / Spark SQL)
-- Window functions, rolling 24h velocity, merchant chargeback exposure & cohorts
-- =============================================================================

-- 1. Rolling 24-hour customer spend acceleration (detects sudden account takeover spikes)
WITH customer_tx_ranked AS (
    SELECT
        f.transaction_id,
        f.customer_id,
        f.event_ts,
        f.amount_eur,
        f.device_country,
        f.fraud_risk_score,
        COUNT(*) OVER (
            PARTITION BY f.customer_id
            ORDER BY UNIX_TIMESTAMP(f.event_ts)
            RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW
        ) AS tx_count_rolling_24h,
        ROUND(SUM(f.amount_eur) OVER (
            PARTITION BY f.customer_id
            ORDER BY UNIX_TIMESTAMP(f.event_ts)
            RANGE BETWEEN 86400 PRECEDING AND CURRENT ROW
        ), 2) AS volume_eur_rolling_24h,
        LAG(f.device_country) OVER (
            PARTITION BY f.customer_id
            ORDER BY f.event_ts
        ) AS prev_device_country,
        TIMESTAMPDIFF(
            MINUTE,
            LAG(f.event_ts) OVER (PARTITION BY f.customer_id ORDER BY f.event_ts),
            f.event_ts
        ) AS minutes_since_prev_tx
    FROM gold.fact_transactions f
    WHERE f.auth_status = 'APPROVED'
)
SELECT
    customer_id,
    transaction_id,
    event_ts,
    amount_eur,
    tx_count_rolling_24h,
    volume_eur_rolling_24h,
    prev_device_country,
    device_country,
    minutes_since_prev_tx,
    CASE
        WHEN prev_device_country IS NOT NULL
         AND prev_device_country <> device_country
         AND minutes_since_prev_tx <= 60
        THEN TRUE
        ELSE FALSE
    END AS is_impossible_travel
FROM customer_tx_ranked
WHERE tx_count_rolling_24h >= 4 OR volume_eur_rolling_24h >= 2500.0
ORDER BY volume_eur_rolling_24h DESC, event_ts DESC;

-- 2. Merchant Fraud Exposure Ranking with Percent-of-Total Revenue at Risk
WITH merchant_exposure AS (
    SELECT
        m.merchant_id,
        m.merchant_name,
        m.mcc_category,
        m.risk_tier,
        COUNT(f.transaction_id) AS tx_count,
        ROUND(SUM(f.amount_eur), 2) AS gross_volume_eur,
        ROUND(SUM(CASE WHEN f.risk_band IN ('HIGH', 'CRITICAL') THEN f.amount_eur ELSE 0 END), 2)
            AS high_risk_volume_eur
    FROM gold.dim_merchants m
    LEFT JOIN gold.fact_transactions f ON m.merchant_id = f.merchant_id
    GROUP BY m.merchant_id, m.merchant_name, m.mcc_category, m.risk_tier
)
SELECT
    *,
    ROUND(high_risk_volume_eur / NULLIF(gross_volume_eur, 0) * 100.0, 2) AS pct_volume_at_risk,
    DENSE_RANK() OVER (ORDER BY high_risk_volume_eur DESC) AS risk_exposure_rank
FROM merchant_exposure
ORDER BY risk_exposure_rank;
