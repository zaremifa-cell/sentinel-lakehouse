-- =============================================================================
-- Databricks Unity Catalog Governance & Medallion Lakehouse Bootstrap
-- 3-level namespace: <catalog>.<schema>.<table> + Liquid Clustering + Grants
-- =============================================================================

CREATE CATALOG IF NOT EXISTS sentinel_prod
COMMENT 'Sentinel FinTech Payments, CDC & Anti-Fraud Medallion Lakehouse';

USE CATALOG sentinel_prod;

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Immutable raw CDC and streaming landing tables';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Cleaned, deduplicated, SCD Type 2 & Quarantine tables';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Kimball Star Schema, fraud risk facts, and BI KPI marts';
CREATE SCHEMA IF NOT EXISTS ops    COMMENT 'Data quality observability metrics and AI triage reports';

-- Enable Liquid Clustering & Change Data Feed on key Gold & Silver Delta tables
CREATE TABLE IF NOT EXISTS gold.fact_transactions (
    transaction_id              STRING NOT NULL,
    date_key                    INT NOT NULL,
    event_date                  DATE NOT NULL,
    event_ts                    TIMESTAMP NOT NULL,
    customer_id                 STRING NOT NULL,
    customer_sk                 STRING,
    merchant_id                 STRING NOT NULL,
    mcc_category                STRING,
    merchant_risk_tier          STRING,
    customer_kyc_tier_at_tx     STRING,
    customer_risk_segment_at_tx STRING,
    currency                    STRING NOT NULL,
    original_amount             DOUBLE NOT NULL,
    amount_eur                  DOUBLE NOT NULL,
    card_network                STRING,
    channel                     STRING,
    device_country              STRING,
    auth_status                 STRING,
    is_3ds_authenticated        BOOLEAN,
    is_cross_border             BOOLEAN,
    is_velocity_alert           BOOLEAN,
    fraud_risk_score            INT,
    risk_band                   STRING
)
USING DELTA
CLUSTER BY (event_date, merchant_id, risk_band)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
);

-- Role-Based Access Control (least privilege across engineering & BI personas)
GRANT USE CATALOG ON CATALOG sentinel_prod TO `analytics-engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA sentinel_prod.gold TO `analytics-engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA sentinel_prod.ops  TO `analytics-engineers`;

GRANT ALL PRIVILEGES ON CATALOG sentinel_prod TO `data-platform-engineers`;
