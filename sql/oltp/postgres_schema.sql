-- =============================================================================
-- Sentinel Payments OLTP Schema (PostgreSQL 16) + Debezium Logical Replication
-- Demonstrates relational database modeling & CDC publication readiness
-- =============================================================================

CREATE TABLE IF NOT EXISTS public.customers (
    customer_id     VARCHAR(32) PRIMARY KEY,
    full_name       VARCHAR(160) NOT NULL,
    email           VARCHAR(255) NOT NULL UNIQUE,
    country_code    CHAR(2)      NOT NULL,
    kyc_tier        VARCHAR(16)  NOT NULL CHECK (kyc_tier IN ('BASIC', 'VERIFIED', 'ENHANCED')),
    risk_segment    VARCHAR(16)  NOT NULL CHECK (risk_segment IN ('LOW', 'MEDIUM', 'HIGH')),
    is_pep          BOOLEAN      NOT NULL DEFAULT FALSE,
    account_status  VARCHAR(16)  NOT NULL CHECK (account_status IN ('ACTIVE', 'SUSPENDED', 'CLOSED')),
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.merchants (
    merchant_id     VARCHAR(32) PRIMARY KEY,
    merchant_name   VARCHAR(160) NOT NULL,
    mcc_code        CHAR(4)      NOT NULL,
    mcc_category    VARCHAR(80)  NOT NULL,
    country_code    CHAR(2)      NOT NULL,
    risk_tier       VARCHAR(16)  NOT NULL CHECK (risk_tier IN ('LOW', 'MEDIUM', 'HIGH')),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.disputes (
    dispute_id          VARCHAR(32)   PRIMARY KEY,
    transaction_id      VARCHAR(32)   NOT NULL,
    customer_id         VARCHAR(32)   NOT NULL REFERENCES public.customers(customer_id),
    filed_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    disputed_amount_eur NUMERIC(12,2) NOT NULL CHECK (disputed_amount_eur > 0),
    narrative           TEXT          NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_customers_risk ON public.customers (risk_segment, kyc_tier);
CREATE INDEX IF NOT EXISTS idx_disputes_customer ON public.disputes (customer_id, filed_at DESC);

-- Enable FULL replica identity so Debezium emits complete `before` payloads on UPDATE/DELETE
ALTER TABLE public.customers REPLICA IDENTITY FULL;
ALTER TABLE public.merchants REPLICA IDENTITY FULL;

-- Logical replication publication consumed by Debezium / AWS DMS -> Kafka/S3 Landing
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'sentinel_cdc_pub') THEN
        CREATE PUBLICATION sentinel_cdc_pub FOR TABLE public.customers, public.merchants;
    END IF;
END
$$;
