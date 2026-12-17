"""Explicit Spark StructType schemas for CDC envelopes, payment events, and disputes.

Never rely on `inferSchema=True` in production lakehouse ingestion: explicit contracts
prevent silent type drift (e.g. postal codes cast to int, null columns inferred as string).
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Debezium-style PostgreSQL CDC Schemas
# ---------------------------------------------------------------------------

CDC_SOURCE_METADATA_SCHEMA = StructType(
    [
        StructField("db", StringType(), False),
        StructField("schema", StringType(), False),
        StructField("table", StringType(), False),
        StructField("lsn", LongType(), False),
        StructField("tx_id", LongType(), True),
    ]
)

CUSTOMER_RECORD_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), False),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("kyc_tier", StringType(), True),  # BASIC | VERIFIED | ENHANCED
        StructField("risk_segment", StringType(), True),  # LOW | MEDIUM | HIGH
        StructField("is_pep", BooleanType(), True),
        StructField("account_status", StringType(), True),  # ACTIVE | SUSPENDED | CLOSED
        StructField("updated_at", StringType(), True),
    ]
)

CUSTOMER_CDC_ENVELOPE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("op", StringType(), False),  # r=snapshot, c=create, u=update, d=delete
        StructField("ts_ms", LongType(), False),
        StructField("source", CDC_SOURCE_METADATA_SCHEMA, False),
        StructField("before", CUSTOMER_RECORD_SCHEMA, True),
        StructField("after", CUSTOMER_RECORD_SCHEMA, True),
    ]
)

MERCHANT_RECORD_SCHEMA = StructType(
    [
        StructField("merchant_id", StringType(), False),
        StructField("merchant_name", StringType(), True),
        StructField("mcc_code", StringType(), True),
        StructField("mcc_category", StringType(), True),
        StructField("country_code", StringType(), True),
        StructField("risk_tier", StringType(), True),  # LOW | MEDIUM | HIGH
        StructField("updated_at", StringType(), True),
    ]
)

MERCHANT_CDC_ENVELOPE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("op", StringType(), False),
        StructField("ts_ms", LongType(), False),
        StructField("source", CDC_SOURCE_METADATA_SCHEMA, False),
        StructField("before", MERCHANT_RECORD_SCHEMA, True),
        StructField("after", MERCHANT_RECORD_SCHEMA, True),
    ]
)

# ---------------------------------------------------------------------------
# Streaming Payment Authorization Events
# ---------------------------------------------------------------------------

PAYMENT_EVENT_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("event_time", StringType(), True),  # ISO-8601 UTC string parsed to Timestamp
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("card_network", StringType(), True),
        StructField("channel", StringType(), True),  # POS | ECOM | ATM | P2P
        StructField("device_country", StringType(), True),
        StructField("auth_status", StringType(), True),  # APPROVED | DECLINED | REVIEW
        StructField("is_3ds_authenticated", BooleanType(), True),
        StructField("ip_address", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

# ---------------------------------------------------------------------------
# Customer Dispute / Chargeback Unstructured Narratives (for LLM Enrichment)
# ---------------------------------------------------------------------------

DISPUTE_EVENT_SCHEMA = StructType(
    [
        StructField("dispute_id", StringType(), False),
        StructField("transaction_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("filed_at", StringType(), False),
        StructField("disputed_amount_eur", DoubleType(), False),
        StructField("narrative", StringType(), False),
    ]
)

# ---------------------------------------------------------------------------
# FX Rates Reference Schema
# ---------------------------------------------------------------------------

FX_RATE_SCHEMA = StructType(
    [
        StructField("currency", StringType(), False),
        StructField("rate_to_eur", DoubleType(), False),
        StructField("effective_ts", TimestampType(), False),
    ]
)
