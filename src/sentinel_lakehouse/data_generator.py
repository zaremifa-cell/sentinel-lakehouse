"""Deterministic synthetic FinTech data generator for local demos and integration tests.

Produces realistic, production-like edge cases that prove Lakehouse engineering depth:
1. PostgreSQL Debezium-style CDC envelopes (`r`, `c`, `u`, `d`) with:
   - Sequential & out-of-order LSN / `ts_ms` arrivals
   - Duplicate redelivery events (at-least-once Kafka/Kinesis semantics)
   - Customer KYC/risk upgrades & suspensions triggering SCD Type 2 version transitions
   - Logical deletes (tombstone semantics)
2. Streaming payment authorization events with:
   - Multi-currency amounts (EUR, USD, GBP, BGN, CHF)
   - High-velocity card-testing fraud bursts (5+ transactions within 3 minutes)
   - Cross-border impossible-travel signals
   - Intentionally corrupted / invalid rows (negative amounts, missing customer_id,
     unknown currencies) to validate Quarantine / DLQ and AI DQ Triage
3. Unstructured customer dispute narratives for LLM structured classification.
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class GenerationSummary:
    customers_cdc_events: int
    merchants_cdc_events: int
    payment_events: int
    injected_bad_payments: int
    injected_fraud_burst_txs: int
    dispute_events: int
    landing_dir: Path


MERCHANT_CATALOG: list[tuple[str, str, str, str, str, str]] = [
    ("MCH-001", "Nordic Cloud Hosting", "5734", "Software & SaaS", "DE", "LOW"),
    ("MCH-002", "Balkan Air Express", "4511", "Airlines", "BG", "MEDIUM"),
    ("MCH-003", "Velvet Luxe Watches", "5944", "Jewelry & Luxury", "CH", "HIGH"),
    ("MCH-004", "Metro Fresh Market", "5411", "Grocery", "DE", "LOW"),
    ("MCH-005", "Apex Crypto Exchange", "6051", "Quasi-Cash / Crypto", "MT", "HIGH"),
    ("MCH-006", "EuroRail Mobility", "4112", "Passenger Transit", "NL", "LOW"),
    ("MCH-007", "PixelForge Gaming", "5816", "Digital Goods", "IE", "MEDIUM"),
    ("MCH-008", "Adriatic Grand Hotel", "7011", "Lodging", "HR", "LOW"),
]

CURRENCIES = ["EUR", "USD", "GBP", "BGN", "CHF"]
CARD_NETWORKS = ["VISA", "MASTERCARD", "AMEX"]
CHANNELS = ["POS", "ECOM", "ATM", "P2P"]
COUNTRIES = ["DE", "BG", "NL", "FR", "GB", "CH", "US"]

DISPUTE_TEMPLATES: list[str] = [
    "I never authorized this purchase at Velvet Luxe Watches. My card was still in my wallet in Sofia while the charge came from abroad.",
    "Charged twice for the exact same monthly subscription at Nordic Cloud Hosting within 2 minutes. Please refund the duplicate charge.",
    "Ordered digital game keys from PixelForge Gaming five days ago, merchant never delivered the activation code and stopped replying to emails.",
    "Someone gained access to my mobile banking after a phishing SMS and initiated rapid crypto purchases on Apex Crypto Exchange!",
    "Cancelled my hotel booking at Adriatic Grand Hotel 72 hours before check-in per free cancellation policy, yet full amount was still billed.",
    "Unauthorized card-not-present transaction without 3DS verification at 03:15 AM. Suspect my card details were leaked.",
    "Recognize the merchant Metro Fresh Market, however the receipt shows 42.50 EUR and I was billed 425.00 EUR due to terminal decimal error.",
]


def _to_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def _write_ndjson(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def generate_synthetic_dataset(
    landing_dir: Path,
    seed: int = 42,
    num_customers: int = 40,
    num_normal_payments: int = 240,
) -> GenerationSummary:
    """Generate deterministic landing files under `landing_dir`."""
    rng = random.Random(seed)
    base_time = datetime(2026, 11, 1, 8, 0, 0, tzinfo=UTC)
    lsn_counter = 10_000

    def next_lsn() -> int:
        nonlocal lsn_counter
        lsn_counter += 128
        return lsn_counter

    # -----------------------------------------------------------------------
    # 1. Merchant CDC snapshot + 1 risk-tier upgrade update
    # -----------------------------------------------------------------------
    merchant_events: list[dict[str, Any]] = []
    for idx, (m_id, name, mcc, cat, country, risk) in enumerate(MERCHANT_CATALOG):
        ts = base_time + timedelta(minutes=idx)
        rec = {
            "merchant_id": m_id,
            "merchant_name": name,
            "mcc_code": mcc,
            "mcc_category": cat,
            "country_code": country,
            "risk_tier": risk,
            "updated_at": ts.isoformat(),
        }
        merchant_events.append(
            {
                "event_id": f"evt-mch-snap-{idx:04d}",
                "op": "r",
                "ts_ms": _to_ms(ts),
                "source": {
                    "db": "sentinel_oltp",
                    "schema": "public",
                    "table": "merchants",
                    "lsn": next_lsn(),
                    "tx_id": 100 + idx,
                },
                "before": None,
                "after": rec,
            }
        )

    # Upgrade PixelForge Gaming risk tier from MEDIUM -> HIGH
    ts_mch_upd = base_time + timedelta(hours=12)
    old_mch = dict(merchant_events[6]["after"])
    new_mch = {**old_mch, "risk_tier": "HIGH", "updated_at": ts_mch_upd.isoformat()}
    merchant_events.append(
        {
            "event_id": "evt-mch-upd-0001",
            "op": "u",
            "ts_ms": _to_ms(ts_mch_upd),
            "source": {
                "db": "sentinel_oltp",
                "schema": "public",
                "table": "merchants",
                "lsn": next_lsn(),
                "tx_id": 9001,
            },
            "before": old_mch,
            "after": new_mch,
        }
    )

    # -----------------------------------------------------------------------
    # 2. Customer CDC events (snapshot, updates for SCD2, duplicates, deletes, out-of-order)
    # -----------------------------------------------------------------------
    customer_events: list[dict[str, Any]] = []
    customer_state: dict[str, dict[str, Any]] = {}

    for i in range(1, num_customers + 1):
        cid = f"CUST-{i:04d}"
        ts = base_time + timedelta(seconds=i * 15)
        country = rng.choice(COUNTRIES)
        cust_rec: dict[str, Any] = {
            "customer_id": cid,
            "full_name": f"Customer {i:04d}",
            "email": f"customer.{i:04d}@example.eu",
            "country_code": country,
            "kyc_tier": rng.choice(["BASIC", "VERIFIED", "VERIFIED", "ENHANCED"]),
            "risk_segment": rng.choice(["LOW", "LOW", "MEDIUM"]),
            "is_pep": (i % 19 == 0),
            "account_status": "ACTIVE",
            "updated_at": ts.isoformat(),
        }
        customer_state[cid] = cust_rec
        evt = {
            "event_id": f"evt-cust-snap-{i:04d}",
            "op": "r",
            "ts_ms": _to_ms(ts),
            "source": {
                "db": "sentinel_oltp",
                "schema": "public",
                "table": "customers",
                "lsn": next_lsn(),
                "tx_id": 1000 + i,
            },
            "before": None,
            "after": cust_rec,
        }
        customer_events.append(evt)

        # Inject duplicate CDC delivery for every 10th customer (tests idempotent dedup)
        if i % 10 == 0:
            customer_events.append(dict(evt))

    # Day 2 updates -> SCD Type 2 version changes (KYC upgrades + risk escalations)
    for i in range(1, min(11, num_customers + 1)):
        cid = f"CUST-{i:04d}"
        before = dict(customer_state[cid])
        ts_upd = base_time + timedelta(days=1, hours=i)
        after = {
            **before,
            "kyc_tier": "ENHANCED" if i % 2 == 0 else "VERIFIED",
            "risk_segment": "HIGH" if i <= 3 else "MEDIUM",
            "updated_at": ts_upd.isoformat(),
        }
        customer_state[cid] = after
        customer_events.append(
            {
                "event_id": f"evt-cust-upd-{i:04d}",
                "op": "u",
                "ts_ms": _to_ms(ts_upd),
                "source": {
                    "db": "sentinel_oltp",
                    "schema": "public",
                    "table": "customers",
                    "lsn": next_lsn(),
                    "tx_id": 2000 + i,
                },
                "before": before,
                "after": after,
            }
        )

    # Day 3 soft delete / closure event for last customer
    deleted_cid = f"CUST-{num_customers:04d}"
    ts_del = base_time + timedelta(days=2, hours=3)
    customer_events.append(
        {
            "event_id": "evt-cust-del-0001",
            "op": "d",
            "ts_ms": _to_ms(ts_del),
            "source": {
                "db": "sentinel_oltp",
                "schema": "public",
                "table": "customers",
                "lsn": next_lsn(),
                "tx_id": 3001,
            },
            "before": dict(customer_state[deleted_cid]),
            "after": None,
        }
    )

    # Inject an out-of-order late event (arrives after Day 2 update in file order, but earlier LSN)
    stale_cid = "CUST-0001"
    ts_stale = base_time + timedelta(hours=4)
    customer_events.append(
        {
            "event_id": "evt-cust-late-0001",
            "op": "u",
            "ts_ms": _to_ms(ts_stale),
            "source": {
                "db": "sentinel_oltp",
                "schema": "public",
                "table": "customers",
                "lsn": 10_050,  # deliberately older LSN than Day 2 update
                "tx_id": 1500,
            },
            "before": None,
            "after": {
                **customer_state[stale_cid],
                "risk_segment": "LOW",
                "updated_at": ts_stale.isoformat(),
            },
        }
    )

    # -----------------------------------------------------------------------
    # 3. Payment Authorization Stream (normal + fraud bursts + bad DQ records)
    # -----------------------------------------------------------------------
    payments: list[dict[str, Any]] = []
    tx_idx = 1

    # Normal payments across 3 days
    for _ in range(num_normal_payments):
        cid = f"CUST-{rng.randint(1, num_customers - 1):04d}"
        m_id = rng.choice(MERCHANT_CATALOG)[0]
        event_dt = base_time + timedelta(minutes=rng.randint(30, 60 * 70))
        amount = round(rng.uniform(8.5, 650.0), 2)
        currency = rng.choice(CURRENCIES)
        channel = rng.choice(CHANNELS)
        payments.append(
            {
                "transaction_id": f"TX-{tx_idx:06d}",
                "customer_id": cid,
                "merchant_id": m_id,
                "event_time": event_dt.isoformat(),
                "amount": amount,
                "currency": currency,
                "card_network": rng.choice(CARD_NETWORKS),
                "channel": channel,
                "device_country": customer_state[cid]["country_code"]
                if rng.random() < 0.85
                else rng.choice(COUNTRIES),
                "auth_status": "APPROVED" if rng.random() < 0.92 else "DECLINED",
                "is_3ds_authenticated": channel != "ECOM" or rng.random() < 0.78,
                "ip_address": f"185.{rng.randint(10, 220)}.{rng.randint(1, 254)}.{rng.randint(1, 254)}",
            }
        )
        tx_idx += 1

    # Inject duplicate transaction (at-least-once delivery test)
    payments.append(dict(payments[0]))
    payments.append(dict(payments[5]))

    # Inject 2 high-velocity fraud bursts (6 rapid ECOM transactions within 4 minutes)
    fraud_tx_ids: list[str] = []
    for burst_num, victim_cid in enumerate(["CUST-0001", "CUST-0002"], start=1):
        burst_start = base_time + timedelta(days=1, hours=14 + burst_num, minutes=5)
        for step in range(6):
            tx_id = f"TX-{tx_idx:06d}"
            fraud_tx_ids.append(tx_id)
            payments.append(
                {
                    "transaction_id": tx_id,
                    "customer_id": victim_cid,
                    "merchant_id": "MCH-005" if step % 2 == 0 else "MCH-003",
                    "event_time": (burst_start + timedelta(seconds=step * 35)).isoformat(),
                    "amount": round(720.0 + step * 115.0, 2),
                    "currency": "EUR",
                    "card_network": "VISA",
                    "channel": "ECOM",
                    "device_country": "NG" if burst_num == 1 else "BR",
                    "auth_status": "APPROVED",
                    "is_3ds_authenticated": False,
                    "ip_address": f"197.210.55.{10 + burst_num}",
                }
            )
            tx_idx += 1

    # Inject intentionally malformed / invalid records to exercise DQ Quarantine + AI Triage
    bad_records: list[dict[str, Any]] = [
        # Negative transaction amount
        {
            "transaction_id": f"TX-BAD-{tx_idx:04d}",
            "customer_id": "CUST-0003",
            "merchant_id": "MCH-001",
            "event_time": (base_time + timedelta(hours=5)).isoformat(),
            "amount": -250.0,
            "currency": "EUR",
            "card_network": "VISA",
            "channel": "ECOM",
            "device_country": "DE",
            "auth_status": "APPROVED",
            "is_3ds_authenticated": True,
            "ip_address": "10.0.0.1",
        },
        # Missing customer_id (null foreign key)
        {
            "transaction_id": f"TX-BAD-{tx_idx + 1:04d}",
            "customer_id": None,
            "merchant_id": "MCH-002",
            "event_time": (base_time + timedelta(hours=6)).isoformat(),
            "amount": 180.0,
            "currency": "EUR",
            "card_network": "MASTERCARD",
            "channel": "POS",
            "device_country": "BG",
            "auth_status": "APPROVED",
            "is_3ds_authenticated": True,
            "ip_address": "10.0.0.2",
        },
        # Unsupported currency code (schema/domain drift)
        {
            "transaction_id": f"TX-BAD-{tx_idx + 2:04d}",
            "customer_id": "CUST-0005",
            "merchant_id": "MCH-004",
            "event_time": (base_time + timedelta(hours=7)).isoformat(),
            "amount": 99.99,
            "currency": "XYZ",
            "card_network": "VISA",
            "channel": "ECOM",
            "device_country": "NL",
            "auth_status": "APPROVED",
            "is_3ds_authenticated": True,
            "ip_address": "10.0.0.3",
        },
        # Zero amount & invalid auth_status
        {
            "transaction_id": f"TX-BAD-{tx_idx + 3:04d}",
            "customer_id": "CUST-0006",
            "merchant_id": "MCH-007",
            "event_time": (base_time + timedelta(hours=8)).isoformat(),
            "amount": 0.0,
            "currency": "USD",
            "card_network": "AMEX",
            "channel": "ECOM",
            "device_country": "US",
            "auth_status": "UNKNOWN_STATE",
            "is_3ds_authenticated": False,
            "ip_address": "10.0.0.4",
        },
        # Null transaction_id
        {
            "transaction_id": None,
            "customer_id": "CUST-0007",
            "merchant_id": "MCH-008",
            "event_time": (base_time + timedelta(hours=9)).isoformat(),
            "amount": 320.0,
            "currency": "EUR",
            "card_network": "VISA",
            "channel": "POS",
            "device_country": "HR",
            "auth_status": "APPROVED",
            "is_3ds_authenticated": True,
            "ip_address": "10.0.0.5",
        },
    ]
    payments.extend(bad_records)

    # -----------------------------------------------------------------------
    # 4. Unstructured Customer Disputes (for LLM Enrichment)
    # -----------------------------------------------------------------------
    disputes: list[dict[str, Any]] = []
    for d_idx, narrative in enumerate(DISPUTE_TEMPLATES, start=1):
        linked_tx = fraud_tx_ids[d_idx - 1] if d_idx <= len(fraud_tx_ids) else f"TX-{d_idx:06d}"
        disputes.append(
            {
                "dispute_id": f"DSP-{d_idx:04d}",
                "transaction_id": linked_tx,
                "customer_id": "CUST-0001" if d_idx % 2 == 1 else "CUST-0002",
                "filed_at": (base_time + timedelta(days=2, hours=d_idx)).isoformat(),
                "disputed_amount_eur": round(180.0 + d_idx * 195.0, 2),
                "narrative": narrative,
            }
        )

    # Write landing files partitioned by entity (mimics AWS S3 landing zone prefixes)
    _write_ndjson(landing_dir / "cdc" / "customers" / "batch_001.json", customer_events)
    _write_ndjson(landing_dir / "cdc" / "merchants" / "batch_001.json", merchant_events)
    _write_ndjson(landing_dir / "streaming" / "payments" / "batch_001.json", payments)
    _write_ndjson(landing_dir / "disputes" / "batch_001.json", disputes)

    return GenerationSummary(
        customers_cdc_events=len(customer_events),
        merchants_cdc_events=len(merchant_events),
        payment_events=len(payments),
        injected_bad_payments=len(bad_records),
        injected_fraud_burst_txs=len(fraud_tx_ids),
        dispute_events=len(disputes),
        landing_dir=landing_dir,
    )
