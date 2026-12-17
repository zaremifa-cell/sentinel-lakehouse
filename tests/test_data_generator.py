"""Tests for the deterministic synthetic FinTech CDC & payment generator."""

from __future__ import annotations

from pathlib import Path

from sentinel_lakehouse.data_generator import generate_synthetic_dataset


def test_generator_is_deterministic_and_emits_all_entities(tmp_path: Path) -> None:
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"

    sum_a = generate_synthetic_dataset(dir_a, seed=42, num_customers=20, num_normal_payments=60)
    sum_b = generate_synthetic_dataset(dir_b, seed=42, num_customers=20, num_normal_payments=60)

    assert sum_a.customers_cdc_events == sum_b.customers_cdc_events
    assert sum_a.payment_events == sum_b.payment_events
    assert sum_a.injected_bad_payments == 5
    assert sum_a.injected_fraud_burst_txs == 12
    assert sum_a.dispute_events == 7

    for rel in (
        "cdc/customers/batch_001.json",
        "cdc/merchants/batch_001.json",
        "streaming/payments/batch_001.json",
        "disputes/batch_001.json",
    ):
        assert (dir_a / rel).read_text(encoding="utf-8") == (dir_b / rel).read_text(
            encoding="utf-8"
        )
