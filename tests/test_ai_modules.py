"""Tests for AI / LLM dispute enrichment and Data Quality Incident Triage agent."""

from __future__ import annotations

from pyspark.sql import SparkSession

from sentinel_lakehouse.ai.dispute_enrichment import enrich_disputes_with_llm
from sentinel_lakehouse.ai.dq_triage_agent import render_triage_markdown, run_dq_triage_agent
from sentinel_lakehouse.bronze.ingest_payments import (
    ingest_disputes_bronze,
    ingest_payments_bronze,
)
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.io import read_delta
from sentinel_lakehouse.silver.transform_payments import transform_payments_silver


def test_ai_dispute_enrichment_and_dq_triage_agent(
    spark: SparkSession,
    lakehouse_config: LakehouseConfig,
) -> None:
    generate_synthetic_dataset(
        lakehouse_config.landing_path, seed=42, num_customers=15, num_normal_payments=60
    )
    ingest_payments_bronze(spark, lakehouse_config, batch_id="b-ai")
    ingest_disputes_bronze(spark, lakehouse_config, batch_id="b-ai")
    transform_payments_silver(spark, lakehouse_config, run_id="run-ai-001")

    enriched_cnt = enrich_disputes_with_llm(spark, lakehouse_config)
    assert enriched_cnt == 7

    disputes_df = read_delta(spark, lakehouse_config, layer="gold", table="disputes_enriched")
    reason_codes = {r["reason_code"] for r in disputes_df.select("reason_code").collect()}
    assert "ACCOUNT_TAKEOVER_PHISHING" in reason_codes
    assert "CARD_NOT_PRESENT_FRAUD" in reason_codes
    assert "DUPLICATE_BILLING" in reason_codes

    report = run_dq_triage_agent(spark, lakehouse_config)
    assert report.quarantined_records == 5
    assert len(report.findings) >= 4
    assert report.provider_used == "deterministic_heuristic"

    md = render_triage_markdown(report)
    assert "Sentinel Data Quality Incident Triage" in md
    assert "silver.payments_quarantine" in md

    assert (lakehouse_config.reports_path / "dq_triage_report.md").exists()
    assert (lakehouse_config.reports_path / "dq_triage_report.json").exists()
