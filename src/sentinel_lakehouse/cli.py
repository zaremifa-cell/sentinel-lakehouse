"""CLI & Databricks Python Wheel entrypoints for Sentinel Lakehouse."""

from __future__ import annotations

import argparse
import sys
import uuid
from pathlib import Path

from rich.console import Console
from rich.table import Table

from sentinel_lakehouse.ai.dispute_enrichment import enrich_disputes_with_llm
from sentinel_lakehouse.ai.dq_triage_agent import run_dq_triage_agent
from sentinel_lakehouse.bronze.ingest_cdc import ingest_cdc_entity
from sentinel_lakehouse.bronze.ingest_payments import (
    ingest_disputes_bronze,
    ingest_payments_bronze,
)
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.data_generator import generate_synthetic_dataset
from sentinel_lakehouse.gold.kpi_marts import build_gold_kpi_marts
from sentinel_lakehouse.gold.star_schema import build_gold_star_schema
from sentinel_lakehouse.silver.cdc_scd2 import build_customers_scd2, build_merchants_silver
from sentinel_lakehouse.silver.streaming_velocity import run_streaming_velocity_detector
from sentinel_lakehouse.silver.transform_payments import transform_payments_silver
from sentinel_lakehouse.spark_session import build_spark_session

console = Console()


def _make_config(args: argparse.Namespace) -> LakehouseConfig:
    overrides: dict[str, object] = {}
    if getattr(args, "env", None):
        overrides["env"] = args.env
    if getattr(args, "base_path", None):
        overrides["base_path"] = Path(args.base_path)
    if getattr(args, "catalog", None):
        overrides["catalog"] = args.catalog
    cfg = LakehouseConfig(**overrides)  # type: ignore[arg-type]
    if cfg.env == "local":
        cfg.ensure_local_dirs()
    return cfg


def cmd_generate(args: argparse.Namespace) -> None:
    cfg = _make_config(args)
    summary = generate_synthetic_dataset(cfg.landing_path, seed=args.seed)
    console.print(
        f"[bold green]Generated synthetic FinTech dataset in[/bold green] {summary.landing_dir}"
    )
    console.print(
        f"  CDC Customers: {summary.customers_cdc_events} | "
        f"CDC Merchants: {summary.merchants_cdc_events} | "
        f"Payments: {summary.payment_events} (bad={summary.injected_bad_payments}, fraud_burst={summary.injected_fraud_burst_txs}) | "
        f"Disputes: {summary.dispute_events}"
    )


def cmd_run_all(args: argparse.Namespace) -> None:
    cfg = _make_config(args)
    run_id = args.run_id or f"run-{uuid.uuid4().hex[:8]}"

    console.rule("[bold cyan]Sentinel Lakehouse — End-to-End Medallion & AI Run")
    if cfg.env == "local":
        summary = generate_synthetic_dataset(cfg.landing_path, seed=args.seed)
        console.print(
            f"[green]1. Landing Data Generated[/green]: {summary.payment_events} payments, "
            f"{summary.customers_cdc_events} customer CDC events, {summary.dispute_events} disputes"
        )

    spark = build_spark_session(app_name="sentinel-lakehouse-e2e", config=cfg)
    try:
        b_cust = ingest_cdc_entity(spark, cfg, entity="customers", batch_id=run_id)
        b_mch = ingest_cdc_entity(spark, cfg, entity="merchants", batch_id=run_id)
        b_pay = ingest_payments_bronze(spark, cfg, batch_id=run_id)
        b_dsp = ingest_disputes_bronze(spark, cfg, batch_id=run_id)
        console.print(
            f"[green]2. Bronze Ingested[/green]: cdc_customers={b_cust}, cdc_merchants={b_mch}, "
            f"payments={b_pay}, disputes={b_dsp}"
        )

        s_cust = build_customers_scd2(spark, cfg)
        s_mch = build_merchants_silver(spark, cfg)
        dq_report = transform_payments_silver(spark, cfg, run_id=run_id)
        s_alerts = run_streaming_velocity_detector(spark, cfg, continuous=False)
        console.print(
            f"[green]3. Silver Processed[/green]: customers_scd2={s_cust} versions, merchants={s_mch}, "
            f"payments_valid={dq_report.valid_records}, quarantined={dq_report.quarantined_records}, "
            f"velocity_alerts={s_alerts}"
        )

        enriched_cnt = enrich_disputes_with_llm(spark, cfg)
        star_counts = build_gold_star_schema(spark, cfg)
        mart_counts = build_gold_kpi_marts(spark, cfg)
        console.print(
            f"[green]4. Gold Star Schema & Marts Built[/green]: {star_counts} | {mart_counts} | "
            f"disputes_enriched={enriched_cnt}"
        )

        triage = run_dq_triage_agent(spark, cfg)
        console.print(
            f"[green]5. AI DQ Triage Completed[/green]: severity={triage.severity}, "
            f"findings={len(triage.findings)}, engine={triage.provider_used}"
        )

        # Print executive summary table
        tbl = Table(title=f"Sentinel Lakehouse Summary (run_id={run_id})")
        tbl.add_column("Layer", style="cyan")
        tbl.add_column("Table", style="white")
        tbl.add_column("Rows / Status", style="green", justify="right")
        tbl.add_row("Bronze", "cdc_customers_raw", str(b_cust))
        tbl.add_row("Bronze", "payments_raw", str(b_pay))
        tbl.add_row("Silver", "customers_scd2 (SCD Type 2)", str(s_cust))
        tbl.add_row("Silver", "payments (Valid)", str(dq_report.valid_records))
        tbl.add_row("Silver", "payments_quarantine (DLQ)", str(dq_report.quarantined_records))
        tbl.add_row("Silver", "fraud_velocity_alerts (Streaming)", str(s_alerts))
        tbl.add_row("Gold", "fact_transactions (As-Of SCD2)", str(star_counts["fact_transactions"]))
        tbl.add_row("Gold", "disputes_enriched (LLM)", str(enriched_cnt))
        tbl.add_row(
            "Gold", "mart_merchant_fraud_kpis", str(mart_counts["mart_merchant_fraud_kpis"])
        )
        tbl.add_row(
            "Ops", "dq_triage_reports (AI)", f"{triage.severity} ({len(triage.findings)} findings)"
        )
        console.print(tbl)
    finally:
        spark.stop()


def cmd_task(args: argparse.Namespace) -> None:
    """Granular task runner invoked by Databricks Asset Bundle `python_wheel_task`s."""
    cfg = _make_config(args)
    run_id = args.run_id or f"task-{uuid.uuid4().hex[:8]}"
    spark = build_spark_session(app_name=f"sentinel-{args.task}", config=cfg)
    try:
        if args.task == "bronze":
            ingest_cdc_entity(spark, cfg, entity="customers", batch_id=run_id)
            ingest_cdc_entity(spark, cfg, entity="merchants", batch_id=run_id)
            ingest_payments_bronze(spark, cfg, batch_id=run_id)
            ingest_disputes_bronze(spark, cfg, batch_id=run_id)
        elif args.task == "silver":
            build_customers_scd2(spark, cfg)
            build_merchants_silver(spark, cfg)
            transform_payments_silver(spark, cfg, run_id=run_id)
        elif args.task == "streaming":
            run_streaming_velocity_detector(spark, cfg, continuous=args.continuous)
        elif args.task == "gold":
            enrich_disputes_with_llm(spark, cfg)
            build_gold_star_schema(spark, cfg)
            build_gold_kpi_marts(spark, cfg)
        elif args.task == "triage":
            report = run_dq_triage_agent(spark, cfg)
            console.print(report.model_dump_json(indent=2))
    finally:
        spark.stop()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sentinel",
        description="Sentinel Lakehouse — FinTech Payments, CDC & Anti-Fraud Databricks Platform",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("--env", choices=["local", "databricks"], default=None)
        p.add_argument("--base-path", "--output-dir", dest="base_path", default=None)
        p.add_argument("--catalog", default=None)
        p.add_argument("--run-id", default=None)

    p_gen = sub.add_parser(
        "generate", help="Generate synthetic FinTech CDC + streaming landing data"
    )
    add_common(p_gen)
    p_gen.add_argument("--seed", type=int, default=42)
    p_gen.set_defaults(func=cmd_generate)

    p_all = sub.add_parser(
        "run-all", help="Run full Bronze -> Silver -> Streaming -> Gold -> AI pipeline"
    )
    add_common(p_all)
    p_all.add_argument("--seed", type=int, default=42)
    p_all.set_defaults(func=cmd_run_all)

    p_triage = sub.add_parser("triage", help="Run AI Data Quality Triage over latest DQ metrics")
    add_common(p_triage)
    p_triage.set_defaults(func=cmd_task, task="triage", continuous=False)

    p_task = sub.add_parser("run-task", help="Execute a single Databricks Workflow pipeline stage")
    add_common(p_task)
    p_task.add_argument("task", choices=["bronze", "silver", "streaming", "gold", "triage"])
    p_task.add_argument("--continuous", action="store_true", default=False)
    p_task.set_defaults(func=cmd_task)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    args.func(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
