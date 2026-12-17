"""AI-powered Data Quality & Quarantine Incident Triage Agent.

Reads `ops.dq_metrics` and sample rows from `silver.payments_quarantine`, produces a
structured `IncidentTriageReport`, persists it to `ops.dq_triage_reports` (Delta),
and exports both JSON and human-readable Markdown briefs for on-call Slack/PagerDuty alerts.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.ai.llm_client import LakehouseLLMClient
from sentinel_lakehouse.ai.models import IncidentTriageReport
from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import read_delta, table_exists, write_delta


def render_triage_markdown(report: IncidentTriageReport) -> str:
    """Format an IncidentTriageReport as a crisp on-call Markdown incident brief."""
    lines = [
        f"# Sentinel Data Quality Incident Triage — `{report.dataset}`",
        "",
        f"- **Run ID:** `{report.run_id}`",
        f"- **Severity:** `{report.severity}`",
        f"- **Pass Rate:** `{report.pass_rate * 100:.2f}%`",
        f"- **Quarantined Records:** `{report.quarantined_records}`",
        f"- **Triage Engine:** `{report.provider_used}`",
        "",
        "## Executive Summary",
        report.executive_summary,
        "",
        "## Root-Cause Findings & Remediation SQL",
    ]
    if not report.findings:
        lines.append("No expectation failures detected in this run.")
    else:
        for idx, finding in enumerate(report.findings, start=1):
            lines.extend(
                [
                    f"### {idx}. `{finding.rule_name}` ({finding.affected_records} records)",
                    f"- **Probable Root Cause:** {finding.probable_root_cause}",
                    "- **Diagnostic SQL:**",
                    "```sql",
                    finding.suggested_remediation_sql,
                    "```",
                    "",
                ]
            )

    lines.append("## Recommended Next Steps")
    for step in report.next_steps:
        lines.append(f"- {step}")
    lines.append("")
    return "\n".join(lines)


def run_dq_triage_agent(
    spark: SparkSession,
    config: LakehouseConfig,
    dataset: str = "silver.payments",
) -> IncidentTriageReport:
    """Run AI incident triage over the latest DQ metrics and Quarantine table."""
    metrics_df = read_delta(spark, config, layer="ops", table="dq_metrics").filter(
        F.col("dataset") == dataset
    )

    latest_run_row = (
        metrics_df.orderBy(F.col("evaluated_at").desc())
        .select("run_id", "pass_rate", "quarantined_records")
        .first()
    )
    if latest_run_row is None:
        raise ValueError(f"No DQ metrics found in ops.dq_metrics for dataset '{dataset}'.")

    run_id = str(latest_run_row["run_id"])
    pass_rate = float(latest_run_row["pass_rate"])
    quarantined_records = int(latest_run_row["quarantined_records"])

    rule_rows = (
        metrics_df.filter(F.col("run_id") == run_id).select("rule_name", "rule_failures").collect()
    )
    rule_failures = {str(r["rule_name"]): int(r["rule_failures"]) for r in rule_rows}

    samples: list[dict[str, Any]] = []
    if table_exists(spark, config, layer="silver", table="payments_quarantine"):
        q_df = read_delta(spark, config, layer="silver", table="payments_quarantine")
        samples = [row.asDict(recursive=True) for row in q_df.limit(10).collect()]

    client = LakehouseLLMClient(config)
    report = client.triage_dq_incident(
        dataset=dataset,
        run_id=run_id,
        pass_rate=pass_rate,
        quarantined_records=quarantined_records,
        rule_failures=rule_failures,
        sample_quarantine_rows=samples,
    )

    # Persist structured report to ops.dq_triage_reports Delta table
    report_df = spark.createDataFrame(
        [
            {
                "run_id": report.run_id,
                "dataset": report.dataset,
                "severity": report.severity,
                "pass_rate": report.pass_rate,
                "quarantined_records": report.quarantined_records,
                "executive_summary": report.executive_summary,
                "provider_used": report.provider_used,
                "report_json": report.model_dump_json(),
            }
        ]
    ).withColumn("_generated_at", F.current_timestamp())
    write_delta(report_df, config, layer="ops", table="dq_triage_reports", mode="append")

    # Export local Markdown + JSON artifacts when running locally
    if config.env == "local":
        config.reports_path.mkdir(parents=True, exist_ok=True)
        md_path: Path = config.reports_path / "dq_triage_report.md"
        json_path: Path = config.reports_path / "dq_triage_report.json"
        md_path.write_text(render_triage_markdown(report), encoding="utf-8")
        json_path.write_text(report.model_dump_json(indent=2), encoding="utf-8")

    return report
