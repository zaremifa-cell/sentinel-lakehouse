"""Single-pass declarative Data Quality expectations engine for PySpark DataFrames.

Evaluates all rules in one projection pass (avoiding N separate table scans), attaches
`_failed_rules` diagnostics, splits records into `(valid_df, quarantined_df)`, and computes
observability metrics persisted to `ops.dq_metrics`.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import write_delta


@dataclass(frozen=True)
class Expectation:
    """A single declarative data quality rule expressed as a Spark SQL boolean predicate."""

    name: str
    sql_expr: str
    severity: Literal["quarantine", "warn"] = "quarantine"
    description: str = ""


@dataclass(frozen=True)
class QualityReport:
    """Aggregated outcome of applying an expectation suite to a DataFrame."""

    dataset: str
    run_id: str
    evaluated_at: str
    total_records: int
    valid_records: int
    quarantined_records: int
    pass_rate: float
    rule_failure_counts: dict[str, int]


def evaluate_expectations(
    df: DataFrame,
    expectations: list[Expectation],
    dataset: str,
    run_id: str,
) -> tuple[DataFrame, DataFrame, QualityReport]:
    """Evaluate all expectations in a single pass and split into valid vs. quarantined rows."""
    quarantine_rules = [e for e in expectations if e.severity == "quarantine"]

    # Build an array of failed quarantine rule names per row in one expression
    failed_rule_cols = [
        F.when(~F.coalesce(F.expr(rule.sql_expr), F.lit(False)), F.lit(rule.name))
        for rule in quarantine_rules
    ]
    failed_array = (
        F.array_compact(F.array(*failed_rule_cols))
        if failed_rule_cols
        else F.array().cast("array<string>")
    )

    annotated = df.withColumn("_failed_rules", failed_array).cache()
    try:
        total_records = annotated.count()
        valid_df = annotated.filter(F.size("_failed_rules") == 0).drop("_failed_rules")
        quarantined_df = (
            annotated.filter(F.size("_failed_rules") > 0)
            .withColumn("_quarantined_at", F.current_timestamp())
            .withColumn("_dq_dataset", F.lit(dataset))
            .withColumn("_dq_run_id", F.lit(run_id))
        )

        # Compute per-rule failure counts in a single aggregation pass
        agg_exprs = [
            F.sum(
                F.when(F.array_contains(F.col("_failed_rules"), rule.name), 1).otherwise(0)
            ).alias(rule.name)
            for rule in quarantine_rules
        ]
        agg_exprs.append(F.sum(F.when(F.size("_failed_rules") > 0, 1).otherwise(0)).alias("_q_cnt"))

        agg_row = annotated.agg(*agg_exprs).collect()[0]
        quarantined_records = int(agg_row["_q_cnt"] or 0)
        valid_records = total_records - quarantined_records
        rule_failure_counts = {rule.name: int(agg_row[rule.name] or 0) for rule in quarantine_rules}
        pass_rate = round((valid_records / total_records), 6) if total_records > 0 else 1.0

        report = QualityReport(
            dataset=dataset,
            run_id=run_id,
            evaluated_at=datetime.now(UTC).isoformat(),
            total_records=total_records,
            valid_records=valid_records,
            quarantined_records=quarantined_records,
            pass_rate=pass_rate,
            rule_failure_counts=rule_failure_counts,
        )

        # Materialize clean DataFrames before unpersisting cache
        return valid_df, quarantined_df, report
    finally:
        # Caller consumes returned DataFrames; keep unpersist safe by letting Spark recompute
        # or callers write immediately. Unpersisting here avoids leaking driver/executor memory.
        annotated.unpersist(blocking=False)


def persist_quality_metrics(
    spark: SparkSession,
    config: LakehouseConfig,
    report: QualityReport,
) -> None:
    """Append Data Quality run metrics into `ops.dq_metrics` Delta table."""
    rows = [
        {
            "run_id": report.run_id,
            "dataset": report.dataset,
            "evaluated_at": report.evaluated_at,
            "rule_name": rule_name,
            "total_records": report.total_records,
            "valid_records": report.valid_records,
            "quarantined_records": report.quarantined_records,
            "rule_failures": failures,
            "pass_rate": report.pass_rate,
        }
        for rule_name, failures in report.rule_failure_counts.items()
    ]
    if not rows:
        return

    metrics_df = spark.createDataFrame(rows)
    write_delta(metrics_df, config, layer="ops", table="dq_metrics", mode="append")
