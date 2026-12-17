"""Apache Airflow DAG orchestrating Sentinel Lakehouse jobs on Databricks.

Demonstrates cross-platform orchestration alongside Databricks Asset Bundles:
- Uses `DatabricksRunNowOperator` with deferrable mode (frees Airflow worker slots while
  Databricks Serverless/Job clusters execute)
- Enforces SLAs, exponential retry backoff, idempotent logical-date parameters, and
  structured failure callbacks for on-call routing
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.providers.databricks.operators.databricks import (
    DatabricksRunNowOperator,
    DatabricksSubmitRunOperator,
)

DEFAULT_ARGS: dict[str, Any] = {
    "owner": "data-platform",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=45),
}

DATABRICKS_CONN_ID = "databricks_default"
CATALOG = Variable.get("sentinel_catalog", default_var="sentinel_prod")
MEDALLION_JOB_ID = Variable.get("sentinel_medallion_job_id", default_var="1001")


def on_sla_miss_callback(
    dag: DAG,
    task_list: str,
    blocking_task_list: str,
    slas: list[Any],
    blocking_tis: list[Any],
) -> None:
    """Hook for PagerDuty/Slack escalation when Gold fraud marts breach freshness SLA."""
    print(f"[SLA BREACH] DAG={dag.dag_id} tasks={task_list} blocking={blocking_task_list}")


with DAG(
    dag_id="sentinel_lakehouse_medallion_orchestrator",
    description="Orchestrates Sentinel FinTech Bronze->Silver->Gold->AI Databricks Lakehouse pipeline.",
    default_args=DEFAULT_ARGS,
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=on_sla_miss_callback,
    tags=["databricks", "lakehouse", "fintech", "cdc", "delta-lake"],
) as dag:
    start = EmptyOperator(task_id="start_pipeline")

    # Option A: Trigger the pre-deployed Databricks Asset Bundle Workflow by job_id
    run_medallion_bundle = DatabricksRunNowOperator(
        task_id="trigger_databricks_medallion_workflow",
        databricks_conn_id=DATABRICKS_CONN_ID,
        job_id=int(MEDALLION_JOB_ID),
        deferrable=True,
        polling_period_seconds=15,
        sla=timedelta(minutes=25),
        job_parameters={
            "run_id": "airflow-{{ ts_nodash }}",
            "catalog": CATALOG,
        },
    )

    # Option B: Dedicated post-pipeline AI DQ Incident Triage & Reconciliation task
    run_ai_triage = DatabricksSubmitRunOperator(
        task_id="run_ai_dq_incident_triage",
        databricks_conn_id=DATABRICKS_CONN_ID,
        deferrable=True,
        json={
            "run_name": "sentinel-ai-dq-triage-{{ ts_nodash }}",
            "tasks": [
                {
                    "task_key": "dq_triage",
                    "python_wheel_task": {
                        "package_name": "sentinel_lakehouse",
                        "entry_point": "sentinel",
                        "parameters": [
                            "run-task",
                            "triage",
                            "--env",
                            "databricks",
                            "--catalog",
                            CATALOG,
                            "--run-id",
                            "airflow-{{ ts_nodash }}",
                        ],
                    },
                    "environment_key": "sentinel_serverless",
                }
            ],
            "environments": [
                {
                    "environment_key": "sentinel_serverless",
                    "spec": {"client": "2"},
                }
            ],
        },
    )

    done = EmptyOperator(task_id="pipeline_complete")

    start >> run_medallion_bundle >> run_ai_triage >> done
