# Sentinel Lakehouse — FinTech Payments, CDC & Anti-Fraud Platform on Databricks

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![Databricks](https://img.shields.io/badge/Databricks-Asset%20Bundles%20%2B%20Lakeflow-FF3621?logo=databricks&logoColor=white)](databricks.yml)
[![Delta Lake](https://img.shields.io/badge/Delta%20Lake-Medallion%20%2B%20SCD2-00ADD4)](src/sentinel_lakehouse/silver/cdc_scd2.py)
[![AWS](https://img.shields.io/badge/AWS-S3%20%2B%20IAM%20%2B%20KMS%20(Terraform)-FF9900?logo=amazonaws&logoColor=white)](infra/terraform/main.tf)
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-Deferrable%20DAG-017CEE?logo=apacheairflow&logoColor=white)](orchestration/airflow/dags/sentinel_lakehouse_dag.py)
[![Python](https://img.shields.io/badge/Python-3.11%2B%20%7C%20PySpark%203.5-3776AB?logo=python&logoColor=white)](pyproject.toml)

**Sentinel Lakehouse** is an end-to-end, production-grade **Databricks Medallion Lakehouse** engineered for real-time FinTech payment authorization monitoring, PostgreSQL **Change Data Capture (CDC)** with **SCD Type 2** history, **Structured Streaming** fraud velocity detection, **Kimball Star Schema** analytics, **AWS Unity Catalog** IaC, and **LLM-powered dispute enrichment & Data Quality incident triage**.

It is designed as a **hybrid engineering repository**:
- Runs **100% locally** on **PySpark 3.5 + Delta Lake 3.2** with zero cloud spend (`make demo` / `make test`)
- Deploys cleanly to **Databricks on AWS** via **Databricks Asset Bundles (DABs)**, **Lakeflow Declarative Pipelines (DLT)**, **Unity Catalog**, **Terraform**, and **Apache Airflow**

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Upstream Sources"]
        PG[("PostgreSQL 16 OLTP\n(wal_level=logical)\ncustomers / merchants")]
        STR["Payment Auth Stream\n(Multi-currency JSON,\nFraud Bursts, Bad Rows)"]
        DSP["Customer Disputes\n(Unstructured Text)"]
    end

    subgraph Landing["AWS S3 Landing / Local Landing"]
        S3L["s3://sentinel-landing/\n(Auto Loader cloudFiles)"]
    end

    subgraph Bronze["Bronze Layer (Immutable Raw Delta)"]
        BC["bronze.cdc_customers_raw\nbronze.cdc_merchants_raw"]
        BP["bronze.payments_raw\n(_corrupt_record capture)"]
        BD["bronze.disputes_raw"]
    end

    subgraph Silver["Silver Layer (Validated, Conformed & Streaming)"]
        SCD["silver.customers_scd2\n(LSN-ordered SCD Type 2\nIdempotent Delta MERGE)"]
        SP["silver.payments\n(Dedup + FX -> EUR)"]
        PQ["silver.payments_quarantine\n(DLQ + _failed_rules)"]
        VEL["silver.fraud_velocity_alerts\n(Structured Streaming\n15m Watermark + 10m Window)"]
    end

    subgraph Gold["Gold Layer (Kimball Star Schema & AI Marts)"]
        STAR["gold.fact_transactions\n(As-Of Point-in-Time SCD2 Join\n+ Fraud Risk Score 0-100)"]
        DIMS["gold.dim_customers_scd2\ngold.dim_merchants\ngold.dim_date"]
        KPI["gold.mart_merchant_fraud_kpis\ngold.mart_daily_settlement_summary"]
        AI_D["gold.disputes_enriched\n(LLM / ai_query JSON Schema)"]
    end

    subgraph Ops["Observability & AI Triage"]
        DQM["ops.dq_metrics"]
        TRI["ops.dq_triage_reports\n+ Markdown Incident Brief"]
    end

    PG -->|Debezium CDC c/u/d/r| S3L
    STR --> S3L
    DSP --> S3L

    S3L --> BC & BP & BD
    BC --> SCD
    BP -->|Single-Pass DQ Engine| SP & PQ & DQM
    SP -->|readStream| VEL
    SCD & SP & VEL --> STAR
    SCD --> DIMS
    BD -->|Pydantic LLM Client / ai_query| AI_D
    STAR & DIMS & AI_D --> KPI
    PQ & DQM --> TRI
```

---

## Key Engineering Highlights

| Capability | Implementation | Where to Inspect |
|---|---|---|
| **Out-of-Order CDC & SCD Type 2** | Deduplicates at-least-once Debezium envelopes by `(customer_id, lsn, op)`, orders strictly by PostgreSQL WAL `lsn` (immune to late file arrivals), hashes tracked attributes (`SHA-256`) to suppress no-op updates, handles logical deletes (`op = 'd'`), and applies idempotent Delta `MERGE INTO`. | [`silver/cdc_scd2.py`](src/sentinel_lakehouse/silver/cdc_scd2.py) |
| **Lakeflow Declarative Pipelines (DLT)** | Native Databricks `AUTO CDC` (`dlt.apply_changes` with `stored_as_scd_type=2`), Auto Loader `cloudFiles` with schema rescue, and Liquid Clustering. | [`pipelines/lakeflow_dlt_cdc.py`](pipelines/lakeflow_dlt_cdc.py) |
| **Single-Pass Data Quality & Quarantine** | Evaluates all expectations in one Spark projection pass, isolates failing rows with `_failed_rules` array into `silver.payments_quarantine`, and logs run metrics to `ops.dq_metrics`. | [`quality/expectations.py`](src/sentinel_lakehouse/quality/expectations.py) |
| **Structured Streaming Fraud Velocity** | Event-time watermarking (`15 minutes`) + sliding `10m / 5m` windows detecting rapid card-testing bursts and unauthenticated cross-border ECOM attacks. | [`silver/streaming_velocity.py`](src/sentinel_lakehouse/silver/streaming_velocity.py) |
| **Kimball Star Schema + As-Of Join** | Point-in-time join (`event_ts >= effective_from AND event_ts < effective_to`) linking every payment to the exact customer KYC/risk state active at authorization time, reconciled to €0.01 against Silver. | [`gold/star_schema.py`](src/sentinel_lakehouse/gold/star_schema.py) |
| **Practical LLM & AI Engineering** | 1) Structured classification of unstructured dispute narratives (`Pydantic v2` contract + OpenAI-compatible API + Databricks `ai_query()` SQL + cost guardrails + deterministic offline fallback).<br>2) **AI DQ Incident Triage Agent** turning Quarantine rows + metrics into root-cause hypotheses and copy-paste remediation SQL. | [`ai/llm_client.py`](src/sentinel_lakehouse/ai/llm_client.py), [`ai/dq_triage_agent.py`](src/sentinel_lakehouse/ai/dq_triage_agent.py), [`sql/analytics/ai_query_disputes.sql`](sql/analytics/ai_query_disputes.sql) |
| **Dual Orchestration (DABs + Airflow)** | Databricks Asset Bundles (`databricks.yml`) with `dev`/`prod` targets & serverless Python wheel tasks **plus** a deferrable Apache Airflow DAG with SLAs and retry backoff. | [`databricks.yml`](databricks.yml), [`orchestration/airflow/dags/sentinel_lakehouse_dag.py`](orchestration/airflow/dags/sentinel_lakehouse_dag.py) |
| **AWS Cloud IaC & Governance** | Terraform provisioning KMS-encrypted S3 Medallion buckets, lifecycle archiving, least-privilege IAM cross-account role, Unity Catalog Storage Credential, External Locations, and RBAC SQL. | [`infra/terraform/main.tf`](infra/terraform/main.tf), [`sql/unity_catalog/01_uc_setup.sql`](sql/unity_catalog/01_uc_setup.sql) |

---

## Quickstart (100% Local, Zero Cloud Cost)

### Prerequisites
- **Python 3.11 or 3.12** + [`uv`](https://docs.astral.sh/uv/)
- **Java 17** (required for local PySpark 3.5 + Delta Lake; `brew install openjdk@17` on macOS)

### 1. Install dependencies
```bash
uv sync --python 3.12 --extra dev
```

### 2. Run the full PySpark + Delta Lake test suite
```bash
make test
```

### 3. Run the end-to-end Medallion + Streaming + AI Demo
```bash
make demo
```
This single command:
1. Generates deterministic FinTech CDC (`r/c/u/d`, duplicates, out-of-order LSN), multi-currency payments (with 2 card-testing fraud bursts + 5 intentionally malformed rows), and 7 customer dispute narratives.
2. Executes **Bronze → Silver SCD2 & Quarantine → Structured Streaming Velocity → LLM Dispute Enrichment → Gold Star Schema & KPI Marts → AI DQ Incident Triage**.
3. Outputs real Delta tables under `./data/lakehouse/` and exports the AI triage report to `./data/lakehouse/reports/dq_triage_report.md`.

### 4. Optional: Enable a Real LLM API (OpenAI / Gemini / Databricks Foundation Models)
Copy `.env.example` to `.env` and set `SENTINEL_LLM_API_KEY` + `SENTINEL_LLM_BASE_URL` + `SENTINEL_LLM_MODEL`. When omitted, the pipeline runs cleanly via the deterministic fallback engine.

---

## Deploying to Databricks on AWS

1. **Provision AWS S3, KMS, IAM & Unity Catalog:**
   ```bash
   cd infra/terraform
   cp terraform.tfvars.example terraform.tfvars
   terraform init && terraform plan && terraform apply
   ```
2. **Validate & deploy the Databricks Asset Bundle:**
   ```bash
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run sentinel_medallion_workflow -t dev
   ```
3. **Optional Airflow integration:** Deploy `orchestration/airflow/dags/sentinel_lakehouse_dag.py` to Astronomer / MWAA / Cloud Composer with a `databricks_default` connection.

---

## Deep-Dive Documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — CDC ordering guarantees, SCD Type 2 edge cases, Quarantine replay protocol, and failure isolation.
- [`docs/PERFORMANCE_TUNING.md`](docs/PERFORMANCE_TUNING.md) — Databricks Photon, Liquid Clustering vs. Hive Partitioning, Broadcast Joins, skew mitigation, and Auto Optimize / Z-ORDER guidance.
- [`sql/oltp/postgres_schema.sql`](sql/oltp/postgres_schema.sql) — Normalized PostgreSQL OLTP DDL + Debezium `REPLICA IDENTITY FULL` publication.
- [`sql/analytics/fraud_velocity_kpis.sql`](sql/analytics/fraud_velocity_kpis.sql) — Rolling 24h velocity & impossible-travel analytical SQL.
