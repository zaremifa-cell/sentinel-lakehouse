# Sentinel Lakehouse — System Architecture & Design Decisions

## 1. Why a Hybrid Local + Databricks Architecture?

Many portfolio Databricks projects consist of untestable `.ipynb` notebooks hardcoded to workspace paths. **Sentinel Lakehouse** applies software-engineering discipline to Data Engineering:

- **Packaged business logic (`src/sentinel_lakehouse`)**: Every transformation is a typed, importable Python module built into a `.whl` artifact via `uv build --wheel` and deployed cleanly via Databricks Asset Bundles (`python_wheel_task`).
- **Storage abstraction (`io.py`)**: A thin adapter switches transparently between local filesystem Delta paths (`env="local"`) and Databricks Unity Catalog 3-level namespaces (`catalog.schema.table` when `env="databricks"`).
- **Zero-cost local verification**: Every PR runs the full PySpark 3.5 + Delta Lake test suite in GitHub Actions against real Delta transaction logs—validating MERGE idempotency, SCD Type 2 windows, Structured Streaming watermarks, and financial reconciliation without requiring live cloud clusters.

---

## 2. CDC Ingestion & SCD Type 2 Ordering Guarantees

Real-world PostgreSQL Debezium / AWS DMS streams over Kafka or S3 deliver **at-least-once**, potentially **out-of-order** messages. Naively ordering by `_ingested_at` corrupts historical state whenever a delayed micro-batch arrives.

`silver/cdc_scd2.py` enforces four invariants:

1. **WAL Sequence Ordering (`source.lsn`, `ts_ms`)**: Events are ordered strictly by the source database Log Sequence Number (`lsn`), guaranteeing that stale late arrivals (e.g., `evt-cust-late-0001` with `lsn=10050`) never overwrite newer KYC or risk tier transitions.
2. **Exact Deduplication**: Redelivered envelopes with identical `(customer_id, lsn, op)` are collapsed before history reconstruction.
3. **No-Op Change Suppression**: A `SHA-256` hash (`record_hash`) over all tracked business attributes prevents redundant SCD2 version rows when non-tracked OLTP columns touch `updated_at`.
4. **Logical Delete Preservation**: When `op = 'd'`, Debezium emits `after = NULL` and populates `before`. The pipeline extracts `coalesce(after.customer_id, before.customer_id)`, sets `is_deleted = true`, `account_status = 'CLOSED'`, and closes the prior active validity window without losing historical auditability.
5. **Idempotent Delta `MERGE INTO`**: Surrogate keys are deterministically derived (`sha2(customer_id || lsn)`), so re-running the same batch produces zero duplicate rows and identical `effective_from`/`effective_to` boundaries.

For native Databricks declarative deployments, [`pipelines/lakeflow_dlt_cdc.py`](../pipelines/lakeflow_dlt_cdc.py) implements the exact same semantics using **Lakeflow Declarative Pipelines `AUTO CDC`** (`dlt.apply_changes` with `stored_as_scd_type = 2`).

---

## 3. Data Quality Expectations & Quarantine Replay Protocol

In FinTech, silently dropping bad payment rows violates ledger auditability, while crashing the entire pipeline on 0.5% malformed messages breaks fraud-monitoring SLAs.

Sentinel implements the **Quarantine (Dead-Letter Queue) pattern**:

1. `evaluate_expectations()` evaluates all SQL predicates in a **single Spark pass** and populates `_failed_rules: ARRAY<STRING>`.
2. Clean records proceed to `silver.payments`, deduplicated and FX-normalized to EUR.
3. Failing records are routed intact to `silver.payments_quarantine` with `_failed_rules`, `_quarantined_at`, and `_dq_run_id`.
4. Aggregated rule metrics are appended to `ops.dq_metrics`.
5. `dq_triage_agent.py` synthesizes failed rule counts and sample quarantined rows into a structured root-cause brief (`ops.dq_triage_reports` + Markdown alert) with ready-to-run diagnostic SQL.
6. Once upstream schema/FX issues are fixed, operators can replay isolated records cleanly by filtering `silver.payments_quarantine` on `_dq_run_id`.

---

## 4. Point-in-Time (As-Of) SCD Type 2 Fact Joins

Joining `fact_transactions` only against `is_current = TRUE` introduces **look-ahead bias** into fraud analytics and ML training datasets (e.g., attributing a customer's *later* `HIGH` risk escalation to transactions that happened before they were flagged).

`gold/star_schema.py` performs a strict range join:

```sql
p.customer_id = c.customer_id
AND p.event_ts >= c.effective_from
AND (c.effective_to IS NULL OR p.event_ts < c.effective_to)
```

Every transaction in `gold.fact_transactions` therefore records the exact `customer_sk`, `customer_kyc_tier_at_tx`, and `customer_risk_segment_at_tx` valid at the millisecond the authorization occurred.

---

## 5. Production-Safe LLM Integration

LLMs in data pipelines require guardrails that consumer chatbots ignore:
- **Strict Output Contracts**: Every response is validated against a **Pydantic v2** schema (`DisputeClassification`, `IncidentTriageReport`); malformed outputs cannot pollute Delta tables.
- **Cost & Rate Guardrails**: `llm_max_items_per_run` caps remote API invocations per batch run.
- **Graceful Degradation**: Transient API timeouts or missing credentials never crash financial ETL; the client degrades deterministically to a rule-based classifier and stamps `llm_provider` on every row for full lineage transparency.
- **Databricks Native Pushdown**: [`sql/analytics/ai_query_disputes.sql`](../sql/analytics/ai_query_disputes.sql) demonstrates pushing structured JSON-schema LLM inference directly into Databricks SQL via `ai_query()`.
