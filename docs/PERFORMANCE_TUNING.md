# Sentinel Lakehouse — Databricks & Spark Performance Tuning Guide

This document summarizes the production optimization choices built into Sentinel Lakehouse and the scaling levers used when moving from local datasets to terabyte-scale FinTech workloads on Databricks AWS.

---

## 1. Storage Layout: Liquid Clustering vs. Hive Partitioning

| Table | Strategy | Rationale |
|---|---|---|
| `bronze.cdc_*_raw` | Partition by `_event_date` (local) / `CLUSTER BY (_event_date, op)` (UC) | Append-only time-series landing; isolates daily backfills and simplifies retention `VACUUM`. |
| `silver.customers_scd2` | `CLUSTER BY (customer_id, is_current)` | Eliminates small-file explosion from high-cardinality keys while accelerating `MERGE INTO` lookups on `customer_id`. |
| `gold.fact_transactions` | `CLUSTER BY (event_date, merchant_id, risk_band)` | Replaces rigid multi-column Hive partitioning + manual `OPTIMIZE ZORDER BY`; incremental `OPTIMIZE` adapts automatically as query access patterns evolve. |

---

## 2. Join Optimization & Skew Mitigation

- **Broadcast Hash Joins (`F.broadcast`)**: Applied explicitly to small reference dimensions (`fx_rates`, `dim_merchants`) in `silver/transform_payments.py` and `gold/star_schema.py`, eliminating expensive shuffle exchanges across executors.
- **Adaptive Query Execution (AQE)**: Enabled by default on Databricks Runtime 15.4+ LTS (`spark.sql.adaptive.enabled = true`, `skewJoin.enabled = true`) to dynamically coalesce post-shuffle partitions and split skewed merchant partitions (e.g., mega-merchants generating 30%+ of transaction volume).
- **Range-Join Optimization for As-Of SCD2**: On Databricks Runtime, add the range join hint (`/*+ RANGE_JOIN(c, 86400) */`) when scaling `fact_transactions ⋈ dim_customers_scd2` to hundreds of millions of rows to convert an `O(N × M)` inequality scan into a binned equijoin.

---

## 3. Compute, Photon & File Sizing

- **Photon Vectorized Engine**: Enabled on Lakeflow Declarative Pipelines (`photon: true`) and SQL Warehouses for 3x–6x speedups on Parquet/Delta scans, `MERGE INTO`, and window aggregations.
- **Deletion Vectors & Predictive Optimization**: On Unity Catalog managed tables, enable Predictive Optimization so Databricks automatically schedules `OPTIMIZE`, `VACUUM`, and `ANALYZE TABLE` without maintaining cron maintenance notebooks.
- **Auto Optimize**: `delta.autoOptimize.optimizeWrite = true` and `delta.autoOptimize.autoCompact = true` target ~128 MB–256 MB Parquet files, preventing the classic streaming small-file problem.
- **Change Data Feed (CDF)**: Enabled (`delta.enableChangeDataFeed = true`) so downstream Gold incremental jobs and ML feature stores read only changed Silver rows instead of rescanning full tables.

---

## 4. Structured Streaming State Management

- **Bounded State Store**: `silver/streaming_velocity.py` applies `.withWatermark("event_ts", "15 minutes")` before sliding-window aggregation so RocksDB state store memory remains bounded indefinitely.
- **Cost-Efficient Triggering**: Defaults to `trigger(availableNow=True)` for scheduled micro-batch cost control (serverless compute spins down immediately after draining new Delta commits), with a one-flag switch (`--continuous`) to `processingTime="30 seconds"` for sub-minute 24/7 fraud SLA tiers.
