"""Idempotent CDC deduplication and SCD Type 2 builder for Silver dimensions.

Design highlights (the core patterns tested in Senior Databricks interviews):
1. Ordering by source WAL LSN (`source.lsn`, `ts_ms`) instead of ingestion time — handles
   out-of-order late-arriving CDC events accurately.
2. At-least-once deduplication by `(business_key, lsn, op)` so redelivered Kafka/Debezium
   messages never corrupt version history.
3. Attribute change hashing (`record_hash = sha2(concat_ws('|', ...), 256)`) collapses
   no-op updates where tracked business columns did not actually change.
4. Handles logical deletes (`op == 'd'`) by extracting the key from `before` when `after`
   is null, marking `is_deleted = True` and closing the active record cleanly.
5. Deterministic surrogate key (`sha2(concat_ws('|', business_key, effective_from))`) and
   Delta `MERGE INTO` ensure full idempotency on batch replays.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from sentinel_lakehouse.config import LakehouseConfig
from sentinel_lakehouse.io import get_delta_table, read_delta, table_exists, write_delta

CUSTOMER_TRACKED_COLS = [
    "full_name",
    "email",
    "country_code",
    "kyc_tier",
    "risk_segment",
    "is_pep",
    "account_status",
]

MERCHANT_TRACKED_COLS = [
    "merchant_name",
    "mcc_code",
    "mcc_category",
    "country_code",
    "risk_tier",
]


def _extract_customer_cdc_events(bronze_df: DataFrame) -> DataFrame:
    """Flatten Debezium envelope for customers, preserving key on DELETE (`op == 'd'`)."""
    flattened = bronze_df.select(
        F.coalesce(F.col("after.customer_id"), F.col("before.customer_id")).alias("customer_id"),
        F.col("op"),
        F.col("ts_ms"),
        F.col("source.lsn").alias("lsn"),
        (F.col("ts_ms") / 1000.0).cast("timestamp").alias("change_ts"),
        F.coalesce(F.col("after.full_name"), F.col("before.full_name")).alias("full_name"),
        F.coalesce(F.col("after.email"), F.col("before.email")).alias("email"),
        F.coalesce(F.col("after.country_code"), F.col("before.country_code")).alias("country_code"),
        F.coalesce(F.col("after.kyc_tier"), F.col("before.kyc_tier")).alias("kyc_tier"),
        F.coalesce(F.col("after.risk_segment"), F.col("before.risk_segment")).alias("risk_segment"),
        F.coalesce(F.col("after.is_pep"), F.col("before.is_pep")).alias("is_pep"),
        F.when(F.col("op") == "d", F.lit("CLOSED"))
        .otherwise(F.coalesce(F.col("after.account_status"), F.col("before.account_status")))
        .alias("account_status"),
        (F.col("op") == "d").alias("is_deleted"),
    ).filter(F.col("customer_id").isNotNull())

    # 1. Exact duplicate suppression on (customer_id, lsn, op)
    dedup_win = Window.partitionBy("customer_id", "lsn", "op").orderBy(F.col("ts_ms").desc())
    deduped = (
        flattened.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # 2. Compute attribute hash (including is_deleted) to skip no-op consecutive updates
    hash_expr = F.sha2(
        F.concat_ws(
            "||",
            *[
                F.coalesce(F.col(c).cast("string"), F.lit("__NULL__"))
                for c in CUSTOMER_TRACKED_COLS
            ],
            F.col("is_deleted").cast("string"),
        ),
        256,
    )
    with_hash = deduped.withColumn("record_hash", hash_expr)

    # 3. Order strictly by WAL LSN then event timestamp (immune to out-of-order file arrivals)
    order_win = Window.partitionBy("customer_id").orderBy(F.col("lsn").asc(), F.col("ts_ms").asc())
    changed_only = (
        with_hash.withColumn("_prev_hash", F.lag("record_hash").over(order_win))
        .filter(F.col("_prev_hash").isNull() | (F.col("record_hash") != F.col("_prev_hash")))
        .drop("_prev_hash")
    )

    # 4. Compute non-overlapping SCD Type 2 validity intervals [effective_from, effective_to)
    scd_df = (
        changed_only.withColumn("effective_from", F.col("change_ts"))
        .withColumn("effective_to", F.lead("change_ts").over(order_win))
        .withColumn("is_current", F.col("effective_to").isNull())
        .withColumn(
            "customer_sk",
            F.sha2(
                F.concat_ws("||", F.col("customer_id"), F.col("lsn").cast("string")),
                256,
            ),
        )
        .withColumn("_updated_at", F.current_timestamp())
        .select(
            "customer_sk",
            "customer_id",
            *CUSTOMER_TRACKED_COLS,
            "is_deleted",
            "lsn",
            "record_hash",
            "effective_from",
            "effective_to",
            "is_current",
            "_updated_at",
        )
    )
    return scd_df


def build_customers_scd2(
    spark: SparkSession,
    config: LakehouseConfig,
) -> int:
    """Build or idempotently MERGE `silver.customers_scd2` from `bronze.cdc_customers_raw`."""
    bronze_df = read_delta(spark, config, layer="bronze", table="cdc_customers_raw")
    staged_scd2 = _extract_customer_cdc_events(bronze_df)

    if not table_exists(spark, config, layer="silver", table="customers_scd2"):
        write_delta(staged_scd2, config, layer="silver", table="customers_scd2", mode="overwrite")
        return staged_scd2.count()

    # Idempotent Delta MERGE INTO on deterministic surrogate key (customer_sk)
    target = get_delta_table(spark, config, layer="silver", table="customers_scd2")
    (
        target.alias("t")
        .merge(staged_scd2.alias("s"), "t.customer_sk = s.customer_sk")
        .whenMatchedUpdate(
            condition="t.effective_to IS DISTINCT FROM s.effective_to OR t.is_current <> s.is_current",
            set={
                "effective_to": "s.effective_to",
                "is_current": "s.is_current",
                "_updated_at": "s._updated_at",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return read_delta(spark, config, layer="silver", table="customers_scd2").count()


def build_merchants_silver(
    spark: SparkSession,
    config: LakehouseConfig,
) -> int:
    """Build SCD Type 1 (latest state) `silver.merchants` from `bronze.cdc_merchants_raw`."""
    bronze_df = read_delta(spark, config, layer="bronze", table="cdc_merchants_raw")

    flattened = bronze_df.select(
        F.coalesce(F.col("after.merchant_id"), F.col("before.merchant_id")).alias("merchant_id"),
        F.col("op"),
        F.col("ts_ms"),
        F.col("source.lsn").alias("lsn"),
        F.coalesce(F.col("after.merchant_name"), F.col("before.merchant_name")).alias(
            "merchant_name"
        ),
        F.coalesce(F.col("after.mcc_code"), F.col("before.mcc_code")).alias("mcc_code"),
        F.coalesce(F.col("after.mcc_category"), F.col("before.mcc_category")).alias("mcc_category"),
        F.coalesce(F.col("after.country_code"), F.col("before.country_code")).alias("country_code"),
        F.coalesce(F.col("after.risk_tier"), F.col("before.risk_tier")).alias("risk_tier"),
        (F.col("op") == "d").alias("is_deleted"),
        (F.col("ts_ms") / 1000.0).cast("timestamp").alias("last_cdc_ts"),
    ).filter(F.col("merchant_id").isNotNull())

    latest_win = Window.partitionBy("merchant_id").orderBy(
        F.col("lsn").desc(), F.col("ts_ms").desc()
    )
    latest_df = (
        flattened.withColumn("_rn", F.row_number().over(latest_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "op", "ts_ms")
        .withColumn("_updated_at", F.current_timestamp())
    )

    if not table_exists(spark, config, layer="silver", table="merchants"):
        write_delta(latest_df, config, layer="silver", table="merchants", mode="overwrite")
        return latest_df.count()

    target = get_delta_table(spark, config, layer="silver", table="merchants")
    (
        target.alias("t")
        .merge(latest_df.alias("s"), "t.merchant_id = s.merchant_id")
        .whenMatchedUpdate(
            condition="s.lsn >= t.lsn",
            set={
                "merchant_name": "s.merchant_name",
                "mcc_code": "s.mcc_code",
                "mcc_category": "s.mcc_category",
                "country_code": "s.country_code",
                "risk_tier": "s.risk_tier",
                "is_deleted": "s.is_deleted",
                "lsn": "s.lsn",
                "last_cdc_ts": "s.last_cdc_ts",
                "_updated_at": "s._updated_at",
            },
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    return read_delta(spark, config, layer="silver", table="merchants").count()
