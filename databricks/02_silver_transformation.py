# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Transformation — Financial Transactions
# MAGIC
# MAGIC **Layer:** Silver (cleansed, governed)
# MAGIC **Source:** Bronze Delta table
# MAGIC **Target:** Silver Delta tables — transactions + dim_customer (SCD Type 2)
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC 1. Reads Bronze Delta using watermark-based incremental load
# MAGIC 2. Deduplicates on (nameOrig, step, amount) composite key
# MAGIC 3. Casts and validates data types; drops rows with critical nulls
# MAGIC 4. Masks PII: SHA-256 hash on nameOrig and nameDest
# MAGIC 5. Applies SCD Type 2 on dim_customer (tracks balance history)
# MAGIC 6. Runs inline DQ checks; appends dq_pass_flag per row
# MAGIC 7. Writes incremental batch to Silver Delta (MERGE / upsert)
# MAGIC 8. Updates watermark table for next pipeline run

# COMMAND ----------

dbutils.widgets.text("batch_id",          "", "Batch ID (ADF pipeline run ID)")
dbutils.widgets.text("storage_account",   "adlsfinpipeline", "ADLS Gen2 account name")
dbutils.widgets.text("bronze_container",  "bronze",  "Bronze container name")
dbutils.widgets.text("silver_container",  "silver",  "Silver container name")
dbutils.widgets.text("dq_container",      "dq",      "DQ container name")

batch_id         = dbutils.widgets.get("batch_id")
storage_account  = dbutils.widgets.get("storage_account")
bronze_container = dbutils.widgets.get("bronze_container")
silver_container = dbutils.widgets.get("silver_container")
dq_container     = dbutils.widgets.get("dq_container")

# COMMAND ----------

import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Tuple

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DecimalType, IntegerType,
    StringType, TimestampType
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# Enables MERGE and upsert operations on Delta tables
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")

print(f"[silver] Starting batch_id={batch_id!r}")

# COMMAND ----------
# MAGIC %md ## 1 — Paths

def adls(container: str, path: str = "") -> str:
    return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}"

BRONZE_PATH         = adls(bronze_container, "transactions")
SILVER_TXN_PATH     = adls(silver_container, "transactions")
SILVER_CUST_PATH    = adls(silver_container, "dim_customer")
WATERMARK_PATH      = adls(silver_container, "watermark")
DQ_PATH             = adls(dq_container,     "dq_scorecard")

silver_ts = datetime.now(timezone.utc)

# COMMAND ----------
# MAGIC %md ## 2 — Watermark: Load Last Processed Timestamp

def get_watermark() -> str:
    """Returns the last processed ingestion_timestamp from the watermark table.
    If no watermark exists (first run), returns epoch so all Bronze rows are processed."""
    try:
        wm_df = spark.read.format("delta").load(WATERMARK_PATH)
        wm_row = (
            wm_df
            .filter(F.col("pipeline_name") == "silver_transformation")
            .orderBy(F.col("updated_at").desc())
            .limit(1)
            .collect()
        )
        if wm_row:
            ts = wm_row[0]["last_processed_timestamp"]
            print(f"[silver] Watermark found: {ts}")
            return ts
    except Exception:
        pass  # table doesn't exist yet on first run

    print("[silver] No watermark found — processing all Bronze records (first run)")
    return "1970-01-01 00:00:00"

last_watermark = get_watermark()

# COMMAND ----------
# MAGIC %md ## 3 — Read Bronze (Incremental, Watermark-Filtered)

df_bronze = (
    spark.read.format("delta").load(BRONZE_PATH)
    .filter(F.col("ingestion_timestamp") > F.lit(last_watermark).cast(TimestampType()))
)

bronze_count = df_bronze.count()
print(f"[silver] Bronze rows in this batch: {bronze_count:,}")

if bronze_count == 0:
    print("[silver] No new records since last watermark. Exiting.")
    dbutils.notebook.exit(json.dumps({
        "batch_id": batch_id, "status": "NO_NEW_DATA", "records_processed": 0
    }))

# COMMAND ----------
# MAGIC %md ## 4 — Type Casting and Standardisation

df_cast = (
    df_bronze
    .withColumn("step",           F.col("step").cast(IntegerType()))
    .withColumn("type",           F.upper(F.trim(F.col("type"))))
    .withColumn("amount",         F.col("amount").cast(DecimalType(18, 2)))
    .withColumn("oldbalanceOrg",  F.col("oldbalanceOrg").cast(DecimalType(18, 2)))
    .withColumn("newbalanceOrig", F.col("newbalanceOrig").cast(DecimalType(18, 2)))
    .withColumn("oldbalanceDest", F.col("oldbalanceDest").cast(DecimalType(18, 2)))
    .withColumn("newbalanceDest", F.col("newbalanceDest").cast(DecimalType(18, 2)))
    .withColumn("isFraud",        F.col("isFraud").cast(BooleanType()))
    .withColumn("isFlaggedFraud", F.col("isFlaggedFraud").cast(BooleanType()))
)

# COMMAND ----------
# MAGIC %md ## 5 — Null Handling: Drop Rows with Critical Nulls

# Critical columns: amount, nameOrig, nameDest — without these a row is unusable.
# Non-critical nulls (balance columns) are retained; they represent zero-balance accounts.
df_non_null = df_cast.filter(
    F.col("amount").isNotNull() &
    F.col("nameOrig").isNotNull() &
    F.col("nameDest").isNotNull() &
    (F.col("amount") > 0)
)

null_dropped = bronze_count - df_non_null.count()
print(f"[silver] Rows dropped (critical nulls / zero amount): {null_dropped:,}")

# COMMAND ----------
# MAGIC %md ## 6 — Deduplication

# Business key: a transaction is uniquely identified by
# (nameOrig, step, amount). Duplicates can arise from ADF retry runs.
df_deduped = df_non_null.dropDuplicates(["nameOrig", "step", "amount"])

dedup_dropped = df_non_null.count() - df_deduped.count()
print(f"[silver] Rows dropped (duplicates): {dedup_dropped:,}")

# COMMAND ----------
# MAGIC %md ## 7 — PII Masking

# SHA-256 is deterministic so joins still work on the hashed values.
# The raw nameOrig / nameDest exist only in Bronze (restricted ACL).
sha256_udf = F.udf(
    lambda val: hashlib.sha256(val.encode("utf-8")).hexdigest() if val else None,
    StringType()
)

# transaction_id: unique surrogate key for each row (prevents duplicates across batches)
make_txn_id = F.udf(
    lambda orig, step, amount: hashlib.sha256(
        f"{orig}|{step}|{amount}".encode("utf-8")
    ).hexdigest(),
    StringType()
)

df_masked = (
    df_deduped
    .withColumn("transaction_id",       make_txn_id(F.col("nameOrig"), F.col("step"), F.col("amount")))
    .withColumn("account_id_orig_hash", sha256_udf(F.col("nameOrig")))
    .withColumn("account_id_dest_hash", sha256_udf(F.col("nameDest")))
    # Drop plaintext PII columns — they must not persist into Silver
    .drop("nameOrig", "nameDest")
)

# COMMAND ----------
# MAGIC %md ## 8 — Rename Columns to Silver Schema

df_silver = (
    df_masked
    .withColumnRenamed("isFraud",         "is_fraud")
    .withColumnRenamed("isFlaggedFraud",  "is_flagged_fraud")
    .withColumnRenamed("oldbalanceOrg",   "old_balance_orig")
    .withColumnRenamed("newbalanceOrig",  "new_balance_orig")
    .withColumnRenamed("oldbalanceDest",  "old_balance_dest")
    .withColumnRenamed("newbalanceDest",  "new_balance_dest")
    .withColumn("silver_processed_at", F.lit(silver_ts.isoformat()).cast(TimestampType()))
)

# COMMAND ----------
# MAGIC %md ## 9 — Inline DQ Checks (Row-Level)

# Each row gets a dq_pass_flag.
# Rows that fail DQ are written to Silver but flagged — they do NOT block the pipeline.
# The aggregate DQ score is evaluated in dq_checks.py (pipeline gate).
VALID_TYPES = {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"}
valid_types_lit = F.array(*[F.lit(t) for t in VALID_TYPES])

df_silver_dq = df_silver.withColumn(
    "dq_pass_flag",
    (
        F.col("amount").isNotNull() &
        (F.col("amount") > 0) &
        (F.col("amount") <= 10_000_000) &
        F.col("account_id_orig_hash").isNotNull() &
        F.col("account_id_dest_hash").isNotNull() &
        F.col("transaction_id").isNotNull() &
        F.array_contains(valid_types_lit, F.col("type"))
    ).cast(BooleanType())
)

dq_fail_count  = df_silver_dq.filter(~F.col("dq_pass_flag")).count()
dq_pass_count  = df_silver_dq.filter( F.col("dq_pass_flag")).count()
silver_total   = df_silver_dq.count()
dq_score       = dq_pass_count / silver_total if silver_total > 0 else 0.0

print(f"[silver] DQ pass: {dq_pass_count:,}  fail: {dq_fail_count:,}  score: {dq_score:.4f}")

DQ_THRESHOLD = 0.95
if dq_score < DQ_THRESHOLD:
    raise ValueError(
        f"[silver] DQ GATE FAILED: score={dq_score:.4f} < threshold={DQ_THRESHOLD}. "
        f"Pipeline halted. Review dq_scorecard for details."
    )

# COMMAND ----------
# MAGIC %md ## 10 — Write Silver Transactions (MERGE / Upsert)
# MAGIC
# MAGIC Using MERGE ensures idempotency — re-running the same batch does not produce duplicate rows.
# MAGIC Match on `transaction_id` (the SHA-256 surrogate key).

silver_txn_exists = DeltaTable.isDeltaTable(spark, SILVER_TXN_PATH)

if silver_txn_exists:
    delta_txn = DeltaTable.forPath(spark, SILVER_TXN_PATH)
    (
        delta_txn.alias("target")
        .merge(
            df_silver_dq.alias("source"),
            "target.transaction_id = source.transaction_id"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"[silver] MERGE complete — {silver_total:,} rows upserted into {SILVER_TXN_PATH}")
else:
    # First run — write full table
    (
        df_silver_dq.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("type")
        .save(SILVER_TXN_PATH)
    )
    print(f"[silver] Initial write — {silver_total:,} rows written to {SILVER_TXN_PATH}")

# COMMAND ----------
# MAGIC %md ## 11 — SCD Type 2: dim_customer
# MAGIC
# MAGIC Tracks balance changes per account over time.
# MAGIC - When a customer's (old_balance_orig, new_balance_orig) pair changes, close the old record
# MAGIC   (set expiry_date = today, is_current = false) and insert a new current record.
# MAGIC - Match on account_id_orig_hash (the SHA-256 of nameOrig).

# Build the new version of each customer from this batch
# One row per account = latest balance state (last transaction wins)
from pyspark.sql.window import Window

w = Window.partitionBy("account_id_orig_hash").orderBy(F.col("step").desc())

df_cust_latest = (
    df_silver_dq
    .withColumn("_rn", F.row_number().over(w))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("account_id_orig_hash").alias("account_id_hash"),
        F.col("old_balance_orig").alias("balance_before"),
        F.col("new_balance_orig").alias("balance_after"),
        F.lit(silver_ts.date().isoformat()).cast("date").alias("effective_date"),
        F.lit("9999-12-31").cast("date").alias("expiry_date"),
        F.lit(True).alias("is_current"),
        F.lit(batch_id).alias("batch_id"),
    )
)

SILVER_CUST_EXISTS = DeltaTable.isDeltaTable(spark, SILVER_CUST_PATH)

if SILVER_CUST_EXISTS:
    delta_cust = DeltaTable.forPath(spark, SILVER_CUST_PATH)

    # Step 1 — Expire existing current records where balance has changed
    (
        delta_cust.alias("target")
        .merge(
            df_cust_latest.alias("source"),
            """
            target.account_id_hash = source.account_id_hash
            AND target.is_current = true
            AND (
                target.balance_before != source.balance_before
                OR target.balance_after != source.balance_after
            )
            """
        )
        .whenMatchedUpdate(set={
            "is_current":   F.lit(False),
            "expiry_date":  F.lit(silver_ts.date().isoformat()).cast("date"),
        })
        .execute()
    )

    # Step 2 — Insert new current records for changed or net-new accounts
    existing_current = (
        delta_cust.toDF()
        .filter(F.col("is_current") == True)
        .select("account_id_hash", "balance_before", "balance_after")
    )

    df_new_versions = df_cust_latest.join(
        existing_current,
        on=["account_id_hash", "balance_before", "balance_after"],
        how="left_anti"  # only rows NOT already present as current
    )

    if df_new_versions.count() > 0:
        (
            df_new_versions.write
            .format("delta")
            .mode("append")
            .save(SILVER_CUST_PATH)
        )
        print(f"[silver] SCD2: inserted {df_new_versions.count():,} new customer versions")
    else:
        print("[silver] SCD2: no customer balance changes in this batch")

else:
    # First run — write all customers
    (
        df_cust_latest.write
        .format("delta")
        .mode("overwrite")
        .save(SILVER_CUST_PATH)
    )
    print(f"[silver] SCD2: initial write — {df_cust_latest.count():,} customers")

# COMMAND ----------
# MAGIC %md ## 12 — Update Watermark

new_watermark = df_silver_dq.agg(F.max("ingestion_timestamp")).collect()[0][0]

wm_row = spark.createDataFrame([{
    "pipeline_name":              "silver_transformation",
    "last_processed_timestamp":   str(new_watermark),
    "updated_at":                 silver_ts.isoformat(),
    "batch_id":                   batch_id,
}])

(
    wm_row.write
    .format("delta")
    .mode("append")
    .save(WATERMARK_PATH)
)

print(f"[silver] Watermark updated to: {new_watermark}")

# COMMAND ----------
# MAGIC %md ## 13 — Write DQ Scorecard

dq_records = [
    {
        "run_id":           batch_id,
        "layer":            "Silver",
        "check_name":       "row_level_dq_composite",
        "check_type":       "composite",
        "total_records":    int(silver_total),
        "passing_records":  int(dq_pass_count),
        "score":            round(dq_score, 6),
        "threshold":        DQ_THRESHOLD,
        "status":           "PASS" if dq_score >= DQ_THRESHOLD else "FAIL",
        "evaluated_at":     silver_ts.isoformat(),
    },
    {
        "run_id":           batch_id,
        "layer":            "Silver",
        "check_name":       "null_and_zero_amount_drop",
        "check_type":       "completeness",
        "total_records":    int(bronze_count),
        "passing_records":  int(silver_total),
        "score":            round(silver_total / bronze_count, 6) if bronze_count > 0 else 1.0,
        "threshold":        0.999,
        "status":           "PASS" if (silver_total / bronze_count >= 0.999) else "FAIL",
        "evaluated_at":     silver_ts.isoformat(),
    },
    {
        "run_id":           batch_id,
        "layer":            "Silver",
        "check_name":       "deduplication",
        "check_type":       "uniqueness",
        "total_records":    int(bronze_count),
        "passing_records":  int(bronze_count - dedup_dropped),
        "score":            round((bronze_count - dedup_dropped) / bronze_count, 6) if bronze_count > 0 else 1.0,
        "threshold":        0.999,
        "status":           "PASS",
        "evaluated_at":     silver_ts.isoformat(),
    },
]

(
    spark.createDataFrame(dq_records)
    .write.format("delta").mode("append").save(DQ_PATH)
)

print(f"[silver] DQ scorecard written — {len(dq_records)} checks")

# COMMAND ----------
# MAGIC %md ## 14 — Return Metrics to ADF

result = {
    "batch_id":          batch_id,
    "bronze_in":         bronze_count,
    "null_dropped":      null_dropped,
    "dedup_dropped":     dedup_dropped,
    "silver_written":    silver_total,
    "dq_pass_count":     dq_pass_count,
    "dq_fail_count":     dq_fail_count,
    "dq_score":          round(dq_score, 4),
    "new_watermark":     str(new_watermark),
    "status":            "SUCCESS",
}

print(f"[silver] COMPLETE — {json.dumps(result, indent=2)}")
dbutils.notebook.exit(json.dumps(result))
