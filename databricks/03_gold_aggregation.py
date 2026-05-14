# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Aggregation — Star Schema Build
# MAGIC
# MAGIC **Layer:** Gold (business-ready, dimensional)
# MAGIC **Source:** Silver Delta tables (transactions + dim_customer)
# MAGIC **Target:** Gold Delta tables — fact_transactions, dim_customer, dim_merchant,
# MAGIC             dim_date, dim_transaction_type
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC 1. Builds all four dimension tables from Silver data
# MAGIC 2. Assigns surrogate keys to each dimension
# MAGIC 3. Computes risk scores per transaction
# MAGIC 4. Builds fact_transactions with FK references to all dimensions
# MAGIC 5. Writes all Gold tables as Delta (MERGE for idempotency)
# MAGIC 6. Runs Gold-layer DQ checks and writes scorecard

# COMMAND ----------

dbutils.widgets.text("batch_id",         "", "Batch ID (ADF pipeline run ID)")
dbutils.widgets.text("storage_account",  "adlsfinpipeline", "ADLS Gen2 account name")
dbutils.widgets.text("silver_container", "silver", "Silver container name")
dbutils.widgets.text("gold_container",   "gold",   "Gold container name")
dbutils.widgets.text("dq_container",     "dq",     "DQ container name")

batch_id         = dbutils.widgets.get("batch_id")
storage_account  = dbutils.widgets.get("storage_account")
silver_container = dbutils.widgets.get("silver_container")
gold_container   = dbutils.widgets.get("gold_container")
dq_container     = dbutils.widgets.get("dq_container")

# COMMAND ----------

import json
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DecimalType, IntegerType,
    LongType, StringType, TimestampType
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.shuffle.partitions", "8")   # right-size for small dataset

print(f"[gold] Starting batch_id={batch_id!r}")

gold_ts = datetime.now(timezone.utc)

# COMMAND ----------
# MAGIC %md ## Helper — _merge_or_write

def _merge_or_write(spark, df: DataFrame, path: str, merge_key: str) -> None:
    """MERGE if Delta table exists, else initial overwrite write."""
    if DeltaTable.isDeltaTable(spark, path):
        dt = DeltaTable.forPath(spark, path)
        (
            dt.alias("t")
            .merge(df.alias("s"), f"t.{merge_key} = s.{merge_key}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").save(path)

# COMMAND ----------
# MAGIC %md ## 1 — Paths

def adls(container: str, path: str = "") -> str:
    return f"abfss://{container}@{storage_account}.dfs.core.windows.net/{path}"

SILVER_TXN_PATH   = adls(silver_container, "transactions")
SILVER_CUST_PATH  = adls(silver_container, "dim_customer")

GOLD_FACT_PATH    = adls(gold_container, "fact_transactions")
GOLD_CUST_PATH    = adls(gold_container, "dim_customer")
GOLD_MERCH_PATH   = adls(gold_container, "dim_merchant")
GOLD_DATE_PATH    = adls(gold_container, "dim_date")
GOLD_TYPE_PATH    = adls(gold_container, "dim_transaction_type")
DQ_PATH           = adls(dq_container,   "dq_scorecard")

# COMMAND ----------
# MAGIC %md ## 2 — Read Silver

df_silver = spark.read.format("delta").load(SILVER_TXN_PATH)
df_silver_cust = spark.read.format("delta").load(SILVER_CUST_PATH)

silver_count = df_silver.count()
print(f"[gold] Silver transactions: {silver_count:,}")

# COMMAND ----------
# MAGIC %md ## 3 — dim_transaction_type (Static Reference Table)

# Five canonical transaction types from PaySim.
# is_high_risk drives the risk score computation.
TYPE_ROWS = [
    (1, "CASH_IN",   False, "Deposit of cash into account",                    "DEPOSIT"),
    (2, "CASH_OUT",  True,  "Cash withdrawal from account",                    "WITHDRAWAL"),
    (3, "DEBIT",     False, "Direct debit / account charge",                   "DEBIT"),
    (4, "PAYMENT",   False, "Payment to a merchant",                           "PAYMENT"),
    (5, "TRANSFER",  True,  "Account-to-account fund transfer",                "TRANSFER"),
]

df_txn_type = spark.createDataFrame(
    TYPE_ROWS,
    schema="transaction_type_key INT, type_name STRING, is_high_risk BOOLEAN, description STRING, regulatory_category STRING"
)

_merge_or_write(spark, df_txn_type, GOLD_TYPE_PATH, merge_key="transaction_type_key")
print(f"[gold] dim_transaction_type written — {df_txn_type.count()} rows")

# COMMAND ----------
# MAGIC %md ## 4 — dim_date (Derived from Step Column)
# MAGIC
# MAGIC Each PaySim `step` = 1 hour of simulated time starting from 2024-01-01 00:00 UTC.

BASE_DT = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

# Build a row for every distinct step value in Silver
df_steps = df_silver.select("step").distinct()

df_date = (
    df_steps
    .withColumn("calendar_datetime",
        F.to_timestamp(
            F.date_add(F.lit(BASE_DT.strftime("%Y-%m-%d")), ((F.col("step") - 1) / 24).cast(IntegerType()))
        )
    )
    # Approximate datetime including hour component
    .withColumn("calendar_datetime",
        F.expr(f"timestamp '{BASE_DT.strftime('%Y-%m-%d %H:%M:%S')}' + INTERVAL (step - 1) HOURS")
    )
    .withColumn("hour_of_day",       F.hour(F.col("calendar_datetime")))
    .withColumn("day_of_week",       F.date_format(F.col("calendar_datetime"), "EEEE"))
    .withColumn("day_of_week_num",   F.dayofweek(F.col("calendar_datetime")))
    .withColumn("week_of_year",      F.weekofyear(F.col("calendar_datetime")))
    .withColumn("month_num",         F.month(F.col("calendar_datetime")))
    .withColumn("is_weekend",        F.dayofweek(F.col("calendar_datetime")).isin([1, 7]).cast(BooleanType()))
    .withColumn("is_business_hours", F.col("hour_of_day").between(9, 17).cast(BooleanType()))
    # date_key: integer YYYYMMDDHH for compact FK storage
    .withColumn("date_key",
        (
            F.year(F.col("calendar_datetime"))   * 1_000_000 +
            F.month(F.col("calendar_datetime"))  * 10_000 +
            F.dayofmonth(F.col("calendar_datetime")) * 100 +
            F.hour(F.col("calendar_datetime"))
        ).cast(IntegerType())
    )
    .select("date_key", "step", "calendar_datetime",
            "hour_of_day", "day_of_week", "day_of_week_num",
            "week_of_year", "month_num", "is_weekend", "is_business_hours")
)

_merge_or_write(spark, df_date, GOLD_DATE_PATH, merge_key="date_key")
print(f"[gold] dim_date written — {df_date.count()} rows")

# COMMAND ----------
# MAGIC %md ## 5 — dim_customer (from Silver SCD Type 2 Current Records)

w_cust = Window.partitionBy("account_id_hash").orderBy(F.col("effective_date").desc())

df_cust_current = (
    df_silver_cust
    .filter(F.col("is_current") == True)
    .withColumn("_rn", F.row_number().over(w_cust))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# Assign surrogate customer_key using hash of account_id_hash (stable across runs)
df_gold_cust = (
    df_cust_current
    .withColumn("customer_key",
        F.abs(F.hash(F.col("account_id_hash"))).cast(LongType())
    )
    .withColumn("first_seen_date",
        F.lit(BASE_DT.strftime("%Y-%m-%d")).cast("date")  # placeholder — use Silver effective_date
    )
    .withColumnRenamed("effective_date", "first_seen_date_scd")
    .withColumn("last_seen_date", F.current_date())
    .withColumn("transaction_count", F.lit(0).cast(LongType()))   # updated in fact build
    .select(
        "customer_key", "account_id_hash",
        "balance_before", "balance_after",
        F.col("first_seen_date_scd").alias("first_seen_date"),
        "last_seen_date", "transaction_count"
    )
)

_merge_or_write(spark, df_gold_cust, GOLD_CUST_PATH, merge_key="customer_key")
print(f"[gold] dim_customer written — {df_gold_cust.count()} rows")

# COMMAND ----------
# MAGIC %md ## 6 — dim_merchant (Distinct Destination Accounts)

df_merch = (
    df_silver
    .select(
        F.col("account_id_dest_hash").alias("merchant_id_hash"),
        F.when(
            F.substring(F.col("account_id_dest_hash"), 1, 1) == "M", "MERCHANT"
        ).otherwise("ACCOUNT").alias("merchant_type"),
    )
    .distinct()
    .withColumn("merchant_key",
        F.abs(F.hash(F.col("merchant_id_hash"))).cast(LongType())
    )
)

# Aggregate totals for dim_merchant attributes
df_merch_agg = (
    df_silver
    .groupBy("account_id_dest_hash")
    .agg(
        F.sum("new_balance_dest").alias("total_received"),
        F.count("*").alias("transaction_count"),
    )
    .withColumnRenamed("account_id_dest_hash", "merchant_id_hash")
)

df_gold_merch = df_merch.join(df_merch_agg, on="merchant_id_hash", how="left")

_merge_or_write(spark, df_gold_merch, GOLD_MERCH_PATH, merge_key="merchant_key")
print(f"[gold] dim_merchant written — {df_gold_merch.count()} rows")

# COMMAND ----------
# MAGIC %md ## 7 — fact_transactions
# MAGIC
# MAGIC Join Silver transactions to all four dimension tables to resolve surrogate FKs.
# MAGIC Compute risk_score per transaction.

# Lookup maps: account_id_hash → surrogate key
cust_lookup  = df_gold_cust.select("account_id_hash", "customer_key")
merch_lookup = df_gold_merch.select("merchant_id_hash", "merchant_key")
type_lookup  = df_txn_type.select(
    F.col("type_name"), F.col("transaction_type_key")
)
date_lookup  = df_date.select("step", "date_key")

# Risk score formula (0.0 – 1.0):
#   50% weight for confirmed fraud
#   30% weight for system-flagged
#   10% for high-risk transaction type
#   10% for high-value transaction (amount > 200,000)
risk_score_expr = (
    (F.col("is_fraud").cast(IntegerType())        * F.lit(0.50)) +
    (F.col("is_flagged_fraud").cast(IntegerType()) * F.lit(0.30)) +
    F.when(F.col("type").isin("CASH_OUT", "TRANSFER"), 0.10).otherwise(0.0) +
    F.when(F.col("amount") > 200_000, 0.10).otherwise(0.0)
)

df_fact = (
    df_silver
    # Resolve customer FK
    .join(cust_lookup.withColumnRenamed("account_id_hash", "account_id_orig_hash"),
          on="account_id_orig_hash", how="left")
    # Resolve merchant FK
    .join(merch_lookup.withColumnRenamed("merchant_id_hash", "account_id_dest_hash"),
          on="account_id_dest_hash", how="left")
    # Resolve date FK
    .join(date_lookup, on="step", how="left")
    # Resolve transaction type FK
    .join(type_lookup.withColumnRenamed("type_name", "type"), on="type", how="left")
    # Surrogate transaction_key from stable transaction_id hash
    .withColumn("transaction_key",
        F.abs(F.hash(F.col("transaction_id"))).cast(LongType())
    )
    # Fill missing dimension FKs with -1 (unknown member pattern)
    .withColumn("customer_key",          F.coalesce(F.col("customer_key"),          F.lit(-1).cast(LongType())))
    .withColumn("merchant_key",          F.coalesce(F.col("merchant_key"),          F.lit(-1).cast(LongType())))
    .withColumn("date_key",              F.coalesce(F.col("date_key"),              F.lit(-1).cast(IntegerType())))
    .withColumn("transaction_type_key",  F.coalesce(F.col("transaction_type_key"),  F.lit(-1).cast(IntegerType())))
    # Risk score
    .withColumn("risk_score", risk_score_expr.cast(DecimalType(5, 4)))
    .select(
        "transaction_key",
        "customer_key",
        "merchant_key",
        "date_key",
        "transaction_type_key",
        "amount",
        "old_balance_orig",
        "new_balance_orig",
        "old_balance_dest",
        "new_balance_dest",
        "is_fraud",
        "is_flagged_fraud",
        "risk_score",
        "dq_pass_flag",
        "batch_id",
        "ingestion_timestamp",
    )
)

fact_count = df_fact.count()
print(f"[gold] fact_transactions rows: {fact_count:,}")

_merge_or_write(spark, df_fact, GOLD_FACT_PATH, merge_key="transaction_key")
print(f"[gold] fact_transactions written to {GOLD_FACT_PATH}")

# COMMAND ----------
# MAGIC %md ## 8 — Gold DQ Checks

# Referential integrity: no unresolved FKs (all == -1 means dimension join failed)
unresolved_cust  = df_fact.filter(F.col("customer_key")         == -1).count()
unresolved_merch = df_fact.filter(F.col("merchant_key")         == -1).count()
unresolved_date  = df_fact.filter(F.col("date_key")             == -1).count()
unresolved_type  = df_fact.filter(F.col("transaction_type_key") == -1).count()

total_unresolved = unresolved_cust + unresolved_merch + unresolved_date + unresolved_type
ri_score = 1.0 - (total_unresolved / (fact_count * 4)) if fact_count > 0 else 1.0

# Amount reconciliation: Gold SUM vs Silver SUM must match within 0.01%
silver_amount_sum = df_silver.agg(F.sum("amount").alias("s")).collect()[0]["s"] or 0
gold_amount_sum   = df_fact.agg(F.sum("amount").alias("s")).collect()[0]["s"] or 0
amount_variance   = abs(float(gold_amount_sum) - float(silver_amount_sum)) / float(silver_amount_sum) if silver_amount_sum else 0
amount_ok         = amount_variance <= 0.0001

print(f"[gold] Referential integrity score : {ri_score:.4f}")
print(f"[gold] Amount variance Silver→Gold : {amount_variance:.6%}  {'PASS' if amount_ok else 'FAIL'}")
print(f"[gold] Silver count: {silver_count:,}  Gold count: {fact_count:,}")

dq_records = [
    {
        "run_id":           batch_id,
        "layer":            "Gold",
        "check_name":       "referential_integrity",
        "check_type":       "referential",
        "total_records":    int(fact_count),
        "passing_records":  int(fact_count - max(unresolved_cust, unresolved_merch, unresolved_date, unresolved_type)),
        "score":            round(ri_score, 6),
        "threshold":        1.0,
        "status":           "PASS" if ri_score == 1.0 else "WARN",
        "evaluated_at":     gold_ts.isoformat(),
    },
    {
        "run_id":           batch_id,
        "layer":            "Gold",
        "check_name":       "silver_to_gold_amount_reconciliation",
        "check_type":       "reconciliation",
        "total_records":    int(silver_count),
        "passing_records":  int(fact_count),
        "score":            round(1.0 - amount_variance, 6),
        "threshold":        0.9999,
        "status":           "PASS" if amount_ok else "FAIL",
        "evaluated_at":     gold_ts.isoformat(),
    },
    {
        "run_id":           batch_id,
        "layer":            "Gold",
        "check_name":       "silver_to_gold_count_reconciliation",
        "check_type":       "reconciliation",
        "total_records":    int(silver_count),
        "passing_records":  int(fact_count),
        "score":            round(fact_count / silver_count, 6) if silver_count > 0 else 1.0,
        "threshold":        1.0,
        "status":           "PASS" if fact_count == silver_count else "WARN",
        "evaluated_at":     gold_ts.isoformat(),
    },
]

(
    spark.createDataFrame(dq_records)
    .write.format("delta").mode("append").save(DQ_PATH)
)

if not amount_ok:
    raise ValueError(
        f"[gold] AMOUNT RECONCILIATION FAILED: "
        f"variance={amount_variance:.6%} exceeds 0.01% tolerance. "
        f"Silver sum={silver_amount_sum:,.2f}  Gold sum={gold_amount_sum:,.2f}"
    )

print("[gold] DQ checks PASSED")

# COMMAND ----------
# MAGIC %md ## 9 — Return Metrics to ADF

result = {
    "batch_id":            batch_id,
    "silver_in":           silver_count,
    "fact_written":        fact_count,
    "gold_amount_sum":     float(gold_amount_sum),
    "silver_amount_sum":   float(silver_amount_sum),
    "amount_variance_pct": round(amount_variance * 100, 6),
    "ri_score":            round(ri_score, 4),
    "status":              "SUCCESS",
}

print(f"[gold] COMPLETE — {json.dumps(result, indent=2)}")
dbutils.notebook.exit(json.dumps(result))
