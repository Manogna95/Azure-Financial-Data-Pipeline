# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Ingestion — Financial Transactions
# MAGIC
# MAGIC **Layer:** Bronze (raw landing)
# MAGIC **Source:** ADLS Gen2 landing container (CSV)
# MAGIC **Target:** ADLS Gen2 bronze container (Delta)
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC 1. Reads raw CSV from the landing zone
# MAGIC 2. Appends pipeline metadata columns (ingestion_timestamp, source_file_name, batch_id)
# MAGIC 3. Enforces schema — fails fast on unexpected schema drift
# MAGIC 4. Writes to Bronze Delta table (date-partitioned)
# MAGIC 5. Reconciles source row count vs landed row count — raises exception on mismatch

# COMMAND ----------

# ── Parameters (passed by ADF via Databricks notebook activity) ────────────────
dbutils.widgets.text("batch_id",         "", "Batch ID (ADF pipeline run ID)")
dbutils.widgets.text("source_file",      "transactions_sample.csv", "Source CSV filename")
dbutils.widgets.text("storage_account",  "adlsfinpipeline", "ADLS Gen2 account name")
dbutils.widgets.text("landing_container","landing",  "Landing container name")
dbutils.widgets.text("bronze_container", "bronze",   "Bronze container name")

batch_id          = dbutils.widgets.get("batch_id")
source_file       = dbutils.widgets.get("source_file")
storage_account   = dbutils.widgets.get("storage_account")
landing_container = dbutils.widgets.get("landing_container")
bronze_container  = dbutils.widgets.get("bronze_container")

# COMMAND ----------

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, LongType, DecimalType
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()
logger = logging.getLogger(__name__)

print(f"[bronze] Starting batch_id={batch_id!r}  source_file={source_file!r}")

# COMMAND ----------
# MAGIC %md ## 1 — Configuration

STORAGE_ACCOUNT   = storage_account
ADLS_BASE         = f"abfss://{{container}}@{STORAGE_ACCOUNT}.dfs.core.windows.net"
LANDING_PATH      = ADLS_BASE.format(container=landing_container) + f"/transactions/{source_file}"
BRONZE_TABLE_PATH = ADLS_BASE.format(container=bronze_container)  + "/transactions"
BRONZE_TABLE_NAME = "bronze_raw_transactions"

ingestion_ts = datetime.now(timezone.utc)
print(f"[bronze] Landing path : {LANDING_PATH}")
print(f"[bronze] Bronze path  : {BRONZE_TABLE_PATH}")
print(f"[bronze] Ingest time  : {ingestion_ts.isoformat()}")

# COMMAND ----------
# MAGIC %md ## 2 — Expected Schema

# Enforce the exact PaySim CSV schema.
# Any column missing or type-incompatible will raise an AnalysisException,
# preventing silent data corruption in downstream layers.
PAYSIM_SCHEMA = StructType([
    StructField("step",            IntegerType(), nullable=False),
    StructField("type",            StringType(),  nullable=False),
    StructField("amount",          DecimalType(18, 2), nullable=False),
    StructField("nameOrig",        StringType(),  nullable=False),
    StructField("oldbalanceOrg",   DecimalType(18, 2), nullable=True),
    StructField("newbalanceOrig",  DecimalType(18, 2), nullable=True),
    StructField("nameDest",        StringType(),  nullable=False),
    StructField("oldbalanceDest",  DecimalType(18, 2), nullable=True),
    StructField("newbalanceDest",  DecimalType(18, 2), nullable=True),
    StructField("isFraud",         IntegerType(), nullable=False),
    StructField("isFlaggedFraud",  IntegerType(), nullable=False),
])

# COMMAND ----------
# MAGIC %md ## 3 — Read Source CSV

df_source = (
    spark.read
    .option("header", "true")
    .option("mode", "FAILFAST")        # abort on any parse error
    .option("nullValue", "")
    .schema(PAYSIM_SCHEMA)
    .csv(LANDING_PATH)
)

source_count = df_source.count()
print(f"[bronze] Source row count: {source_count:,}")

if source_count == 0:
    raise ValueError(
        f"[bronze] ABORT: Source file {LANDING_PATH} is empty or unreadable."
    )

# COMMAND ----------
# MAGIC %md ## 4 — Append Metadata Columns

df_bronze = (
    df_source
    .withColumn("ingestion_timestamp", F.lit(ingestion_ts.isoformat()).cast("timestamp"))
    .withColumn("source_file_name",    F.lit(source_file))
    .withColumn("batch_id",            F.lit(batch_id))
    # Partition columns derived from ingestion time
    .withColumn("ingest_year",  F.year(F.col("ingestion_timestamp")))
    .withColumn("ingest_month", F.month(F.col("ingestion_timestamp")))
    .withColumn("ingest_day",   F.dayofmonth(F.col("ingestion_timestamp")))
)

# COMMAND ----------
# MAGIC %md ## 5 — Write to Bronze Delta (append, date-partitioned)

(
    df_bronze.write
    .format("delta")
    .mode("append")
    .partitionBy("ingest_year", "ingest_month", "ingest_day")
    .option("mergeSchema", "false")    # reject schema drift — do not silently evolve
    .save(BRONZE_TABLE_PATH)
)

print(f"[bronze] Written to Delta: {BRONZE_TABLE_PATH}")

# COMMAND ----------
# MAGIC %md ## 6 — Source vs Landed Reconciliation

landed_count = (
    spark.read.format("delta").load(BRONZE_TABLE_PATH)
    .filter(F.col("batch_id") == batch_id)
    .count()
)

print(f"[bronze] Source  count : {source_count:,}")
print(f"[bronze] Landed  count : {landed_count:,}")

if landed_count != source_count:
    raise AssertionError(
        f"[bronze] RECONCILIATION FAILED: "
        f"source={source_count:,}  landed={landed_count:,}  "
        f"delta={source_count - landed_count:,} rows"
    )

print("[bronze] Reconciliation PASSED — source count == landed count")

# COMMAND ----------
# MAGIC %md ## 7 — Log Summary to DQ Scorecard

DQ_PATH = ADLS_BASE.format(container=bronze_container).replace(
    bronze_container, "dq"
) + "/dq_scorecard"

# Replace container placeholder correctly
DQ_PATH = f"abfss://dq@{STORAGE_ACCOUNT}.dfs.core.windows.net/dq_scorecard"

summary_rows = [{
    "run_id":           batch_id,
    "layer":            "Bronze",
    "check_name":       "source_vs_landed_count",
    "check_type":       "reconciliation",
    "total_records":    source_count,
    "passing_records":  landed_count,
    "score":            float(landed_count) / float(source_count) if source_count > 0 else 0.0,
    "threshold":        1.0,
    "status":           "PASS" if landed_count == source_count else "FAIL",
    "evaluated_at":     ingestion_ts.isoformat(),
}]

df_dq = spark.createDataFrame(summary_rows)

(
    df_dq.write
    .format("delta")
    .mode("append")
    .save(DQ_PATH)
)

print(f"[bronze] DQ scorecard written to {DQ_PATH}")

# COMMAND ----------
# MAGIC %md ## 8 — Return Metrics to ADF

# ADF reads the last notebook cell output as the notebook exit value.
# Returning a JSON string allows ADF to use these values in downstream activities
# (e.g., conditional logic based on source_count).
import json

result = {
    "batch_id":      batch_id,
    "source_file":   source_file,
    "source_count":  source_count,
    "landed_count":  landed_count,
    "bronze_path":   BRONZE_TABLE_PATH,
    "status":        "SUCCESS",
}

print(f"[bronze] COMPLETE — {json.dumps(result, indent=2)}")
dbutils.notebook.exit(json.dumps(result))
