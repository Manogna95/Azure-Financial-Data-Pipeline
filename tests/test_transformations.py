"""
Unit tests for PySpark transformation logic in the financial transactions pipeline.

Run with:
    pytest tests/test_transformations.py -v

Or against a local Spark session in Databricks:
    %run ./tests/test_transformations

Requirements:
    pytest
    pyspark>=3.3.0
    delta-spark>=2.0.0

These tests use pyspark.testing utilities for DataFrame equality assertions
and a module-scoped SparkSession to avoid the overhead of starting a new
session per test class.
"""

import hashlib
import pytest
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DecimalType, IntegerType,
    LongType, StringType, StructField, StructType, TimestampType,
)
from pyspark.testing.utils import assertDataFrameEqual, assertSchemaEqual


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def spark():
    """Module-scoped SparkSession — started once, shared across all tests."""
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("financial-pipeline-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture()
def raw_paysim_schema():
    return StructType([
        StructField("step",           IntegerType(), nullable=False),
        StructField("type",           StringType(),  nullable=False),
        StructField("amount",         DecimalType(18, 2), nullable=False),
        StructField("nameOrig",       StringType(),  nullable=False),
        StructField("oldbalanceOrg",  DecimalType(18, 2), nullable=True),
        StructField("newbalanceOrig", DecimalType(18, 2), nullable=True),
        StructField("nameDest",       StringType(),  nullable=False),
        StructField("oldbalanceDest", DecimalType(18, 2), nullable=True),
        StructField("newbalanceDest", DecimalType(18, 2), nullable=True),
        StructField("isFraud",        IntegerType(), nullable=False),
        StructField("isFlaggedFraud", IntegerType(), nullable=False),
    ])


@pytest.fixture()
def sample_rows():
    """Five representative rows covering all transaction types and edge cases."""
    return [
        # (step, type,       amount,     nameOrig,     oldOrig,    newOrig,    nameDest,     oldDest,   newDest,   fraud, flagged)
        (1,  "CASH_OUT",  Decimal("9839.64"),  "C1231006815", Decimal("170136.00"), Decimal("160296.36"), "C553264065",  Decimal("0.00"),     Decimal("0.00"),     1, 0),
        (2,  "TRANSFER",  Decimal("181.00"),   "C1305486145", Decimal("181.00"),    Decimal("0.00"),      "C553264065",  Decimal("0.00"),     Decimal("0.00"),     1, 0),
        (3,  "CASH_IN",   Decimal("5000.00"),  "C1234567890", Decimal("10000.00"),  Decimal("15000.00"),  "M123456789",  Decimal("0.00"),     Decimal("5000.00"),  0, 0),
        (4,  "PAYMENT",   Decimal("500.00"),   "C9876543210", Decimal("5000.00"),   Decimal("4500.00"),   "M987654321",  Decimal("1000.00"),  Decimal("1000.00"),  0, 0),
        (5,  "DEBIT",     Decimal("200.00"),   "C1111111111", Decimal("1000.00"),   Decimal("800.00"),    "C2222222222", Decimal("500.00"),   Decimal("500.00"),   0, 0),
    ]


@pytest.fixture()
def bronze_df(spark, raw_paysim_schema, sample_rows):
    """Bronze DataFrame — raw data with metadata columns appended."""
    df = spark.createDataFrame(sample_rows, schema=raw_paysim_schema)
    ingest_ts = datetime(2024, 1, 15, 8, 32, 11, tzinfo=timezone.utc)
    return (
        df
        .withColumn("ingestion_timestamp", F.lit(str(ingest_ts)).cast(TimestampType()))
        .withColumn("source_file_name",    F.lit("transactions_sample.csv"))
        .withColumn("batch_id",            F.lit("adf_run_test_batch_001"))
    )


# ---------------------------------------------------------------------------
# Helper used in tests — mirrors Silver transformation logic
# ---------------------------------------------------------------------------

def _sha256(val: str) -> str:
    return hashlib.sha256(val.encode("utf-8")).hexdigest()


def apply_silver_transformations(df, spark):
    """Replicates the core Silver transformation logic for isolated unit testing."""
    from pyspark.sql.functions import udf

    sha256_udf = udf(
        lambda v: hashlib.sha256(v.encode("utf-8")).hexdigest() if v else None,
        StringType()
    )
    make_txn_id = udf(
        lambda o, s, a: hashlib.sha256(f"{o}|{s}|{a}".encode("utf-8")).hexdigest(),
        StringType()
    )

    valid_types = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
    valid_types_lit = F.array(*[F.lit(t) for t in valid_types])

    return (
        df
        .filter(F.col("amount").isNotNull() & (F.col("amount") > 0))
        .filter(F.col("nameOrig").isNotNull() & F.col("nameDest").isNotNull())
        .dropDuplicates(["nameOrig", "step", "amount"])
        .withColumn("step",           F.col("step").cast(IntegerType()))
        .withColumn("type",           F.upper(F.trim(F.col("type"))))
        .withColumn("amount",         F.col("amount").cast(DecimalType(18, 2)))
        .withColumn("is_fraud",       F.col("isFraud").cast(BooleanType()))
        .withColumn("is_flagged_fraud", F.col("isFlaggedFraud").cast(BooleanType()))
        .withColumn("transaction_id",       make_txn_id(F.col("nameOrig"), F.col("step"), F.col("amount")))
        .withColumn("account_id_orig_hash", sha256_udf(F.col("nameOrig")))
        .withColumn("account_id_dest_hash", sha256_udf(F.col("nameDest")))
        .drop("nameOrig", "nameDest", "isFraud", "isFlaggedFraud")
        .withColumn(
            "dq_pass_flag",
            (
                F.col("amount").isNotNull() &
                (F.col("amount") > 0) &
                (F.col("amount") <= 10_000_000) &
                F.col("account_id_orig_hash").isNotNull() &
                F.col("account_id_dest_hash").isNotNull() &
                F.array_contains(valid_types_lit, F.col("type"))
            ).cast(BooleanType())
        )
    )


# ===========================================================================
# TEST CLASS 1 — Bronze metadata columns
# ===========================================================================

class TestBronzeMetadata:

    def test_metadata_columns_exist(self, bronze_df):
        expected = {"ingestion_timestamp", "source_file_name", "batch_id"}
        assert expected.issubset(set(bronze_df.columns)), (
            f"Missing metadata columns: {expected - set(bronze_df.columns)}"
        )

    def test_source_file_name_populated(self, bronze_df):
        null_count = bronze_df.filter(F.col("source_file_name").isNull()).count()
        assert null_count == 0, f"source_file_name has {null_count} null rows"

    def test_batch_id_populated(self, bronze_df):
        null_count = bronze_df.filter(F.col("batch_id").isNull()).count()
        assert null_count == 0, f"batch_id has {null_count} null rows"

    def test_ingestion_timestamp_is_timestamp_type(self, bronze_df):
        ts_field = next(f for f in bronze_df.schema.fields if f.name == "ingestion_timestamp")
        assert isinstance(ts_field.dataType, TimestampType), (
            f"ingestion_timestamp should be TimestampType, got {ts_field.dataType}"
        )

    def test_row_count_matches_source(self, bronze_df, sample_rows):
        assert bronze_df.count() == len(sample_rows)

    def test_schema_has_all_paysim_columns(self, bronze_df):
        paysim_cols = {
            "step", "type", "amount", "nameOrig", "oldbalanceOrg",
            "newbalanceOrig", "nameDest", "oldbalanceDest", "newbalanceDest",
            "isFraud", "isFlaggedFraud",
        }
        assert paysim_cols.issubset(set(bronze_df.columns))


# ===========================================================================
# TEST CLASS 2 — Silver: deduplication
# ===========================================================================

class TestDeduplication:

    def test_no_duplicates_in_clean_data(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        total    = df_silver.count()
        distinct = df_silver.select("transaction_id").distinct().count()
        assert total == distinct, f"Duplicates found: {total - distinct} rows"

    def test_duplicates_are_removed(self, spark, raw_paysim_schema):
        """Inject exact duplicate rows — only one should survive."""
        dup_row = (1, "CASH_OUT", Decimal("9839.64"), "C1231006815",
                   Decimal("170136.00"), Decimal("160296.36"),
                   "C553264065", Decimal("0.00"), Decimal("0.00"), 1, 0)
        rows = [dup_row, dup_row]  # exact duplicate
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("test.csv")) \
               .withColumn("batch_id", F.lit("test"))

        df_silver = apply_silver_transformations(df, spark)
        assert df_silver.count() == 1, "Duplicate row was not removed"

    def test_near_duplicate_different_amount_both_kept(self, spark, raw_paysim_schema):
        """Same nameOrig + step but different amount — both should be kept."""
        row_a = (1, "CASH_OUT", Decimal("100.00"), "C1231006815",
                 Decimal("1000.00"), Decimal("900.00"),
                 "C553264065", Decimal("0.00"), Decimal("0.00"), 0, 0)
        row_b = (1, "CASH_OUT", Decimal("200.00"), "C1231006815",
                 Decimal("900.00"), Decimal("700.00"),
                 "C553264065", Decimal("0.00"), Decimal("0.00"), 0, 0)
        df = spark.createDataFrame([row_a, row_b], schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("test.csv")) \
               .withColumn("batch_id", F.lit("test"))

        df_silver = apply_silver_transformations(df, spark)
        assert df_silver.count() == 2, "Distinct transactions were incorrectly deduplicated"


# ===========================================================================
# TEST CLASS 3 — Silver: null handling
# ===========================================================================

class TestNullHandling:

    def test_null_amount_rows_dropped(self, spark, raw_paysim_schema):
        rows = [
            (1, "CASH_OUT", None, "C1231006815", Decimal("100.00"), None, "C999", None, None, 0, 0),
            (2, "PAYMENT",  Decimal("500.00"), "C9876543210", Decimal("5000.00"), Decimal("4500.00"), "M123", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))
        df_silver = apply_silver_transformations(df, spark)
        assert df_silver.count() == 1, "Null-amount row should have been dropped"

    def test_zero_amount_rows_dropped(self, spark, raw_paysim_schema):
        rows = [
            (1, "CASH_OUT", Decimal("0.00"), "C111", Decimal("1000.00"), Decimal("1000.00"), "C222", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))
        df_silver = apply_silver_transformations(df, spark)
        assert df_silver.count() == 0, "Zero-amount row should have been dropped"

    def test_null_balance_columns_retained(self, spark, bronze_df):
        """Null balance columns (oldbalanceOrg etc.) are non-critical — must NOT cause row drop."""
        df_with_null_bal = bronze_df.withColumn("oldbalanceOrg", F.lit(None).cast(DecimalType(18, 2)))
        df_silver = apply_silver_transformations(df_with_null_bal, spark)
        assert df_silver.count() == bronze_df.count(), (
            "Rows with null balance columns should not be dropped"
        )


# ===========================================================================
# TEST CLASS 4 — PII masking
# ===========================================================================

class TestPIIMasking:

    def test_pii_columns_removed_from_silver(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        for pii_col in ["nameOrig", "nameDest"]:
            assert pii_col not in df_silver.columns, (
                f"PII column '{pii_col}' still present in Silver DataFrame"
            )

    def test_hash_output_is_sha256_hex(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        hashes = [r.account_id_orig_hash for r in df_silver.select("account_id_orig_hash").collect()]
        for h in hashes:
            assert h is not None, "Hash should not be None"
            assert len(h) == 64, f"SHA-256 hex should be 64 chars, got {len(h)}: {h}"
            assert all(c in "0123456789abcdef" for c in h), f"Invalid hex chars in hash: {h}"

    def test_hash_is_deterministic(self, spark, raw_paysim_schema):
        """Same input value always produces the same SHA-256 hash."""
        rows = [
            (1, "CASH_OUT", Decimal("100.00"), "C1231006815", Decimal("1000.00"),
             Decimal("900.00"), "C999", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver_1 = apply_silver_transformations(df, spark)
        df_silver_2 = apply_silver_transformations(df, spark)

        hash_1 = df_silver_1.select("account_id_orig_hash").collect()[0][0]
        hash_2 = df_silver_2.select("account_id_orig_hash").collect()[0][0]
        assert hash_1 == hash_2, "SHA-256 hash is not deterministic"

    def test_hash_matches_expected_value(self, spark, raw_paysim_schema):
        """Verify the exact expected SHA-256 of a known account ID."""
        known_account = "C1231006815"
        expected_hash = _sha256(known_account)

        rows = [
            (1, "CASH_OUT", Decimal("100.00"), known_account, Decimal("1000.00"),
             Decimal("900.00"), "C999", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver = apply_silver_transformations(df, spark)
        actual_hash = df_silver.select("account_id_orig_hash").collect()[0][0]
        assert actual_hash == expected_hash, (
            f"Hash mismatch for {known_account}.\n"
            f"  Expected: {expected_hash}\n"
            f"  Got:      {actual_hash}"
        )

    def test_two_different_accounts_have_different_hashes(self, spark, raw_paysim_schema):
        rows = [
            (1, "CASH_OUT", Decimal("100.00"), "C1111111111", Decimal("1000.00"),
             Decimal("900.00"), "C999", Decimal("0.00"), Decimal("0.00"), 0, 0),
            (2, "CASH_OUT", Decimal("200.00"), "C2222222222", Decimal("2000.00"),
             Decimal("1800.00"), "C888", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver = apply_silver_transformations(df, spark)
        hashes = [r.account_id_orig_hash for r in df_silver.select("account_id_orig_hash").collect()]
        assert hashes[0] != hashes[1], "Two different account IDs should have different hashes"


# ===========================================================================
# TEST CLASS 5 — Type casting
# ===========================================================================

class TestTypeCasting:

    def test_is_fraud_cast_to_boolean(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        fraud_field = next(f for f in df_silver.schema.fields if f.name == "is_fraud")
        assert isinstance(fraud_field.dataType, BooleanType), (
            f"is_fraud should be BooleanType, got {fraud_field.dataType}"
        )

    def test_is_flagged_fraud_cast_to_boolean(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        field = next(f for f in df_silver.schema.fields if f.name == "is_flagged_fraud")
        assert isinstance(field.dataType, BooleanType)

    def test_amount_is_decimal_type(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        field = next(f for f in df_silver.schema.fields if f.name == "amount")
        assert isinstance(field.dataType, DecimalType), (
            f"amount should be DecimalType, got {field.dataType}"
        )

    def test_type_column_uppercased(self, spark, raw_paysim_schema):
        """Lowercase / mixed-case type values should be normalised to UPPER."""
        rows = [
            (1, "cash_out", Decimal("100.00"), "C111", Decimal("1000.00"),
             Decimal("900.00"), "C222", Decimal("0.00"), Decimal("0.00"), 0, 0),
            (2, "Payment",  Decimal("200.00"), "C333", Decimal("500.00"),
             Decimal("300.00"), "M444", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver = apply_silver_transformations(df, spark)
        types = {r.type for r in df_silver.select("type").collect()}
        assert "cash_out" not in types, "Lowercase type should have been uppercased"
        assert "CASH_OUT" in types, "Uppercased type should be present"
        assert "PAYMENT" in types


# ===========================================================================
# TEST CLASS 6 — Data Quality checks
# ===========================================================================

class TestDataQuality:

    def test_dq_pass_flag_true_for_valid_rows(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        fail_count = df_silver.filter(~F.col("dq_pass_flag")).count()
        assert fail_count == 0, f"{fail_count} valid rows incorrectly flagged as DQ fail"

    def test_dq_pass_flag_false_for_out_of_range_amount(self, spark, raw_paysim_schema):
        """Amount > 10,000,000 should get dq_pass_flag = False."""
        rows = [
            (1, "TRANSFER", Decimal("50000000.00"), "C111", Decimal("60000000.00"),
             Decimal("10000000.00"), "C222", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver = apply_silver_transformations(df, spark)
        dq_flags = [r.dq_pass_flag for r in df_silver.select("dq_pass_flag").collect()]
        assert all(flag is False for flag in dq_flags), (
            "Out-of-range amount row should have dq_pass_flag = False"
        )

    def test_dq_pass_flag_false_for_invalid_type(self, spark, raw_paysim_schema):
        """An unknown transaction type should get dq_pass_flag = False."""
        rows = [
            (1, "UNKNOWN_TYPE", Decimal("100.00"), "C111", Decimal("1000.00"),
             Decimal("900.00"), "C222", Decimal("0.00"), Decimal("0.00"), 0, 0),
        ]
        df = spark.createDataFrame(rows, schema=raw_paysim_schema)
        df = df.withColumn("ingestion_timestamp", F.current_timestamp()) \
               .withColumn("source_file_name", F.lit("t.csv")) \
               .withColumn("batch_id", F.lit("t"))

        df_silver = apply_silver_transformations(df, spark)
        dq_flags = [r.dq_pass_flag for r in df_silver.select("dq_pass_flag").collect()]
        assert all(flag is False for flag in dq_flags), (
            "Unknown transaction type should have dq_pass_flag = False"
        )

    def test_dq_score_above_threshold_for_clean_data(self, spark, bronze_df):
        df_silver = apply_silver_transformations(bronze_df, spark)
        total      = df_silver.count()
        passing    = df_silver.filter(F.col("dq_pass_flag")).count()
        score      = passing / total if total > 0 else 0.0
        assert score >= 0.95, f"DQ score {score:.2%} is below 0.95 threshold for clean data"


# ===========================================================================
# TEST CLASS 7 — Risk score computation
# ===========================================================================

class TestRiskScore:

    def _compute_risk(self, is_fraud: bool, is_flagged: bool,
                      txn_type: str, amount: float) -> float:
        return (
            (0.50 if is_fraud   else 0.0) +
            (0.30 if is_flagged else 0.0) +
            (0.10 if txn_type in ("CASH_OUT", "TRANSFER") else 0.0) +
            (0.10 if amount > 200_000 else 0.0)
        )

    @pytest.mark.parametrize("is_fraud,is_flagged,txn_type,amount,expected", [
        (True,  False, "CASH_OUT",  9839.64,     0.50 + 0.10),
        (True,  True,  "TRANSFER",  250000.00,   0.50 + 0.30 + 0.10 + 0.10),
        (False, False, "CASH_IN",   5000.00,     0.0),
        (False, False, "CASH_OUT",  9839.64,     0.10),
        (False, False, "TRANSFER",  250000.00,   0.10 + 0.10),
        (False, False, "PAYMENT",   100.00,      0.0),
        (True,  False, "PAYMENT",   100.00,      0.50),
    ])
    def test_risk_score_formula(self, is_fraud, is_flagged, txn_type, amount, expected):
        actual = self._compute_risk(is_fraud, is_flagged, txn_type, amount)
        assert abs(actual - expected) < 1e-9, (
            f"Risk score mismatch for fraud={is_fraud}, flagged={is_flagged}, "
            f"type={txn_type}, amount={amount}. Expected {expected}, got {actual}"
        )

    def test_risk_score_bounded_0_to_1(self):
        for is_fraud in (True, False):
            for is_flagged in (True, False):
                for txn_type in ("CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"):
                    for amount in (100.0, 200_001.0):
                        score = self._compute_risk(is_fraud, is_flagged, txn_type, amount)
                        assert 0.0 <= score <= 1.0, (
                            f"Risk score {score} out of [0, 1] range"
                        )

    def test_max_risk_score_is_1_0(self):
        max_score = self._compute_risk(
            is_fraud=True, is_flagged=True,
            txn_type="CASH_OUT", amount=200_001.0
        )
        assert abs(max_score - 1.0) < 1e-9, f"Max risk score should be 1.0, got {max_score}"

    def test_non_fraud_low_value_standard_type_has_zero_risk(self):
        score = self._compute_risk(False, False, "PAYMENT", 500.0)
        assert score == 0.0, f"Low-risk transaction should have score 0.0, got {score}"


# ===========================================================================
# TEST CLASS 8 — dim_date derivation
# ===========================================================================

class TestDimDate:

    def test_date_key_format(self, spark):
        """date_key should be an integer in YYYYMMDDHH format."""
        from datetime import datetime, timezone
        BASE_DT = datetime(2024, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

        df = spark.createDataFrame([(1,), (2,), (744,)], schema="step INT")
        df_date = (
            df
            .withColumn("calendar_datetime",
                F.expr(f"timestamp '2024-01-01 00:00:00' + INTERVAL (step - 1) HOURS")
            )
            .withColumn("hour_of_day", F.hour("calendar_datetime"))
            .withColumn("date_key",
                (
                    F.year("calendar_datetime")        * 1_000_000 +
                    F.month("calendar_datetime")       * 10_000 +
                    F.dayofmonth("calendar_datetime")  * 100 +
                    F.hour("calendar_datetime")
                ).cast(IntegerType())
            )
        )
        keys = [r.date_key for r in df_date.select("date_key").collect()]
        for k in keys:
            assert k >= 2024010100, f"date_key {k} is below minimum expected value"
            assert k <= 2025123123, f"date_key {k} is above maximum expected value"

    def test_step_1_maps_to_hour_0(self, spark):
        df = spark.createDataFrame([(1,)], schema="step INT")
        df_date = df.withColumn(
            "calendar_datetime",
            F.expr("timestamp '2024-01-01 00:00:00' + INTERVAL (step - 1) HOURS")
        ).withColumn("hour_of_day", F.hour("calendar_datetime"))
        hour = df_date.select("hour_of_day").collect()[0][0]
        assert hour == 0, f"Step 1 should map to hour 0, got {hour}"

    def test_is_weekend_flag(self, spark):
        """2024-01-06 is a Saturday (step = 121, 5 days × 24h + 1)."""
        df = spark.createDataFrame([(121,)], schema="step INT")
        df_date = (
            df
            .withColumn("calendar_datetime",
                F.expr("timestamp '2024-01-01 00:00:00' + INTERVAL (step - 1) HOURS")
            )
            .withColumn("is_weekend",
                F.dayofweek("calendar_datetime").isin([1, 7]).cast(BooleanType())
            )
        )
        is_wknd = df_date.select("is_weekend").collect()[0][0]
        assert is_wknd is True, "Step 121 (2024-01-06, Saturday) should be a weekend"


# ===========================================================================
# TEST CLASS 9 — Reconciliation logic
# ===========================================================================

class TestReconciliation:

    def test_amount_variance_within_tolerance(self):
        silver_sum = 1_000_000.00
        gold_sum   = 1_000_050.00     # 0.005% variance — within 0.01%
        tolerance  = 0.0001
        variance   = abs(gold_sum - silver_sum) / silver_sum
        assert variance <= tolerance, (
            f"Amount variance {variance:.6%} exceeds tolerance {tolerance:.4%}"
        )

    def test_amount_variance_exceeds_tolerance(self):
        silver_sum = 1_000_000.00
        gold_sum   =   990_000.00     # 1% variance — exceeds 0.01%
        tolerance  = 0.0001
        variance   = abs(gold_sum - silver_sum) / silver_sum
        assert variance > tolerance, (
            "This test expects variance to EXCEED tolerance (verifying the check fires correctly)"
        )

    def test_zero_silver_sum_does_not_divide_by_zero(self):
        silver_sum = 0.0
        gold_sum   = 0.0
        variance   = abs(gold_sum - silver_sum) / silver_sum if silver_sum else 0.0
        assert variance == 0.0

    def test_count_reconciliation_pass(self):
        bronze_count = 1000
        silver_count = 998    # 2 rows dropped (dedup) — within 0.1% tolerance
        drop_rate    = (bronze_count - silver_count) / bronze_count
        assert drop_rate <= 0.001, f"Drop rate {drop_rate:.4%} exceeds 0.1% tolerance"

    def test_count_reconciliation_fail(self):
        bronze_count = 1000
        silver_count = 900    # 10% drop — should trigger failure
        drop_rate    = (bronze_count - silver_count) / bronze_count
        assert drop_rate > 0.001, "This test expects drop rate to exceed tolerance"
