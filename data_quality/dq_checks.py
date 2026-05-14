# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Framework — Financial Transactions Pipeline
# MAGIC
# MAGIC **Purpose:** Standalone, reusable DQ engine callable from any notebook or ADF activity.
# MAGIC
# MAGIC **Design:**
# MAGIC - Each check is a pure function: takes a DataFrame, returns a `DQResult`
# MAGIC - A `DQRunner` orchestrates all checks for a given layer and table
# MAGIC - Results are written to `dq/dq_scorecard` Delta table
# MAGIC - `evaluate_gate()` raises `DQGateException` if any CRITICAL check is below threshold
# MAGIC
# MAGIC **Check catalogue:**
# MAGIC | Check | Type | Severity |
# MAGIC |---|---|---|
# MAGIC | Completeness per column | completeness | CRITICAL / WARNING |
# MAGIC | Uniqueness (composite key) | uniqueness | CRITICAL |
# MAGIC | Referential integrity (FK) | referential | CRITICAL |
# MAGIC | Amount range (0 < x ≤ 10M) | range | CRITICAL |
# MAGIC | Valid transaction type enum | enum | CRITICAL |
# MAGIC | Fraud flag consistency | consistency | WARNING |
# MAGIC | Balance arithmetic | consistency | WARNING |
# MAGIC | Row count trend (vs last run) | trend | WARNING |

# COMMAND ----------

dbutils.widgets.text("batch_id",         "", "Batch ID")
dbutils.widgets.text("layer",            "", "Layer to check: Bronze | Silver | Gold")
dbutils.widgets.text("table_path",       "", "ADLS Delta path of the table to evaluate")
dbutils.widgets.text("storage_account",  "adlsfinpipeline", "ADLS Gen2 account name")
dbutils.widgets.text("dq_container",     "dq",   "DQ scorecard container")
dbutils.widgets.text("ref_table_path",   "",     "Optional: reference table path for FK checks")
dbutils.widgets.text("ref_column",       "",     "Optional: FK column in reference table")
dbutils.widgets.text("fact_column",      "",     "Optional: FK column in the fact table")
dbutils.widgets.text("critical_threshold", "0.95", "Min score for CRITICAL checks before pipeline halts")

batch_id           = dbutils.widgets.get("batch_id")
layer              = dbutils.widgets.get("layer")
table_path         = dbutils.widgets.get("table_path")
storage_account    = dbutils.widgets.get("storage_account")
dq_container       = dbutils.widgets.get("dq_container")
ref_table_path     = dbutils.widgets.get("ref_table_path")
ref_column         = dbutils.widgets.get("ref_column")
fact_column        = dbutils.widgets.get("fact_column")
CRITICAL_THRESHOLD = float(dbutils.widgets.get("critical_threshold"))

# COMMAND ----------

import json
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

DQ_PATH = f"abfss://{dq_container}@{storage_account}.dfs.core.windows.net/dq_scorecard"
run_ts  = datetime.now(timezone.utc)

print(f"[dq] batch_id={batch_id!r}  layer={layer!r}  threshold={CRITICAL_THRESHOLD}")

# COMMAND ----------
# MAGIC %md ## Data Classes

@dataclass
class DQResult:
    run_id:           str
    layer:            str
    table_path:       str
    check_name:       str
    check_type:       str          # completeness | uniqueness | referential | range | enum | consistency | trend
    severity:         str          # CRITICAL | WARNING
    column_name:      str          # "*" for table-level checks
    total_records:    int
    passing_records:  int
    failing_records:  int
    score:            float        # passing / total  (1.0 = perfect)
    threshold:        float
    status:           str          # PASS | FAIL | WARN
    details:          str          # human-readable description of the failure
    evaluated_at:     str

    @classmethod
    def build(
        cls,
        run_id: str,
        layer: str,
        table_path: str,
        check_name: str,
        check_type: str,
        severity: str,
        column_name: str,
        total: int,
        passing: int,
        threshold: float,
        details: str = "",
    ) -> "DQResult":
        failing = total - passing
        score   = passing / total if total > 0 else 1.0
        if score >= threshold:
            status = "PASS"
        elif severity == "WARNING":
            status = "WARN"
        else:
            status = "FAIL"
        return cls(
            run_id=run_id, layer=layer, table_path=table_path,
            check_name=check_name, check_type=check_type,
            severity=severity, column_name=column_name,
            total_records=total, passing_records=passing, failing_records=failing,
            score=round(score, 6), threshold=threshold, status=status,
            details=details, evaluated_at=run_ts.isoformat(),
        )


class DQGateException(Exception):
    """Raised when a CRITICAL check falls below the threshold. Halts the pipeline."""
    pass

# COMMAND ----------
# MAGIC %md ## Individual Check Functions

def check_completeness(
    df: DataFrame,
    col_name: str,
    run_id: str,
    layer: str,
    table_path: str,
    threshold: float = 0.99,
    severity: str = "CRITICAL",
) -> DQResult:
    """Fraction of rows where col_name is NOT NULL."""
    total   = df.count()
    passing = df.filter(F.col(col_name).isNotNull()).count()
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name=f"completeness_{col_name}",
        check_type="completeness", severity=severity,
        column_name=col_name, total=total, passing=passing,
        threshold=threshold,
        details=f"{total - passing:,} null values in '{col_name}'",
    )


def check_uniqueness(
    df: DataFrame,
    key_columns: List[str],
    run_id: str,
    layer: str,
    table_path: str,
    threshold: float = 1.0,
    severity: str = "CRITICAL",
) -> DQResult:
    """All rows are unique on the composite key."""
    total       = df.count()
    distinct    = df.select(key_columns).distinct().count()
    duplicates  = total - distinct
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name=f"uniqueness_{'_'.join(key_columns)}",
        check_type="uniqueness", severity=severity,
        column_name=", ".join(key_columns),
        total=total, passing=distinct,
        threshold=threshold,
        details=f"{duplicates:,} duplicate rows on key {key_columns}",
    )


def check_referential_integrity(
    df_fact: DataFrame,
    fact_col: str,
    df_ref: DataFrame,
    ref_col: str,
    run_id: str,
    layer: str,
    table_path: str,
    threshold: float = 1.0,
    severity: str = "CRITICAL",
) -> DQResult:
    """Every fact FK value exists in the reference dimension."""
    total   = df_fact.count()
    orphans = (
        df_fact.select(F.col(fact_col))
        .join(df_ref.select(F.col(ref_col).alias(fact_col)), on=fact_col, how="left_anti")
        .count()
    )
    passing = total - orphans
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name=f"referential_integrity_{fact_col}",
        check_type="referential", severity=severity,
        column_name=fact_col, total=total, passing=passing,
        threshold=threshold,
        details=f"{orphans:,} fact rows with no matching dimension record in '{ref_col}'",
    )


def check_amount_range(
    df: DataFrame,
    amount_col: str,
    run_id: str,
    layer: str,
    table_path: str,
    min_val: float = 0.0,
    max_val: float = 10_000_000.0,
    threshold: float = 1.0,
    severity: str = "CRITICAL",
) -> DQResult:
    """Amount is within (min_val, max_val] — exclusive lower, inclusive upper."""
    total   = df.count()
    passing = df.filter(
        (F.col(amount_col) > min_val) & (F.col(amount_col) <= max_val)
    ).count()
    out_of_range = total - passing
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name=f"amount_range_{amount_col}",
        check_type="range", severity=severity,
        column_name=amount_col, total=total, passing=passing,
        threshold=threshold,
        details=f"{out_of_range:,} rows with amount outside ({min_val}, {max_val}]",
    )


def check_enum_values(
    df: DataFrame,
    col_name: str,
    valid_values: List[str],
    run_id: str,
    layer: str,
    table_path: str,
    threshold: float = 1.0,
    severity: str = "CRITICAL",
) -> DQResult:
    """All values in col_name belong to the allowed set."""
    total   = df.count()
    passing = df.filter(F.col(col_name).isin(valid_values)).count()
    invalid = total - passing
    invalid_vals = (
        df.filter(~F.col(col_name).isin(valid_values))
        .select(col_name).distinct().limit(10)
        .rdd.flatMap(lambda r: [r[0]]).collect()
    )
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name=f"enum_{col_name}",
        check_type="enum", severity=severity,
        column_name=col_name, total=total, passing=passing,
        threshold=threshold,
        details=f"{invalid:,} rows with invalid {col_name}. Sample invalid values: {invalid_vals}",
    )


def check_fraud_flag_consistency(
    df: DataFrame,
    run_id: str,
    layer: str,
    table_path: str,
    severity: str = "WARNING",
) -> DQResult:
    """is_flagged_fraud can only be True when is_fraud is True.
    isFlaggedFraud=1 AND isFraud=0 is a data inconsistency."""
    total           = df.count()
    inconsistent    = df.filter(
        (F.col("is_flagged_fraud") == True) & (F.col("is_fraud") == False)
    ).count()
    passing = total - inconsistent
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name="fraud_flag_consistency",
        check_type="consistency", severity=severity,
        column_name="is_fraud, is_flagged_fraud",
        total=total, passing=passing,
        threshold=1.0,
        details=f"{inconsistent:,} rows where is_flagged_fraud=True but is_fraud=False",
    )


def check_balance_arithmetic(
    df: DataFrame,
    run_id: str,
    layer: str,
    table_path: str,
    tolerance: float = 0.01,
    severity: str = "WARNING",
) -> DQResult:
    """For CASH_OUT / TRANSFER: new_balance_orig should equal old_balance_orig - amount
    (within rounding tolerance). Violations flag potential data corruption."""
    relevant = df.filter(F.col("type").isin("CASH_OUT", "TRANSFER"))
    total    = relevant.count()

    if total == 0:
        return DQResult.build(
            run_id=run_id, layer=layer, table_path=table_path,
            check_name="balance_arithmetic",
            check_type="consistency", severity=severity,
            column_name="old_balance_orig, new_balance_orig, amount",
            total=0, passing=0,
            threshold=0.95,
            details="No CASH_OUT or TRANSFER rows — check skipped",
        )

    passing = relevant.filter(
        F.abs(
            F.col("old_balance_orig") - F.col("amount") - F.col("new_balance_orig")
        ) <= tolerance
    ).count()

    violations = total - passing
    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name="balance_arithmetic",
        check_type="consistency", severity=severity,
        column_name="old_balance_orig, new_balance_orig, amount",
        total=total, passing=passing,
        threshold=0.95,
        details=(
            f"{violations:,} CASH_OUT/TRANSFER rows where "
            f"|old_balance_orig - amount - new_balance_orig| > {tolerance}"
        ),
    )


def check_row_count_trend(
    df: DataFrame,
    run_id: str,
    layer: str,
    table_path: str,
    dq_path: str,
    max_drop_pct: float = 0.50,
    severity: str = "WARNING",
) -> DQResult:
    """Alerts if current batch row count drops > max_drop_pct vs the previous run's count.
    Guards against accidental truncation or upstream feed failures."""
    current_count = df.count()

    try:
        prev_df = (
            spark.read.format("delta").load(dq_path)
            .filter(
                (F.col("layer") == layer) &
                (F.col("check_name") == "row_count_trend") &
                (F.col("run_id") != run_id)
            )
            .orderBy(F.col("evaluated_at").desc())
            .limit(1)
        )
        prev_rows = prev_df.collect()
        prev_count = int(prev_rows[0]["total_records"]) if prev_rows else current_count
    except Exception:
        prev_count = current_count   # first run — no history

    drop_pct   = max(0.0, 1.0 - (current_count / prev_count)) if prev_count > 0 else 0.0
    is_ok      = drop_pct <= max_drop_pct

    return DQResult.build(
        run_id=run_id, layer=layer, table_path=table_path,
        check_name="row_count_trend",
        check_type="trend", severity=severity,
        column_name="*",
        total=current_count, passing=current_count if is_ok else 0,
        threshold=1.0 - max_drop_pct,
        details=(
            f"Current: {current_count:,}  Previous: {prev_count:,}  "
            f"Drop: {drop_pct:.1%}  Max allowed: {max_drop_pct:.0%}"
        ),
    )

# COMMAND ----------
# MAGIC %md ## DQRunner — Orchestrates All Checks for a Layer

class DQRunner:
    """Runs all applicable DQ checks for a given layer and accumulates results."""

    VALID_TYPES = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]

    def __init__(
        self,
        df: DataFrame,
        layer: str,
        table_path: str,
        run_id: str,
        dq_path: str,
        df_ref: Optional[DataFrame] = None,
        ref_col: Optional[str] = None,
        fact_col: Optional[str] = None,
    ):
        self.df         = df
        self.layer      = layer
        self.table_path = table_path
        self.run_id     = run_id
        self.dq_path    = dq_path
        self.df_ref     = df_ref
        self.ref_col    = ref_col
        self.fact_col   = fact_col
        self.results: List[DQResult] = []

    def _add(self, result: DQResult) -> None:
        self.results.append(result)
        icon = "✓" if result.status == "PASS" else ("⚠" if result.status == "WARN" else "✗")
        print(
            f"  {icon} [{result.severity:8s}] {result.check_name:45s} "
            f"score={result.score:.4f}  status={result.status}"
        )
        if result.status == "FAIL":
            print(f"             → {result.details}")

    def run_bronze(self) -> "DQRunner":
        print(f"\n[dq] ── Bronze checks ──────────────────────────────────────────")
        df = self.df

        # Completeness — critical columns
        for col in ["amount", "nameOrig", "nameDest", "type", "step"]:
            self._add(check_completeness(df, col, self.run_id, self.layer, self.table_path, threshold=0.99))

        # Completeness — warning columns (balance can be 0 / null for empty accounts)
        for col in ["oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]:
            self._add(check_completeness(df, col, self.run_id, self.layer, self.table_path, threshold=0.80, severity="WARNING"))

        # Uniqueness
        self._add(check_uniqueness(df, ["nameOrig", "step", "amount"], self.run_id, self.layer, self.table_path))

        # Amount range
        self._add(check_amount_range(df, "amount", self.run_id, self.layer, self.table_path))

        # Enum
        self._add(check_enum_values(df, "type", self.VALID_TYPES, self.run_id, self.layer, self.table_path))

        # Fraud flag consistency (raw ints: 0/1)
        df_bool = df.withColumn("is_fraud", F.col("isFraud").cast("boolean")) \
                    .withColumn("is_flagged_fraud", F.col("isFlaggedFraud").cast("boolean"))
        self._add(check_fraud_flag_consistency(df_bool, self.run_id, self.layer, self.table_path))

        # Trend
        self._add(check_row_count_trend(df, self.run_id, self.layer, self.table_path, self.dq_path))

        return self

    def run_silver(self) -> "DQRunner":
        print(f"\n[dq] ── Silver checks ──────────────────────────────────────────")
        df = self.df

        # Completeness — critical (no plaintext PII should exist in Silver)
        for col in ["transaction_id", "account_id_orig_hash", "account_id_dest_hash", "amount", "type"]:
            self._add(check_completeness(df, col, self.run_id, self.layer, self.table_path, threshold=1.0))

        # PII removal: nameOrig / nameDest must NOT exist in Silver
        silver_cols = df.columns
        for pii_col in ["nameOrig", "nameDest"]:
            if pii_col in silver_cols:
                # If column exists and has any non-null values, that's a critical DQ failure
                pii_count = df.filter(F.col(pii_col).isNotNull()).count()
                total     = df.count()
                result = DQResult.build(
                    run_id=self.run_id, layer=self.layer, table_path=self.table_path,
                    check_name=f"pii_removal_{pii_col}",
                    check_type="completeness", severity="CRITICAL",
                    column_name=pii_col, total=total, passing=total - pii_count,
                    threshold=1.0,
                    details=f"CRITICAL: {pii_count:,} rows still contain plaintext PII in '{pii_col}'",
                )
                self._add(result)

        # Uniqueness on transaction_id
        self._add(check_uniqueness(df, ["transaction_id"], self.run_id, self.layer, self.table_path))

        # Amount
        self._add(check_amount_range(df, "amount", self.run_id, self.layer, self.table_path))

        # Enum
        self._add(check_enum_values(df, "type", self.VALID_TYPES, self.run_id, self.layer, self.table_path))

        # Fraud flag consistency
        self._add(check_fraud_flag_consistency(df, self.run_id, self.layer, self.table_path))

        # Balance arithmetic
        self._add(check_balance_arithmetic(df, self.run_id, self.layer, self.table_path))

        # Trend
        self._add(check_row_count_trend(df, self.run_id, self.layer, self.table_path, self.dq_path))

        return self

    def run_gold(self) -> "DQRunner":
        print(f"\n[dq] ── Gold checks ─────────────────────────────────────────────")
        df = self.df

        # Completeness — all FK and measure columns
        for col in ["transaction_key", "customer_key", "merchant_key", "date_key",
                    "transaction_type_key", "amount", "risk_score"]:
            self._add(check_completeness(df, col, self.run_id, self.layer, self.table_path, threshold=1.0))

        # Referential integrity (optional — only if dim DataFrames provided)
        if self.df_ref is not None and self.ref_col and self.fact_col:
            self._add(check_referential_integrity(
                df, self.fact_col, self.df_ref, self.ref_col,
                self.run_id, self.layer, self.table_path,
            ))

        # FK sentinel check: -1 means unresolved dimension join
        for fk_col in ["customer_key", "merchant_key", "date_key", "transaction_type_key"]:
            if fk_col in df.columns:
                total    = df.count()
                passing  = df.filter(F.col(fk_col) != -1).count()
                result   = DQResult.build(
                    run_id=self.run_id, layer=self.layer, table_path=self.table_path,
                    check_name=f"fk_resolved_{fk_col}",
                    check_type="referential", severity="CRITICAL",
                    column_name=fk_col, total=total, passing=passing,
                    threshold=1.0,
                    details=f"{total - passing:,} rows with unresolved FK ({fk_col} = -1)",
                )
                self._add(result)

        # Amount range
        self._add(check_amount_range(df, "amount", self.run_id, self.layer, self.table_path))

        # Risk score range (0.0 – 1.0)
        total   = df.count()
        passing = df.filter(
            (F.col("risk_score") >= 0.0) & (F.col("risk_score") <= 1.0)
        ).count()
        self._add(DQResult.build(
            run_id=self.run_id, layer=self.layer, table_path=self.table_path,
            check_name="risk_score_range",
            check_type="range", severity="CRITICAL",
            column_name="risk_score", total=total, passing=passing,
            threshold=1.0,
            details=f"{total - passing:,} rows with risk_score outside [0.0, 1.0]",
        ))

        # Trend
        self._add(check_row_count_trend(df, self.run_id, self.layer, self.table_path, self.dq_path))

        return self

    def evaluate_gate(self, threshold: float = 0.95) -> "DQRunner":
        """Fail-fast: raises DQGateException if any CRITICAL check is below threshold."""
        failed = [
            r for r in self.results
            if r.severity == "CRITICAL" and r.score < threshold
        ]
        if failed:
            summary = "\n".join(
                f"  • {r.check_name}: score={r.score:.4f} < {threshold}  [{r.details}]"
                for r in failed
            )
            raise DQGateException(
                f"\n[dq] DQ GATE FAILED for layer={self.layer}. "
                f"{len(failed)} CRITICAL check(s) below threshold={threshold}:\n{summary}"
            )
        print(f"\n[dq] Gate PASSED — all CRITICAL checks ≥ {threshold}")
        return self

    def write_scorecard(self) -> "DQRunner":
        """Persists all DQResult records to the dq_scorecard Delta table."""
        rows = [asdict(r) for r in self.results]
        df_score = spark.createDataFrame(rows)
        df_score.write.format("delta").mode("append").save(self.dq_path)
        print(f"[dq] Scorecard written — {len(rows)} checks → {self.dq_path}")
        return self

    def summary(self) -> dict:
        """Returns a dict summary suitable for ADF notebook exit value."""
        by_status = {"PASS": 0, "FAIL": 0, "WARN": 0}
        for r in self.results:
            by_status[r.status] = by_status.get(r.status, 0) + 1
        critical_min = min(
            (r.score for r in self.results if r.severity == "CRITICAL"),
            default=1.0,
        )
        return {
            "batch_id":          self.run_id,
            "layer":             self.layer,
            "total_checks":      len(self.results),
            "pass_count":        by_status["PASS"],
            "warn_count":        by_status["WARN"],
            "fail_count":        by_status["FAIL"],
            "critical_min_score": round(critical_min, 4),
            "status":            "FAIL" if by_status["FAIL"] > 0 else "PASS",
        }

# COMMAND ----------
# MAGIC %md ## Execution — Run Checks for the Requested Layer

df = spark.read.format("delta").load(table_path)

df_ref_loaded = None
if ref_table_path:
    df_ref_loaded = spark.read.format("delta").load(ref_table_path)

runner = DQRunner(
    df=df,
    layer=layer,
    table_path=table_path,
    run_id=batch_id,
    dq_path=DQ_PATH,
    df_ref=df_ref_loaded,
    ref_col=ref_column  if ref_column  else None,
    fact_col=fact_column if fact_column else None,
)

layer_upper = layer.upper()
if layer_upper == "BRONZE":
    runner.run_bronze()
elif layer_upper == "SILVER":
    runner.run_silver()
elif layer_upper == "GOLD":
    runner.run_gold()
else:
    raise ValueError(f"[dq] Unknown layer: {layer!r}. Must be Bronze, Silver, or Gold.")

runner.write_scorecard()
runner.evaluate_gate(threshold=CRITICAL_THRESHOLD)

# COMMAND ----------
# MAGIC %md ## Summary

result = runner.summary()
print(f"\n[dq] COMPLETE — {json.dumps(result, indent=2)}")
dbutils.notebook.exit(json.dumps(result))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Usage from Another Notebook
# MAGIC
# MAGIC ```python
# MAGIC # Option A — call this notebook as a child notebook from Bronze/Silver/Gold
# MAGIC result = dbutils.notebook.run(
# MAGIC     "/Repos/financial-pipeline/data_quality/dq_checks",
# MAGIC     timeout_seconds=300,
# MAGIC     arguments={
# MAGIC         "batch_id":          batch_id,
# MAGIC         "layer":             "Silver",
# MAGIC         "table_path":        SILVER_TXN_PATH,
# MAGIC         "storage_account":   storage_account,
# MAGIC         "dq_container":      dq_container,
# MAGIC         "critical_threshold": "0.95",
# MAGIC     }
# MAGIC )
# MAGIC result_dict = json.loads(result)
# MAGIC if result_dict["status"] == "FAIL":
# MAGIC     raise Exception(f"DQ gate failed: {result}")
# MAGIC
# MAGIC # Option B — import the functions directly (same cluster)
# MAGIC # %run ./dq_checks
# MAGIC # runner = DQRunner(df=my_df, layer="Silver", ...).run_silver()
# MAGIC # runner.evaluate_gate().write_scorecard()
# MAGIC ```

# COMMAND ----------
# MAGIC %md
# MAGIC ## Querying the DQ Scorecard
# MAGIC
# MAGIC ```sql
# MAGIC -- Latest run scorecard
# MAGIC SELECT run_id, layer, check_name, check_type, severity,
# MAGIC        score, threshold, status, details, evaluated_at
# MAGIC FROM delta.`abfss://dq@adlsfinpipeline.dfs.core.windows.net/dq_scorecard`
# MAGIC WHERE run_id = '<your_batch_id>'
# MAGIC ORDER BY layer, severity DESC, status DESC;
# MAGIC
# MAGIC -- Score trend over time (CRITICAL checks only)
# MAGIC SELECT layer, check_name,
# MAGIC        DATE(evaluated_at) AS run_date,
# MAGIC        AVG(score)         AS avg_score,
# MAGIC        MIN(score)         AS min_score
# MAGIC FROM delta.`abfss://dq@adlsfinpipeline.dfs.core.windows.net/dq_scorecard`
# MAGIC WHERE severity = 'CRITICAL'
# MAGIC GROUP BY layer, check_name, DATE(evaluated_at)
# MAGIC ORDER BY run_date DESC, layer, check_name;
# MAGIC
# MAGIC -- All failures across all runs
# MAGIC SELECT * FROM delta.`abfss://dq@adlsfinpipeline.dfs.core.windows.net/dq_scorecard`
# MAGIC WHERE status = 'FAIL'
# MAGIC ORDER BY evaluated_at DESC;
# MAGIC ```
