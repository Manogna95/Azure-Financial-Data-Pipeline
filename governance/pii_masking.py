# Databricks notebook source
# MAGIC %md
# MAGIC # PII Masking Module — Financial Transactions Pipeline
# MAGIC
# MAGIC **Purpose:** Centralized, reusable PII masking library for the medallion pipeline.
# MAGIC Imported via `%run` from Silver and Gold notebooks, or called standalone.
# MAGIC
# MAGIC **Masking strategies available:**
# MAGIC
# MAGIC | Strategy | Output | Reversible | Use case |
# MAGIC |---|---|---|---|
# MAGIC | `hash_sha256` | 64-char hex | No | Account IDs, stable join keys |
# MAGIC | `hash_sha256_truncated` | 16-char hex prefix | No | Short display identifiers |
# MAGIC | `mask_fixed` | `****` | No | Passwords, full redaction |
# MAGIC | `mask_partial` | `C*****1815` | No | Partial account display |
# MAGIC | `tokenize` | Deterministic token `TKN-<8hex>` | No | Consistent pseudonym |
# MAGIC | `redact` | `[REDACTED]` literal | No | Audit logs, debug output |
# MAGIC | `format_preserving` | Same length, different chars | No | Schema-constrained fields |
# MAGIC
# MAGIC **PII inventory for this pipeline (PaySim schema):**
# MAGIC
# MAGIC | Column | Classification | Strategy applied | Layer |
# MAGIC |---|---|---|---|
# MAGIC | `nameOrig` | Account identifier (PII) | `hash_sha256` | Bronze → Silver boundary |
# MAGIC | `nameDest` | Account identifier (PII) | `hash_sha256` | Bronze → Silver boundary |
# MAGIC
# MAGIC **Design principles:**
# MAGIC - Bronze retains raw PII (restricted ACL: `grp-de-admin` only)
# MAGIC - Silver onward: no plaintext PII — only hashes exist
# MAGIC - SHA-256 is deterministic: masked values can still be used as join keys
# MAGIC - All masking operations logged to the PII audit log Delta table
# MAGIC - Salt support: optional HMAC-SHA256 to prevent rainbow table attacks

# COMMAND ----------

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------
# MAGIC %md ## 1 — Strategy Enum and Configuration

class MaskingStrategy(str, Enum):
    HASH_SHA256            = "hash_sha256"
    HASH_SHA256_TRUNCATED  = "hash_sha256_truncated"
    MASK_FIXED             = "mask_fixed"
    MASK_PARTIAL           = "mask_partial"
    TOKENIZE               = "tokenize"
    REDACT                 = "redact"
    FORMAT_PRESERVING      = "format_preserving"
    PASSTHROUGH            = "passthrough"   # no masking — for non-PII columns


@dataclass(frozen=True)
class PIIColumnConfig:
    """Defines how a single column should be masked."""
    column_name:      str
    strategy:         MaskingStrategy
    output_col_name:  str             # name of the masked output column
    drop_original:    bool = True     # whether to drop the source column after masking
    salt_secret_key:  Optional[str]   = None  # Key Vault secret name for HMAC salt
    partial_show_first: int = 1       # for mask_partial: chars to reveal at start
    partial_show_last:  int = 4       # for mask_partial: chars to reveal at end
    description:      str = ""


# ---------------------------------------------------------------------------
# Default PII configuration for the financial transactions pipeline
# ---------------------------------------------------------------------------
PAYSIM_PII_CONFIG: List[PIIColumnConfig] = [
    PIIColumnConfig(
        column_name     = "nameOrig",
        strategy        = MaskingStrategy.HASH_SHA256,
        output_col_name = "account_id_orig_hash",
        drop_original   = True,
        description     = "Originating account identifier — SHA-256 hashed for privacy",
    ),
    PIIColumnConfig(
        column_name     = "nameDest",
        strategy        = MaskingStrategy.HASH_SHA256,
        output_col_name = "account_id_dest_hash",
        drop_original   = True,
        description     = "Destination account identifier — SHA-256 hashed for privacy",
    ),
]

# COMMAND ----------
# MAGIC %md ## 2 — Core Masking Functions (UDFs)

def _make_sha256_udf(salt: Optional[str] = None):
    """Returns a UDF that SHA-256 hashes a string value.
    If salt is provided, uses HMAC-SHA256 to prevent rainbow table attacks."""
    if salt:
        _salt = salt.encode("utf-8")
        def _hmac_hash(val: Optional[str]) -> Optional[str]:
            if val is None:
                return None
            return hmac.new(_salt, val.encode("utf-8"), hashlib.sha256).hexdigest()
        return F.udf(_hmac_hash, StringType())
    else:
        def _plain_hash(val: Optional[str]) -> Optional[str]:
            if val is None:
                return None
            return hashlib.sha256(val.encode("utf-8")).hexdigest()
        return F.udf(_plain_hash, StringType())


def _make_sha256_truncated_udf(length: int = 16, salt: Optional[str] = None):
    """SHA-256 hash truncated to `length` hex characters (for compact display IDs)."""
    base_udf = _make_sha256_udf(salt)
    return F.udf(
        lambda val: base_udf.func(val)[:length] if val else None,
        StringType()
    )


def _make_tokenize_udf(salt: Optional[str] = None):
    """Deterministic pseudonym token: TKN-<8 hex chars>.
    Uses SHA-256 of (salt + value) so the same input always produces the same token."""
    _salt_prefix = (salt or "FIN_PIPE_TOKEN_SALT_v1")

    def _tokenize(val: Optional[str]) -> Optional[str]:
        if val is None:
            return None
        digest = hashlib.sha256(f"{_salt_prefix}|{val}".encode("utf-8")).hexdigest()
        return f"TKN-{digest[:8].upper()}"

    return F.udf(_tokenize, StringType())


def _make_partial_mask_udf(show_first: int = 1, show_last: int = 4, mask_char: str = "*"):
    """Partial masking: keep first N and last M characters, replace middle with mask_char.
    Example: nameOrig='C1231006815'  →  'C*****6815'"""
    def _mask(val: Optional[str]) -> Optional[str]:
        if val is None:
            return None
        n = len(val)
        if n <= show_first + show_last:
            return mask_char * n   # too short to partially reveal
        hidden_len = n - show_first - show_last
        return val[:show_first] + (mask_char * hidden_len) + val[n - show_last:]

    return F.udf(_mask, StringType())


def _make_format_preserving_udf(salt: Optional[str] = None):
    """Format-preserving masking: output has same length as input,
    digits replaced with different digits, letters with letters.
    Useful for fields with length constraints (e.g. account numbers).
    NOTE: This is a simplified FPE — not cryptographically equivalent to AES-FFX."""
    _salt_prefix = salt or "FIN_PIPE_FPE_v1"

    def _fpe(val: Optional[str]) -> Optional[str]:
        if val is None:
            return None
        digest = hashlib.sha256(f"{_salt_prefix}|{val}".encode("utf-8")).digest()
        result = []
        for i, ch in enumerate(val):
            byte = digest[i % len(digest)]
            if ch.isdigit():
                result.append(str(byte % 10))
            elif ch.isupper():
                result.append(chr(ord('A') + (byte % 26)))
            elif ch.islower():
                result.append(chr(ord('a') + (byte % 26)))
            else:
                result.append(ch)   # preserve non-alphanumeric (hyphens, spaces)
        return "".join(result)

    return F.udf(_fpe, StringType())


# COMMAND ----------
# MAGIC %md ## 3 — PIIMasker Class

class PIIMasker:
    """
    Applies PII masking to a DataFrame according to a list of PIIColumnConfig rules.

    Usage:
        masker = PIIMasker(config=PAYSIM_PII_CONFIG, batch_id="adf_run_...", layer="Silver")
        df_masked = masker.apply(df_raw)
        masker.write_audit_log(audit_path)
    """

    def __init__(
        self,
        config:    List[PIIColumnConfig],
        batch_id:  str,
        layer:     str,
        salt_map:  Optional[Dict[str, str]] = None,
    ):
        """
        config:   list of PIIColumnConfig rules to apply
        batch_id: ADF pipeline run ID (for audit log)
        layer:    medallion layer name (for audit log)
        salt_map: optional dict of {secret_key_name: secret_value} for HMAC salts
                  In production, load from dbutils.secrets.get()
        """
        self.config   = config
        self.batch_id = batch_id
        self.layer    = layer
        self.salt_map = salt_map or {}
        self._audit:  List[dict] = []

    def _get_salt(self, cfg: PIIColumnConfig) -> Optional[str]:
        if cfg.salt_secret_key:
            return self.salt_map.get(cfg.salt_secret_key)
        return None

    def _build_udf(self, cfg: PIIColumnConfig):
        """Factory: returns the right UDF for the configured strategy."""
        salt = self._get_salt(cfg)
        strategy = cfg.strategy

        if strategy == MaskingStrategy.HASH_SHA256:
            return _make_sha256_udf(salt)
        elif strategy == MaskingStrategy.HASH_SHA256_TRUNCATED:
            return _make_sha256_truncated_udf(salt=salt)
        elif strategy == MaskingStrategy.MASK_FIXED:
            return F.udf(lambda v: "****" if v else None, StringType())
        elif strategy == MaskingStrategy.MASK_PARTIAL:
            return _make_partial_mask_udf(
                show_first=cfg.partial_show_first,
                show_last=cfg.partial_show_last,
            )
        elif strategy == MaskingStrategy.TOKENIZE:
            return _make_tokenize_udf(salt)
        elif strategy == MaskingStrategy.REDACT:
            return F.udf(lambda v: "[REDACTED]" if v else None, StringType())
        elif strategy == MaskingStrategy.FORMAT_PRESERVING:
            return _make_format_preserving_udf(salt)
        elif strategy == MaskingStrategy.PASSTHROUGH:
            return F.udf(lambda v: v, StringType())
        else:
            raise ValueError(f"Unknown masking strategy: {strategy!r}")

    def apply(self, df: DataFrame) -> DataFrame:
        """
        Applies all configured PII masking rules to the DataFrame.
        Columns with drop_original=True are removed after masking.
        Columns not present in the DataFrame are skipped (logged as warning).
        """
        existing_cols = set(df.columns)
        for cfg in self.config:
            if cfg.column_name not in existing_cols:
                print(f"[pii] SKIP  '{cfg.column_name}' — not in DataFrame columns")
                self._audit.append({
                    "batch_id":     self.batch_id,
                    "layer":        self.layer,
                    "column_name":  cfg.column_name,
                    "strategy":     cfg.strategy,
                    "output_col":   cfg.output_col_name,
                    "status":       "SKIPPED",
                    "reason":       "Column not found in DataFrame",
                })
                continue

            masking_udf = self._build_udf(cfg)
            df = df.withColumn(cfg.output_col_name, masking_udf(F.col(cfg.column_name)))

            if cfg.drop_original and cfg.column_name != cfg.output_col_name:
                df = df.drop(cfg.column_name)

            self._audit.append({
                "batch_id":     self.batch_id,
                "layer":        self.layer,
                "column_name":  cfg.column_name,
                "strategy":     cfg.strategy,
                "output_col":   cfg.output_col_name,
                "status":       "APPLIED",
                "reason":       "",
            })
            print(
                f"[pii] MASKED '{cfg.column_name}' → '{cfg.output_col_name}'  "
                f"strategy={cfg.strategy}  drop_original={cfg.drop_original}"
            )

        return df

    def verify_no_pii(self, df: DataFrame) -> bool:
        """
        Post-masking verification: asserts none of the original PII column names
        exist in the DataFrame. Raises AssertionError if any are found.
        Used as a safety gate before writing to Silver or Gold.
        """
        pii_columns_to_drop = {
            cfg.column_name for cfg in self.config if cfg.drop_original
        }
        remaining = pii_columns_to_drop & set(df.columns)
        if remaining:
            raise AssertionError(
                f"[pii] PII VERIFICATION FAILED: columns {remaining} "
                f"still present in DataFrame after masking. "
                f"These must not be written to Silver or Gold layers."
            )
        print(f"[pii] Verification PASSED — no plaintext PII columns in output DataFrame.")
        return True

    def non_null_rate(self, df: DataFrame, col_name: str) -> float:
        """Returns the fraction of non-null values in a masked output column.
        A low rate suggests the source column was mostly null (masking worked but source had issues)."""
        total   = df.count()
        non_null = df.filter(F.col(col_name).isNotNull()).count()
        return non_null / total if total > 0 else 0.0

    def write_audit_log(self, audit_delta_path: str) -> None:
        """Persists the masking audit trail to a Delta table.
        Records what was masked, when, by which strategy, and in which pipeline batch."""
        if not self._audit:
            print("[pii] No audit records to write.")
            return

        from datetime import datetime, timezone
        ts = datetime.now(timezone.utc).isoformat()
        rows = [{**rec, "evaluated_at": ts} for rec in self._audit]

        (
            spark.createDataFrame(rows)
            .write
            .format("delta")
            .mode("append")
            .save(audit_delta_path)
        )
        print(f"[pii] Audit log written — {len(rows)} records → {audit_delta_path}")

    def summary(self) -> dict:
        applied  = sum(1 for r in self._audit if r["status"] == "APPLIED")
        skipped  = sum(1 for r in self._audit if r["status"] == "SKIPPED")
        return {
            "batch_id":       self.batch_id,
            "layer":          self.layer,
            "rules_applied":  applied,
            "rules_skipped":  skipped,
            "total_rules":    len(self._audit),
        }


# COMMAND ----------
# MAGIC %md ## 4 — Convenience Wrappers

def mask_paysim_dataframe(
    df:        DataFrame,
    batch_id:  str,
    layer:     str = "Silver",
    audit_path: Optional[str] = None,
    salt_map:  Optional[Dict[str, str]] = None,
) -> DataFrame:
    """
    One-call wrapper: applies the full PaySim PII masking config and optionally
    writes the audit log. Verifies no PII columns remain after masking.

    Example:
        df_masked = mask_paysim_dataframe(
            df=df_bronze,
            batch_id=batch_id,
            layer="Silver",
            audit_path="abfss://dq@adlsfinpipeline.dfs.core.windows.net/pii_audit_log",
        )
    """
    masker = PIIMasker(
        config=PAYSIM_PII_CONFIG,
        batch_id=batch_id,
        layer=layer,
        salt_map=salt_map,
    )
    df_masked = masker.apply(df)
    masker.verify_no_pii(df_masked)

    if audit_path:
        masker.write_audit_log(audit_path)

    return df_masked


def preview_masking(df: DataFrame, n_rows: int = 5) -> None:
    """
    Shows a side-by-side preview of original vs masked values for PII columns.
    FOR DEVELOPMENT USE ONLY — never call this in production notebooks
    as it prints raw PII values to the notebook output.
    """
    pii_cols = [cfg.column_name for cfg in PAYSIM_PII_CONFIG if cfg.column_name in df.columns]
    if not pii_cols:
        print("[pii] No PII columns found in DataFrame.")
        return

    masker = PIIMasker(config=PAYSIM_PII_CONFIG, batch_id="PREVIEW", layer="DEV")
    df_masked = masker.apply(df)

    output_cols = [cfg.output_col_name for cfg in PAYSIM_PII_CONFIG if cfg.column_name in df.columns]
    preview_cols = pii_cols + output_cols

    print(f"[pii] ⚠  DEVELOPMENT PREVIEW — contains raw PII values. Do not use in production.")
    df_masked.select(preview_cols).show(n_rows, truncate=False)


# COMMAND ----------
# MAGIC %md ## 5 — Standalone Execution (when run as a notebook, not imported)

if __name__ == "__main__" or "dbutils" in dir():

    import json

    dbutils.widgets.text("batch_id",       "", "Batch ID")
    dbutils.widgets.text("source_path",    "", "Source Delta path to mask")
    dbutils.widgets.text("output_path",    "", "Output path for masked Delta")
    dbutils.widgets.text("storage_account","adlsfinpipeline", "ADLS storage account")
    dbutils.widgets.text("audit_path",     "", "Optional DQ audit log path")

    nb_batch_id      = dbutils.widgets.get("batch_id")
    nb_source_path   = dbutils.widgets.get("source_path")
    nb_output_path   = dbutils.widgets.get("output_path")
    nb_storage_acct  = dbutils.widgets.get("storage_account")
    nb_audit_path    = dbutils.widgets.get("audit_path") or None

    if nb_source_path and nb_output_path:
        print(f"[pii] Standalone mode: masking {nb_source_path} → {nb_output_path}")
        df_in = spark.read.format("delta").load(nb_source_path)

        df_out = mask_paysim_dataframe(
            df        = df_in,
            batch_id  = nb_batch_id,
            layer     = "Silver",
            audit_path = nb_audit_path,
        )

        (
            df_out.write
            .format("delta")
            .mode("overwrite")
            .save(nb_output_path)
        )

        masker_final = PIIMasker(config=PAYSIM_PII_CONFIG, batch_id=nb_batch_id, layer="Silver")
        masker_final.apply(df_in)
        result = masker_final.summary()
        result["status"] = "SUCCESS"

        print(f"[pii] COMPLETE — {json.dumps(result, indent=2)}")
        dbutils.notebook.exit(json.dumps(result))
    else:
        print("[pii] No source/output paths provided — module imported successfully.")
        print("[pii] Available exports: PIIMasker, mask_paysim_dataframe, PAYSIM_PII_CONFIG")

# COMMAND ----------
# MAGIC %md
# MAGIC ## RBAC Notes
# MAGIC
# MAGIC The PII masking boundary is enforced by both code and storage-level RBAC:
# MAGIC
# MAGIC | Layer | Container ACL | Groups with access | PII present? |
# MAGIC |---|---|---|---|
# MAGIC | Landing (CSV) | Private | `grp-de-admin`, `grp-de-pipeline-ops` | Yes (source data) |
# MAGIC | Bronze (Delta) | Private | `grp-de-admin` only | Yes (raw, restricted) |
# MAGIC | Silver (Delta) | Private | `grp-de-admin`, `grp-de-silver-read` | No — hashed only |
# MAGIC | Gold (Delta) | Private | `grp-de-admin`, `grp-bi-gold-read` | No — surrogate keys |
# MAGIC | Synapse views | External table | `grp-bi-gold-read` (db_datareader) | No |
# MAGIC
# MAGIC The Bronze container must have an Azure RBAC assignment explicitly
# MAGIC denying `grp-de-silver-read` and `grp-bi-gold-read` — not just omitting them,
# MAGIC since inherited permissions could grant access.
# MAGIC
# MAGIC Set this in: Azure Portal → Storage account → Containers → bronze →
# MAGIC Access Control (IAM) → Deny assignment → add both groups.
