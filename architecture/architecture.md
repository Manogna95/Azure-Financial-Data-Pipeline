# Architecture — Financial Transactions Data Pipeline

## 1. Design Goals

| Goal | Decision |
|---|---|
| Minimize Azure credit consumption | Serverless Synapse SQL only; Databricks job clusters (auto-terminate) |
| Demonstrate enterprise patterns | Medallion architecture, SCD Type 2, watermarking, DQ gates |
| Portfolio readability | Each layer is a separate, self-contained notebook |
| Reproducibility | Parameterized ADF pipeline; no hardcoded paths |

---

## 2. Layered Storage Design (ADLS Gen2)

```
adls-account/
└── financial-pipeline/          ← filesystem (container)
    ├── bronze/
    │   └── transactions/
    │       └── year=YYYY/month=MM/day=DD/
    │           └── _delta_log/  ← Delta transaction log
    ├── silver/
    │   ├── transactions/        ← cleansed, deduplicated, PII masked
    │   └── dim_customer/        ← SCD Type 2 customer dimension
    ├── gold/
    │   ├── fact_transactions/
    │   ├── dim_customer/
    │   ├── dim_merchant/
    │   ├── dim_date/
    │   └── dim_transaction_type/
    └── dq/
        └── dq_scorecard/        ← DQ results per pipeline run
```

### Layer Responsibilities

**Bronze** — *Land exactly what arrived*
- Raw CSV written as Delta (no transformations)
- Three metadata columns appended: `ingestion_timestamp`, `source_file_name`, `batch_id`
- Record count logged for source-vs-landed reconciliation
- Schema enforcement: fail-fast on schema drift

**Silver** — *Trusted, cleansed, governed*
- Deduplication on `nameOrig + step + amount` composite key
- Null handling: drop rows with null `amount`, `nameOrig`, `nameDest`
- Type casting: `step` → IntegerType, `amount` → DecimalType(18,2)
- PII masking: SHA-256 hash on `nameOrig` and `nameDest`
- SCD Type 2 on `dim_customer`: tracks `oldbalanceOrg → newbalanceOrig` changes
- Watermark: only processes rows with `ingestion_timestamp > last_watermark`
- DQ pass/fail column appended per row

**Gold** — *Business-ready star schema*
- `fact_transactions`: one row per transaction with surrogate FKs
- `dim_customer`: SCD Type 2, current-flag based lookups
- `dim_merchant`: slowly changing (SCD Type 1, merchants don't track history)
- `dim_date`: calendar attributes derived from `step` (step × 1hr from epoch)
- `dim_transaction_type`: static, 5 rows with risk classification
- Aggregations: daily totals, fraud counts, risk score (amount × fraud_weight)

---

## 3. Orchestration (Azure Data Factory)

```
Pipeline: pl_financial_transactions
│
├── Parameters
│   ├── p_batch_date       (string, default: @utcnow())
│   ├── p_source_container (string, default: "landing")
│   └── p_source_file      (string, default: "transactions_sample.csv")
│
├── Activity 1: Copy_CSV_to_Bronze
│   │  Type: Copy Activity
│   │  Source: ADLS Gen2 (landing container, parameterized path)
│   │  Sink: ADLS Gen2 (bronze container, date-partitioned path)
│   └── On failure → Notify_Failure (Web activity → email)
│
├── Activity 2: Run_Bronze_Notebook
│   │  Type: Databricks Notebook
│   │  Notebook: /Repos/financial-pipeline/01_bronze_ingestion
│   │  Parameters: batch_id, source_file, bronze_path
│   └── On failure → Notify_Failure
│
├── Activity 3: Run_Silver_Notebook
│   │  Type: Databricks Notebook
│   │  Notebook: /Repos/financial-pipeline/02_silver_transformation
│   │  Parameters: batch_id, bronze_path, silver_path, watermark_table
│   └── On failure → Notify_Failure
│
├── Activity 4: Run_Gold_Notebook
│   │  Type: Databricks Notebook
│   │  Notebook: /Repos/financial-pipeline/03_gold_aggregation
│   │  Parameters: batch_id, silver_path, gold_path
│   └── On failure → Notify_Failure
│
└── Activity 5: Run_Reconciliation (Lookup Activity → Synapse)
    └── Validates row counts and amount sums across layers
```

---

## 4. Dimensional Model (Star Schema)

```
                    ┌─────────────────────┐
                    │    dim_date         │
                    │─────────────────────│
                    │ date_key (PK)       │
                    │ step                │
                    │ hour_of_day         │
                    │ day_of_week         │
                    │ week_of_year        │
                    │ is_weekend          │
                    └──────────┬──────────┘
                               │
┌──────────────────┐           │           ┌──────────────────────┐
│   dim_customer   │           │           │    dim_merchant      │
│──────────────────│           │           │──────────────────────│
│ customer_key(PK) │           │           │ merchant_key (PK)    │
│ account_id_hash  │           │           │ merchant_id_hash     │
│ balance_before   ├───────────┤           │ merchant_type        │
│ balance_after    │           │           └──────────┬───────────┘
│ effective_date   │    ┌──────▼──────────────────────▼──────────┐
│ expiry_date      │    │           fact_transactions             │
│ is_current       ├────┤────────────────────────────────────────│
└──────────────────┘    │ transaction_key (PK, surrogate)        │
                        │ customer_key (FK)                      │
                        │ merchant_key (FK)                      │
                        │ date_key (FK)                          │
                        │ transaction_type_key (FK)              │
┌──────────────────┐    │ amount                                 │
│ dim_transaction_ │    │ old_balance_orig                       │
│ type             ├────┤ new_balance_orig                       │
│──────────────────│    │ old_balance_dest                       │
│ type_key (PK)    │    │ new_balance_dest                       │
│ type_name        │    │ is_fraud                               │
│ is_high_risk     │    │ is_flagged_fraud                       │
│ description      │    │ dq_pass_flag                           │
└──────────────────┘    │ batch_id                               │
                        │ ingestion_timestamp                    │
                        └────────────────────────────────────────┘
```

---

## 5. Incremental Load Pattern (Watermarking)

```
Pipeline run N:
  1. Read watermark table in Silver:  last_processed_timestamp = T(n-1)
  2. Query Bronze Delta: WHERE ingestion_timestamp > T(n-1)
  3. Process only new records → write to Silver (MERGE / upsert)
  4. Update watermark table: last_processed_timestamp = max(ingestion_timestamp)

Pipeline run N+1:
  1. last_processed_timestamp = T(n)  ← picks up where N left off
  ...

Watermark table schema (Delta):
  pipeline_name | last_processed_timestamp | updated_at | batch_id
```

---

## 6. SCD Type 2 Logic (dim_customer)

When a customer's balance changes between pipeline runs:

```
Existing row:
  account_id_hash | balance_before | balance_after | effective_date | expiry_date | is_current
  HASH_ABC        | 50000.00       | 45000.00      | 2024-01-01     | 9999-12-31  | 1

After pipeline run with new balance 42000.00:
  HASH_ABC        | 50000.00       | 45000.00      | 2024-01-01     | 2024-01-15  | 0  ← closed
  HASH_ABC        | 45000.00       | 42000.00      | 2024-01-15     | 9999-12-31  | 1  ← new current
```

Implementation: PySpark `MERGE INTO` on Silver Delta table using `account_id_hash` as the business key.

---

## 7. Data Quality Gates

Each layer transition has a DQ gate that can halt the pipeline:

```
Bronze → Silver gate:
  - Completeness: amount, nameOrig, nameDest must be non-null ≥ 99%
  - Uniqueness: no duplicate (nameOrig, step, amount) combinations
  - Amount range: 0 < amount ≤ 10,000,000

Silver → Gold gate:
  - Referential integrity: all fact rows resolve to a dimension key
  - Count reconciliation: Silver count ≥ Bronze count × 0.999
  - Amount reconciliation: |Silver sum − Bronze sum| / Bronze sum ≤ 0.0001

Gate result → DQ scorecard Delta table → ADF reads score → fails pipeline if < 0.95
```

---

## 8. Security & Governance

| Control | Implementation |
|---|---|
| PII at rest | `nameOrig`, `nameDest` SHA-256 hashed in Silver layer onward |
| Storage access | ADLS Gen2 hierarchical namespace; RBAC via Azure AD |
| Databricks secrets | Azure Key Vault-backed secret scope (no plaintext credentials) |
| ADF linked service auth | Managed Identity (no service principal secrets in JSON) |
| Data classification | PII flag in data dictionary; Bronze retains originals (restricted ACL) |
| Audit | Delta transaction log provides row-level lineage and time travel |

---

## 9. Cost Profile (Azure Free Tier)

| Service | SKU | Monthly Cost |
|---|---|---|
| ADLS Gen2 | LRS, first 5GB free | $0 |
| Azure Data Factory | First 5 pipeline runs/month free | $0 |
| Azure Databricks | Standard tier — job cluster auto-terminates | ~$2–5 (from $200 credit) |
| Synapse Analytics | Serverless SQL — first 10GB processed/month free | $0 |
| Key Vault | Standard, < 10K operations | $0 |
| **Total** | | **~$0–5/month** |

> Databricks is the only credit-consuming component. Auto-terminate after 20 minutes of inactivity. Use `Standard_DS3_v2` (4-core) for lowest-cost cluster.
