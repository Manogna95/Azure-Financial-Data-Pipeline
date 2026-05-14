# Data Lineage — Financial Transactions Pipeline

**Last Updated:** 2026-05-14
**Pipeline:** pl_financial_transactions

---

## End-to-End Lineage Overview

```
Source CSV
(PaySim schema)
     │
     │  ADF Copy Activity
     │  (no transformation — exact byte copy)
     ▼
Bronze Delta Table
(raw_transactions)
     │
     │  01_bronze_ingestion.py
     │  Adds: ingestion_timestamp, source_file_name, batch_id
     │  Writes: Delta format, date-partitioned
     ▼
Silver Delta Table
(transactions + dim_customer SCD2)
     │
     │  02_silver_transformation.py
     │  Transforms: type cast, dedup, null drop, PII mask, SCD2 merge
     │  Adds: transaction_id, account hashes, dq_pass_flag, silver_processed_at
     ▼
Gold Delta Tables
(fact_transactions, dim_*, aggregations)
     │
     │  03_gold_aggregation.py
     │  Builds: star schema, surrogate keys, risk scores, daily aggregates
     ▼
Synapse External Tables
(serverless SQL pool views over Gold Delta)
     │
     ▼
BI / Reporting
(Power BI, ad-hoc SQL queries)
```

---

## Column-Level Lineage

### fact_transactions

| Target Column | Source Layer | Source Column | Transformation |
|---|---|---|---|
| transaction_key | Derived | — | ROW_NUMBER() over (ORDER BY step, nameOrig) |
| customer_key | Silver dim_customer | customer_key | Lookup join on account_id_orig_hash |
| merchant_key | Silver dim_merchant | merchant_key | Lookup join on account_id_dest_hash |
| date_key | Derived | step | step cast to YYYYMMDDHH integer |
| transaction_type_key | Gold dim_transaction_type | transaction_type_key | Lookup join on type_name |
| amount | Silver transactions | amount | Direct carry |
| old_balance_orig | Silver transactions | old_balance_orig | Direct carry |
| new_balance_orig | Silver transactions | new_balance_orig | Direct carry |
| old_balance_dest | Silver transactions | old_balance_dest | Direct carry |
| new_balance_dest | Silver transactions | new_balance_dest | Direct carry |
| is_fraud | Silver transactions | is_fraud | Direct carry |
| is_flagged_fraud | Silver transactions | is_flagged_fraud | Direct carry |
| risk_score | Derived | is_fraud, is_flagged_fraud, amount, type | Weighted formula (see below) |
| dq_pass_flag | Silver transactions | dq_pass_flag | Direct carry |
| batch_id | Silver transactions | batch_id | Direct carry |
| ingestion_timestamp | Silver transactions | ingestion_timestamp | Direct carry |

**Risk score formula:**
```
risk_score = (
    (is_fraud * 0.50) +
    (is_flagged_fraud * 0.30) +
    (CASE WHEN type IN ('CASH_OUT','TRANSFER') THEN 0.10 ELSE 0.0 END) +
    (CASE WHEN amount > 200000 THEN 0.10 ELSE 0.0 END)
)
```

---

### Silver transactions ← Bronze raw_transactions

| Silver Column | Bronze Column | Transformation |
|---|---|---|
| transaction_id | nameOrig, step, amount | SHA-256(nameOrig \|\| step \|\| amount) |
| step | step | Cast to INT |
| type | type | UPPER(TRIM()) |
| amount | amount | Cast to DECIMAL(18,2); validated > 0 |
| account_id_orig_hash | nameOrig | SHA-256(nameOrig) — PII masked |
| old_balance_orig | oldbalanceOrg | Cast to DECIMAL(18,2) |
| new_balance_orig | newbalanceOrig | Cast to DECIMAL(18,2) |
| account_id_dest_hash | nameDest | SHA-256(nameDest) — PII masked |
| old_balance_dest | oldbalanceDest | Cast to DECIMAL(18,2) |
| new_balance_dest | newbalanceDest | Cast to DECIMAL(18,2) |
| is_fraud | isFraud | Cast to BOOLEAN |
| is_flagged_fraud | isFlaggedFraud | Cast to BOOLEAN |
| dq_pass_flag | — | Derived from DQ check results |
| ingestion_timestamp | ingestion_timestamp | Direct carry |
| silver_processed_at | — | current_timestamp() |
| batch_id | batch_id | Direct carry |

---

### Bronze raw_transactions ← Source CSV

| Bronze Column | CSV Column | Transformation |
|---|---|---|
| step | step | Direct load (raw) |
| type | type | Direct load (raw) |
| amount | amount | Direct load (raw) |
| nameOrig | nameOrig | Direct load (raw) |
| oldbalanceOrg | oldbalanceOrg | Direct load (raw) |
| newbalanceOrig | newbalanceOrig | Direct load (raw) |
| nameDest | nameDest | Direct load (raw) |
| oldbalanceDest | oldbalanceDest | Direct load (raw) |
| newbalanceDest | newbalanceDest | Direct load (raw) |
| isFraud | isFraud | Direct load (raw) |
| isFlaggedFraud | isFlaggedFraud | Direct load (raw) |
| ingestion_timestamp | — | current_timestamp() at Bronze write |
| source_file_name | — | ADF parameter: p_source_file |
| batch_id | — | ADF parameter: pipeline run ID |

---

## PII Data Flow

```
nameOrig (PLAIN TEXT)                nameDest (PLAIN TEXT)
      │                                      │
      │  SHA-256 hash                        │  SHA-256 hash
      │  (Silver layer, 02_silver_*.py)      │  (Silver layer)
      ▼                                      ▼
account_id_orig_hash (HASHED)    account_id_dest_hash (HASHED)
      │                                      │
      │  Used as join key                    │  Used as join key
      ▼                                      ▼
  dim_customer.account_id_hash      dim_merchant.merchant_id_hash
      │                                      │
      └──────────────┬───────────────────────┘
                     │  Surrogate keys only
                     ▼
              fact_transactions
              (customer_key, merchant_key — no PII)

Bronze layer retains nameOrig / nameDest in raw form.
Bronze container ACL: restricted to grp-de-admin only.
Silver layer onward: no plaintext PII exists.
```

---

## Reconciliation Checkpoints

| Checkpoint | From | To | Check | Tolerance |
|---|---|---|---|---|
| RC-01 | Source CSV | Bronze | Row count match | 0 rows dropped |
| RC-02 | Bronze | Silver | Row count (dedup expected) | ≥ 99.9% retained |
| RC-03 | Bronze | Silver | SUM(amount) match | ≤ 0.01% variance |
| RC-04 | Silver | Gold fact | Row count match | 100% (no further drops) |
| RC-05 | Silver | Gold fact | SUM(amount) match | ≤ 0.01% variance |

All reconciliation results are persisted to `dq_scorecard` Delta table and queryable in Synapse.

---

## Transformation Dependencies

```
CSV file
  └── 01_bronze_ingestion.py
        └── 02_silver_transformation.py
              ├── dq_checks.py (invoked inline)
              └── pii_masking.py (imported as module)
                    └── 03_gold_aggregation.py
                          └── dq_checks.py (invoked inline)
                                └── Synapse reconciliation_checks.sql
```
