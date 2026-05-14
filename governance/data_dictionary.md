# Data Dictionary — Financial Transactions Pipeline

**Last Updated:** 2026-05-14
**Owner:** Data Engineering
**Source System:** PaySim Synthetic Financial Transaction Simulator

---

## Table of Contents
1. [Bronze — raw_transactions](#bronze--raw_transactions)
2. [Silver — transactions](#silver--transactions)
3. [Silver — dim_customer (SCD2)](#silver--dim_customer-scd-type-2)
4. [Gold — fact_transactions](#gold--fact_transactions)
5. [Gold — dim_customer](#gold--dim_customer)
6. [Gold — dim_merchant](#gold--dim_merchant)
7. [Gold — dim_date](#gold--dim_date)
8. [Gold — dim_transaction_type](#gold--dim_transaction_type)
9. [DQ — dq_scorecard](#dq--dq_scorecard)

---

## Bronze — raw_transactions

Storage path: `adls://financial-pipeline/bronze/transactions/`
Format: Delta Lake | Partition: `year / month / day`
RBAC role required: `Storage Blob Data Reader` (Bronze Reader group)

| Column Name | Data Type | Nullable | PII | Description | Source Column | Sample Value |
|---|---|---|---|---|---|---|
| step | INT | No | No | Unit of time (1 step = 1 hour); range 1–744 | step | 142 |
| type | STRING | No | No | Transaction category | type | CASH_OUT |
| amount | DECIMAL(18,2) | No | No | Transaction amount in local currency | amount | 9839.64 |
| nameOrig | STRING | No | **Yes** | Originating account identifier | nameOrig | C1231006815 |
| oldbalanceOrg | DECIMAL(18,2) | Yes | No | Originating account balance before transaction | oldbalanceOrg | 170136.00 |
| newbalanceOrig | DECIMAL(18,2) | Yes | No | Originating account balance after transaction | newbalanceOrig | 160296.36 |
| nameDest | STRING | No | **Yes** | Destination account identifier | nameDest | C553264065 |
| oldbalanceDest | DECIMAL(18,2) | Yes | No | Destination account balance before transaction | oldbalanceDest | 0.00 |
| newbalanceDest | DECIMAL(18,2) | Yes | No | Destination account balance after transaction | newbalanceDest | 0.00 |
| isFraud | INT | No | No | Ground truth fraud label (1 = fraud, 0 = legitimate) | isFraud | 0 |
| isFlaggedFraud | INT | No | No | System-flagged as suspicious (1 = flagged; only when amount > 200,000) | isFlaggedFraud | 0 |
| ingestion_timestamp | TIMESTAMP | No | No | UTC timestamp when record was landed in Bronze | *derived* | 2024-01-15 08:32:11 |
| source_file_name | STRING | No | No | Name of the source CSV file | *derived* | transactions_sample.csv |
| batch_id | STRING | No | No | ADF pipeline run ID for this batch | *derived* | adf_run_20240115_083200 |

---

## Silver — transactions

Storage path: `adls://financial-pipeline/silver/transactions/`
Format: Delta Lake | Partition: `year / month / day`
RBAC role required: `Storage Blob Data Reader` (Silver Analyst group)

| Column Name | Data Type | Nullable | PII | Description | Transformation | Sample Value |
|---|---|---|---|---|---|---|
| transaction_id | STRING | No | No | SHA-256 hash of (nameOrig + step + amount) as surrogate key | Derived | a3f2c9d1... |
| step | INT | No | No | Hour unit (cast from string) | Type cast | 142 |
| type | STRING | No | No | Transaction category (uppercased, trimmed) | Standardised | CASH_OUT |
| amount | DECIMAL(18,2) | No | No | Transaction amount | Validated: > 0 | 9839.64 |
| account_id_orig_hash | STRING | No | No | SHA-256 of nameOrig — PII masked | PII masked | a1b2c3d4... |
| old_balance_orig | DECIMAL(18,2) | Yes | No | Balance before (orig account) | Retained | 170136.00 |
| new_balance_orig | DECIMAL(18,2) | Yes | No | Balance after (orig account) | Retained | 160296.36 |
| account_id_dest_hash | STRING | No | No | SHA-256 of nameDest — PII masked | PII masked | e5f6a7b8... |
| old_balance_dest | DECIMAL(18,2) | Yes | No | Balance before (dest account) | Retained | 0.00 |
| new_balance_dest | DECIMAL(18,2) | Yes | No | Balance after (dest account) | Retained | 0.00 |
| is_fraud | BOOLEAN | No | No | Fraud label (cast from INT) | Type cast | false |
| is_flagged_fraud | BOOLEAN | No | No | System-flagged label | Type cast | false |
| dq_pass_flag | BOOLEAN | No | No | True if row passed all Silver DQ checks | Derived | true |
| ingestion_timestamp | TIMESTAMP | No | No | Carried from Bronze | Retained | 2024-01-15 08:32:11 |
| silver_processed_at | TIMESTAMP | No | No | UTC timestamp of Silver processing | Derived | 2024-01-15 08:35:44 |
| batch_id | STRING | No | No | ADF pipeline batch identifier | Retained | adf_run_20240115_083200 |

---

## Silver — dim_customer (SCD Type 2)

Storage path: `adls://financial-pipeline/silver/dim_customer/`
Format: Delta Lake

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| customer_key | BIGINT | No | No | Surrogate key (auto-increment) | 10042 |
| account_id_hash | STRING | No | No | SHA-256 of nameOrig | a1b2c3d4e5... |
| balance_before | DECIMAL(18,2) | Yes | No | Balance before last transaction | 170136.00 |
| balance_after | DECIMAL(18,2) | Yes | No | Balance after last transaction | 160296.36 |
| effective_date | DATE | No | No | Date this record version became active | 2024-01-15 |
| expiry_date | DATE | No | No | Date this version was superseded (9999-12-31 = current) | 9999-12-31 |
| is_current | BOOLEAN | No | No | True = active record | true |
| batch_id | STRING | No | No | Batch that created/updated this version | adf_run_20240115_083200 |

---

## Gold — fact_transactions

Storage path: `adls://financial-pipeline/gold/fact_transactions/`
Format: Delta Lake | Partition: `date_key`
RBAC role required: `Storage Blob Data Reader` (Gold Analyst group)

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| transaction_key | BIGINT | No | No | Surrogate PK | 1 |
| customer_key | BIGINT | No | No | FK → dim_customer | 10042 |
| merchant_key | BIGINT | No | No | FK → dim_merchant | 2031 |
| date_key | INT | No | No | FK → dim_date (YYYYMMDDHH format) | 2024011508 |
| transaction_type_key | INT | No | No | FK → dim_transaction_type | 2 |
| amount | DECIMAL(18,2) | No | No | Transaction amount | 9839.64 |
| old_balance_orig | DECIMAL(18,2) | Yes | No | Orig account balance before | 170136.00 |
| new_balance_orig | DECIMAL(18,2) | Yes | No | Orig account balance after | 160296.36 |
| old_balance_dest | DECIMAL(18,2) | Yes | No | Dest account balance before | 0.00 |
| new_balance_dest | DECIMAL(18,2) | Yes | No | Dest account balance after | 0.00 |
| is_fraud | BOOLEAN | No | No | Fraud flag | false |
| is_flagged_fraud | BOOLEAN | No | No | System-flagged | false |
| risk_score | DECIMAL(5,4) | No | No | Computed risk score (0.0–1.0) | 0.0312 |
| dq_pass_flag | BOOLEAN | No | No | DQ status carried from Silver | true |
| batch_id | STRING | No | No | Pipeline batch identifier | adf_run_20240115_083200 |
| ingestion_timestamp | TIMESTAMP | No | No | Original landing timestamp | 2024-01-15 08:32:11 |

---

## Gold — dim_customer

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| customer_key | BIGINT | No | No | Surrogate PK | 10042 |
| account_id_hash | STRING | No | No | SHA-256 masked account ID | a1b2c3d4... |
| current_balance | DECIMAL(18,2) | Yes | No | Most recent balance after | 160296.36 |
| first_seen_date | DATE | No | No | First transaction date | 2024-01-01 |
| last_seen_date | DATE | No | No | Most recent transaction date | 2024-01-15 |
| transaction_count | BIGINT | No | No | Total transactions in dataset | 7 |

---

## Gold — dim_merchant

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| merchant_key | BIGINT | No | No | Surrogate PK | 2031 |
| merchant_id_hash | STRING | No | No | SHA-256 masked merchant ID | e5f6a7b8... |
| merchant_type | STRING | No | No | "MERCHANT" (M-prefix) or "ACCOUNT" (C-prefix) | MERCHANT |
| total_received | DECIMAL(18,2) | Yes | No | Total amount received across all transactions | 450000.00 |
| transaction_count | BIGINT | No | No | Total transactions as destination | 12 |

---

## Gold — dim_date

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| date_key | INT | No | No | YYYYMMDDHH integer key | 2024011508 |
| step | INT | No | No | Original PaySim step value | 142 |
| calendar_datetime | TIMESTAMP | No | No | Derived datetime (step × 1hr from 2024-01-01) | 2024-01-06 22:00:00 |
| hour_of_day | INT | No | No | 0–23 | 8 |
| day_of_week | STRING | No | No | Monday–Sunday | Monday |
| day_of_week_num | INT | No | No | 1=Monday, 7=Sunday | 1 |
| week_of_year | INT | No | No | ISO week number | 3 |
| month_num | INT | No | No | 1–12 | 1 |
| is_weekend | BOOLEAN | No | No | True for Saturday/Sunday | false |
| is_business_hours | BOOLEAN | No | No | True for 09:00–17:00 | false |

---

## Gold — dim_transaction_type

| Column Name | Data Type | Nullable | PII | Description | Sample Value |
|---|---|---|---|---|---|
| transaction_type_key | INT | No | No | Surrogate PK | 2 |
| type_name | STRING | No | No | CASH_IN / CASH_OUT / DEBIT / PAYMENT / TRANSFER | CASH_OUT |
| is_high_risk | BOOLEAN | No | No | True for CASH_OUT and TRANSFER | true |
| description | STRING | No | No | Business definition of transaction type | Cash withdrawal from account |
| regulatory_category | STRING | No | No | AML reporting category | WITHDRAWAL |

---

## DQ — dq_scorecard

Storage path: `adls://financial-pipeline/dq/dq_scorecard/`

| Column Name | Data Type | Description | Sample Value |
|---|---|---|---|
| run_id | STRING | ADF pipeline run ID | adf_run_20240115_083200 |
| layer | STRING | Bronze / Silver / Gold | Silver |
| check_name | STRING | Name of DQ check | completeness_amount |
| check_type | STRING | completeness / uniqueness / referential / range | completeness |
| total_records | BIGINT | Records evaluated | 1000 |
| passing_records | BIGINT | Records that passed | 1000 |
| score | DECIMAL(5,4) | passing / total | 1.0000 |
| threshold | DECIMAL(5,4) | Minimum acceptable score | 0.9500 |
| status | STRING | PASS / FAIL | PASS |
| evaluated_at | TIMESTAMP | When check ran | 2024-01-15 08:36:00 |

---

## RBAC Role Assignments

| Role | Azure AD Group | Access |
|---|---|---|
| Bronze Reader | `grp-de-bronze-read` | Read Bronze layer only |
| Silver Analyst | `grp-de-silver-read` | Read Silver layer |
| Gold Analyst | `grp-bi-gold-read` | Read Gold layer (BI team) |
| Pipeline Operator | `grp-de-pipeline-ops` | ADF trigger, Databricks job run |
| Data Admin | `grp-de-admin` | Full access, key vault, schema changes |
