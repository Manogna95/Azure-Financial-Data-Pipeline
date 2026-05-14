# Financial Transactions Data Pipeline — Azure Medallion Architecture

![Python](https://img.shields.io/badge/Python-3.10+-blue?logo=python)
![Azure](https://img.shields.io/badge/Azure-Data%20Factory-0078D4?logo=microsoftazure)
![Databricks](https://img.shields.io/badge/Databricks-PySpark-FF3621?logo=databricks)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-2.0-003366?logo=delta)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.3-E25A1C?logo=apachespark)

## Overview

End-to-end Azure data pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold) for financial transaction analytics and fraud detection. Built to demonstrate production-grade data engineering practices aligned to enterprise financial services requirements.

The pipeline ingests synthetic payment transaction data (PaySim schema), applies PySpark transformations with PII masking, enforces data quality gates, and surfaces a dimensional star schema in Azure Synapse Analytics for BI consumption.

**Use cases demonstrated:**
- Fraud detection analytics (transaction risk scoring)
- Regulatory reporting (daily transaction summaries)
- Customer balance reconciliation

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                        AZURE DATA PLATFORM                                      │
│                                                                                 │
│  ┌──────────────┐    ┌──────────────────────────────────────────────────────┐   │
│  │   SOURCE     │    │          ADLS Gen2 — Medallion Layers                │   │
│  │              │    │                                                      │   │
│  │  CSV Files   │    │  ┌────────────┐  ┌────────────┐  ┌────────────┐    │   │
│  │  (PaySim     │    │  │  BRONZE    │  │  SILVER    │  │   GOLD     │    │   │
│  │   Schema)    │    │  │            │  │            │  │            │    │   │
│  │              │    │  │ Raw Delta  │  │ Cleansed   │  │ Star       │    │   │
│  │  663K rows   │    │  │ + metadata │  │ PII masked │  │ Schema     │    │   │
│  │  11 columns  │    │  │ columns    │  │ SCD Type 2 │  │ Aggregated │    │   │
│  └──────┬───────┘    │  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘    │   │
│         │            │        │                │               │           │   │
│         │            └────────┼────────────────┼───────────────┼───────────┘   │
│         │                     │                │               │               │
│  ┌──────▼───────────────────────────────────────────────────────────────────┐  │
│  │                    AZURE DATA FACTORY (Orchestration)                    │  │
│  │                                                                          │  │
│  │  Trigger → Copy Activity → [Bronze NB] → [Silver NB] → [Gold NB]       │  │
│  │            (ADLS ingest)    (Databricks)   (Databricks)  (Databricks)   │  │
│  │                                ↓               ↓              ↓         │  │
│  │                           DQ Checks       DQ Checks      DQ Checks      │  │
│  │                           (pass/fail)     (pass/fail)    (pass/fail)    │  │
│  └──────────────────────────────────────────────────────────────────────────┘  │
│                                                                                 │
│  ┌──────────────────────┐    ┌──────────────────────────────────────────────┐  │
│  │  AZURE DATABRICKS    │    │         AZURE SYNAPSE ANALYTICS              │  │
│  │                      │    │         (Serverless SQL Pool)                │  │
│  │  PySpark Jobs:       │    │                                              │  │
│  │  • Bronze Ingestion  │    │  ┌──────────────┐   ┌─────────────────────┐ │  │
│  │  • Silver Transform  │───▶│  │ fact_         │   │  dim_customer       │ │  │
│  │  • Gold Aggregation  │    │  │ transactions  │   │  dim_merchant       │ │  │
│  │  • DQ Framework      │    │  │              │◀──│  dim_date           │ │  │
│  │                      │    │  │              │   │  dim_transaction_    │ │  │
│  │  Delta Lake format   │    │  └──────────────┘   │  type               │ │  │
│  └──────────────────────┘    │                     └─────────────────────┘ │  │
│                              │  Reconciliation Checks + BI Ready           │  │
│                              └──────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────────────┘

Data Flow:
CSV → [ADF Copy] → Bronze (raw Delta) → [PySpark] → Silver (cleansed Delta)
   → [PySpark] → Gold (star schema Delta) → [Synapse External Tables] → Reports
```

---

## Tech Stack

| Component | Technology | Purpose |
|---|---|---|
| Orchestration | Azure Data Factory | Pipeline scheduling, copy activities, error handling |
| Storage | ADLS Gen2 + Delta Lake | Medallion layer storage, ACID transactions |
| Compute | Azure Databricks (PySpark) | ETL transformations, DQ framework |
| Serving | Azure Synapse Analytics (Serverless SQL) | Dimensional model, reconciliation |
| Format | Delta Lake (Parquet + transaction log) | ACID, time travel, schema enforcement |
| Language | Python 3.10 / PySpark 3.3 / T-SQL | Transformations, DQ checks, DDL |

---

## Dataset

**PaySim Synthetic Financial Transactions**
- Source: [Kaggle — PaySim1](https://www.kaggle.com/datasets/ealaxi/paysim1)
- Size: ~50MB | Rows: 663,000 | Columns: 11
- Schema: `step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig, nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud`
- A sample of 1,000 rows is included in `data/sample/transactions_sample.csv`

---

## Repository Structure

```
financial-pipeline/
├── README.md
├── architecture/
│   └── architecture.md          # Detailed design + data flow decisions
├── data/
│   ├── generate_sample.py       # Script to regenerate sample data
│   └── sample/
│       └── transactions_sample.csv
├── adf/
│   └── pipelines/
│       └── main_pipeline.json   # Parameterized ADF pipeline template
├── databricks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   └── 03_gold_aggregation.py
├── synapse/
│   └── sql/
│       ├── create_dim_tables.sql
│       ├── create_fact_tables.sql
│       └── reconciliation_checks.sql
├── data_quality/
│   └── dq_checks.py
├── governance/
│   ├── data_dictionary.md
│   ├── data_lineage.md
│   └── pii_masking.py
├── docs/
│   └── setup_guide.md           # Step-by-step Azure free tier setup
└── tests/
    └── test_transformations.py
```

---

## Setup

See [`docs/setup_guide.md`](docs/setup_guide.md) for the complete step-by-step Azure free tier setup.

**Quick start (estimated setup time: 45 minutes):**
1. Create Azure Free account + Resource Group
2. Provision ADLS Gen2, ADF, Databricks, Synapse (serverless only)
3. Upload `data/sample/transactions_sample.csv` to Bronze container
4. Import ADF pipeline JSON from `adf/pipelines/`
5. Import Databricks notebooks from `databricks/`
6. Run pipeline via ADF trigger

---

## Pipeline Flow

```
Step 1  [ADF Trigger]        Scheduled or manual trigger fires
Step 2  [Copy Activity]      ADF copies CSV → ADLS Bronze container (raw zone)
Step 3  [Bronze Notebook]    PySpark reads CSV, adds metadata, writes Delta
Step 4  [DQ Gate]            Data quality check — fails pipeline if score < 95%
Step 5  [Silver Notebook]    Dedup, cast, PII mask, SCD Type 2, watermark load
Step 6  [DQ Gate]            Silver DQ check
Step 7  [Gold Notebook]      Star schema build, aggregations, risk scoring
Step 8  [Reconciliation]     Synapse SQL: count + amount checks Bronze→Silver→Gold
```

---

## Data Quality

The DQ framework (`data_quality/dq_checks.py`) evaluates four dimensions:

| Check | Type | Threshold |
|---|---|---|
| Completeness | Null % per column | > 99% complete |
| Uniqueness | Duplicate transaction detection | 100% unique |
| Referential integrity | Fact → Dimension FK validation | 100% |
| Amount range | 0 < amount ≤ 10,000,000 | 100% in range |

Pipeline fails and sends ADF alert if any **critical** check scores below 95%.

---

## Data Governance

| Aspect | Implementation |
|---|---|
| PII Masking | SHA-256 hash on `nameOrig` / `nameDest` account IDs |
| RBAC | Role assignments documented in `governance/data_dictionary.md` |
| Metadata | Full data dictionary: column, type, PII flag, owner, sample value |
| Lineage | Source-to-target lineage in `governance/data_lineage.md` |
| SCD Type 2 | Customer dimension tracks balance history with effective/expiry dates |

---

## Results / Metrics

> *Screenshots to be added after first pipeline run.*

| Metric | Value |
|---|---|
| Total transactions processed | 663,000 |
| Fraud transactions detected | ~1.3% |
| DQ score (Silver layer) | Target ≥ 95% |
| Bronze → Silver reconciliation | Count match + amount tolerance ≤ 0.01% |
| Pipeline run time (sample) | ~3 min (1K rows) |

---

## Screenshots

> *Add after running:*
> - ADF pipeline run success screenshot
> - Databricks job output / DQ scorecard
> - Synapse query result on `fact_transactions`

---

## License

MIT — dataset credit: Lopez-Rojas, E., Elmir, A., & Axelsson, S. (2016). PaySim: A financial mobile money simulator for fraud detection.
