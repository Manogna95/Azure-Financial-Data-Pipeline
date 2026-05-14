# Azure Free Tier Setup Guide

**Estimated setup time:** 45–60 minutes
**Estimated monthly cost:** $0–$5 (from $200 free credit)

---

## Prerequisites

- Microsoft account (personal or work — free to create)
- Phone number for identity verification
- Credit card for free account activation (not charged unless you upgrade)

---

## Step 0 — Activate Azure Free Account

1. Go to [azure.microsoft.com/free](https://azure.microsoft.com/free)
2. Click **Start free**
3. Sign in with your Microsoft account
4. Complete identity verification (phone + credit card)
5. You receive:
   - **$200 USD free credits** for 30 days
   - **12 months free** on select services (ADLS Gen2, ADF — limited tiers)
   - **Always free** services (Synapse Serverless SQL up to 10GB/month)

> **Important:** This project is designed to use < $5 of credits in total. Databricks is the only billable component.

---

## Step 1 — Create Resource Group

All Azure resources for this project live in one Resource Group.

1. In the Azure Portal, search **Resource Groups** → **Create**
2. Settings:
   - **Subscription:** Azure subscription 1 (your free subscription)
   - **Resource group name:** `rg-financial-pipeline`
   - **Region:** `Canada Central` (closest to TD Bank's operations; low latency for your demo)
3. Click **Review + Create** → **Create**

> **Cost:** Resource Groups are free — they are just logical containers.

---

## Step 2 — Create ADLS Gen2 Storage Account

1. Search **Storage accounts** → **Create**
2. **Basics tab:**
   - **Resource group:** `rg-financial-pipeline`
   - **Storage account name:** `adlsfinpipeline` *(must be globally unique; add random suffix if taken)*
   - **Region:** `Canada Central`
   - **Performance:** Standard
   - **Redundancy:** Locally-redundant storage (LRS) — cheapest
3. **Advanced tab:**
   - Enable **Hierarchical namespace** → **Enabled** ← *This makes it ADLS Gen2*
4. Click **Review + Create** → **Create**
5. After creation, go to the storage account → **Containers** → **+ Container** and create:
   - `landing` (access level: Private)
   - `bronze` (access level: Private)
   - `silver` (access level: Private)
   - `gold` (access level: Private)
   - `dq` (access level: Private)

> **Cost:** First 5GB LRS is **free for 12 months**. This project uses < 500MB total.

---

## Step 3 — Upload Sample Data

1. In the storage account, go to **Containers** → **landing**
2. Click **Upload** → select `data/sample/transactions_sample.csv`
3. Upload to path: `landing/transactions/transactions_sample.csv`

---

## Step 4 — Create Azure Data Factory

1. Search **Data factories** → **Create**
2. Settings:
   - **Resource group:** `rg-financial-pipeline`
   - **Name:** `adf-financial-pipeline`
   - **Region:** `Canada Central`
   - **Version:** V2
3. Click **Review + Create** → **Create**
4. After creation, click **Launch Studio**
5. In ADF Studio → **Manage** → **Linked Services** → **+ New**:
   - Create linked service to your ADLS Gen2 account (use **Managed Identity** authentication)
6. Go to **Author** → **Pipelines** → import `adf/pipelines/main_pipeline.json` via **Import from ARM template** or create manually using the JSON

> **Cost:** First 5 pipeline runs per month are **free**. This project needs 1–3 runs during setup/demo.

---

## Step 5 — Create Azure Databricks Workspace

1. Search **Azure Databricks** → **Create**
2. Settings:
   - **Resource group:** `rg-financial-pipeline`
   - **Workspace name:** `dbw-financial-pipeline`
   - **Region:** `Canada Central`
   - **Pricing tier:** **Standard** *(not Premium — lower cost)*
3. Click **Review + Create** → **Create** *(takes ~3 minutes)*
4. Click **Launch Workspace**

### 5a — Create a Cluster

1. In Databricks → **Compute** → **Create compute**
2. Settings:
   - **Policy:** Unrestricted
   - **Cluster name:** `cluster-financial-pipeline`
   - **Cluster mode:** Single node
   - **Databricks runtime:** 13.3 LTS (includes Spark 3.4, Python 3.10)
   - **Node type:** `Standard_DS3_v2` (4 cores, 14GB RAM — minimum cost)
   - **Auto termination:** **20 minutes** ← *Critical for cost control*
3. Click **Create compute**

### 5b — Configure ADLS Access (Service Principal or Instance Profile)

Option A — Storage account key (simplest for free tier demo):
1. In Azure Portal → your storage account → **Access keys** → copy **key1**
2. In Databricks → **Compute** → your cluster → **Advanced options** → **Spark config**, add:
```
fs.azure.account.key.adlsfinpipeline.dfs.core.windows.net <YOUR_STORAGE_KEY>
```

Option B — Azure Key Vault-backed secret scope (recommended for portfolio):
1. Create Azure Key Vault: `kv-financial-pipeline`
2. Add secret: `adls-storage-key` = storage account key
3. In Databricks → **Settings** → **Secret scopes** → **Create** → Azure Key Vault-backed
4. In notebooks, reference as: `dbutils.secrets.get(scope="kv-financial-pipeline", key="adls-storage-key")`

### 5c — Import Notebooks

1. In Databricks → **Workspace** → your user folder → **Import**
2. Import each file from `databricks/`:
   - `01_bronze_ingestion.py`
   - `02_silver_transformation.py`
   - `03_gold_aggregation.py`

> **Cost:** Standard_DS3_v2 = ~$0.19/DBU. With 20-min auto-termination, one pipeline run ≈ $0.10–0.30. Total project cost ≈ **$2–5** from free credits.

---

## Step 6 — Create Azure Synapse Analytics (Serverless SQL Only)

1. Search **Azure Synapse Analytics** → **Create**
2. Settings:
   - **Resource group:** `rg-financial-pipeline`
   - **Workspace name:** `synw-financial-pipeline`
   - **Region:** `Canada Central`
   - **Account name:** Select your ADLS Gen2 account
   - **File system name:** `gold` ← *points Synapse at the Gold layer*
3. **Security tab:** Note the SQL admin username/password you set
4. Click **Review + Create** → **Create** *(takes ~5 minutes)*
5. Click **Open Synapse Studio**
6. In Synapse Studio → **Develop** → **SQL scripts** → run the DDL files from `synapse/sql/`:
   - `create_dim_tables.sql`
   - `create_fact_tables.sql`

> **Cost:** Serverless SQL Pool processes data on-demand. **First 10GB/month free always.** This project queries < 100MB. Cost = **$0**.

> **Do NOT create a Dedicated SQL Pool** — those cost ~$700/month minimum.

---

## Step 7 — Run the Pipeline

1. In ADF Studio → **Author** → **Pipelines** → `pl_financial_transactions`
2. Click **Add trigger** → **Trigger now**
3. Set parameters:
   - `p_batch_date`: today's date (YYYY-MM-DD)
   - `p_source_file`: `transactions_sample.csv`
4. Click **OK**
5. Monitor run: **Monitor** → **Pipeline runs**

Expected run time for 1,000-row sample: ~3–5 minutes.

---

## Step 8 — Validate in Synapse

1. Open Synapse Studio → **Develop** → **SQL scripts** → New script
2. Run a validation query:
```sql
SELECT
    tt.type_name,
    COUNT(*)          AS transaction_count,
    SUM(f.amount)     AS total_amount,
    SUM(f.is_fraud::INT) AS fraud_count
FROM gold.fact_transactions f
JOIN gold.dim_transaction_type tt ON f.transaction_type_key = tt.transaction_type_key
GROUP BY tt.type_name
ORDER BY total_amount DESC;
```
3. Run `synapse/sql/reconciliation_checks.sql` to verify Bronze → Silver → Gold counts match.

---

## Cost Summary

| Service | Free Tier Limit | Expected Usage | Est. Cost |
|---|---|---|---|
| ADLS Gen2 | 5GB LRS free (12 months) | < 500MB | **$0** |
| Azure Data Factory | 5 pipeline runs/month free | 3–5 runs | **$0** |
| Azure Databricks | No free tier — uses $200 credit | ~10–20 cluster-minutes | **~$2–5** |
| Synapse Analytics (Serverless SQL) | 10GB/month free always | < 100MB | **$0** |
| Azure Key Vault | 10K operations/month free | < 100 operations | **$0** |
| **Total** | | | **~$2–5** |

---

## Cost Controls (Important)

1. **Databricks auto-termination:** Set to 20 minutes — cluster auto-shuts down when idle
2. **Set a spending alert:** Azure Portal → Subscriptions → Budgets → Create budget → $10 threshold → email alert
3. **Delete when done:** After demo, delete the Resource Group `rg-financial-pipeline` to stop all billing
4. **Never create:** Dedicated SQL Pool, Premium Databricks, Zone-Redundant Storage

---

## Troubleshooting

| Issue | Fix |
|---|---|
| ADLS Gen2 access denied from Databricks | Check storage key in Spark config; ensure hierarchical namespace is enabled |
| ADF can't connect to Databricks | Verify Databricks access token in ADF Linked Service; token expires after 90 days |
| Synapse can't read Gold Delta tables | Ensure Gold container is set as Synapse workspace primary storage; check external table `LOCATION` path |
| Delta table not found | Run Bronze notebook before Silver; Silver before Gold — they have dependencies |
| DQ gate fails pipeline | Check `dq_scorecard` Delta table for which check failed; review raw data in Bronze |
