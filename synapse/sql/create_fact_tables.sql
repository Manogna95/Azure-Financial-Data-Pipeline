/* =============================================================================
   create_fact_tables.sql
   Azure Synapse Analytics — Serverless SQL Pool
   Financial Transactions Pipeline — Fact Table + Analytical Views

   Prerequisites:
     - create_dim_tables.sql must have been run first
     - Gold fact_transactions Delta table written by 03_gold_aggregation.py

   Objects created:
     gold.fact_transactions        — external table over Delta
     gold.v_fact_full              — star join: fact + all dims (convenience view)
     gold.v_daily_summary          — daily transaction totals and fraud counts
     gold.v_fraud_analysis         — fraud breakdown by type and hour
     gold.v_high_risk_transactions — transactions with risk_score > 0.3
     gold.v_customer_activity      — per-customer transaction summary
============================================================================= */

USE financial_pipeline;
GO

-- ---------------------------------------------------------------------------
-- 1. fact_transactions external table
-- ---------------------------------------------------------------------------

IF OBJECT_ID('gold.fact_transactions', 'U') IS NOT NULL
    DROP EXTERNAL TABLE gold.fact_transactions;
GO

CREATE EXTERNAL TABLE gold.fact_transactions
(
    transaction_key       BIGINT          NOT NULL,
    customer_key          BIGINT          NOT NULL,
    merchant_key          BIGINT          NOT NULL,
    date_key              INT             NOT NULL,
    transaction_type_key  INT             NOT NULL,
    amount                DECIMAL(18,2)   NOT NULL,
    old_balance_orig      DECIMAL(18,2)       NULL,
    new_balance_orig      DECIMAL(18,2)       NULL,
    old_balance_dest      DECIMAL(18,2)       NULL,
    new_balance_dest      DECIMAL(18,2)       NULL,
    is_fraud              BIT             NOT NULL,
    is_flagged_fraud      BIT             NOT NULL,
    risk_score            DECIMAL(5,4)    NOT NULL,
    dq_pass_flag          BIT             NOT NULL,
    batch_id              NVARCHAR(200)   NOT NULL,
    ingestion_timestamp   DATETIME2(0)    NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_gold,
    LOCATION    = '/fact_transactions',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 2. v_fact_full — Star join (most common reporting base)
-- ---------------------------------------------------------------------------
-- Joins fact to all four dimensions for ad-hoc BI queries.
-- Use this view in Power BI or for exploratory analysis.

CREATE OR ALTER VIEW gold.v_fact_full AS
SELECT
    -- Transaction identifiers
    f.transaction_key,
    f.batch_id,
    f.ingestion_timestamp,

    -- Date dimension
    d.calendar_datetime,
    d.hour_of_day,
    d.day_of_week,
    d.is_weekend,
    d.is_business_hours,
    d.week_of_year,
    d.month_num,

    -- Transaction type dimension
    t.type_name             AS transaction_type,
    t.is_high_risk,
    t.regulatory_category,

    -- Customer dimension (PII masked — account_id_hash only)
    c.account_id_hash       AS customer_account_hash,
    c.balance_before        AS customer_balance_before,
    c.balance_after         AS customer_balance_after,

    -- Merchant dimension
    m.merchant_id_hash,
    m.merchant_type,

    -- Measures
    f.amount,
    f.old_balance_orig,
    f.new_balance_orig,
    f.old_balance_dest,
    f.new_balance_dest,
    f.is_fraud,
    f.is_flagged_fraud,
    f.risk_score,
    f.dq_pass_flag
FROM      gold.fact_transactions   f
LEFT JOIN gold.dim_date            d ON f.date_key             = d.date_key
LEFT JOIN gold.dim_transaction_type t ON f.transaction_type_key = t.transaction_type_key
LEFT JOIN gold.dim_customer        c ON f.customer_key          = c.customer_key
LEFT JOIN gold.dim_merchant        m ON f.merchant_key          = m.merchant_key
WHERE f.dq_pass_flag = 1;   -- exclude DQ-failed rows from reporting views
GO

-- ---------------------------------------------------------------------------
-- 3. v_daily_summary — Daily transaction totals
-- ---------------------------------------------------------------------------
-- Key reporting view for regulatory daily transaction reports.

CREATE OR ALTER VIEW gold.v_daily_summary AS
SELECT
    d.calendar_datetime                             AS transaction_hour,
    CAST(d.calendar_datetime AS DATE)               AS transaction_date,
    d.day_of_week,
    d.is_weekend,
    t.type_name                                     AS transaction_type,
    t.regulatory_category,
    COUNT(*)                                        AS transaction_count,
    SUM(f.amount)                                   AS total_amount,
    AVG(f.amount)                                   AS avg_amount,
    MAX(f.amount)                                   AS max_amount,
    MIN(f.amount)                                   AS min_amount,
    SUM(CAST(f.is_fraud         AS INT))            AS fraud_count,
    SUM(CAST(f.is_flagged_fraud AS INT))            AS flagged_count,
    -- Fraud rate as a percentage
    CASE
        WHEN COUNT(*) > 0
        THEN ROUND(
            100.0 * SUM(CAST(f.is_fraud AS INT)) / COUNT(*), 4
        )
        ELSE 0
    END                                             AS fraud_rate_pct,
    -- Total fraudulent amount
    SUM(CASE WHEN f.is_fraud = 1 THEN f.amount ELSE 0 END) AS fraud_amount,
    AVG(f.risk_score)                               AS avg_risk_score,
    MAX(f.risk_score)                               AS max_risk_score
FROM      gold.fact_transactions    f
LEFT JOIN gold.dim_date             d ON f.date_key             = d.date_key
LEFT JOIN gold.dim_transaction_type t ON f.transaction_type_key = t.transaction_type_key
WHERE f.dq_pass_flag = 1
GROUP BY
    d.calendar_datetime,
    CAST(d.calendar_datetime AS DATE),
    d.day_of_week,
    d.is_weekend,
    t.type_name,
    t.regulatory_category;
GO

-- ---------------------------------------------------------------------------
-- 4. v_fraud_analysis — Fraud breakdown for risk analytics
-- ---------------------------------------------------------------------------

CREATE OR ALTER VIEW gold.v_fraud_analysis AS
SELECT
    t.type_name             AS transaction_type,
    t.is_high_risk,
    d.hour_of_day,
    d.is_business_hours,
    d.day_of_week,

    -- Volume
    COUNT(*)                                            AS total_transactions,
    SUM(CAST(f.is_fraud         AS INT))                AS confirmed_fraud_count,
    SUM(CAST(f.is_flagged_fraud AS INT))                AS system_flagged_count,

    -- Amounts
    SUM(f.amount)                                       AS total_amount,
    SUM(CASE WHEN f.is_fraud = 1 THEN f.amount ELSE 0 END)  AS fraud_amount,

    -- Rates
    ROUND(
        100.0 * SUM(CAST(f.is_fraud AS INT)) / NULLIF(COUNT(*), 0), 4
    )                                                   AS fraud_rate_pct,

    -- Risk
    AVG(f.risk_score)                                   AS avg_risk_score,
    SUM(CASE WHEN f.risk_score >= 0.5  THEN 1 ELSE 0 END)  AS high_risk_count,
    SUM(CASE WHEN f.risk_score >= 0.3
              AND f.risk_score < 0.5   THEN 1 ELSE 0 END)  AS medium_risk_count,
    SUM(CASE WHEN f.risk_score < 0.3   THEN 1 ELSE 0 END)  AS low_risk_count
FROM      gold.fact_transactions    f
LEFT JOIN gold.dim_transaction_type t ON f.transaction_type_key = t.transaction_type_key
LEFT JOIN gold.dim_date             d ON f.date_key             = d.date_key
WHERE f.dq_pass_flag = 1
GROUP BY
    t.type_name, t.is_high_risk,
    d.hour_of_day, d.is_business_hours, d.day_of_week;
GO

-- ---------------------------------------------------------------------------
-- 5. v_high_risk_transactions — Transactions requiring review
-- ---------------------------------------------------------------------------

CREATE OR ALTER VIEW gold.v_high_risk_transactions AS
SELECT
    f.transaction_key,
    f.ingestion_timestamp,
    t.type_name         AS transaction_type,
    f.amount,
    f.is_fraud,
    f.is_flagged_fraud,
    f.risk_score,
    -- Risk classification
    CASE
        WHEN f.risk_score >= 0.8 THEN 'CRITICAL'
        WHEN f.risk_score >= 0.5 THEN 'HIGH'
        WHEN f.risk_score >= 0.3 THEN 'MEDIUM'
        ELSE                          'LOW'
    END                 AS risk_classification,
    -- Balance anomaly flag: large drain on orig account
    CASE
        WHEN (f.old_balance_orig > 0)
         AND (f.new_balance_orig = 0)
         AND (f.amount > 10000)
        THEN 1 ELSE 0
    END                 AS balance_drain_flag,
    c.account_id_hash   AS customer_account_hash,
    m.merchant_id_hash,
    m.merchant_type,
    f.batch_id
FROM      gold.fact_transactions    f
LEFT JOIN gold.dim_transaction_type t ON f.transaction_type_key = t.transaction_type_key
LEFT JOIN gold.dim_customer         c ON f.customer_key          = c.customer_key
LEFT JOIN gold.dim_merchant         m ON f.merchant_key          = m.merchant_key
WHERE f.risk_score >= 0.3
  AND f.dq_pass_flag = 1;
GO

-- ---------------------------------------------------------------------------
-- 6. v_customer_activity — Per-customer transaction summary
-- ---------------------------------------------------------------------------

CREATE OR ALTER VIEW gold.v_customer_activity AS
SELECT
    c.customer_key,
    c.account_id_hash,
    c.balance_before,
    c.balance_after,
    c.first_seen_date,
    c.last_seen_date,
    -- Aggregates from fact
    COUNT(f.transaction_key)                            AS transaction_count,
    SUM(f.amount)                                       AS total_transacted,
    AVG(f.amount)                                       AS avg_transaction_amount,
    MAX(f.amount)                                       AS max_transaction_amount,
    SUM(CAST(f.is_fraud AS INT))                        AS fraud_transaction_count,
    ROUND(
        100.0 * SUM(CAST(f.is_fraud AS INT)) / NULLIF(COUNT(f.transaction_key), 0), 4
    )                                                   AS fraud_rate_pct,
    MAX(f.risk_score)                                   AS max_risk_score,
    AVG(f.risk_score)                                   AS avg_risk_score,
    -- Customer risk tier based on activity
    CASE
        WHEN SUM(CAST(f.is_fraud AS INT)) > 0           THEN 'CONFIRMED_FRAUD'
        WHEN MAX(f.risk_score) >= 0.5                   THEN 'HIGH_RISK'
        WHEN MAX(f.risk_score) >= 0.3                   THEN 'MEDIUM_RISK'
        ELSE                                                 'LOW_RISK'
    END                                                 AS customer_risk_tier
FROM      gold.dim_customer         c
LEFT JOIN gold.fact_transactions    f ON c.customer_key = f.customer_key
                                     AND f.dq_pass_flag = 1
GROUP BY
    c.customer_key, c.account_id_hash,
    c.balance_before, c.balance_after,
    c.first_seen_date, c.last_seen_date;
GO

PRINT 'Fact table and analytical views created successfully.';
GO
