/* =============================================================================
   create_dim_tables.sql
   Azure Synapse Analytics — Serverless SQL Pool
   Financial Transactions Pipeline — Dimension Tables

   Run order:
     1. create_dim_tables.sql    ← you are here
     2. create_fact_tables.sql
     3. reconciliation_checks.sql (validation, run after pipeline)

   Prerequisites:
     - ADLS Gen2 account: adlsfinpipeline
     - Gold layer Delta tables written by 03_gold_aggregation.py
     - Synapse workspace primary storage set to the gold container
     - Managed Identity of the Synapse workspace granted
       "Storage Blob Data Reader" on the ADLS account

   Note on Delta Lake in Synapse Serverless:
     Serverless SQL reads Delta tables natively via OPENROWSET FORMAT='DELTA'
     or CREATE EXTERNAL TABLE with FILE_FORMAT = DeltaFormat.
     Do NOT create a Dedicated SQL Pool — that costs ~$700/month.
============================================================================= */

-- ---------------------------------------------------------------------------
-- 0. Database bootstrap  (run once per environment)
-- ---------------------------------------------------------------------------

IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'financial_pipeline')
    CREATE DATABASE financial_pipeline
        COLLATE Latin1_General_100_BIN2_UTF8;
GO

USE financial_pipeline;
GO

-- Master key protects database-scoped credentials at rest.
-- Skip if already exists in this database.
IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = '##MS_DatabaseMasterKey##')
    CREATE MASTER KEY ENCRYPTION BY PASSWORD = 'R3pl@ceWith$trongP@ss!';
GO

-- ---------------------------------------------------------------------------
-- 1. Credential — Managed Identity (no secrets, recommended for free tier)
-- ---------------------------------------------------------------------------
-- The Synapse workspace Managed Identity must have
-- "Storage Blob Data Reader" on adlsfinpipeline (assigned in Azure Portal →
-- Storage account → Access Control (IAM) → Add role assignment).

IF NOT EXISTS (
    SELECT 1 FROM sys.database_scoped_credentials
    WHERE name = 'cred_managed_identity'
)
    CREATE DATABASE SCOPED CREDENTIAL cred_managed_identity
        WITH IDENTITY = 'Managed Identity';
GO

-- ---------------------------------------------------------------------------
-- 2. External Data Source — ADLS Gen2 Gold container
-- ---------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM sys.external_data_sources
    WHERE name = 'ds_adls_gold'
)
    CREATE EXTERNAL DATA SOURCE ds_adls_gold
    WITH (
        LOCATION   = 'abfss://gold@adlsfinpipeline.dfs.core.windows.net',
        CREDENTIAL = cred_managed_identity
    );
GO

-- Separate data source for the DQ scorecard (dq container)
IF NOT EXISTS (
    SELECT 1 FROM sys.external_data_sources
    WHERE name = 'ds_adls_dq'
)
    CREATE EXTERNAL DATA SOURCE ds_adls_dq
    WITH (
        LOCATION   = 'abfss://dq@adlsfinpipeline.dfs.core.windows.net',
        CREDENTIAL = cred_managed_identity
    );
GO

-- ---------------------------------------------------------------------------
-- 3. External File Format — Delta Lake
-- ---------------------------------------------------------------------------

IF NOT EXISTS (
    SELECT 1 FROM sys.external_file_formats
    WHERE name = 'fmt_delta'
)
    CREATE EXTERNAL FILE FORMAT fmt_delta
    WITH (FORMAT_TYPE = DELTA);
GO

-- ---------------------------------------------------------------------------
-- 4. Schema
-- ---------------------------------------------------------------------------

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'gold')
    EXEC('CREATE SCHEMA gold');
GO

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'dq')
    EXEC('CREATE SCHEMA dq');
GO

-- ---------------------------------------------------------------------------
-- 5. dim_transaction_type
-- ---------------------------------------------------------------------------
-- 5 rows. Static reference table for CASH_IN/CASH_OUT/DEBIT/PAYMENT/TRANSFER.

IF OBJECT_ID('gold.dim_transaction_type', 'U') IS NOT NULL
    DROP EXTERNAL TABLE gold.dim_transaction_type;
GO

CREATE EXTERNAL TABLE gold.dim_transaction_type
(
    transaction_type_key  INT             NOT NULL,
    type_name             NVARCHAR(20)    NOT NULL,
    is_high_risk          BIT             NOT NULL,
    description           NVARCHAR(200)   NOT NULL,
    regulatory_category   NVARCHAR(50)    NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_gold,
    LOCATION    = '/dim_transaction_type',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 6. dim_date
-- ---------------------------------------------------------------------------
-- One row per distinct PaySim step (1–744 representing hours of simulation).

IF OBJECT_ID('gold.dim_date', 'U') IS NOT NULL
    DROP EXTERNAL TABLE gold.dim_date;
GO

CREATE EXTERNAL TABLE gold.dim_date
(
    date_key              INT             NOT NULL,   -- YYYYMMDDHH integer
    step                  INT             NOT NULL,
    calendar_datetime     DATETIME2(0)    NOT NULL,
    hour_of_day           INT             NOT NULL,   -- 0–23
    day_of_week           NVARCHAR(10)    NOT NULL,   -- 'Monday' … 'Sunday'
    day_of_week_num       INT             NOT NULL,   -- 1=Monday, 7=Sunday
    week_of_year          INT             NOT NULL,
    month_num             INT             NOT NULL,
    is_weekend            BIT             NOT NULL,
    is_business_hours     BIT             NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_gold,
    LOCATION    = '/dim_date',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 7. dim_customer
-- ---------------------------------------------------------------------------
-- Current-state customer dimension (SCD Type 2 history is in Silver;
-- Gold holds the latest snapshot for BI consumption).

IF OBJECT_ID('gold.dim_customer', 'U') IS NOT NULL
    DROP EXTERNAL TABLE gold.dim_customer;
GO

CREATE EXTERNAL TABLE gold.dim_customer
(
    customer_key          BIGINT          NOT NULL,
    account_id_hash       NVARCHAR(64)    NOT NULL,   -- SHA-256 hex — PII masked
    balance_before        DECIMAL(18,2)       NULL,
    balance_after         DECIMAL(18,2)       NULL,
    first_seen_date       DATE            NOT NULL,
    last_seen_date        DATE            NOT NULL,
    transaction_count     BIGINT          NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_gold,
    LOCATION    = '/dim_customer',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 8. dim_merchant
-- ---------------------------------------------------------------------------

IF OBJECT_ID('gold.dim_merchant', 'U') IS NOT NULL
    DROP EXTERNAL TABLE gold.dim_merchant;
GO

CREATE EXTERNAL TABLE gold.dim_merchant
(
    merchant_key          BIGINT          NOT NULL,
    merchant_id_hash      NVARCHAR(64)    NOT NULL,   -- SHA-256 hex — PII masked
    merchant_type         NVARCHAR(10)    NOT NULL,   -- 'MERCHANT' or 'ACCOUNT'
    total_received        DECIMAL(18,2)       NULL,
    transaction_count     BIGINT          NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_gold,
    LOCATION    = '/dim_merchant',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 9. dq_scorecard (external table over DQ container)
-- ---------------------------------------------------------------------------

IF OBJECT_ID('dq.scorecard', 'U') IS NOT NULL
    DROP EXTERNAL TABLE dq.scorecard;
GO

CREATE EXTERNAL TABLE dq.scorecard
(
    run_id            NVARCHAR(200)   NOT NULL,
    layer             NVARCHAR(20)    NOT NULL,
    table_path        NVARCHAR(500)       NULL,
    check_name        NVARCHAR(100)   NOT NULL,
    check_type        NVARCHAR(50)    NOT NULL,
    severity          NVARCHAR(20)    NOT NULL,
    column_name       NVARCHAR(100)   NOT NULL,
    total_records     BIGINT          NOT NULL,
    passing_records   BIGINT          NOT NULL,
    failing_records   BIGINT          NOT NULL,
    score             DECIMAL(10,6)   NOT NULL,
    threshold         DECIMAL(10,6)   NOT NULL,
    status            NVARCHAR(10)    NOT NULL,
    details           NVARCHAR(MAX)       NULL,
    evaluated_at      NVARCHAR(50)    NOT NULL
)
WITH (
    DATA_SOURCE = ds_adls_dq,
    LOCATION    = '/dq_scorecard',
    FILE_FORMAT = fmt_delta
);
GO

-- ---------------------------------------------------------------------------
-- 10. Convenience views
-- ---------------------------------------------------------------------------

-- Latest DQ run summary per layer
CREATE OR ALTER VIEW dq.v_latest_run_summary AS
SELECT
    layer,
    check_name,
    severity,
    check_type,
    score,
    threshold,
    status,
    details,
    evaluated_at
FROM dq.scorecard s1
WHERE evaluated_at = (
    SELECT MAX(s2.evaluated_at)
    FROM dq.scorecard s2
    WHERE s2.layer = s1.layer
)
GO

-- Transaction type reference with business labels
CREATE OR ALTER VIEW gold.v_transaction_type_ref AS
SELECT
    transaction_type_key,
    type_name,
    is_high_risk,
    description,
    CASE
        WHEN is_high_risk = 1 THEN 'HIGH'
        ELSE 'STANDARD'
    END AS risk_tier,
    regulatory_category
FROM gold.dim_transaction_type;
GO

PRINT 'Dimension tables created successfully.';
GO
