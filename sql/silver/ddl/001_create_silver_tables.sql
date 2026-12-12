-- =====================================================================
-- SILVER LAYER - cleaned, typed, de-duplicated IIP records + audit tables
-- Idempotent: safe to run many times (CREATE ... IF NOT EXISTS).
-- Column names reflect the REAL API fields (base_year, year, month, type,
-- category, sub_category, index, growth_rate) after standardisation.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS silver;

-- ---------------------------------------------------------------------
-- Monthly IIP records (API frequency=Monthly; year = calendar year)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.iip_monthly (
    record_id               BIGSERIAL PRIMARY KEY,
    base_year               VARCHAR(7)    NOT NULL,             -- API: base_year  e.g. 2022-23
    calendar_year           SMALLINT      NOT NULL,             -- API: year       e.g. 2026
    month_number            SMALLINT      NOT NULL CHECK (month_number BETWEEN 1 AND 12),
    month_name              VARCHAR(9)    NOT NULL,             -- API: month      e.g. October
    period_date             DATE          NOT NULL,             -- derived: first day of month
    financial_year          VARCHAR(7)    NOT NULL,             -- derived: April-March FY
    index_type              VARCHAR(40)   NOT NULL,             -- API: type
    category                VARCHAR(150)  NOT NULL,             -- API: category
    sub_category            VARCHAR(250),                       -- API: sub_category ('' -> NULL)
    hierarchy_level         VARCHAR(15)   NOT NULL,             -- derived: GENERAL | CATEGORY | SUB_CATEGORY
    sector_group            VARCHAR(60),                        -- derived: harmonised sector name
    index_value             NUMERIC(14,4) NOT NULL CHECK (index_value > 0),  -- API: index
    source_growth_rate_pct  NUMERIC(12,4),                      -- API: growth_rate (as published)
    record_hash             CHAR(64)      NOT NULL,
    -- lineage
    source_system           VARCHAR(40)   NOT NULL,
    source_endpoint         VARCHAR(200)  NOT NULL,
    source_frequency        VARCHAR(10)   NOT NULL,
    source_object_path      TEXT          NOT NULL,             -- exact MinIO object the row came from
    source_record_number    INTEGER       NOT NULL,             -- 1-based position inside that object
    ingestion_timestamp     TIMESTAMPTZ   NOT NULL,
    processing_timestamp    TIMESTAMPTZ   NOT NULL,
    pipeline_run_id         VARCHAR(250)  NOT NULL,
    airflow_dag_id          VARCHAR(250)  NOT NULL,
    airflow_task_id         VARCHAR(250)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    first_loaded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_iip_monthly_natural_key UNIQUE NULLS NOT DISTINCT
        (base_year, calendar_year, month_number, index_type, category, sub_category)
);
CREATE INDEX IF NOT EXISTS ix_iip_monthly_period   ON silver.iip_monthly (period_date);
CREATE INDEX IF NOT EXISTS ix_iip_monthly_level    ON silver.iip_monthly (hierarchy_level, index_type);
CREATE INDEX IF NOT EXISTS ix_iip_monthly_source   ON silver.iip_monthly (source_object_path);

-- ---------------------------------------------------------------------
-- Annual IIP records (API frequency=Annually; year = financial year)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.iip_annual (
    record_id               BIGSERIAL PRIMARY KEY,
    base_year               VARCHAR(7)    NOT NULL,
    financial_year          VARCHAR(7)    NOT NULL,             -- API: year e.g. 2025-26
    fy_start_year           SMALLINT      NOT NULL,             -- derived: 2025
    index_type              VARCHAR(40)   NOT NULL,
    category                VARCHAR(150)  NOT NULL,
    sub_category            VARCHAR(250),
    hierarchy_level         VARCHAR(15)   NOT NULL,
    sector_group            VARCHAR(60),
    index_value             NUMERIC(14,4) NOT NULL CHECK (index_value > 0),
    source_growth_rate_pct  NUMERIC(12,4),
    record_hash             CHAR(64)      NOT NULL,
    source_system           VARCHAR(40)   NOT NULL,
    source_endpoint         VARCHAR(200)  NOT NULL,
    source_frequency        VARCHAR(10)   NOT NULL,
    source_object_path      TEXT          NOT NULL,
    source_record_number    INTEGER       NOT NULL,
    ingestion_timestamp     TIMESTAMPTZ   NOT NULL,
    processing_timestamp    TIMESTAMPTZ   NOT NULL,
    pipeline_run_id         VARCHAR(250)  NOT NULL,
    airflow_dag_id          VARCHAR(250)  NOT NULL,
    airflow_task_id         VARCHAR(250)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    first_loaded_at         TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT uq_iip_annual_natural_key UNIQUE NULLS NOT DISTINCT
        (base_year, financial_year, index_type, category, sub_category)
);
CREATE INDEX IF NOT EXISTS ix_iip_annual_fy     ON silver.iip_annual (financial_year);
CREATE INDEX IF NOT EXISTS ix_iip_annual_source ON silver.iip_annual (source_object_path);

-- ---------------------------------------------------------------------
-- One row per API request (partition) made by DAG 1
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.ingestion_metadata (
    ingestion_id            BIGSERIAL PRIMARY KEY,
    pipeline_run_id         VARCHAR(250) NOT NULL,
    airflow_dag_id          VARCHAR(250) NOT NULL,
    airflow_task_id         VARCHAR(250) NOT NULL,
    source_system           VARCHAR(40)  NOT NULL,
    source_api              VARCHAR(200) NOT NULL,
    source_endpoint         VARCHAR(200) NOT NULL,
    source_frequency        VARCHAR(10)  NOT NULL,
    partition_key           VARCHAR(100) NOT NULL,              -- e.g. year=2026/month=10
    request_params          JSONB        NOT NULL,
    ingestion_timestamp     TIMESTAMPTZ  NOT NULL,
    http_status             INTEGER,
    api_message             TEXT,
    total_records_reported  INTEGER,
    record_count            INTEGER      NOT NULL DEFAULT 0,
    page_count              INTEGER      NOT NULL DEFAULT 0,
    object_storage_path     TEXT,                               -- raw folder in MinIO
    object_keys             JSONB,
    content_sha256          CHAR(64),
    status                  VARCHAR(20)  NOT NULL,              -- SUCCESS | NO_DATA | SKIPPED_UNCHANGED | INVALID | FAILED
    error_message           TEXT,
    recorded_at             TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_ingestion_run_partition UNIQUE (pipeline_run_id, source_frequency, partition_key),
    CONSTRAINT ck_ingestion_status CHECK (status IN ('SUCCESS','NO_DATA','SKIPPED_UNCHANGED','INVALID','FAILED'))
);
CREATE INDEX IF NOT EXISTS ix_ingestion_partition ON silver.ingestion_metadata (source_frequency, partition_key, ingestion_timestamp DESC);

-- ---------------------------------------------------------------------
-- Raw folders already loaded by DAG 2 (incremental processing)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.processed_files (
    object_folder           TEXT         PRIMARY KEY,
    source_frequency        VARCHAR(10)  NOT NULL,
    object_keys             JSONB        NOT NULL,
    ingestion_timestamp     TIMESTAMPTZ,
    records_read            INTEGER      NOT NULL,
    records_loaded          INTEGER      NOT NULL,
    records_rejected        INTEGER      NOT NULL,
    status                  VARCHAR(20)  NOT NULL,              -- SUCCESS | FAILED
    pipeline_run_id         VARCHAR(250) NOT NULL,
    processed_at            TIMESTAMPTZ  NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------
-- Records that failed validation - kept for debugging, never silently dropped
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.rejected_records (
    rejected_id             BIGSERIAL PRIMARY KEY,
    source_object_path      TEXT         NOT NULL,
    source_record_number    INTEGER      NOT NULL,              -- 0 = whole object unreadable
    source_frequency        VARCHAR(10),
    rejection_stage         VARCHAR(30)  NOT NULL,              -- parse | validation | deduplication
    rejection_reasons       JSONB        NOT NULL,
    raw_record              JSONB,
    pipeline_run_id         VARCHAR(250) NOT NULL,
    airflow_dag_id          VARCHAR(250) NOT NULL,
    rejected_at             TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_rejected UNIQUE (source_object_path, source_record_number, rejection_stage)
);

-- ---------------------------------------------------------------------
-- Data-quality check results (silver and gold checks)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.data_quality_results (
    dq_result_id            BIGSERIAL PRIMARY KEY,
    check_name              VARCHAR(100) NOT NULL,
    table_name              VARCHAR(100) NOT NULL,
    records_checked         INTEGER      NOT NULL,
    records_passed          INTEGER      NOT NULL,
    records_failed          INTEGER      NOT NULL,
    status                  VARCHAR(10)  NOT NULL CHECK (status IN ('PASS','WARN','FAIL')),
    details                 JSONB,
    execution_timestamp     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    pipeline_run_id         VARCHAR(250) NOT NULL,
    airflow_dag_id          VARCHAR(250) NOT NULL,
    airflow_task_id         VARCHAR(250) NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_dq_run ON silver.data_quality_results (pipeline_run_id);

-- ---------------------------------------------------------------------
-- Step-level lineage log (one row per task that moves data between layers)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS silver.pipeline_lineage (
    lineage_id              BIGSERIAL PRIMARY KEY,
    pipeline_run_id         VARCHAR(250) NOT NULL,
    airflow_dag_id          VARCHAR(250) NOT NULL,
    airflow_task_id         VARCHAR(250) NOT NULL,
    source_layer            VARCHAR(20)  NOT NULL,              -- api | raw | silver | gold
    source_objects          TEXT         NOT NULL,
    target_layer            VARCHAR(20)  NOT NULL,
    target_objects          TEXT         NOT NULL,
    record_count_in         INTEGER,
    record_count_out        INTEGER,
    transformation_version  VARCHAR(20)  NOT NULL,
    processing_status       VARCHAR(20)  NOT NULL,              -- SUCCESS | FAILED | NO_NEW_DATA
    details                 JSONB,
    processing_timestamp    TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_lineage_run ON silver.pipeline_lineage (pipeline_run_id);

COMMENT ON TABLE silver.iip_monthly IS 'Cleaned monthly IIP from MoSPI getIIPData (frequency=Monthly). One row per base_year/month/type/category/sub_category. Lineage columns trace each row to its raw MinIO object.';
COMMENT ON TABLE silver.iip_annual  IS 'Cleaned annual IIP from MoSPI getIIPData (frequency=Annually), by financial year.';
