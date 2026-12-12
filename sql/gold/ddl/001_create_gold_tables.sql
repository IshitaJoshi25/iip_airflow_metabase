-- =====================================================================
-- GOLD LAYER - analytics-ready tables for Metabase.
-- gold_stage holds identical tables that DAG 3 fills first; load_gold_tables
-- then replaces gold.* from gold_stage.* inside ONE transaction.
--
-- IMPORTANT ANALYTICAL RULE: index values are only comparable within the same
-- base_year series (1993-94, 2004-05, 2011-12, 2022-23). Every growth rate is
-- therefore computed PARTITION BY base_year.
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS gold_stage;

-- ---------- Dimensions ----------
CREATE TABLE IF NOT EXISTS gold.dim_period (
    period_date        DATE        PRIMARY KEY,
    calendar_year      SMALLINT    NOT NULL,
    month_number       SMALLINT    NOT NULL,
    month_name         VARCHAR(9)  NOT NULL,
    month_short        CHAR(3)     NOT NULL,
    year_month_label   VARCHAR(8)  NOT NULL,     -- e.g. Oct 2026
    financial_year     VARCHAR(7)  NOT NULL,
    fy_month_number    SMALLINT    NOT NULL,     -- April = 1 ... March = 12
    fy_quarter         CHAR(2)     NOT NULL      -- Q1 = Apr-Jun
);

CREATE TABLE IF NOT EXISTS gold.dim_financial_year (
    financial_year     VARCHAR(7)  PRIMARY KEY,
    fy_start_year      SMALLINT    NOT NULL
);

-- ---------- 1. Monthly overall (General) index ----------
CREATE TABLE IF NOT EXISTS gold.monthly_iip_summary (
    base_year               VARCHAR(7)    NOT NULL,
    period_date             DATE          NOT NULL,
    calendar_year           SMALLINT      NOT NULL,
    month_number            SMALLINT      NOT NULL,
    month_name              VARCHAR(9)    NOT NULL,
    financial_year          VARCHAR(7)    NOT NULL,
    iip_index               NUMERIC(14,4) NOT NULL,
    prev_month_index        NUMERIC(14,4),
    mom_change              NUMERIC(14,4),
    mom_growth_pct          NUMERIC(12,2),
    prev_year_index         NUMERIC(14,4),
    yoy_growth_pct          NUMERIC(12,2),          -- computed by this pipeline
    source_growth_rate_pct  NUMERIC(12,4),          -- growth_rate as published by MoSPI
    yoy_vs_source_diff_pct  NUMERIC(12,2),          -- computed minus published (validation aid)
    is_latest_base_year     BOOLEAN       NOT NULL,
    source_tables           VARCHAR(200)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    gold_run_id             VARCHAR(250)  NOT NULL,
    calculated_at           TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (base_year, period_date)
);

-- ---------- 2. Annual index (General + category level) ----------
CREATE TABLE IF NOT EXISTS gold.annual_iip_summary (
    base_year               VARCHAR(7)    NOT NULL,
    financial_year          VARCHAR(7)    NOT NULL,
    fy_start_year           SMALLINT      NOT NULL,
    index_type              VARCHAR(40)   NOT NULL,
    category                VARCHAR(150)  NOT NULL,
    hierarchy_level         VARCHAR(15)   NOT NULL,
    sector_group            VARCHAR(60),
    iip_index               NUMERIC(14,4) NOT NULL,
    prev_year_index         NUMERIC(14,4),
    annual_growth_pct       NUMERIC(12,2),
    source_growth_rate_pct  NUMERIC(12,4),
    is_latest_base_year     BOOLEAN       NOT NULL,
    source_tables           VARCHAR(200)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    gold_run_id             VARCHAR(250)  NOT NULL,
    calculated_at           TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (base_year, financial_year, index_type, category)
);

-- ---------- 3. Monthly sector performance (Mining / Manufacturing / Electricity / ...) ----------
CREATE TABLE IF NOT EXISTS gold.sector_performance (
    base_year               VARCHAR(7)    NOT NULL,
    period_date             DATE          NOT NULL,
    calendar_year           SMALLINT      NOT NULL,
    month_number            SMALLINT      NOT NULL,
    financial_year          VARCHAR(7)    NOT NULL,
    sector_group            VARCHAR(60)   NOT NULL,   -- harmonised name
    source_category         VARCHAR(150)  NOT NULL,   -- label as published for that base year
    iip_index               NUMERIC(14,4) NOT NULL,
    prev_month_index        NUMERIC(14,4),
    mom_growth_pct          NUMERIC(12,2),
    prev_year_index         NUMERIC(14,4),
    yoy_growth_pct          NUMERIC(12,2),
    source_growth_rate_pct  NUMERIC(12,4),
    yoy_rank                SMALLINT,                 -- 1 = best YoY growth among sectors that month
    is_latest_base_year     BOOLEAN       NOT NULL,
    source_tables           VARCHAR(200)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    gold_run_id             VARCHAR(250)  NOT NULL,
    calculated_at           TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (base_year, period_date, sector_group)
);

-- ---------- 4. Monthly category analysis (use-based categories + sub-categories) ----------
CREATE TABLE IF NOT EXISTS gold.category_analysis (
    base_year               VARCHAR(7)    NOT NULL,
    period_date             DATE          NOT NULL,
    calendar_year           SMALLINT      NOT NULL,
    month_number            SMALLINT      NOT NULL,
    financial_year          VARCHAR(7)    NOT NULL,
    index_type              VARCHAR(40)   NOT NULL,   -- Sectoral | Use-based category
    category                VARCHAR(150)  NOT NULL,
    sub_category            VARCHAR(250)  NOT NULL,   -- 'All' for category totals
    hierarchy_level         VARCHAR(15)   NOT NULL,   -- CATEGORY | SUB_CATEGORY
    sector_group            VARCHAR(60),
    iip_index               NUMERIC(14,4) NOT NULL,
    prev_month_index        NUMERIC(14,4),
    mom_growth_pct          NUMERIC(12,2),
    prev_year_index         NUMERIC(14,4),
    yoy_growth_pct          NUMERIC(12,2),
    source_growth_rate_pct  NUMERIC(12,4),
    yoy_rank_in_group       SMALLINT,                 -- rank within base_year/month/index_type/level
    is_latest_base_year     BOOLEAN       NOT NULL,
    source_tables           VARCHAR(200)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    gold_run_id             VARCHAR(250)  NOT NULL,
    calculated_at           TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (base_year, period_date, index_type, category, sub_category)
);

-- ---------- 5. Headline KPIs (long format: one row per KPI) ----------
CREATE TABLE IF NOT EXISTS gold.iip_kpis (
    kpi_name                VARCHAR(60)   PRIMARY KEY,
    kpi_label               VARCHAR(120)  NOT NULL,
    base_year               VARCHAR(7)    NOT NULL,
    kpi_value               NUMERIC(14,2),
    kpi_text                VARCHAR(250),
    unit                    VARCHAR(20),
    reference_period        VARCHAR(20),              -- e.g. Oct 2026 or 2025-26
    reference_date          DATE,
    source_tables           VARCHAR(200)  NOT NULL,
    transformation_version  VARCHAR(20)   NOT NULL,
    gold_run_id             VARCHAR(250)  NOT NULL,
    calculated_at           TIMESTAMPTZ   NOT NULL
);

-- ---------- Staging twins (same structure) ----------
CREATE TABLE IF NOT EXISTS gold_stage.dim_period          (LIKE gold.dim_period          INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.dim_financial_year  (LIKE gold.dim_financial_year  INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.monthly_iip_summary (LIKE gold.monthly_iip_summary INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.annual_iip_summary  (LIKE gold.annual_iip_summary  INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.sector_performance  (LIKE gold.sector_performance  INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.category_analysis   (LIKE gold.category_analysis   INCLUDING ALL);
CREATE TABLE IF NOT EXISTS gold_stage.iip_kpis            (LIKE gold.iip_kpis            INCLUDING ALL);

COMMENT ON TABLE gold.monthly_iip_summary IS 'Built from silver.iip_monthly WHERE hierarchy_level=GENERAL. MoM via LAG over base_year series; YoY via LAG over (base_year, month). See docs/data_lineage.md';
COMMENT ON TABLE gold.annual_iip_summary  IS 'Built from silver.iip_annual (GENERAL and CATEGORY levels). Annual growth via LAG over (base_year, type, category).';
COMMENT ON TABLE gold.sector_performance  IS 'Built from silver.iip_monthly WHERE index_type=Sectoral AND hierarchy_level=CATEGORY; sector names harmonised via sector_group.';
COMMENT ON TABLE gold.category_analysis   IS 'Built from silver.iip_monthly WHERE index_type<>General (category and sub-category levels).';
COMMENT ON TABLE gold.iip_kpis            IS 'Headline KPIs derived from gold_stage monthly/sector/category/annual tables for the latest base-year series.';
