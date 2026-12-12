-- Monthly overall (General) IIP index levels. Growth columns are filled by 060_growth_rates.sql.
-- Parameters: source_system, transformation_version, gold_run_id
TRUNCATE gold_stage.monthly_iip_summary;
INSERT INTO gold_stage.monthly_iip_summary (
    base_year, period_date, calendar_year, month_number, month_name, financial_year,
    iip_index, source_growth_rate_pct, is_latest_base_year,
    source_tables, transformation_version, gold_run_id, calculated_at)
SELECT
    m.base_year, m.period_date, m.calendar_year, m.month_number, m.month_name, m.financial_year,
    m.index_value, m.source_growth_rate_pct,
    m.base_year = lb.latest_base_year,
    'silver.iip_monthly', %(transformation_version)s, %(gold_run_id)s, now()
FROM silver.iip_monthly m
CROSS JOIN (SELECT MAX(base_year) AS latest_base_year
            FROM silver.iip_monthly WHERE source_system = %(source_system)s) lb
WHERE m.source_system = %(source_system)s
  AND m.hierarchy_level = 'GENERAL';
