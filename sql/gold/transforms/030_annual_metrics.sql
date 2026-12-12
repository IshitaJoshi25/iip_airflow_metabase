-- Annual IIP index levels (General + category totals). Annual growth is filled by 060_growth_rates.sql.
-- Annual data comes ONLY from silver.iip_annual - never derived from monthly rows.
-- Parameters: source_system, transformation_version, gold_run_id
TRUNCATE gold_stage.annual_iip_summary;
INSERT INTO gold_stage.annual_iip_summary (
    base_year, financial_year, fy_start_year, index_type, category, hierarchy_level, sector_group,
    iip_index, source_growth_rate_pct, is_latest_base_year,
    source_tables, transformation_version, gold_run_id, calculated_at)
SELECT
    a.base_year, a.financial_year, a.fy_start_year, a.index_type, a.category, a.hierarchy_level, a.sector_group,
    a.index_value, a.source_growth_rate_pct,
    a.base_year = lb.latest_base_year,
    'silver.iip_annual', %(transformation_version)s, %(gold_run_id)s, now()
FROM silver.iip_annual a
CROSS JOIN (SELECT MAX(base_year) AS latest_base_year
            FROM silver.iip_annual WHERE source_system = %(source_system)s) lb
WHERE a.source_system = %(source_system)s
  AND a.hierarchy_level IN ('GENERAL', 'CATEGORY');
