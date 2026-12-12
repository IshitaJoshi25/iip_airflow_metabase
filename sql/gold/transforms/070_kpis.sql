-- Headline KPIs for the latest base-year series and its latest available month.
-- Built from the gold_stage tables after growth rates are calculated.
-- Parameters: transformation_version, gold_run_id
TRUNCATE gold_stage.iip_kpis;

WITH p AS (
    SELECT %(transformation_version)s::TEXT AS tv, %(gold_run_id)s::TEXT AS rid, now() AS ts
),
latest AS (
    SELECT * FROM gold_stage.monthly_iip_summary
    WHERE is_latest_base_year
    ORDER BY period_date DESC
    LIMIT 1
),
sectors AS (
    SELECT s.* FROM gold_stage.sector_performance s
    JOIN latest l ON s.base_year = l.base_year AND s.period_date = l.period_date
    WHERE s.yoy_growth_pct IS NOT NULL
),
use_based AS (
    SELECT c.* FROM gold_stage.category_analysis c
    JOIN latest l ON c.base_year = l.base_year AND c.period_date = l.period_date
    WHERE c.index_type = 'Use-based category' AND c.hierarchy_level = 'CATEGORY'
      AND c.yoy_growth_pct IS NOT NULL
),
fytd AS (   -- financial-year-to-date: average index of this FY's months vs the same months last year
    SELECT AVG(c.iip_index) AS cur_avg, AVG(pm.iip_index) AS prev_avg, COUNT(*) AS months
    FROM gold_stage.monthly_iip_summary c
    JOIN latest l ON c.base_year = l.base_year AND c.financial_year = l.financial_year
    JOIN gold_stage.monthly_iip_summary pm
      ON pm.base_year = c.base_year AND pm.calendar_year = c.calendar_year - 1 AND pm.month_number = c.month_number
),
latest_annual AS (
    SELECT * FROM gold_stage.annual_iip_summary
    WHERE is_latest_base_year AND hierarchy_level = 'GENERAL'
    ORDER BY fy_start_year DESC
    LIMIT 1
),
kpis AS (
    SELECT 'latest_iip_index' AS kpi_name, 'Latest IIP index (General)' AS kpi_label, l.base_year,
           l.iip_index AS kpi_value, NULL::TEXT AS kpi_text, 'index' AS unit,
           to_char(l.period_date, 'Mon YYYY') AS reference_period, l.period_date AS reference_date,
           'gold.monthly_iip_summary' AS source_tables
    FROM latest l
    UNION ALL
    SELECT 'latest_mom_growth_pct', 'Latest month-on-month growth', l.base_year, l.mom_growth_pct, NULL, 'percent',
           to_char(l.period_date, 'Mon YYYY'), l.period_date, 'gold.monthly_iip_summary'
    FROM latest l
    UNION ALL
    SELECT 'latest_yoy_growth_pct', 'Latest year-on-year growth (computed)', l.base_year, l.yoy_growth_pct, NULL, 'percent',
           to_char(l.period_date, 'Mon YYYY'), l.period_date, 'gold.monthly_iip_summary'
    FROM latest l
    UNION ALL
    SELECT 'latest_official_growth_pct', 'Latest growth rate as published by MoSPI', l.base_year, l.source_growth_rate_pct,
           NULL, 'percent', to_char(l.period_date, 'Mon YYYY'), l.period_date, 'gold.monthly_iip_summary'
    FROM latest l
    UNION ALL
    SELECT 'fytd_growth_pct', 'Financial-year-to-date growth (avg index vs same months last year)', l.base_year,
           ROUND((f.cur_avg - f.prev_avg) / NULLIF(f.prev_avg, 0) * 100, 2),
           f.months || ' months of ' || l.financial_year, 'percent', l.financial_year, l.period_date,
           'gold.monthly_iip_summary'
    FROM latest l CROSS JOIN fytd f
    WHERE f.months > 0
    UNION ALL
    (SELECT 'best_sector_yoy', 'Best-performing sector (YoY)', s.base_year, s.yoy_growth_pct, s.sector_group, 'percent',
            to_char(s.period_date, 'Mon YYYY'), s.period_date, 'gold.sector_performance'
     FROM sectors s ORDER BY s.yoy_growth_pct DESC LIMIT 1)
    UNION ALL
    (SELECT 'worst_sector_yoy', 'Weakest sector (YoY)', s.base_year, s.yoy_growth_pct, s.sector_group, 'percent',
            to_char(s.period_date, 'Mon YYYY'), s.period_date, 'gold.sector_performance'
     FROM sectors s ORDER BY s.yoy_growth_pct ASC LIMIT 1)
    UNION ALL
    (SELECT 'best_use_based_category_yoy', 'Best use-based category (YoY)', c.base_year, c.yoy_growth_pct, c.category,
            'percent', to_char(c.period_date, 'Mon YYYY'), c.period_date, 'gold.category_analysis'
     FROM use_based c ORDER BY c.yoy_growth_pct DESC LIMIT 1)
    UNION ALL
    (SELECT 'worst_use_based_category_yoy', 'Weakest use-based category (YoY)', c.base_year, c.yoy_growth_pct, c.category,
            'percent', to_char(c.period_date, 'Mon YYYY'), c.period_date, 'gold.category_analysis'
     FROM use_based c ORDER BY c.yoy_growth_pct ASC LIMIT 1)
    UNION ALL
    SELECT 'latest_annual_iip_index', 'Latest annual IIP index (General)', a.base_year, a.iip_index, NULL, 'index',
           a.financial_year, NULL::DATE, 'gold.annual_iip_summary'
    FROM latest_annual a
    UNION ALL
    SELECT 'latest_annual_growth_pct', 'Latest annual growth (computed)', a.base_year, a.annual_growth_pct, NULL, 'percent',
           a.financial_year, NULL::DATE, 'gold.annual_iip_summary'
    FROM latest_annual a
)
INSERT INTO gold_stage.iip_kpis (kpi_name, kpi_label, base_year, kpi_value, kpi_text, unit,
                                 reference_period, reference_date, source_tables,
                                 transformation_version, gold_run_id, calculated_at)
SELECT k.kpi_name, k.kpi_label, k.base_year, k.kpi_value, k.kpi_text, k.unit,
       k.reference_period, k.reference_date, k.source_tables, p.tv, p.rid, p.ts
FROM kpis k CROSS JOIN p;
