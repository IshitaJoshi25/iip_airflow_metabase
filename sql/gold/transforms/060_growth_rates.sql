-- =====================================================================
-- Growth rates for every gold_stage table.
--   MoM growth = (current - previous month)              / previous month              * 100
--   YoY growth = (current - same month previous year)    / same month previous year    * 100
--   Annual     = (current FY - previous FY)              / previous FY                 * 100
-- * LAG() looks at the previous row of the SAME base_year series only.
-- * The CASE guards check that the previous row really is the expected period,
--   so a gap in the data gives NULL instead of a wrong comparison.
-- * NULLIF(prev, 0) prevents division by zero.
-- No parameters.
-- =====================================================================

-- ---------------- monthly_iip_summary ----------------
WITH w AS (
    SELECT base_year, period_date,
           LAG(period_date)   OVER (PARTITION BY base_year ORDER BY period_date)                 AS prev_period,
           LAG(iip_index)     OVER (PARTITION BY base_year ORDER BY period_date)                 AS prev_index,
           LAG(calendar_year) OVER (PARTITION BY base_year, month_number ORDER BY calendar_year) AS py_year,
           LAG(iip_index)     OVER (PARTITION BY base_year, month_number ORDER BY calendar_year) AS py_index
    FROM gold_stage.monthly_iip_summary
)
UPDATE gold_stage.monthly_iip_summary t
SET prev_month_index = CASE WHEN w.prev_period = (t.period_date - INTERVAL '1 month')::DATE THEN w.prev_index END,
    prev_year_index  = CASE WHEN w.py_year = t.calendar_year - 1 THEN w.py_index END
FROM w
WHERE t.base_year = w.base_year AND t.period_date = w.period_date;

UPDATE gold_stage.monthly_iip_summary
SET mom_change     = iip_index - prev_month_index,
    mom_growth_pct = ROUND((iip_index - prev_month_index) / NULLIF(prev_month_index, 0) * 100, 2),
    yoy_growth_pct = ROUND((iip_index - prev_year_index)  / NULLIF(prev_year_index, 0)  * 100, 2);

UPDATE gold_stage.monthly_iip_summary
SET yoy_vs_source_diff_pct = ROUND(yoy_growth_pct - source_growth_rate_pct, 2);

-- ---------------- sector_performance ----------------
WITH w AS (
    SELECT base_year, period_date, sector_group,
           LAG(period_date)   OVER (PARTITION BY base_year, sector_group ORDER BY period_date)                 AS prev_period,
           LAG(iip_index)     OVER (PARTITION BY base_year, sector_group ORDER BY period_date)                 AS prev_index,
           LAG(calendar_year) OVER (PARTITION BY base_year, sector_group, month_number ORDER BY calendar_year) AS py_year,
           LAG(iip_index)     OVER (PARTITION BY base_year, sector_group, month_number ORDER BY calendar_year) AS py_index
    FROM gold_stage.sector_performance
)
UPDATE gold_stage.sector_performance t
SET prev_month_index = CASE WHEN w.prev_period = (t.period_date - INTERVAL '1 month')::DATE THEN w.prev_index END,
    prev_year_index  = CASE WHEN w.py_year = t.calendar_year - 1 THEN w.py_index END
FROM w
WHERE t.base_year = w.base_year AND t.period_date = w.period_date AND t.sector_group = w.sector_group;

UPDATE gold_stage.sector_performance
SET mom_growth_pct = ROUND((iip_index - prev_month_index) / NULLIF(prev_month_index, 0) * 100, 2),
    yoy_growth_pct = ROUND((iip_index - prev_year_index)  / NULLIF(prev_year_index, 0)  * 100, 2);

WITH r AS (
    SELECT base_year, period_date, sector_group,
           RANK() OVER (PARTITION BY base_year, period_date ORDER BY yoy_growth_pct DESC) AS rnk
    FROM gold_stage.sector_performance
    WHERE yoy_growth_pct IS NOT NULL
)
UPDATE gold_stage.sector_performance t
SET yoy_rank = r.rnk
FROM r
WHERE t.base_year = r.base_year AND t.period_date = r.period_date AND t.sector_group = r.sector_group;

-- ---------------- category_analysis ----------------
WITH w AS (
    SELECT base_year, period_date, index_type, category, sub_category,
           LAG(period_date)   OVER (PARTITION BY base_year, index_type, category, sub_category ORDER BY period_date) AS prev_period,
           LAG(iip_index)     OVER (PARTITION BY base_year, index_type, category, sub_category ORDER BY period_date) AS prev_index,
           LAG(calendar_year) OVER (PARTITION BY base_year, index_type, category, sub_category, month_number ORDER BY calendar_year) AS py_year,
           LAG(iip_index)     OVER (PARTITION BY base_year, index_type, category, sub_category, month_number ORDER BY calendar_year) AS py_index
    FROM gold_stage.category_analysis
)
UPDATE gold_stage.category_analysis t
SET prev_month_index = CASE WHEN w.prev_period = (t.period_date - INTERVAL '1 month')::DATE THEN w.prev_index END,
    prev_year_index  = CASE WHEN w.py_year = t.calendar_year - 1 THEN w.py_index END
FROM w
WHERE t.base_year = w.base_year AND t.period_date = w.period_date
  AND t.index_type = w.index_type AND t.category = w.category AND t.sub_category = w.sub_category;

UPDATE gold_stage.category_analysis
SET mom_growth_pct = ROUND((iip_index - prev_month_index) / NULLIF(prev_month_index, 0) * 100, 2),
    yoy_growth_pct = ROUND((iip_index - prev_year_index)  / NULLIF(prev_year_index, 0)  * 100, 2);

WITH r AS (
    SELECT base_year, period_date, index_type, category, sub_category,
           RANK() OVER (PARTITION BY base_year, period_date, index_type, hierarchy_level
                        ORDER BY yoy_growth_pct DESC) AS rnk
    FROM gold_stage.category_analysis
    WHERE yoy_growth_pct IS NOT NULL
)
UPDATE gold_stage.category_analysis t
SET yoy_rank_in_group = r.rnk
FROM r
WHERE t.base_year = r.base_year AND t.period_date = r.period_date
  AND t.index_type = r.index_type AND t.category = r.category AND t.sub_category = r.sub_category;

-- ---------------- annual_iip_summary ----------------
WITH w AS (
    SELECT base_year, financial_year, index_type, category,
           LAG(fy_start_year) OVER (PARTITION BY base_year, index_type, category ORDER BY fy_start_year) AS prev_fy,
           LAG(iip_index)     OVER (PARTITION BY base_year, index_type, category ORDER BY fy_start_year) AS prev_index
    FROM gold_stage.annual_iip_summary
)
UPDATE gold_stage.annual_iip_summary t
SET prev_year_index = CASE WHEN w.prev_fy = t.fy_start_year - 1 THEN w.prev_index END
FROM w
WHERE t.base_year = w.base_year AND t.financial_year = w.financial_year
  AND t.index_type = w.index_type AND t.category = w.category;

UPDATE gold_stage.annual_iip_summary
SET annual_growth_pct = ROUND((iip_index - prev_year_index) / NULLIF(prev_year_index, 0) * 100, 2);
