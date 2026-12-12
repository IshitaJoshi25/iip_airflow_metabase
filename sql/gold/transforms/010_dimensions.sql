-- Period dimensions (calendar and financial-year attributes for dashboards).
-- Parameters: source_system
TRUNCATE gold_stage.dim_period;
INSERT INTO gold_stage.dim_period (period_date, calendar_year, month_number, month_name, month_short,
                                   year_month_label, financial_year, fy_month_number, fy_quarter)
SELECT DISTINCT
    period_date,
    calendar_year,
    month_number,
    month_name,
    LEFT(month_name, 3),
    LEFT(month_name, 3) || ' ' || calendar_year,
    financial_year,
    CASE WHEN month_number >= 4 THEN month_number - 3 ELSE month_number + 9 END,
    'Q' || (((CASE WHEN month_number >= 4 THEN month_number - 3 ELSE month_number + 9 END) - 1) / 3 + 1)
FROM silver.iip_monthly
WHERE source_system = %(source_system)s;

TRUNCATE gold_stage.dim_financial_year;
INSERT INTO gold_stage.dim_financial_year (financial_year, fy_start_year)
SELECT financial_year, LEFT(financial_year, 4)::SMALLINT
FROM (
    SELECT financial_year FROM silver.iip_monthly WHERE source_system = %(source_system)s
    UNION
    SELECT financial_year FROM silver.iip_annual  WHERE source_system = %(source_system)s
) fy;
