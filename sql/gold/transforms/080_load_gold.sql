-- Publish: replace gold.* with gold_stage.* in a SINGLE transaction (executed by
-- gold_aggregator.load_gold_tables inside one connection). If anything fails the
-- whole statement block is rolled back and Metabase keeps seeing the previous data.
-- No parameters.
TRUNCATE gold.dim_period, gold.dim_financial_year, gold.monthly_iip_summary,
         gold.annual_iip_summary, gold.sector_performance, gold.category_analysis, gold.iip_kpis;

INSERT INTO gold.dim_period          SELECT * FROM gold_stage.dim_period;
INSERT INTO gold.dim_financial_year  SELECT * FROM gold_stage.dim_financial_year;
INSERT INTO gold.monthly_iip_summary SELECT * FROM gold_stage.monthly_iip_summary;
INSERT INTO gold.annual_iip_summary  SELECT * FROM gold_stage.annual_iip_summary;
INSERT INTO gold.sector_performance  SELECT * FROM gold_stage.sector_performance;
INSERT INTO gold.category_analysis   SELECT * FROM gold_stage.category_analysis;
INSERT INTO gold.iip_kpis            SELECT * FROM gold_stage.iip_kpis;
