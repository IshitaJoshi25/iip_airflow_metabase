-- Idempotent UPSERT of monthly records (executed with psycopg2.extras.execute_values).
-- A newer ingestion of the same natural key replaces the older values (MoSPI revises
-- recent months); an OLDER ingestion processed late never overwrites newer data.
INSERT INTO silver.iip_monthly (
    base_year, calendar_year, month_number, month_name, period_date, financial_year,
    index_type, category, sub_category, hierarchy_level, sector_group,
    index_value, source_growth_rate_pct, record_hash,
    source_system, source_endpoint, source_frequency, source_object_path, source_record_number,
    ingestion_timestamp, processing_timestamp, pipeline_run_id, airflow_dag_id, airflow_task_id,
    transformation_version
) VALUES %s
ON CONFLICT ON CONSTRAINT uq_iip_monthly_natural_key DO UPDATE SET
    month_name             = EXCLUDED.month_name,
    period_date            = EXCLUDED.period_date,
    financial_year         = EXCLUDED.financial_year,
    hierarchy_level        = EXCLUDED.hierarchy_level,
    sector_group           = EXCLUDED.sector_group,
    index_value            = EXCLUDED.index_value,
    source_growth_rate_pct = EXCLUDED.source_growth_rate_pct,
    record_hash            = EXCLUDED.record_hash,
    source_system          = EXCLUDED.source_system,
    source_endpoint        = EXCLUDED.source_endpoint,
    source_frequency       = EXCLUDED.source_frequency,
    source_object_path     = EXCLUDED.source_object_path,
    source_record_number   = EXCLUDED.source_record_number,
    ingestion_timestamp    = EXCLUDED.ingestion_timestamp,
    processing_timestamp   = EXCLUDED.processing_timestamp,
    pipeline_run_id        = EXCLUDED.pipeline_run_id,
    airflow_dag_id         = EXCLUDED.airflow_dag_id,
    airflow_task_id        = EXCLUDED.airflow_task_id,
    transformation_version = EXCLUDED.transformation_version
WHERE silver.iip_monthly.ingestion_timestamp <= EXCLUDED.ingestion_timestamp
RETURNING (xmax = 0) AS inserted
