# Data Dictionary

## 1. Raw layer (MinIO `iip-data-lake`)

### Object layout
| Path | Content |
|---|---|
| `raw/iip/frequency=monthly/year=YYYY/month=MM/ingestion_ts=<UTC yyyymmddThhmmssffffffZ>/response.json` | Page 1 of the API response, original bytes |
| `…/response_page_002.json` … | Further pages (only if a request has more than 200 records) |
| `…/_metadata.json` | Ingestion metadata; written last (folder-complete marker) |
| `raw/iip/frequency=annually/financial_year=YYYY-YY/ingestion_ts=…/…` | Same, for annual data |
| `raw/iip_mock/…` | Same layout, **synthetic** mock data only |
| `reference/iip/base_years/latest.json` | Base years published by `/api/iip/getIipBaseYear` |
| `staging/<pipeline>/<run_id>/…` | Temporary task-to-task files (deleted after successful runs) |

### API record fields (inside `response.json` → `data[]`)
| Field | Type | Description |
|---|---|---|
| `base_year` | string | Base year of the index series (`1993-94`, `2004-05`, `2011-12`, `2022-23`) |
| `year` | int (Monthly) / string (Annually) | Calendar year (Monthly) or financial year `YYYY-YY` (Annually) |
| `month` | string | Month name (Monthly only) |
| `type` | string | `General`, `Sectoral`, `Use-based category` |
| `category` | string | Sector / use-based category (`General` for the overall index) |
| `sub_category` | string | Sub-category; empty string for category totals |
| `index` | string | Index value (numeric text) |
| `growth_rate` | string / null | Year-on-year growth (%) as published by MoSPI |

### `_metadata.json` fields
`source_api, source_system, source_endpoint, source_url, frequency, request_params, partition_key,
ingestion_timestamp, pipeline_run_id, airflow_dag_id, airflow_task_id, http_status, api_message,
total_records_reported, record_count, page_count, object_storage_path, object_keys, content_sha256,
is_synthetic_mock_data`

## 2. Silver layer (`iip_warehouse.silver`)

### `silver.iip_monthly` / `silver.iip_annual`
| Column | Type | Source / rule |
|---|---|---|
| record_id | bigserial PK | surrogate key |
| base_year | varchar(7) | API `base_year` |
| calendar_year | smallint | *monthly*: API `year` |
| month_number | smallint 1–12 | *monthly*: from API `month` name |
| month_name | varchar | *monthly*: API `month` (title case) |
| period_date | date | *monthly*: first day of the month |
| financial_year | varchar(7) | *monthly*: derived (Apr–Mar); *annual*: API `year` |
| fy_start_year | smallint | *annual*: first year of FY |
| index_type | varchar | API `type` |
| category | varchar | API `category` (whitespace normalised) |
| sub_category | varchar, NULL | API `sub_category`; `''` → NULL |
| hierarchy_level | varchar | `GENERAL` (type General) / `CATEGORY` (no sub_category) / `SUB_CATEGORY` |
| sector_group | varchar, NULL | Harmonised sector for Sectoral rows (`Mining`, `Manufacturing`, `Electricity`, `Water Supply & Waste Management`), `General` for the overall index, NULL for use-based |
| index_value | numeric(14,4) > 0 | API `index` cast to number |
| source_growth_rate_pct | numeric(12,4), NULL | API `growth_rate` cast to number |
| record_hash | char(64) | SHA-256 of natural key + values |
| source_system | varchar | `MOSPI_ESANKHYIKI` (or `SYNTHETIC_MOCK`) |
| source_endpoint | varchar | `/api/iip/getIIPData` |
| source_frequency | varchar | `Monthly` / `Annually` |
| source_object_path | text | Exact MinIO object key of the raw page |
| source_record_number | int | 1-based position inside that object's `data` array |
| ingestion_timestamp | timestamptz | When DAG 1 fetched the data |
| processing_timestamp | timestamptz | When DAG 2 loaded the row |
| pipeline_run_id, airflow_dag_id, airflow_task_id | varchar | Airflow run that loaded the row |
| transformation_version | varchar | Version of transformation logic (`config/iip_config.yaml`) |
| first_loaded_at | timestamptz | First insert time |

Natural keys (UNIQUE NULLS NOT DISTINCT): monthly `(base_year, calendar_year, month_number, index_type, category, sub_category)`;
annual `(base_year, financial_year, index_type, category, sub_category)`.

### Audit tables
| Table | Purpose | Key columns |
|---|---|---|
| `silver.ingestion_metadata` | One row per API request of DAG 1 | pipeline_run_id, source_frequency, partition_key, request_params, http_status, record_count, total_records_reported, page_count, object_storage_path, object_keys, content_sha256, **status** (`SUCCESS`, `NO_DATA`, `SKIPPED_UNCHANGED`, `INVALID`, `FAILED`), error_message |
| `silver.processed_files` | Raw folders already loaded (incremental processing) | object_folder PK, records_read/loaded/rejected, status |
| `silver.rejected_records` | Invalid / duplicate records, kept for debugging | source_object_path, source_record_number, rejection_stage (`parse`, `validation`, `deduplication`), rejection_reasons (jsonb), raw_record (jsonb) |
| `silver.data_quality_results` | Every DQ check result | check_name, table_name, records_checked, records_passed, records_failed, status (`PASS`/`WARN`/`FAIL`), details, execution_timestamp, pipeline_run_id |
| `silver.pipeline_lineage` | One row per data-moving step | source_layer → target_layer, record_count_in/out, processing_status, transformation_version |

## 3. Gold layer (`iip_warehouse.gold`)

Common lineage columns on every fact table: `source_tables`, `transformation_version`,
`gold_run_id`, `calculated_at`. `is_latest_base_year` = row belongs to the newest base-year series.

### `gold.monthly_iip_summary` — PK (base_year, period_date)
| Column | Meaning |
|---|---|
| iip_index | General (overall) IIP for the month |
| prev_month_index, mom_change, mom_growth_pct | Previous month (same base year) and month-on-month change / growth % |
| prev_year_index, yoy_growth_pct | Same month previous year (same base year) and YoY growth %, computed |
| source_growth_rate_pct | Growth rate published by MoSPI |
| yoy_vs_source_diff_pct | computed YoY − published growth (validation) |
| calendar_year, month_number, month_name, financial_year | Period attributes |

### `gold.annual_iip_summary` — PK (base_year, financial_year, index_type, category)
`fy_start_year, hierarchy_level (GENERAL|CATEGORY), sector_group, iip_index, prev_year_index,
annual_growth_pct, source_growth_rate_pct`

### `gold.sector_performance` — PK (base_year, period_date, sector_group)
`sector_group` (harmonised), `source_category` (label as published), `iip_index`, MoM/YoY columns,
`yoy_rank` (1 = fastest-growing sector that month).

### `gold.category_analysis` — PK (base_year, period_date, index_type, category, sub_category)
Use-based categories and all sub-categories (`sub_category = 'All'` for category totals),
`hierarchy_level`, MoM/YoY columns, `yoy_rank_in_group` (rank within base year, month, type and level).

### `gold.iip_kpis` — PK kpi_name
| kpi_name | Meaning |
|---|---|
| latest_iip_index | Latest General index |
| latest_mom_growth_pct / latest_yoy_growth_pct | Computed growth for the latest month |
| latest_official_growth_pct | MoSPI-published growth for the latest month |
| fytd_growth_pct | Average index of the current FY's months vs the same months last year |
| best_sector_yoy / worst_sector_yoy | Sector (in `kpi_text`) with highest / lowest YoY in the latest month |
| best_use_based_category_yoy / worst_use_based_category_yoy | Same for use-based categories |
| latest_annual_iip_index / latest_annual_growth_pct | Latest financial year (annual data) |

Columns: `kpi_label, base_year, kpi_value, kpi_text, unit (index|percent), reference_period, reference_date`.

### Dimensions
| Table | Columns |
|---|---|
| `gold.dim_period` | period_date PK, calendar_year, month_number, month_name, month_short, year_month_label, financial_year, fy_month_number (Apr=1), fy_quarter |
| `gold.dim_financial_year` | financial_year PK, fy_start_year |
