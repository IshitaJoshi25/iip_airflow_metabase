# Data Lineage

Every record can be traced from a Metabase chart back to the exact API request that
produced it.

## End-to-end lineage diagram

```mermaid
flowchart LR
    subgraph SRC["Source"]
        A["MoSPI API<br/>/api/iip/getIIPData<br/>frequency=Monthly | Annually"]
        B["/api/iip/getIipBaseYear<br/>(reference data)"]
    end
    subgraph RAW["Raw – MinIO iip-data-lake"]
        R1["raw/iip/frequency=monthly/year=YYYY/month=MM/<br/>ingestion_ts=…/response*.json"]
        R2["raw/iip/frequency=annually/financial_year=YYYY-YY/<br/>ingestion_ts=…/response*.json"]
        RM["…/_metadata.json"]
        REF["reference/iip/base_years/latest.json"]
    end
    subgraph SIL["Silver – PostgreSQL"]
        S1["silver.iip_monthly"]
        S2["silver.iip_annual"]
        SM["silver.ingestion_metadata"]
        SP["silver.processed_files"]
        SR["silver.rejected_records"]
        SQ["silver.data_quality_results"]
        SL["silver.pipeline_lineage"]
    end
    subgraph GLD["Gold – PostgreSQL"]
        G1["gold.monthly_iip_summary"]
        G2["gold.annual_iip_summary"]
        G3["gold.sector_performance"]
        G4["gold.category_analysis"]
        G5["gold.iip_kpis"]
        G6["gold.dim_period / dim_financial_year"]
    end
    A -->|DAG 1| R1 & R2
    A -->|DAG 1| RM
    B -->|DAG 1| REF
    RM -->|DAG 1 save_ingestion_metadata| SM
    R1 -->|DAG 2| S1
    R2 -->|DAG 2| S2
    REF -.->|validation reference| S1 & S2
    R1 & R2 -->|DAG 2 invalid / duplicate| SR
    R1 & R2 -->|DAG 2| SP
    S1 -->|DAG 3 GENERAL| G1
    S1 -->|DAG 3 Sectoral CATEGORY| G3
    S1 -->|DAG 3 non-General| G4
    S2 -->|DAG 3 GENERAL+CATEGORY| G2
    S1 & S2 -->|DAG 3| G6
    G1 & G2 & G3 & G4 -->|DAG 3 070_kpis.sql| G5
    MB["Metabase dashboard"]
    G1 & G2 & G3 & G4 & G5 & G6 --> MB
```

## Lineage metadata captured

| Metadata | Raw `_metadata.json` | silver.ingestion_metadata | silver.iip_monthly / iip_annual (every row) | silver.pipeline_lineage | gold.* (every row) |
|---|---|---|---|---|---|
| source_system | ✓ | ✓ | ✓ | | via filter |
| source_endpoint / source_api | ✓ | ✓ | ✓ | ✓ (source_objects) | |
| source_frequency | ✓ | ✓ | ✓ | | |
| request parameters | ✓ | ✓ (jsonb) | | | |
| source_object_path | ✓ (object_keys) | ✓ | ✓ (exact page object) + `source_record_number` | ✓ | `source_tables` |
| ingestion_timestamp | ✓ | ✓ | ✓ | | |
| processing_timestamp | | | ✓ | ✓ | `calculated_at` |
| pipeline_run_id | ✓ | ✓ | ✓ | ✓ | `gold_run_id` |
| airflow_dag_id / task_id | ✓ | ✓ | ✓ | ✓ | |
| transformation_version | | | ✓ | ✓ | ✓ |
| record_count | ✓ | ✓ | | ✓ in/out | |
| processing_status | | ✓ `status` | | ✓ | |
| content hash | ✓ SHA-256 | ✓ | ✓ `record_hash` | | |

## How each gold dataset is produced

| Gold table | Silver source | Filter | Transformation (SQL file) |
|---|---|---|---|
| `gold.dim_period` | `silver.iip_monthly` | source system | distinct months + FY month/quarter (`010_dimensions.sql`) |
| `gold.dim_financial_year` | `silver.iip_monthly` ∪ `silver.iip_annual` | source system | distinct FYs (`010_dimensions.sql`) |
| `gold.monthly_iip_summary` | `silver.iip_monthly` | `hierarchy_level = 'GENERAL'` | levels (`020`), MoM via `LAG` over base_year series, YoY via `LAG` over (base_year, month), diff vs published growth (`060`) |
| `gold.annual_iip_summary` | `silver.iip_annual` | `hierarchy_level IN ('GENERAL','CATEGORY')` | levels (`030`), annual growth via `LAG` over (base_year, type, category) (`060`) |
| `gold.sector_performance` | `silver.iip_monthly` | `index_type='Sectoral' AND hierarchy_level='CATEGORY'` | harmonised `sector_group` (`040`), MoM/YoY + monthly YoY rank (`060`) |
| `gold.category_analysis` | `silver.iip_monthly` | `index_type <> 'General'` | category + sub-category rows (`050`), MoM/YoY + rank within group (`060`) |
| `gold.iip_kpis` | `gold_stage` monthly/sector/category/annual | latest base year, latest month | headline KPIs (`070_kpis.sql`) |

All gold tables are first built in `gold_stage`, then published by `080_load_gold.sql`
inside one transaction.

## Tracing a number back to its source (worked example)

```sql
-- 1. A gold value: latest General index
SELECT base_year, period_date, iip_index, gold_run_id FROM gold.monthly_iip_summary
ORDER BY period_date DESC LIMIT 1;

-- 2. The silver row behind it, with its raw object
SELECT index_value, source_object_path, source_record_number, ingestion_timestamp, pipeline_run_id
FROM silver.iip_monthly
WHERE hierarchy_level = 'GENERAL' AND base_year = '2022-23' AND period_date = '2026-10-01';

-- 3. The API request that produced that raw object
SELECT request_params, http_status, record_count, content_sha256, pipeline_run_id
FROM silver.ingestion_metadata
WHERE object_storage_path = '<folder part of source_object_path>';

-- 4. Every processing step of a run
SELECT airflow_dag_id, airflow_task_id, source_layer, target_layer,
       record_count_in, record_count_out, processing_status, processing_timestamp
FROM silver.pipeline_lineage ORDER BY processing_timestamp DESC LIMIT 20;
```

Then open MinIO (http://localhost:9001) → bucket `iip-data-lake` → the
`source_object_path` folder → `response.json` to see the original API response,
and record number *N* is the N-th element of its `data` array.
