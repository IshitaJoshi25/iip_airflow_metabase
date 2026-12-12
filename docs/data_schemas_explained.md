# Data and Schemas at Every Stage — Explained Simply

A **schema** is the *shape* of the data: which columns exist, what type each one is
(text, number, date) and what one row means. This is called the **grain**.
At each stage below you'll find:
- what one record represents
- the columns
- an example
- what changes before the next stage

For the full technical column list, see [data_dictionary.md](data_dictionary.md).

```
STAGE        WHERE                   FORMAT           ONE ROW / RECORD MEANS
──────────── ─────────────────────── ──────────────── ───────────────────────────────────────────
0 Source     MoSPI API               JSON (text)      one index number as published
1 Raw        MinIO (files)           JSON files       one API reply, saved untouched
2 Silver     PostgreSQL "silver"     typed tables     one clean index number + where it came from
3 Gold       PostgreSQL "gold"       summary tables   one ready-made answer (e.g. a month's growth)
4 Metabase   reads gold              charts           a picture of gold
```

---

## Stage 0 — The source (MoSPI API)

**Format:** JSON, plain text organised as `{"name": value}` pairs.
**One record** is one index value, for one base year, one period and one category.

The reply has two parts: an **envelope** (the information about the reply) and **data** (the records).

```json
{
  "data": [ ...records... ],
  "meta_data": {"page": 1, "totalRecords": 43, "totalPages": 1, "recordPerPage": 200},
  "msg": "Data fetched successfully",
  "statusCode": true
}
```

**Fields in each record** (these are exactly what the API sends; no fields are invented):

| Field | Example (monthly) | Example (annual) | Type as sent | Meaning |
|---|---|---|---|---|
| `base_year` | `"2022-23"` | `"2022-23"` | text | Which series (the year set to 100) |
| `year` | `2026` | `"2025-26"` | number for monthly, **text** for annual | Calendar year, or financial year |
| `month` | `"October"` | *(field absent)* | text | Month name, monthly data only |
| `type` | `"Sectoral"` | `"General"` | text | `General`, `Sectoral` or `Use-based category` |
| `category` | `"Mining & Quarrying"` | `"General"` | text | Sector or use-based group |
| `sub_category` | `"Fuel Minerals"` | `""` | text, `""` for totals | Industry inside the category |
| `index` | `"104.5"` | `"117.7"` | **text**, even though it's a number | The index value |
| `growth_rate` | `"4.6"` | `"4.3"` | text, or `null` | Growth % as published by MoSPI |

**There are three levels mixed together in one list.** For example, October 2026 has 43 records:
- **1 General** row: the overall total for all industry.
- **10 Category** rows: 4 sectors and 6 use-based groups.
- **32 Sub-category** rows: individual industries such as "Fuel Minerals" or "Food products".

**Problems that later stages must fix:**
- Numbers arrive as text.
- The month is a word.
- `year` means different things in monthly and annual data.
- Blanks are written two ways (`""` and `null`).
- The levels are mixed together.
- Names change between series: "Mining" in the 2011-12 series and "Mining & Quarrying" in 2022-23.

---

## Stage 1 — Raw layer (MinIO), after DAG 1

**Format:** files in a "bucket" (`iip-data-lake`), the cloud equivalent of a folder.
**One record** is one API reply. The `data` array inside it is **exactly** the source above.

### Folder schema: the "address" of each file
```
raw/iip/frequency=monthly/year=2026/month=10/ingestion_ts=20261211T070013303237Z/response.json
raw/iip/frequency=monthly/year=2026/month=10/ingestion_ts=20261211T070013303237Z/_metadata.json
raw/iip/frequency=annually/financial_year=2025-26/ingestion_ts=.../response.json
```
| Folder part | Meaning |
|---|---|
| `frequency=monthly` / `annually` | Which kind of data |
| `year=2026/month=10` or `financial_year=2025-26` | Which period. This is called a **partition**: one folder per period, so a single month is easy to find |
| `ingestion_ts=…` | When it was downloaded. A new download gets a **new folder**, so old ones are never overwritten |
| `response.json` | The API reply, byte-for-byte |
| `_metadata.json` | The "delivery slip" (see below). It is written **last**, so its presence means the folder is complete |

### `_metadata.json` schema (added by DAG 1)
| Field | Example | Why it exists |
|---|---|---|
| `source_url`, `request_params` | `…/getIIPData`, `{frequency: Monthly, year: 2026, month_code: 10, limit: 200}` | Exactly what was asked, so the request can be repeated |
| `ingestion_timestamp` | `2026-12-11T07:00:13Z` | When it was downloaded |
| `http_status`, `api_message` | `200`, `Data fetched successfully` | Did the request succeed |
| `total_records_reported`, `record_count` | `43`, `43` | What the API said it sent vs what arrived, which must match |
| `content_sha256` | `3570ed28…` | Fingerprint of the file. If the content hasn't changed, the next download is skipped |
| `pipeline_run_id`, `airflow_dag_id`, `airflow_task_id` | `iip_api_ingestion` … | Which run produced it |
| `is_synthetic_mock_data` | `false` | Guarantees this is real MoSPI data, not test data |

**Size:** 423 folders (391 months + 32 financial years), holding 17,239 monthly and 1,405 annual records.

### Schema change, Raw → Silver
- **Before:** nested JSON text with loose types.
- **After:** **rows and columns with fixed types.**
- Silver also adds new columns: dates, financial year, hierarchy level, harmonised sector and lineage.

---

## Stage 2 — Silver layer (PostgreSQL schema `silver`), after DAG 2

**Format:** database tables. Every column has a **fixed type**, and the database refuses values that don't fit. For example, an index must be a number greater than 0.

### Main table: `silver.iip_monthly` (17,239 rows)
**One row** = one index value for one *base year + month + type + category + sub-category*.
That combination is the **natural key**: it can appear only once, so duplicates are impossible.

| Column group | Columns | Type | Example | Came from |
|---|---|---|---|---|
| **Identity** | `record_id` | number | `17228` | Generated by the database |
| **When** | `base_year` | text | `2022-23` | API `base_year` |
| | `calendar_year`, `month_number`, `month_name` | number, number, text | `2026`, `10`, `October` | API `year` + `month`, converted |
| | `period_date` | **date** | `2026-10-01` | Built from year + month |
| | `financial_year` | text | `2026-27` | Calculated (April–March) |
| **What** | `index_type`, `category`, `sub_category` | text | `Sectoral`, `Mining & Quarrying`, `Fuel Minerals` | API, trimmed. `""` becomes **NULL** |
| | `hierarchy_level` | text | `SUB_CATEGORY` | **New:** GENERAL / CATEGORY / SUB_CATEGORY |
| | `sector_group` | text | `Mining` | **New:** the same name across all series |
| **Values** | `index_value` | **number** | `104.5000` | API `index` (was text) |
| | `source_growth_rate_pct` | number | `4.6000` | API `growth_rate` (was text) |
| **Change check** | `record_hash` | text (64 chars) | `9f2c…` | **New:** fingerprint that shows whether MoSPI revised the value |
| **Lineage** (where it came from) | `source_system`, `source_endpoint`, `source_frequency` | text | `MOSPI_ESANKHYIKI`, `/api/iip/getIIPData`, `Monthly` | Metadata file |
| | `source_object_path`, `source_record_number` | text, number | `raw/iip/…/response.json`, `2` | **Exact raw file and position** |
| | `ingestion_timestamp`, `processing_timestamp` | timestamp | `2026-12-11 07:00`, `07:20` | When downloaded, when cleaned |
| | `pipeline_run_id`, `airflow_dag_id`, `airflow_task_id`, `transformation_version` | text | `iip_raw_to_silver`, `1.0.0` | Which run and which version of the rules |

**How `sector_group` works.** The same sector gets one name across all four series:

| base_year | category (as MoSPI wrote it) | sector_group |
|---|---|---|
| 1993-94, 2004-05, 2011-12 | Mining | **Mining** |
| 2022-23 | Mining & Quarrying | **Mining** |

### `silver.iip_annual` (1,405 rows)
- **Same design** as the monthly table.
- **The time columns are different:** `financial_year` (`2025-26`) and `fy_start_year` (`2025`) replace the month columns, because annual data has no month.
- **One row** = one index value per *base year + financial year + type + category + sub-category*.

### Supporting tables in silver (for audit and quality)
| Table | One row means | Rows now | Purpose |
|---|---|---|---|
| `ingestion_metadata` | one API request by DAG 1 | 437 | Download log: status, counts, fingerprint, errors |
| `processed_files` | one raw folder processed by DAG 2 | 423 | Bookmark so no folder is processed twice |
| `rejected_records` | one bad record | 0 | The record **as received**, plus the stage and the reasons it failed |
| `data_quality_results` | one check in one run | 66 | PASS / WARN / FAIL with counts |
| `pipeline_lineage` | one load step | 17 | "Read X records from layer A, wrote Y to layer B" |

### Schema change, Silver → Gold
- **Before:** detailed rows, one per published number.
- **After:** **filtered** to the level each question needs, then **enriched** with calculated columns: previous month, previous year, growth %, ranks and KPIs.
- Gold is many rows into few for the totals, plus new columns.

---

## Stage 3 — Gold layer (PostgreSQL schema `gold`), after DAG 3

**Format:** small tables, each built to answer one kind of business question. Gold is
**rebuilt in full** each run, then swapped in all at once.

Every gold table also has 4 **audit columns**:
- `source_tables`: which silver tables it was built from.
- `transformation_version`
- `gold_run_id`
- `calculated_at`

### `gold.monthly_iip_summary` (562 rows): "How is total industry doing?"
**One row** = one month in one base-year series. Only the **GENERAL** (overall total) silver row is used.

| Column | Example (Oct 2026) | How it was made |
|---|---|---|
| `base_year`, `period_date`, `calendar_year`, `month_number`, `month_name`, `financial_year` | `2022-23`, `2026-10-01`, … | From silver |
| `iip_index` | `126.3` | silver `index_value` |
| `prev_month_index` | `123.8` | The previous month's value, in the same series |
| `mom_change` / `mom_growth_pct` | `2.5` / `2.02` | This month vs last month |
| `prev_year_index` | `111.6` | The same month last year, in the same series |
| `yoy_growth_pct` | `13.17` | **Calculated by our pipeline** |
| `source_growth_rate_pct` | `13.2` | What MoSPI published |
| `yoy_vs_source_diff_pct` | `-0.03` | Ours minus MoSPI's, a built-in accuracy check |
| `is_latest_base_year` | `true` | Flags the current series (2022-23) for the dashboard |

### `gold.sector_performance` (1,729 rows): "Which sector is growing fastest?"
**One row** = one sector in one month in one series. Built from the **Sectoral, CATEGORY-level** silver rows.

| sector_group | source_category | iip_index | yoy_growth_pct | yoy_rank |
|---|---|---|---|---|
| Electricity | Electricity & Gas Supply | 127.8 | 21.02 | **1** |
| Manufacturing | Manufacturing | 128.6 | 14.31 | 2 |
| Water Supply & Waste Management | Water Supply, Sewerage & Waste Management | 147.4 | 4.39 | 3 |
| Mining | Mining & Quarrying | 105.3 | -0.57 | 4 |

The other columns are the same time columns as above, plus `prev_month_index`, `mom_growth_pct`, `prev_year_index` and `source_growth_rate_pct`.

### `gold.category_analysis` (16,677 rows): "Which goods and industries are growing?"
- **One row** = one category or industry in one month in one series.
- **Built from:** all **non-General** silver rows.
- **Extra columns:**
  - `index_type` (Sectoral or Use-based category)
  - `sub_category`, set to `All` for category totals
  - `hierarchy_level`
  - `yoy_rank_in_group`: rank among its peers that month
- **Feeds:** the "Use-based categories" chart and the Top/Bottom 10 industries charts.

### `gold.annual_iip_summary` (434 rows): "How did each financial year go?"
- **One row** = one category in one financial year in one series. GENERAL and CATEGORY levels only.
- **Columns:** `financial_year`, `fy_start_year`, `index_type`, `category`, `hierarchy_level`, `sector_group`, `iip_index`, `prev_year_index`, `annual_growth_pct` (calculated), `source_growth_rate_pct` (published).
- **Example:** 2025-26 General 117.7, growth **4.25%**; MoSPI published 4.3%.

### `gold.iip_kpis` (11 rows): "Headline numbers"
- **One row** = one KPI.
- **Columns:** `kpi_name`, `kpi_label`, `kpi_value`, `kpi_text`, `unit`, `reference_period`, `reference_date`, `base_year`.

| kpi_label | kpi_value | kpi_text | reference_period |
|---|---|---|---|
| Latest IIP index (General) | 126.30 | | Oct 2026 |
| Latest year-on-year growth (computed) | 13.17 % | | Oct 2026 |
| Financial-year-to-date growth | 7.58 % | 7 months of 2026-27 | 2026-27 |
| Best-performing sector (YoY) | 21.02 % | Electricity | Oct 2026 |
| Weakest sector (YoY) | -0.57 % | Mining | Oct 2026 |
| Best use-based category (YoY) | 22.52 % | Capital Goods | Oct 2026 |

### Calendar tables (dimensions)
| Table | One row means | Columns |
|---|---|---|
| `dim_period` | one month | `period_date`, `calendar_year`, `month_number`, `month_name`, `month_short`, `year_month_label` (`Oct 2026`), `financial_year`, `fy_month_number` (April = 1), `fy_quarter` (Q1 = Apr–Jun) |
| `dim_financial_year` | one financial year | `financial_year`, `fy_start_year` |

They hold calendar facts in one place, so charts can group by quarter or financial year.

*(There is also an internal schema, `gold_stage`, with identical tables. DAG 3 builds there first and then copies everything into `gold` in one step, so the dashboard never sees half-built data. Metabase cannot see `gold_stage`.)*

---

## Stage 4 — Metabase

- **No new schema.** Metabase runs SQL `SELECT` queries on the gold tables (and on `silver.data_quality_results`) through a **read-only** user.
- Each chart is one saved query. For example, "Sector YoY Growth" = `SELECT sector_group, yoy_growth_pct FROM gold.sector_performance WHERE … latest month`.

---

## One number, followed through every schema

| Stage | How "Mining – Fuel Minerals, October 2026" looks |
|---|---|
| Source / Raw | `{"category":"Mining & Quarrying","sub_category":"Fuel Minerals","month":"October","year":2026,"index":"104.5","growth_rate":"4.6"}` in `raw/iip/…/month=10/…/response.json`, record #2 |
| Silver | `period_date 2026-10-01 · financial_year 2026-27 · hierarchy_level SUB_CATEGORY · sector_group Mining · index_value 104.5000 · source_growth_rate_pct 4.6000 · source_object_path raw/iip/… · source_record_number 2` |
| Gold | Row in `category_analysis` with `prev_year_index`, `yoy_growth_pct` and `yoy_rank_in_group`. The Mining **sector total** (105.3, −0.57%) is in `sector_performance` |
| Metabase | One bar in "Top/Bottom 10 Industries"; Mining is the last bar in "Sector YoY Growth" |
