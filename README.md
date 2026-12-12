# Indian Industrial Production Analytics Platform

An end-to-end data engineering pipeline that ingests the **Index of Industrial Production (IIP)**
from the Government of India's official **MoSPI eSankhyiki API**, stores the original
responses in a **MinIO** data lake, cleans and models the data in **PostgreSQL**
(Medallion architecture: Raw → Silver → Gold), orchestrates everything with
**Apache Airflow**, and serves analytics-ready tables to **Metabase** dashboards.

Everything runs in **Docker**, so it works the same on any Windows, Mac or Linux computer.

**Contents:**
- [Run it on your computer (step by step)](#run-it-on-your-computer-step-by-step)
- [Put the project on GitHub (project owner, once)](#put-the-project-on-github-project-owner-once)
- [Everyday use](#everyday-use)
- [How it works](#business-problem)
- [Troubleshooting](#troubleshooting)

**Plain-language explanations:**
- [docs/pipeline_explained.md](docs/pipeline_explained.md): the whole process, stage by stage.
- [docs/data_schemas_explained.md](docs/data_schemas_explained.md): the data and its schemas at every stage.

---

## Run it on your computer (step by step)

**Total time:** about 30–40 minutes, mostly waiting for downloads.

**You need:**
- A computer with at least **8 GB RAM** and **15 GB free disk space**.
- An internet connection.

### Step 1 — Install the tools (once per computer)

| Tool | Why | Windows | Mac |
|---|---|---|---|
| **Git** | Downloads the project from GitHub | https://git-scm.com/download/win | Installed with Xcode tools: run `git --version` in Terminal |
| **VS Code** | Editor and terminal | https://code.visualstudio.com | same link |
| **Docker Desktop** | Runs Airflow, PostgreSQL, MinIO and Metabase | https://www.docker.com/products/docker-desktop | same link |
| **Python 3.10+** | Only for the small script that creates the passwords file | https://www.python.org/downloads (tick **"Add Python to PATH"**) | `python3` is usually already installed |

**Windows only:** you can install all four from PowerShell instead:
```powershell
winget install Git.Git Microsoft.VisualStudioCode Docker.DockerDesktop Python.Python.3.12
```

**After installing Docker Desktop:**
1. **Restart the computer.** Docker needs WSL 2, which only becomes active after a restart.
2. **Open Docker Desktop** and wait until the bottom-left corner says **"Engine running"**.
3. **Optional:** go to Docker Desktop → *Settings* → *Resources* and give Docker at least 6–8 GB of memory.

### Step 2 — Download (clone) the project in VS Code
1. Open **VS Code**.
2. Press **Ctrl+Shift+P** (Mac: **Cmd+Shift+P**), type **`Git: Clone`** and press Enter.
3. Paste the repository URL, `https://github.com/IshitaJoshi25/iip_airflow_metabase.git`.
   - For a **private** repository, VS Code asks you to sign in to GitHub. Click *Allow* and sign in through the browser.
4. Choose a folder to save it in, e.g. *Desktop*.
5. When VS Code asks **"Would you like to open the cloned repository?"**, click **Open**.
6. If VS Code asks whether you trust the authors, click **Yes, I trust the authors**.

### Step 3 — Open a terminal inside VS Code
Menu **Terminal → New Terminal** (or press **Ctrl+`**).
The terminal opens in the project folder. Run every command below in it.

Check that the tools work:
```powershell
git --version
docker --version
docker compose version
python --version          # Mac/Linux: python3 --version
```

### Step 4 — Create your passwords file (`.env`)
Passwords are **never** stored on GitHub, so each computer creates its own.
This command creates `.env` with strong random passwords:
```powershell
python scripts/generate_env.py         # Mac/Linux: python3 scripts/generate_env.py
```
You can open `.env` in VS Code to see your logins. They are used in Step 8 and Step 10.

### Step 5 — Start the whole stack
```powershell
docker compose up -d --build
```
The first time, this downloads and builds everything, which takes **5–15 minutes**.

Then check the status:
```powershell
docker compose ps
```
Wait until every service shows **`(healthy)`**. Re-run the command after a minute if not.
`airflow-init` is the exception: it runs once and then disappears from the list. That is expected.

| Service | What it is |
|---|---|
| `airflow-webserver`, `airflow-scheduler` | Airflow: runs the 3 pipelines |
| `airflow-postgres` | Airflow's own database |
| `warehouse-postgres` | The data warehouse (silver + gold) |
| `minio` | The data lake (raw files) |
| `metabase`, `metabase-postgres` | Dashboards |

### Step 6 — Switch on the 3 pipelines in Airflow
1. Open **http://localhost:8080** in your browser.
2. Log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` from your `.env`. The user is `admin`.
3. You will see 3 DAGs: `iip_api_ingestion`, `iip_raw_to_silver` and `iip_silver_to_gold`.
4. Click the **toggle switch** on the left of **all three** so they turn blue (unpaused).

Command-line alternative:
```powershell
docker compose exec airflow-scheduler airflow dags unpause iip_api_ingestion
docker compose exec airflow-scheduler airflow dags unpause iip_raw_to_silver
docker compose exec airflow-scheduler airflow dags unpause iip_silver_to_gold
```

### Step 7 — Load the full history (first run only)
A new computer starts with empty databases. Download all data since 1994 once:
1. In Airflow, click **`iip_api_ingestion`**, then the **▶ Trigger DAG** button (top right).
2. In the form, set **monthly_mode** = `backfill` and **annual_mode** = `backfill`.
3. Click **Trigger**.

Command-line alternative (Windows PowerShell 5):
```powershell
docker compose exec airflow-scheduler airflow dags trigger iip_api_ingestion --conf '{\"monthly_mode\": \"backfill\", \"annual_mode\": \"backfill\"}'
```

**What happens next:**
- **DAG 1** (~10 minutes) downloads ~430 months and years from the MoSPI API into MinIO.
- When it finishes, **DAG 2** (raw → silver) and then **DAG 3** (silver → gold) **start by themselves**. They take a few minutes.
- **Done** = all three DAGs show a green circle under *Runs* and **Failed = 0**.

Check the data arrived:
```powershell
docker compose exec warehouse-postgres psql -U iip_user -d iip_warehouse -c "SELECT kpi_label, kpi_value, reference_period FROM gold.iip_kpis ORDER BY kpi_name;"
```
You should see 11 KPIs, such as the latest IIP index and growth.

### Step 8 — Build the Metabase dashboard
```powershell
docker compose exec airflow-scheduler python scripts/setup_metabase.py
```
The script creates the Metabase login, connects it to the warehouse with a **read-only** user, and builds **16 charts**. It ends with `Dashboard ready: http://localhost:3000/dashboard/…`.

Open **http://localhost:3000**:
1. Log in with `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` from `.env`.
2. Go to **Collections → IIP Analytics → Indian Industrial Production (IIP)**.

### Step 9 — (Optional) Run the tests and export the evidence CSVs
```powershell
docker compose exec airflow-scheduler pytest                                        # 68 tests, all should pass
docker compose exec airflow-scheduler python scripts/export_transformation_evidence.py
```
The second command writes 3 CSV files to `exports/`. They show the same records before and after each DAG.

### Step 10 — Where to look at the data
| What | Where | Login (from `.env`) |
|---|---|---|
| Pipeline runs, task logs | Airflow, http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Raw files (data lake) | MinIO, http://localhost:9001 → *Object Browser* → `iip-data-lake` → `raw/iip/…` | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| Silver and gold tables | pgAdmin / DBeaver: host `localhost`, port **5433**, database `iip_warehouse` | `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` |
| Dashboard | Metabase, http://localhost:3000 | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` |

**pgAdmin desktop:**
1. Right-click *Servers* → *Register → Server*.
2. *General* tab: Name `IIP Warehouse`.
3. *Connection* tab: host `localhost`, port `5433`, database `iip_warehouse`, user `iip_user`, the password from `.env`, and tick **Save password**.
4. Open *Schemas* → `silver` / `gold` → *Tables* → right-click → *View/Edit Data*.

---

## Put the project on GitHub (project owner, once)
Do this on the computer that already has the project, using VS Code's built-in Git.

1. **Open the project folder in VS Code:** *File → Open Folder* → `DE_Project`.
2. **Sign in to GitHub:** click the 👤 *Accounts* icon at the bottom-left → *Sign in with GitHub*.
3. **Create the repository:**
   - Open the **Source Control** panel (Ctrl+Shift+G).
   - Click **Initialize Repository**, or **Publish to GitHub** if VS Code offers it directly.
4. **Check what will be uploaded.** The list of changed files must **not** contain:
   - `.env` (passwords)
   - `data_lake/` (local raw copy)
   - `logs/`

   `.gitignore` already excludes them. If you see `.env`, stop and do not upload.
5. **Commit:** type a message such as `Initial commit: IIP data pipeline`, then click **✓ Commit**. Click *Yes* if asked to stage all changes.
6. **Publish:**
   - Click **Publish Branch** / **Publish to GitHub**.
   - Choose **private** or **public**.
   - VS Code creates the repository and uploads the code.
7. **Share** the repository URL from GitHub's page. Others then follow [the steps above](#run-it-on-your-computer-step-by-step).

**Later changes:** Source Control → type a message → **✓ Commit** → **Sync Changes**.

**Other computers get the updates with:**
```powershell
git pull
docker compose up -d --build
```

---

## Everyday use
```powershell
docker compose up -d          # start (data from last time is kept)
docker compose ps             # status
docker compose logs -f airflow-scheduler    # follow the scheduler's log (Ctrl+C to stop)
docker compose down           # stop (data is kept in Docker volumes)
docker compose down -v        # stop AND delete all data (start from Step 7 again)
```
- **Docker Desktop must be running** before these commands.
- **New data arrives by itself:** once unpaused, DAG 1 runs **every day at 06:00** and picks up new and revised months. DAG 2, DAG 3 and the dashboard follow automatically.
- **If the computer was off at 06:00:** trigger `iip_api_ingestion` with ▶ (no config needed).

---

## Business problem
The IIP is India's headline measure of industrial output (mining, manufacturing,
electricity). MoSPI publishes it through an API, but analysts must repeatedly download,
reconcile four different base-year series, handle revisions, and compute growth rates.
This platform automates that into a reliable, auditable, refreshable data product.

## Objectives
- Automated, incremental and idempotent ingestion of monthly and annual IIP data
- Immutable raw history (every API response kept, never overwritten)
- Clean, validated, de-duplicated warehouse tables with full lineage
- Analytical tables: MoM / YoY / annual growth, sector and category performance, KPIs
- Data-quality checks recorded per run, rejected records kept for debugging
- Metabase dashboard on top of the gold layer (built automatically by a script)

## Architecture
```mermaid
flowchart LR
    API["MoSPI API<br/>getIIPData"] --> D1["Airflow DAG 1<br/>iip_api_ingestion"]
    D1 --> RAW[("MinIO<br/>raw layer")]
    RAW --> D2["Airflow DAG 2<br/>iip_raw_to_silver"]
    D2 --> SIL[("PostgreSQL<br/>silver")]
    SIL --> D3["Airflow DAG 3<br/>iip_silver_to_gold"]
    D3 --> GOLD[("PostgreSQL<br/>gold")]
    GOLD --> MB["Metabase<br/>dashboard"]
    D1 -. Dataset .-> D2 -. Dataset .-> D3
```
Details: [docs/architecture.md](docs/architecture.md)

## Technology stack
| Layer | Technology |
|---|---|
| Ingestion & transformation | Python 3.11, requests, pandas |
| Orchestration | Apache Airflow 2.10.5 (LocalExecutor, Dataset scheduling) |
| Data lake (raw) | MinIO (S3-compatible) |
| Warehouse (silver/gold) | PostgreSQL 16 |
| Transformations | SQL (window functions), pandas |
| Infrastructure | Docker, Docker Compose |
| Testing | pytest (unit + integration) |
| BI | Metabase (open source) |

## Data source – MoSPI eSankhyiki API (verified)
- `GET https://api.mospi.gov.in/api/iip/getIIPData` — no authentication needed (open API, rate-limited per IP)
- Required `frequency=Monthly|Annually`; filters `base_year`, `financial_year` (annual), `year` + `month_code` (monthly), `type`, `category_code`, `subcategory_code`
- Pagination: `page` + `limit` (max **200**); envelope `{data, meta_data{page,totalRecords,totalPages,recordPerPage}, msg, statusCode}`
- "No Data Found" comes back as HTTP 200 with an empty `data` list → handled as `NO_DATA`
- 17,239 monthly and 1,405 annual records across base years 1993-94, 2004-05, 2011-12, 2022-23

Full findings: [docs/api_discovery.md](docs/api_discovery.md)

## Medallion architecture
| Layer | Storage | What it holds |
|---|---|---|
| **Raw (Bronze)** | MinIO `iip-data-lake/raw/iip/frequency=…/year=…/month=…/ingestion_ts=…/response.json` | Original API JSON + `_metadata.json` |
| **Silver** | `iip_warehouse.silver` | `iip_monthly`, `iip_annual` (typed, validated, de-duplicated, lineage columns) + `ingestion_metadata`, `processed_files`, `rejected_records`, `data_quality_results`, `pipeline_lineage` |
| **Gold** | `iip_warehouse.gold` | `monthly_iip_summary`, `annual_iip_summary`, `sector_performance`, `category_analysis`, `iip_kpis`, `dim_period`, `dim_financial_year` |

## The three DAGs
| DAG | Trigger | Tasks |
|---|---|---|
| `iip_api_ingestion` | cron `IIP_INGESTION_SCHEDULE` (default 06:00 daily) or manual, with optional JSON config | start → validate_api_configuration → fetch_monthly / fetch_annual (parallel) → validate_api_response → upload_raw_data_to_minio → save_ingestion_metadata → end |
| `iip_raw_to_silver` | Dataset `raw` (when DAG 1 succeeds) or manual | start → list_raw_objects → download_raw_data → parse_json → flatten_records → validate_data → clean_and_transform → remove_duplicates → load_silver_tables → record_data_quality_metrics → end |
| `iip_silver_to_gold` | Dataset `silver` (when DAG 2 succeeds) or manual | start → validate_silver_data → 4 × calculate_* (parallel) → calculate_growth_rates → load_gold_tables → validate_gold_tables → end |

Ingestion modes (`.env` or per-run config): `incremental` (default: last 6 months / 2 FYs —
picks up MoSPI revisions), `backfill` (all history), `explicit` (chosen years/months).

## Data lineage
Every silver row stores `source_object_path` + `source_record_number` (the exact raw object
and position), `ingestion_timestamp`, `processing_timestamp`, `pipeline_run_id`,
`airflow_dag_id`, `airflow_task_id`, `transformation_version`. Every gold row stores
`source_tables`, `gold_run_id`, `transformation_version`. `silver.pipeline_lineage` logs each
step's record counts. See [docs/data_lineage.md](docs/data_lineage.md) (Mermaid diagram +
worked trace) and [docs/data_dictionary.md](docs/data_dictionary.md).

## Data quality
| Check | Level | Result |
|---|---|---|
| Required fields not null, numeric index/growth, valid year/month/financial year, frequency, base year (from `/getIipBaseYear` reference) and type | record | invalid rows → `silver.rejected_records` with reasons |
| Duplicate records (same key in one response) | batch | first kept, others → `rejected_records`; conflicting duplicates FAIL |
| Rejected-record ratio > 5 % | batch | DAG 2 fails |
| Year outside documented base-year coverage | batch | WARN |
| Missing expected monthly records (gaps in the General index) | table | WARN |
| Record count drop > 20 % vs previous ingestion of the same partition | partition | WARN |
| Gold = stage counts, gold monthly = silver General rows, impossible growth, required KPIs | gold | FAIL |
| Computed YoY vs MoSPI-published growth (±0.2 pp) | gold | WARN |

All results land in `silver.data_quality_results`.

## Installation & startup
See [Run it on your computer](#run-it-on-your-computer-step-by-step) above. Windows
details, desktop tools and mock mode: [docs/setup_guide.md](docs/setup_guide.md).

## Access
| Service | URL | Credentials (from `.env`) |
|---|---|---|
| Airflow UI | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| MinIO S3 API | http://localhost:9000 | same |
| PostgreSQL warehouse | `localhost:5433` / db `iip_warehouse` | `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` |
| Metabase dashboards | http://localhost:3000 | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` |

### Airflow
- **DAG status:** home page lists the 3 DAGs (tag `iip`); green/red circles = run states.
- **Trigger manually:** ▶ → *Trigger DAG* (or *w/ config* for e.g. `{"monthly_mode": "backfill", "annual_mode": "backfill"}`). CLI: `docker compose exec airflow-scheduler airflow dags trigger iip_api_ingestion`
- **Task logs:** open a DAG → *Grid* → click a task square → *Logs*.
- DAGs are created paused: unpause with the toggle or `airflow dags unpause <dag_id>`.

### MinIO
Console → *Object Browser* → `iip-data-lake` → `raw/iip/frequency=monthly/year=2026/month=10/…` → `response.json` → *Preview*/*Download*.

### PostgreSQL query examples
```powershell
docker compose exec warehouse-postgres psql -U iip_user -d iip_warehouse
```
```sql
-- Silver
SELECT base_year, period_date, index_type, category, sub_category, index_value, source_growth_rate_pct
FROM silver.iip_monthly WHERE hierarchy_level = 'GENERAL' ORDER BY period_date DESC LIMIT 12;

SELECT status, COUNT(*), SUM(record_count) FROM silver.ingestion_metadata GROUP BY status;
SELECT check_name, table_name, status, records_failed FROM silver.data_quality_results
ORDER BY execution_timestamp DESC LIMIT 20;
SELECT rejection_stage, rejection_reasons, raw_record FROM silver.rejected_records LIMIT 10;

-- Gold
SELECT period_date, iip_index, mom_growth_pct, yoy_growth_pct, source_growth_rate_pct
FROM gold.monthly_iip_summary WHERE is_latest_base_year ORDER BY period_date DESC LIMIT 12;

SELECT sector_group, iip_index, yoy_growth_pct, yoy_rank FROM gold.sector_performance
WHERE period_date = (SELECT MAX(period_date) FROM gold.sector_performance WHERE is_latest_base_year)
  AND is_latest_base_year ORDER BY yoy_rank;

SELECT kpi_label, kpi_value, kpi_text, reference_period FROM gold.iip_kpis ORDER BY kpi_name;

-- Lineage
SELECT airflow_dag_id, airflow_task_id, source_layer, target_layer, record_count_in, record_count_out,
       processing_status, processing_timestamp FROM silver.pipeline_lineage ORDER BY lineage_id DESC LIMIT 10;
```

## Transformation evidence (CSV)
```powershell
docker compose exec airflow-scheduler python scripts/export_transformation_evidence.py   # optional: --month 2025-03
```
Writes `exports/1_dag1_…`, `2_dag2_…`, `3_dag3_…` — the same records before and after each DAG.
Plain-language walkthrough of every stage: [docs/pipeline_explained.md](docs/pipeline_explained.md).

## Metabase dashboard
Build (or rebuild) the dashboard - 16 charts on the gold layer - with one command:
```powershell
docker compose exec airflow-scheduler python scripts/setup_metabase.py
```
Then open http://localhost:3000 → *IIP Analytics* → **Indian Industrial Production (IIP)**.
Charts, SQL and how to edit them: [docs/metabase_guide.md](docs/metabase_guide.md).

## Tests
```powershell
docker compose exec airflow-scheduler pytest                        # everything
docker compose exec airflow-scheduler pytest -m "not integration"   # unit tests (mocked API, in-memory storage)
docker compose exec airflow-scheduler pytest -m integration         # PostgreSQL + MinIO (separate test DB/bucket)
```
Covered: API parsing/pagination/retries/errors, monthly & annual ingestion, MinIO uploads and
immutability, JSON flattening, validation, cleaning, duplicate detection, idempotent PostgreSQL
loading, growth-rate calculations (including gaps), gold aggregation, lineage metadata, DAG structure.

## Project structure
```
dags/                 3 Airflow DAGs (thin wrappers)
src/ingestion/        API client, mock mode, MinIO storage
src/transformations/  raw parser, silver transformer, gold aggregator
src/database/         PostgreSQL client, schema manager, audit repository
src/validation/       API response validation, data-quality checks
src/pipeline/         task logic for each DAG
src/utils/            config, logging, run context
sql/silver, sql/gold  DDL, UPSERTs and gold transformations
config/               iip_config.yaml (documented defaults)
scripts/              .env generator, MinIO / warehouse initialisation, Metabase builder, CSV export
tests/                pytest suite
docs/                 architecture, API findings, lineage, data dictionary, Metabase, setup,
                      plain-language pipeline and schema explanations
exports/              transformation evidence CSVs (one per DAG)
```

## Troubleshooting
| Symptom | Fix |
|---|---|
| `docker` hangs / "Virtualization support not detected" | Restart Windows after installing WSL; enable VT-x in BIOS if needed; open Docker Desktop and wait for "Engine running" |
| Port 8080/9000/9001/5433 already in use | Stop the other program or change the left-hand port in `docker-compose.yml` (`WAREHOUSE_HOST_PORT` for Postgres) |
| `airflow-init` exits with an error | `docker compose logs airflow-init`; usually a wrong value in `.env`. Fix, then `docker compose up -d` |
| DAGs not visible | Wait ~30 s; check *Import errors* banner in the UI or `docker compose exec airflow-scheduler airflow dags list-import-errors` |
| DAG 2/3 never start | They run on Datasets: DAG 1 must finish **successfully** and DAGs must be unpaused |
| Ingestion fails with HTTP 429 | API rate limit; the client waits `retryAfter` automatically. Increase `IIP_REQUEST_DELAY_SECONDS` |
| API unreachable | Set `IIP_USE_MOCK=true` (synthetic, clearly labelled data) |
| Start completely fresh | `docker compose down -v` (deletes all volumes) then `docker compose up -d --build`, then Steps 6–8 |
| `.env` missing / `variable is not set` warnings | Run `python scripts/generate_env.py` (Step 4) |
| Passwords in `.env` changed after first start → login/DB errors | Databases keep the password they were created with. Restore the old `.env`, or reset with `docker compose down -v` |
| Port 3000 in use (Metabase) | Change `"3000:3000"` to e.g. `"3001:3000"` in `docker-compose.yml` and open http://localhost:3001 |
| `setup_metabase.py`: questions fail / no data | Run it after Step 7 has finished (gold must be loaded) |
| `git` / `docker` / `python` "not recognized" | Close and reopen VS Code after installing (refreshes PATH) |
| Mac with Apple chip: images slow | Normal on first start (emulation for some images); allow more memory in Docker Desktop |
