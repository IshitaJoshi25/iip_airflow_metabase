# Setup Guide (Windows)

## 0. Raw ingestion without Docker (optional)
The raw layer can be built with plain Python (needs only `requests` and `PyYAML`):
```powershell
python scripts/run_raw_ingestion_local.py                    # full history
python scripts/run_raw_ingestion_local.py --mode incremental # recent months only
```
Files land in `data_lake/iip-data-lake/raw/iip/...` with exactly the MinIO layout. Once the
stack is running, copy them into MinIO and register the runs, then run DAG 2:
```powershell
docker compose exec airflow-scheduler python scripts/sync_local_raw_to_minio.py
docker compose exec airflow-scheduler airflow dags trigger iip_raw_to_silver
```

## 1. Prerequisites
| Need | Check |
|---|---|
| Docker Desktop (WSL 2 backend) | `docker --version` and `docker compose version` |
| Docker engine running | `docker run --rm hello-world` prints "Hello from Docker!" |
| ~8 GB RAM for Docker (Airflow + Metabase) | Docker Desktop → Settings → Resources |
| Internet access to `api.mospi.gov.in` | `curl "https://api.mospi.gov.in/api/iip/getIIPData?frequency=Annually&limit=1"` |

If Docker Desktop shows **"Virtualization support not detected"**: restart Windows after
installing WSL; if it persists, enable *Intel VT-x / AMD-V* in the BIOS.

## 2. Configure
```powershell
cd C:\Users\<you>\Desktop\DE_Project
python scripts/generate_env.py   # creates .env with random passwords (never overwrites an existing .env)
```
Manual alternative: `copy .env.example .env`, then replace every `<placeholder>`. Fernet key:
`python -c "import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`

## 3. Start
```powershell
docker compose up -d --build
```
The first start downloads images and builds the Airflow image (5–10 min). Expected:
```
✔ Container de_project-airflow-postgres-1     Healthy
✔ Container de_project-warehouse-postgres-1   Healthy
✔ Container de_project-minio-1                Healthy
✔ Container de_project-airflow-init-1         Exited (0)
✔ Container de_project-airflow-webserver-1    Started
✔ Container de_project-airflow-scheduler-1    Started
✔ Container de_project-metabase-postgres-1    Healthy
✔ Container de_project-metabase-1             Started
```
Check: `docker compose ps` → webserver/scheduler `healthy` after ~1 min.
`docker compose logs airflow-init` should end with `Initialisation complete`.

## 4. Open the UIs
| UI | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| PostgreSQL (pgAdmin / DBeaver / psql) | `localhost:5433`, db `iip_warehouse` | `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` |
| Metabase dashboards | http://localhost:3000 | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` |

### Desktop tools (instead of the browser)
**pgAdmin 4 (desktop)** → right-click *Servers* → *Register* → *Server…*
| Tab | Field | Value |
|---|---|---|
| General | Name | `IIP Warehouse (Docker)` |
| Connection | Host name/address | `localhost` |
| Connection | Port | `5433` (not 5432 - that is a locally installed PostgreSQL) |
| Connection | Maintenance database | `iip_warehouse` |
| Connection | Username / Password | `WAREHOUSE_USER` / `WAREHOUSE_PASSWORD` from `.env` (tick *Save password*) |

Then *Databases → iip_warehouse → Schemas → silver / gold → Tables* → right-click a table →
*View/Edit Data → All Rows*.

**MinIO with WinSCP (free desktop S3 client)** → *New Site*
| Field | Value |
|---|---|
| File protocol | `Amazon S3` |
| Encryption | `No encryption` |
| Host name / Port | `localhost` / `9000` |
| Access key ID / Secret access key | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` from `.env` |
| Advanced… → Environment → S3 → URL style | `Path` |

*Login* → open `iip-data-lake/raw/iip/...`; double-click a `response.json` to view it.

**Without any tool:** `data_lake\iip-data-lake\` in File Explorer / VS Code is an identical local
copy of the raw layer (created by `scripts/run_raw_ingestion_local.py`).

## 5. First run (full history)
DAGs start **paused**. Unpause all three, then trigger a backfill:
```powershell
docker compose exec airflow-scheduler airflow dags unpause iip_api_ingestion
docker compose exec airflow-scheduler airflow dags unpause iip_raw_to_silver
docker compose exec airflow-scheduler airflow dags unpause iip_silver_to_gold
docker compose exec airflow-scheduler airflow dags trigger iip_api_ingestion --conf '{\"monthly_mode\": \"backfill\", \"annual_mode\": \"backfill\"}'
```
(or in the UI: ▶ *Trigger DAG w/ config* and paste `{"monthly_mode": "backfill", "annual_mode": "backfill"}`).
The backfill makes ~430 API calls (one per month since 1994 and per financial year) and
takes ~10 minutes. DAG 2 and DAG 3 then start automatically.

Daily runs afterwards use incremental mode (last 6 months, last 2 financial years).

### Build the Metabase dashboard (once, after gold is loaded)
```powershell
docker compose exec airflow-scheduler python scripts/initialize_database.py   # creates the read-only metabase_reader login
docker compose exec airflow-scheduler python scripts/setup_metabase.py        # admin account, data source, 16 charts, dashboard
```
Open http://localhost:3000 → *IIP Analytics* → **Indian Industrial Production (IIP)**.
Safe to re-run: it updates the existing charts instead of creating copies. See
[metabase_guide.md](metabase_guide.md).

## 6. Run the tests
```powershell
docker compose exec airflow-scheduler pytest                 # all tests
docker compose exec airflow-scheduler pytest -m "not integration"   # unit tests only
docker compose exec airflow-scheduler pytest -m integration  # needs warehouse + MinIO (uses a separate test DB)
```

## 7. Stop / reset
```powershell
docker compose down          # stop, keep data
docker compose down -v       # stop AND delete all data (volumes) - full reset
docker compose logs -f airflow-scheduler   # follow logs
```

## 8. Mock mode (API unavailable)
Set `IIP_USE_MOCK=true` in `.env`, then `docker compose up -d`. Data is clearly labelled
`SYNTHETIC_MOCK`, written to `raw/iip_mock/`, and never mixed with real MoSPI data.
Set it back to `false` for real data.
