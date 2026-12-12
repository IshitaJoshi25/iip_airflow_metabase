# Metabase Guide – IIP Analytics Dashboard

Metabase is the project's BI layer. It is open source, runs in Docker next to the
pipeline, and reads the **gold** tables (plus `silver.data_quality_results`) directly.

```mermaid
flowchart LR
    GOLD[("PostgreSQL gold<br/>+ silver.data_quality_results")] -->|"metabase_reader<br/>(SELECT only)"| MB["Metabase<br/>localhost:3000"]
    MB --- APPDB[("metabase-postgres<br/>Metabase's own settings,<br/>questions, dashboards")]
```

## Open it
| | |
|---|---|
| URL | http://localhost:3000 |
| Login | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` from `.env` |
| Dashboard | *Collections* → **IIP Analytics** → **Indian Industrial Production (IIP)** |

## How it is built (dashboards as code)
`scripts/setup_metabase.py` creates everything through Metabase's REST API, so the
dashboard can be rebuilt on any machine with one command instead of by hand:

```powershell
docker compose exec airflow-scheduler python scripts/setup_metabase.py
```

1. **Admin account** – created on the very first run (Metabase's setup wizard, automated).
2. **Data source "IIP Warehouse"** – connects as `metabase_reader`, a PostgreSQL login with
   `SELECT` on `gold` and `silver` only (created by `scripts/initialize_database.py`).
   Metabase can read but never change warehouse data; `gold_stage` is hidden.
3. **16 saved questions** in the collection *IIP Analytics* – each one is a SQL query.
   Every question is executed once by the script, so a broken query fails the script.
4. **Dashboard** – places the questions on Metabase's 24-column grid.

Re-running is safe (idempotent): existing questions and the dashboard are updated by name,
not duplicated. To change a chart permanently, edit its SQL/settings in the `CARDS` list
in the script and re-run it.

## Charts
All "latest month" charts use the current base-year series (`is_latest_base_year`, base 2022-23).

| # | Chart | Type | Gold source | Question it answers |
|---|---|---|---|---|
| 1 | Latest IIP Index (General) | Number | `iip_kpis` | Where is industrial output now? |
| 2 | Year-on-Year Growth | Number | `iip_kpis` | Growth vs the same month last year |
| 3 | Month-on-Month Growth | Number | `iip_kpis` | Growth vs last month |
| 4 | Financial-Year-to-Date Growth | Number | `iip_kpis` | How is this financial year going? |
| 5 | Latest Month in Data | Number | `iip_kpis` | How fresh is the data? |
| 6 | Monthly IIP Index – Current Series | Line | `monthly_iip_summary` | Trend of total output |
| 7 | YoY Growth % – Computed vs Published | Line (2 series) | `monthly_iip_summary` | Do our calculations match MoSPI? (lines overlap = yes) |
| 8 | Sector YoY Growth – Latest Month | Bar | `sector_performance` | Which sector grew fastest? |
| 9 | Sector Index Trend | Line (per sector) | `sector_performance` | Mining vs Manufacturing vs Electricity over time |
| 10 | Use-Based Category YoY Growth | Bar | `category_analysis` | Capital vs consumer vs infrastructure goods |
| 11 | Annual IIP Growth by Financial Year | Bar (per base year) | `annual_iip_summary` | Long-run yearly growth, all series |
| 12 | Top 10 Industries by YoY Growth | Bar | `category_analysis` | Fastest-growing industries |
| 13 | Bottom 10 Industries by YoY Growth | Bar | `category_analysis` | Weakest industries |
| 14 | IIP History Across Base-Year Series | Line (per base year) | `monthly_iip_summary` | 1994–today, showing the re-basing |
| 15 | Headline KPIs | Table | `iip_kpis` | All KPIs with periods |
| 16 | Data Quality Checks – Latest Result | Table | `silver.data_quality_results` | Did every check PASS? |

## Refresh
No action needed. Charts run their SQL when the dashboard opens, so after each
`iip_silver_to_gold` run the dashboard shows the new data (reload the page).
Gold is replaced in one transaction, so Metabase never sees a half-loaded table.

## Editing in the UI
- Click a chart title → opens the question → **Open editor** to see/change the SQL.
- Dashboard ✏️ (pencil) → drag/resize cards, add text, add filters → **Save**.
- **New → SQL query** → database *IIP Warehouse* → write any `SELECT` on gold/silver.
- Changes made in the UI are kept, but re-running `setup_metabase.py` resets the 16 managed
  questions and the dashboard layout to the versions in the script.

## Notes
- The **Examples** collection and *E-commerce Insights* dashboard come with Metabase
  (its built-in sample database); they are not part of this project.
- Index values are only comparable **within one base-year series** (each series has its own
  base = 100). That is why charts filter on `is_latest_base_year` or colour by `base_year`.
- Reset Metabase completely: `docker compose rm -sf metabase metabase-postgres`,
  `docker volume rm de_project_metabase-db-data`, `docker compose up -d`, re-run the script.
