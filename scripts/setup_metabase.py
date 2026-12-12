"""Build the IIP Metabase dashboard automatically (idempotent - safe to re-run).

What it does, through Metabase's REST API:
  1. First run only: creates the Metabase admin account (METABASE_ADMIN_* from .env).
  2. Registers the warehouse as a data source using the READ-ONLY login
     (METABASE_READER_*), limited to the gold and silver schemas.
  3. Creates/updates a collection "IIP Analytics" with one saved question per chart.
  4. Creates/updates the dashboard "Indian Industrial Production (IIP)" and lays the
     charts out on it.

Every chart is a SQL question over the gold layer (plus silver.data_quality_results),
so it always shows whatever the latest DAG 3 run published.

Run it inside the Airflow container (it has the .env values and the Docker network):
    docker compose exec airflow-scheduler python scripts/setup_metabase.py
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.utils.logger import get_logger  # noqa: E402

log = get_logger("setup_metabase")

METABASE_URL = os.environ.get("METABASE_URL", "http://metabase:3000").rstrip("/")
DATABASE_NAME = "IIP Warehouse"
COLLECTION_NAME = "IIP Analytics"
DASHBOARD_NAME = "Indian Industrial Production (IIP)"
DASHBOARD_DESCRIPTION = (
    "Source: MoSPI eSankhyiki IIP API -> MinIO (raw) -> PostgreSQL silver -> gold. "
    "Current series = base year 2022-23. Refreshed automatically after every iip_silver_to_gold run."
)


def _env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"Environment variable {name} is not set (see .env.example)")
    return value


# --------------------------------------------------------------------------------------
# Chart definitions. Each entry becomes one Metabase "question".
# layout = (row, col, width, height) on Metabase's 24-column dashboard grid.
# --------------------------------------------------------------------------------------
LATEST_SERIES = "is_latest_base_year"
PCT = {"suffix": "%", "decimals": 2}


def _kpi_sql(kpi_name: str) -> str:
    return f"SELECT kpi_value FROM gold.iip_kpis WHERE kpi_name = '{kpi_name}'"


def _scalar(column: str, settings: dict | None = None) -> dict:
    return {"column_settings": {f'["name","{column}"]': settings}} if settings else {}


def _graph(x: list[str], y: list[str], x_title: str, y_title: str, **extra) -> dict:
    settings = {
        "graph.dimensions": x,
        "graph.metrics": y,
        "graph.x_axis.title_text": x_title,
        "graph.y_axis.title_text": y_title,
    }
    settings.update(extra)
    return settings


CARDS: list[dict] = [
    # ---- Row 1: headline numbers ----
    {
        "name": "Latest IIP Index (General)",
        "description": "General index for the latest month, base year 2022-23 (2022-23 = 100).",
        "display": "scalar",
        "sql": _kpi_sql("latest_iip_index"),
        "viz": {},
        "layout": (0, 0, 5, 3),
    },
    {
        "name": "Year-on-Year Growth (latest month)",
        "description": "Latest month vs the same month last year, computed by the pipeline.",
        "display": "scalar",
        "sql": _kpi_sql("latest_yoy_growth_pct"),
        "viz": _scalar("kpi_value", PCT),
        "layout": (0, 5, 5, 3),
    },
    {
        "name": "Month-on-Month Growth (latest month)",
        "description": "Latest month vs the previous month.",
        "display": "scalar",
        "sql": _kpi_sql("latest_mom_growth_pct"),
        "viz": _scalar("kpi_value", PCT),
        "layout": (0, 10, 5, 3),
    },
    {
        "name": "Financial-Year-to-Date Growth",
        "description": "Average index so far this financial year vs the same months last year.",
        "display": "scalar",
        "sql": _kpi_sql("fytd_growth_pct"),
        "viz": _scalar("kpi_value", PCT),
        "layout": (0, 15, 5, 3),
    },
    {
        "name": "Latest Month in Data",
        "description": "Most recent month available from MoSPI.",
        "display": "scalar",
        "sql": "SELECT reference_period FROM gold.iip_kpis WHERE kpi_name = 'latest_iip_index'",
        "viz": {},
        "layout": (0, 20, 4, 3),
    },
    # ---- Row 2: overall trend ----
    {
        "name": "Monthly IIP Index - Current Series",
        "description": "General index by month for the current base-year series (2022-23 = 100).",
        "display": "line",
        "sql": f"""SELECT period_date, iip_index
FROM gold.monthly_iip_summary
WHERE {LATEST_SERIES}
ORDER BY period_date""",
        "viz": _graph(["period_date"], ["iip_index"], "Month", "IIP index", **{"graph.show_values": False}),
        "layout": (3, 0, 12, 6),
    },
    {
        "name": "YoY Growth % - Computed vs Published by MoSPI",
        "description": "Pipeline-computed year-on-year growth next to MoSPI's published growth rate. "
                       "The two lines should overlap - this is a data-quality check you can see.",
        "display": "line",
        "sql": f"""SELECT period_date,
       yoy_growth_pct         AS computed_yoy_pct,
       source_growth_rate_pct AS published_growth_pct
FROM gold.monthly_iip_summary
WHERE {LATEST_SERIES} AND yoy_growth_pct IS NOT NULL
ORDER BY period_date""",
        "viz": _graph(["period_date"], ["computed_yoy_pct", "published_growth_pct"], "Month", "Growth %"),
        "layout": (3, 12, 12, 6),
    },
    # ---- Row 3: sectors ----
    {
        "name": "Sector YoY Growth - Latest Month",
        "description": "Year-on-year growth of Mining, Manufacturing, Electricity and Water Supply.",
        "display": "row",
        "sql": f"""SELECT sector_group, yoy_growth_pct
FROM gold.sector_performance
WHERE {LATEST_SERIES}
  AND period_date = (SELECT max(period_date) FROM gold.sector_performance WHERE {LATEST_SERIES})
ORDER BY yoy_growth_pct DESC""",
        "viz": _graph(["sector_group"], ["yoy_growth_pct"], "Sector", "YoY growth %",
                      **{"graph.show_values": True}),
        "layout": (9, 0, 8, 6),
    },
    {
        "name": "Sector Index Trend",
        "description": "Monthly index of each sector, current base-year series.",
        "display": "line",
        "sql": f"""SELECT period_date, sector_group, iip_index
FROM gold.sector_performance
WHERE {LATEST_SERIES}
ORDER BY period_date, sector_group""",
        "viz": _graph(["period_date", "sector_group"], ["iip_index"], "Month", "IIP index"),
        "layout": (9, 8, 16, 6),
    },
    # ---- Row 4: use-based categories and annual ----
    {
        "name": "Use-Based Category YoY Growth - Latest Month",
        "description": "Primary, Capital, Intermediate, Infrastructure/Construction, "
                       "Consumer Durables and Non-durables.",
        "display": "row",
        "sql": f"""SELECT category, yoy_growth_pct
FROM gold.category_analysis
WHERE {LATEST_SERIES}
  AND index_type = 'Use-based category'
  AND hierarchy_level = 'CATEGORY'
  AND period_date = (SELECT max(period_date) FROM gold.category_analysis WHERE {LATEST_SERIES})
ORDER BY yoy_growth_pct DESC""",
        "viz": _graph(["category"], ["yoy_growth_pct"], "Use-based category", "YoY growth %",
                      **{"graph.show_values": True}),
        "layout": (15, 0, 12, 6),
    },
    {
        "name": "Annual IIP Growth by Financial Year",
        "description": "Annual growth of the General index. Each colour is a base-year series "
                       "(MoSPI re-bases the index every ~10 years, so series overlap).",
        "display": "bar",
        "sql": """SELECT financial_year, base_year, annual_growth_pct
FROM gold.annual_iip_summary
WHERE hierarchy_level = 'GENERAL' AND annual_growth_pct IS NOT NULL
ORDER BY fy_start_year, base_year""",
        "viz": _graph(["financial_year", "base_year"], ["annual_growth_pct"], "Financial year",
                      "Annual growth %"),
        "layout": (15, 12, 12, 6),
    },
    # ---- Row 5: industries (sub-categories) ----
    {
        "name": "Top 10 Industries by YoY Growth - Latest Month",
        "description": "Fastest-growing sub-categories (industries) in the latest month.",
        "display": "row",
        "sql": f"""SELECT sub_category AS industry, yoy_growth_pct
FROM gold.category_analysis
WHERE {LATEST_SERIES}
  AND index_type = 'Sectoral'
  AND hierarchy_level = 'SUB_CATEGORY'
  AND yoy_growth_pct IS NOT NULL
  AND period_date = (SELECT max(period_date) FROM gold.category_analysis WHERE {LATEST_SERIES})
ORDER BY yoy_growth_pct DESC
LIMIT 10""",
        "viz": _graph(["industry"], ["yoy_growth_pct"], "Industry", "YoY growth %",
                      **{"graph.show_values": True}),
        "layout": (21, 0, 12, 8),
    },
    {
        "name": "Bottom 10 Industries by YoY Growth - Latest Month",
        "description": "Weakest sub-categories (industries) in the latest month.",
        "display": "row",
        "sql": f"""SELECT sub_category AS industry, yoy_growth_pct
FROM gold.category_analysis
WHERE {LATEST_SERIES}
  AND index_type = 'Sectoral'
  AND hierarchy_level = 'SUB_CATEGORY'
  AND yoy_growth_pct IS NOT NULL
  AND period_date = (SELECT max(period_date) FROM gold.category_analysis WHERE {LATEST_SERIES})
ORDER BY yoy_growth_pct ASC
LIMIT 10""",
        "viz": _graph(["industry"], ["yoy_growth_pct"], "Industry", "YoY growth %",
                      **{"graph.show_values": True}),
        "layout": (21, 12, 12, 8),
    },
    # ---- Row 6: long history ----
    {
        "name": "IIP History Across Base-Year Series (1994-2026)",
        "description": "General index from every base-year series. Values are only comparable "
                       "within one series (each series has its own base = 100).",
        "display": "line",
        "sql": """SELECT period_date, base_year, iip_index
FROM gold.monthly_iip_summary
ORDER BY period_date, base_year""",
        "viz": _graph(["period_date", "base_year"], ["iip_index"], "Month", "IIP index"),
        "layout": (29, 0, 24, 6),
    },
    # ---- Row 7: tables ----
    {
        "name": "Headline KPIs",
        "description": "All KPIs calculated by the gold layer.",
        "display": "table",
        "sql": """SELECT kpi_label AS kpi, kpi_value AS value, unit, kpi_text AS detail,
       reference_period AS period, base_year
FROM gold.iip_kpis
ORDER BY kpi_name""",
        "viz": {},
        "layout": (35, 0, 12, 7),
    },
    {
        "name": "Data Quality Checks - Latest Result",
        "description": "Latest PASS / WARN / FAIL for every data-quality check (silver.data_quality_results).",
        "display": "table",
        "sql": """SELECT DISTINCT ON (table_name, check_name)
       table_name, check_name, status, records_checked, records_failed,
       execution_timestamp AS checked_at
FROM silver.data_quality_results
ORDER BY table_name, check_name, execution_timestamp DESC""",
        "viz": {},
        "layout": (35, 12, 12, 7),
    },
]


# --------------------------------------------------------------------------------------
# Metabase API helpers
# --------------------------------------------------------------------------------------
class Metabase:
    def __init__(self, url: str):
        self.url = url
        self.http = requests.Session()

    def call(self, method: str, path: str, **kwargs):
        resp = self.http.request(method, f"{self.url}/api{path}", timeout=120, **kwargs)
        if resp.status_code >= 400:
            raise SystemExit(f"Metabase {method} {path} failed: HTTP {resp.status_code} {resp.text[:500]}")
        return resp.json() if resp.content else None

    def wait_until_ready(self, attempts: int = 60) -> None:
        for attempt in range(1, attempts + 1):
            try:
                if self.http.get(f"{self.url}/api/health", timeout=10).json().get("status") == "ok":
                    return
            except (requests.RequestException, ValueError):
                pass
            log.info("Waiting for Metabase to start (%d/%d)...", attempt, attempts)
            time.sleep(5)
        raise SystemExit(f"Metabase at {self.url} did not become ready")

    def login(self, email: str, password: str) -> None:
        props = self.call("GET", "/session/properties")
        if not props.get("has-user-setup"):
            log.info("First run: creating Metabase admin account %s", email)
            result = self.call("POST", "/setup", json={
                "token": props["setup-token"],
                "user": {"first_name": "IIP", "last_name": "Admin", "email": email,
                         "password": password, "site_name": "IIP Analytics"},
                "prefs": {"site_name": "IIP Analytics", "site_locale": "en", "allow_tracking": False},
            })
            session = result["id"]
        else:
            session = self.call("POST", "/session", json={"username": email, "password": password})["id"]
        self.http.headers["X-Metabase-Session"] = session
        log.info("Logged in to Metabase %s", props.get("version", {}).get("tag", ""))


def ensure_database(mb: Metabase) -> int:
    details = {
        "host": os.environ.get("WAREHOUSE_HOST", "warehouse-postgres"),
        "port": int(os.environ.get("WAREHOUSE_PORT", "5432")),
        "dbname": _env("WAREHOUSE_DB"),
        "user": _env("METABASE_READER_USER"),
        "password": _env("METABASE_READER_PASSWORD"),
        "ssl": False,
        "schema-filters-type": "inclusion",
        "schema-filters-patterns": "gold,silver",
    }
    databases = mb.call("GET", "/database")
    databases = databases.get("data", databases) if isinstance(databases, dict) else databases
    existing = next((d for d in databases if d["name"] == DATABASE_NAME), None)
    if existing:
        db_id = existing["id"]
        mb.call("PUT", f"/database/{db_id}", json={"details": details})
        log.info("Updated data source '%s' (id %s)", DATABASE_NAME, db_id)
    else:
        db_id = mb.call("POST", "/database", json={
            "engine": "postgres", "name": DATABASE_NAME, "details": details, "is_full_sync": True,
        })["id"]
        log.info("Added data source '%s' (id %s) with read-only user", DATABASE_NAME, db_id)
    mb.call("POST", f"/database/{db_id}/sync_schema")
    return db_id


def ensure_collection(mb: Metabase) -> int:
    for coll in mb.call("GET", "/collection"):
        if coll.get("name") == COLLECTION_NAME and not coll.get("archived"):
            return coll["id"]
    coll_id = mb.call("POST", "/collection", json={
        "name": COLLECTION_NAME, "description": "IIP pipeline dashboards and questions",
    })["id"]
    log.info("Created collection '%s'", COLLECTION_NAME)
    return coll_id


def collection_items(mb: Metabase, coll_id: int, model: str) -> dict[str, int]:
    items = mb.call("GET", f"/collection/{coll_id}/items", params={"models": model})
    items = items.get("data", items) if isinstance(items, dict) else items
    return {i["name"]: i["id"] for i in items}


def ensure_cards(mb: Metabase, db_id: int, coll_id: int) -> dict[str, int]:
    existing = collection_items(mb, coll_id, "card")
    ids: dict[str, int] = {}
    for card in CARDS:
        body = {
            "name": card["name"],
            "description": card["description"],
            "display": card["display"],
            "collection_id": coll_id,
            "visualization_settings": card["viz"],
            "dataset_query": {"type": "native", "database": db_id,
                              "native": {"query": card["sql"], "template-tags": {}}},
        }
        if card["name"] in existing:
            ids[card["name"]] = existing[card["name"]]
            mb.call("PUT", f"/card/{ids[card['name']]}", json=body)
        else:
            ids[card["name"]] = mb.call("POST", "/card", json=body)["id"]
        # Run once so a broken query fails here, not in front of the audience
        result = mb.call("POST", f"/card/{ids[card['name']]}/query")
        if result.get("status") != "completed" or result.get("error"):
            raise SystemExit(f"Question '{card['name']}' failed: {result.get('error')}")
        log.info("Question ready: %-50s %4d rows", card["name"], result["row_count"])
    return ids


def ensure_dashboard(mb: Metabase, coll_id: int, card_ids: dict[str, int]) -> int:
    existing = collection_items(mb, coll_id, "dashboard")
    if DASHBOARD_NAME in existing:
        dash_id = existing[DASHBOARD_NAME]
    else:
        dash_id = mb.call("POST", "/dashboard", json={
            "name": DASHBOARD_NAME, "collection_id": coll_id, "description": DASHBOARD_DESCRIPTION,
        })["id"]
        log.info("Created dashboard '%s'", DASHBOARD_NAME)
    dashcards = []
    for n, card in enumerate(CARDS, start=1):
        row, col, width, height = card["layout"]
        dashcards.append({
            "id": -n,  # negative id = new card on the dashboard; the full list replaces the old layout
            "card_id": card_ids[card["name"]],
            "row": row, "col": col, "size_x": width, "size_y": height,
            "parameter_mappings": [], "visualization_settings": {},
        })
    mb.call("PUT", f"/dashboard/{dash_id}", json={
        "description": DASHBOARD_DESCRIPTION, "dashcards": dashcards,
    })
    return dash_id


def main() -> None:
    mb = Metabase(METABASE_URL)
    mb.wait_until_ready()
    mb.login(_env("METABASE_ADMIN_EMAIL"), _env("METABASE_ADMIN_PASSWORD"))
    db_id = ensure_database(mb)
    coll_id = ensure_collection(mb)
    card_ids = ensure_cards(mb, db_id, coll_id)
    dash_id = ensure_dashboard(mb, coll_id, card_ids)
    log.info("Dashboard ready: http://localhost:3000/dashboard/%s (%d charts)", dash_id, len(card_ids))


if __name__ == "__main__":
    main()
