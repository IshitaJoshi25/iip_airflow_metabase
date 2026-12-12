"""Creates the warehouse schemas/tables by running the DDL files in order.
All DDL uses IF NOT EXISTS, so applying it repeatedly is safe (idempotent).
"""
from __future__ import annotations

from src.database.postgres_client import PostgresClient, sql_files
from src.utils.logger import get_logger

log = get_logger("schema_manager")

DDL_FOLDERS = ("silver/ddl", "gold/ddl")

EXPECTED_TABLES = {
    "silver": ["iip_monthly", "iip_annual", "ingestion_metadata", "processed_files",
               "rejected_records", "data_quality_results", "pipeline_lineage"],
    "gold": ["dim_period", "dim_financial_year", "monthly_iip_summary", "annual_iip_summary",
             "sector_performance", "category_analysis", "iip_kpis"],
}


def apply_schema(db: PostgresClient) -> list[str]:
    applied = []
    with db.transaction() as conn, conn.cursor() as cur:
        for folder in DDL_FOLDERS:
            for path in sql_files(folder):
                log.info("Applying %s", path.name)
                cur.execute(path.read_text(encoding="utf-8"))
                applied.append(f"{folder}/{path.name}")
    return applied


def missing_tables(db: PostgresClient) -> list[str]:
    rows = db.fetch_all(
        "SELECT table_schema || '.' || table_name AS t FROM information_schema.tables "
        "WHERE table_schema IN ('silver', 'gold')")
    present = {r["t"] for r in rows}
    return [f"{s}.{t}" for s, tables in EXPECTED_TABLES.items() for t in tables if f"{s}.{t}" not in present]
