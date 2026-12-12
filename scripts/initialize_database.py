"""Create the silver/gold schemas and tables in the warehouse (idempotent).

Run automatically by the `airflow-init` container, or manually:
    docker compose exec airflow-scheduler python scripts/initialize_database.py
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

from psycopg2 import sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.database.postgres_client import PostgresClient  # noqa: E402
from src.database.schema_manager import apply_schema, missing_tables  # noqa: E402
from src.utils.config import load_settings  # noqa: E402
from src.utils.logger import get_logger  # noqa: E402

log = get_logger("init_db")


def main(attempts: int = 10) -> None:
    settings = load_settings()
    db = PostgresClient(settings.postgres)
    for attempt in range(1, attempts + 1):
        try:
            log.info("Connected: %s", db.ping().split(",")[0])
            break
        except Exception as exc:  # noqa: BLE001
            log.warning("Warehouse not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(3)
    else:
        raise SystemExit("Could not connect to the warehouse")

    applied = apply_schema(db)
    log.info("Applied DDL files: %s", applied)
    missing = missing_tables(db)
    if missing:
        raise SystemExit(f"Tables missing after DDL: {missing}")
    log.info("Warehouse '%s' ready (schemas silver, gold, gold_stage)", settings.postgres.database)
    ensure_reader_role(db, settings.postgres.database)


# Schemas the BI tool may read. gold_stage is internal (half-built tables), so it is excluded.
READER_SCHEMAS = ("gold", "silver")


def ensure_reader_role(db: PostgresClient, database: str) -> None:
    """Create/refresh a read-only login for BI tools (Metabase). Least privilege:
    SELECT on gold and silver only - it can never change warehouse data.
    Skipped when METABASE_READER_USER / METABASE_READER_PASSWORD are not set."""
    user = os.environ.get("METABASE_READER_USER", "").strip()
    password = os.environ.get("METABASE_READER_PASSWORD", "").strip()
    if not user or not password:
        log.info("METABASE_READER_* not set - skipping read-only BI role")
        return
    role = sql.Identifier(user)
    with db.transaction() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (user,))
        verb = "ALTER" if cur.fetchone() else "CREATE"
        cur.execute(sql.SQL(verb + " ROLE {} LOGIN PASSWORD %s NOSUPERUSER NOCREATEDB NOCREATEROLE")
                    .format(role), (password,))
        cur.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), role))
        for schema in READER_SCHEMAS:
            s = sql.Identifier(schema)
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(s, role))
            cur.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(s, role))
            # Tables created later in this schema are readable too
            cur.execute(sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {}")
                        .format(s, role))
    log.info("Read-only role '%s' has SELECT on schemas %s", user, ", ".join(READER_SCHEMAS))


if __name__ == "__main__":
    main()
