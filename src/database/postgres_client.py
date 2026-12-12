"""Thin psycopg2 wrapper.

psycopg2 is used directly (instead of SQLAlchemy) because Airflow 2.10 pins
SQLAlchemy 1.4; using the driver directly avoids version conflicts and keeps the
SQL explicit, which is easier to learn from.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterable, Iterator, Sequence

import psycopg2
import psycopg2.extras

from src.utils.config import PROJECT_ROOT, PostgresSettings
from src.utils.logger import get_logger

log = get_logger("postgres")

SQL_DIR = PROJECT_ROOT / "sql"


def load_sql(relative_path: str) -> str:
    """Read a .sql file relative to the project's sql/ folder."""
    return (SQL_DIR / relative_path).read_text(encoding="utf-8")


def as_json(value: Any) -> psycopg2.extras.Json:
    return psycopg2.extras.Json(value, dumps=lambda v: json.dumps(v, default=str, ensure_ascii=False))


class PostgresClient:
    def __init__(self, settings: PostgresSettings):
        self.settings = settings

    def connect(self):
        s = self.settings
        return psycopg2.connect(host=s.host, port=s.port, dbname=s.database, user=s.user,
                                password=s.password, connect_timeout=10,
                                application_name="iip-pipeline")

    @contextmanager
    def transaction(self) -> Iterator[psycopg2.extensions.connection]:
        """Everything inside the block commits together, or rolls back together."""
        conn = self.connect()
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------ helpers
    def execute(self, sql: str, params: Any = None) -> None:
        with self.transaction() as conn, conn.cursor() as cur:
            cur.execute(sql, params)

    def fetch_all(self, sql: str, params: Any = None) -> list[dict]:
        with self.transaction() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]

    def fetch_one(self, sql: str, params: Any = None) -> dict | None:
        rows = self.fetch_all(sql, params)
        return rows[0] if rows else None

    def fetch_value(self, sql: str, params: Any = None) -> Any:
        row = self.fetch_one(sql, params)
        return None if row is None else next(iter(row.values()))

    def ping(self) -> str:
        return self.fetch_value("SELECT version()")


def execute_values(conn, sql: str, rows: Sequence[Sequence[Any]], fetch: bool = False,
                   page_size: int = 1000) -> list:
    """Bulk insert ``rows`` using a statement that contains ``VALUES %s``."""
    if not rows:
        return []
    with conn.cursor() as cur:
        return psycopg2.extras.execute_values(cur, sql, rows, page_size=page_size, fetch=fetch) or []


def run_sql_file(conn, relative_path: str, params: dict | None = None) -> None:
    sql = load_sql(relative_path)
    with conn.cursor() as cur:
        cur.execute(sql, params)


def sql_files(folder: str) -> Iterable[Path]:
    return sorted((SQL_DIR / folder).glob("*.sql"))
