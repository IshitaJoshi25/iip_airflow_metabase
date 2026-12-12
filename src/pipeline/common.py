"""Shared building blocks for the three pipelines."""
from __future__ import annotations

from typing import Any, Mapping

from src.utils.config import Settings, apply_run_overrides, load_settings

# Airflow Dataset URIs (plain strings so this module does not import Airflow)
# (AIP-60 format: postgres://host:port/database/schema/table)
RAW_DATASET_URI = "s3://iip-data-lake/raw/iip"
SILVER_DATASET_URI = "postgres://warehouse-postgres:5432/iip_warehouse/silver/iip_monthly"
GOLD_DATASET_URI = "postgres://warehouse-postgres:5432/iip_warehouse/gold/monthly_iip_summary"


def build_settings(conf: Mapping[str, Any] | None = None) -> Settings:
    return apply_run_overrides(load_settings(), conf)


def build_storage(settings: Settings):
    from src.ingestion.minio_writer import MinioStorage
    return MinioStorage(settings.minio)


def build_db(settings: Settings):
    from src.database.postgres_client import PostgresClient  # imported lazily: needs psycopg2
    return PostgresClient(settings.postgres)


class RunStaging:
    """Scratch area in object storage for passing data between tasks of ONE run.

    XCom (Airflow's task-to-task channel) is meant for small values, so larger
    intermediate results are written here and only their size goes to XCom.
    """

    def __init__(self, storage, staging_prefix: str, pipeline: str, run_slug: str):
        self.storage = storage
        self.prefix = f"{staging_prefix.rstrip('/')}/{pipeline}/{run_slug}/"

    def key(self, name: str) -> str:
        return self.prefix + name

    def put(self, name: str, obj) -> str:
        self.storage.put_json(self.key(name), obj)
        return self.key(name)

    def get(self, name: str):
        return self.storage.get_json(self.key(name))

    def exists(self, name: str) -> bool:
        return self.storage.exists(self.key(name))

    def cleanup(self) -> int:
        return self.storage.delete_prefix(self.prefix)
