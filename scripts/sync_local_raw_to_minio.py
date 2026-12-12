"""Copy the local raw data lake (built by run_raw_ingestion_local.py) into MinIO,
keeping every object key unchanged, and record the local runs in
silver.ingestion_metadata. Safe to run repeatedly: objects already in MinIO are skipped.

Run inside the Airflow container once Docker is up:
    docker compose exec airflow-scheduler python scripts/sync_local_raw_to_minio.py
Then trigger the iip_raw_to_silver DAG.
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.database import audit_repository as audit  # noqa: E402
from src.database.postgres_client import PostgresClient  # noqa: E402
from src.ingestion.minio_writer import METADATA_FILE, LocalFileStorage, MinioStorage  # noqa: E402
from src.utils.config import PROJECT_ROOT, load_settings  # noqa: E402
from src.utils.logger import get_logger  # noqa: E402

log = get_logger("sync_to_minio")


def main(lake_dir: str = str(PROJECT_ROOT / "data_lake")) -> None:
    settings = load_settings()
    local = LocalFileStorage(lake_dir, settings.minio.bucket)
    remote = MinioStorage(settings.minio)
    remote.ensure_bucket()

    copied = skipped = 0
    # Response pages first, _metadata.json last, so MinIO never holds a folder that
    # looks complete before all its pages are there.
    objects = sorted(local.list_objects(""), key=lambda o: (o.key.endswith(METADATA_FILE), o.key))
    for obj in objects:
        if obj.key.startswith(settings.minio.staging_prefix + "/"):
            continue
        if remote.exists(obj.key):
            skipped += 1
            continue
        remote.put_bytes(obj.key, local.get_bytes(obj.key), overwrite=False)
        copied += 1
    log.info("MinIO sync: %d objects copied, %d already present", copied, skipped)

    db = PostgresClient(settings.postgres)
    rows = 0
    for run_log in local.list_objects("metadata/ingestion_runs/"):
        entries = local.get_json(run_log.key)["entries"]
        rows += audit.upsert_ingestion_metadata(db, entries)
    log.info("silver.ingestion_metadata: %d rows upserted from local run logs", rows)


if __name__ == "__main__":
    main(*sys.argv[1:])
