"""Create the MinIO bucket used as the data lake (idempotent).

Run automatically by the `airflow-init` container, or manually:
    docker compose exec airflow-scheduler python scripts/initialize_minio.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.minio_writer import MinioStorage  # noqa: E402
from src.utils.config import load_settings  # noqa: E402
from src.utils.logger import get_logger  # noqa: E402

log = get_logger("init_minio")


def main(attempts: int = 10) -> None:
    settings = load_settings()
    for attempt in range(1, attempts + 1):
        try:
            storage = MinioStorage(settings.minio)
            storage.ensure_bucket()
            log.info("MinIO ready at %s, bucket '%s' exists", settings.minio.endpoint, settings.minio.bucket)
            return
        except Exception as exc:  # noqa: BLE001 - retry any startup error
            log.warning("MinIO not ready (attempt %d/%d): %s", attempt, attempts, exc)
            time.sleep(3)
    raise SystemExit("Could not initialise MinIO")


if __name__ == "__main__":
    main()
