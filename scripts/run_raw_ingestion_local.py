"""Run DAG 1's logic (API -> raw layer) WITHOUT Docker/Airflow, writing the raw
layer to a local folder with exactly the same layout MinIO will use:

    data_lake/iip-data-lake/raw/iip/frequency=monthly/year=2026/month=10/ingestion_ts=.../response.json

Usage (from the project folder):
    python scripts/run_raw_ingestion_local.py                 # full history (backfill)
    python scripts/run_raw_ingestion_local.py --mode incremental
    python scripts/run_raw_ingestion_local.py --conf "{\"monthly_mode\": \"explicit\", \"monthly_years\": [2025]}"

Later, copy everything into MinIO with scripts/sync_local_raw_to_minio.py.
Needs only: requests, PyYAML (no database, no MinIO).
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.api_client import IIPApiClient  # noqa: E402
from src.ingestion.exceptions import IIPApiError  # noqa: E402
from src.ingestion.minio_writer import LocalFileStorage  # noqa: E402
from src.pipeline import ingestion_pipeline as ip  # noqa: E402
from src.utils.config import PROJECT_ROOT, apply_run_overrides, load_settings  # noqa: E402
from src.utils.logger import get_logger  # noqa: E402
from src.utils.run_context import RunContext  # noqa: E402

log = get_logger("local_ingestion")
DEFAULT_LAKE_DIR = PROJECT_ROOT / "data_lake"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["backfill", "incremental"], default="backfill",
                        help="window for both monthly and annual data (default: backfill = full history)")
    parser.add_argument("--conf", help="JSON overrides, same keys as the Airflow 'Trigger DAG w/ config'")
    parser.add_argument("--lake-dir", default=str(DEFAULT_LAKE_DIR), help="local data lake folder")
    args = parser.parse_args()

    conf = {"monthly_mode": args.mode, "annual_mode": args.mode}
    if args.conf:
        conf.update(json.loads(args.conf))
    settings = apply_run_overrides(load_settings(), conf)
    storage = LocalFileStorage(args.lake_dir, settings.minio.bucket)
    ctx = RunContext.local(dag_id="iip_api_ingestion", task_id="local_script")
    client = IIPApiClient(settings.api)
    log.info("Run %s | source=%s | monthly=%s annual=%s | lake=%s", ctx.pipeline_run_id,
             settings.source_system, settings.ingestion.monthly_mode, settings.ingestion.annual_mode,
             storage.base)

    # Same task order as the DAG. Fetch failures do not stop the run: like the DAG's
    # all_done trigger rule, whatever WAS fetched is validated and stored, and the
    # run is reported as failed at the end.
    errors = []
    ip.validate_api_configuration(settings, client, storage, ctx.for_task("validate_api_configuration"))
    for freq, task in (("Monthly", "fetch_monthly_iip_data"), ("Annually", "fetch_annual_iip_data")):
        if freq not in settings.ingestion.frequencies:
            continue
        try:
            ip.fetch_and_stage(freq, settings, client, storage, ctx.for_task(task))
        except IIPApiError as exc:
            errors.append(str(exc))
    try:
        ip.validate_api_responses(settings, storage, ctx.for_task("validate_api_response"))
    except IIPApiError as exc:
        errors.append(str(exc))
    upload_ctx = ctx.for_task("upload_raw_data_to_minio")
    summary = ip.upload_raw_to_minio(settings, storage, None, upload_ctx)

    # Without PostgreSQL, the per-request ingestion metadata is kept as a JSON run log
    # inside the lake (it is loaded into silver.ingestion_metadata by the sync script).
    entries = storage.get_json(f"{settings.minio.staging_prefix}/ingestion/{ctx.run_slug}/upload_manifest.json")
    for e in entries:
        e.update(pipeline_run_id=ctx.pipeline_run_id, airflow_dag_id=ctx.dag_id,
                 airflow_task_id=upload_ctx.task_id, source_system=settings.source_system,
                 source_api=ip.SOURCE_API, source_endpoint=settings.api.data_endpoint)
        e.pop("staged_keys", None)
    run_log_key = f"metadata/ingestion_runs/{ctx.run_slug}.json"
    storage.put_json(run_log_key, {"pipeline_run_id": ctx.pipeline_run_id, "summary": summary,
                                   "errors": errors, "entries": entries})
    storage.delete_prefix(f"{settings.minio.staging_prefix}/ingestion/{ctx.run_slug}/")

    print("\n=========== RAW INGESTION SUMMARY ===========")
    print(f"Run id     : {ctx.pipeline_run_id}")
    print(f"Raw layer  : {storage.base / settings.minio.raw_prefix}")
    print(f"Run log    : {storage.base / run_log_key}")
    for status in ("SUCCESS", "NO_DATA", "SKIPPED_UNCHANGED", "INVALID", "FAILED"):
        if summary.get(status):
            print(f"{status:<18}: {summary[status]} requests")
    print(f"Records stored     : {summary.get('records_uploaded', 0)}")
    if errors:
        print("ERRORS:\n  " + "\n  ".join(errors))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
