"""DAG 1 logic: MoSPI API -> MinIO raw layer.

Flow per run:
  validate_api_configuration -> plan of API requests saved to staging
  fetch_*                    -> responses saved byte-for-byte to staging
  validate_api_response      -> envelope / record shape / page-count checks
  upload_raw_data_to_minio   -> immutable raw objects + _metadata.json (written last)
  save_ingestion_metadata    -> one row per request in silver.ingestion_metadata
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from datetime import date, datetime

from src.ingestion.api_client import IIPApiClient
from src.ingestion.exceptions import IIPApiError, IIPApiResponseError
from src.ingestion.minio_writer import METADATA_FILE, page_object_name, raw_folder
from src.pipeline.common import RunStaging
from src.transformations.raw_parser import RawParseError, parse_page_bytes
from src.utils.config import Settings
from src.utils.logger import get_logger
from src.utils.run_context import RunContext, utc_now
from src.validation.api_validator import is_no_data, record_shape_problems, validate_pages_consistency

log = get_logger("ingestion")

SOURCE_API = "MoSPI eSankhyiki API (Index of Industrial Production)"
FINAL_FAILURE_STATUSES = {"FAILED", "INVALID"}


@dataclass
class RequestSpec:
    frequency: str
    filters: dict
    partition: dict
    partition_key: str


# ------------------------------------------------------------------ planning
def _fy_label(start_year: int) -> str:
    return f"{start_year}-{(start_year + 1) % 100:02d}"


def plan_requests(settings: Settings, today: date) -> list[RequestSpec]:
    """Translate the configured mode into one API request per raw partition."""
    ing = settings.ingestion
    base_filter = {"base_year": ",".join(ing.base_years)} if ing.base_years else {}
    specs: list[RequestSpec] = []

    if "Monthly" in ing.frequencies:
        if ing.monthly_mode == "incremental":
            y, m, periods = today.year, today.month, []
            for _ in range(ing.monthly_lookback_months):
                periods.append((y, m))
                y, m = (y - 1, 12) if m == 1 else (y, m - 1)
            periods.reverse()
        elif ing.monthly_mode == "backfill":
            periods = [(y, m) for y in range(ing.monthly_backfill_start_year, today.year + 1)
                       for m in range(1, 13) if (y, m) <= (today.year, today.month)]
        else:  # explicit
            months = ing.monthly_months or tuple(range(1, 13))
            periods = [(y, m) for y in ing.monthly_years for m in months]
        for y, m in periods:
            specs.append(RequestSpec("Monthly", {**base_filter, "year": y, "month_code": m},
                                     {"year": y, "month": m}, f"year={y}/month={m:02d}"))

    if "Annually" in ing.frequencies:
        current_fy_start = today.year if today.month >= 4 else today.year - 1
        if ing.annual_mode == "incremental":
            starts = range(current_fy_start - ing.annual_lookback_years + 1, current_fy_start + 1)
            fys = [_fy_label(s) for s in starts]
        elif ing.annual_mode == "backfill":
            fys = [_fy_label(s) for s in range(int(ing.annual_backfill_start_fy[:4]), current_fy_start + 1)]
        else:
            fys = list(ing.annual_financial_years)
        for fy in fys:
            specs.append(RequestSpec("Annually", {**base_filter, "financial_year": fy},
                                     {"financial_year": fy}, f"financial_year={fy}"))
    return specs


def _staging(settings: Settings, storage, ctx: RunContext) -> RunStaging:
    return RunStaging(storage, settings.minio.staging_prefix, "ingestion", ctx.run_slug)


# ------------------------------------------------------------------ tasks
def validate_api_configuration(settings: Settings, client: IIPApiClient, storage, ctx: RunContext,
                               today: date | None = None) -> dict:
    storage.ensure_bucket()  # also proves MinIO is reachable
    client.ping()            # proves the API answers with the documented envelope
    base_years = client.fetch_base_years()
    storage.put_json(f"{settings.minio.reference_prefix}/base_years/latest.json", {
        "base_years": base_years, "fetched_at": utc_now().isoformat(),
        "source_system": settings.source_system, "endpoint": settings.api.base_year_endpoint,
    })
    plan = plan_requests(settings, today or utc_now().date())
    _staging(settings, storage, ctx).put("plan.json", [asdict(s) for s in plan])
    summary = {
        "source_system": settings.source_system,
        "api_url": settings.api.data_url,
        "base_years_published": base_years,
        "monthly_mode": settings.ingestion.monthly_mode,
        "annual_mode": settings.ingestion.annual_mode,
        "monthly_requests": sum(s.frequency == "Monthly" for s in plan),
        "annual_requests": sum(s.frequency == "Annually" for s in plan),
    }
    log.info("Configuration valid: %s", summary)
    return summary


def fetch_and_stage(frequency: str, settings: Settings, client: IIPApiClient, storage,
                    ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    specs = [RequestSpec(**s) for s in staging.get("plan.json") if s["frequency"] == frequency]
    entries = []
    for i, spec in enumerate(specs):
        if i:
            client.sleep(settings.api.request_delay_seconds)
        started = utc_now()
        entry = {**asdict(spec), "ingestion_timestamp": started.isoformat(), "staged_keys": [],
                 "record_count": 0, "page_count": 0, "http_status": None, "api_message": None,
                 "total_records_reported": None, "error_message": None,
                 "request_params": {"frequency": frequency, **spec.filters,
                                    "limit": settings.api.page_limit}}
        try:
            result = client.fetch_all(frequency, spec.filters)
            for page in result.pages:
                key = staging.key(f"{frequency.lower()}/{spec.partition_key}/page_{page.page:03d}.json")
                storage.put_bytes(key, page.raw_body)
                entry["staged_keys"].append(key)
            entry.update(status=result.status, record_count=result.record_count,
                         page_count=len(result.pages), http_status=result.pages[0].status_code,
                         api_message=result.api_message, total_records_reported=result.total_records_reported)
            log.info("%s %s -> %s (%d records, %d pages)", frequency, spec.partition_key,
                     result.status, result.record_count, len(result.pages))
        except (IIPApiError, ValueError) as exc:
            entry.update(status="FAILED", error_message=str(exc)[:2000],
                         http_status=getattr(exc, "status_code", None))
            log.error("%s %s FAILED: %s", frequency, spec.partition_key, exc)
        entries.append(entry)

    staging.put(f"{frequency.lower()}_fetch_manifest.json", entries)
    summary = _count_statuses(entries)
    summary["records"] = sum(e["record_count"] for e in entries)
    log.info("%s fetch summary: %s", frequency, summary)
    failed = [e for e in entries if e["status"] == "FAILED"]
    if failed:
        raise IIPApiError(f"{len(failed)} of {len(entries)} {frequency} requests failed, e.g. "
                          f"{failed[0]['partition_key']}: {failed[0]['error_message']}")
    return summary


def validate_api_responses(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    entries = []
    for freq in settings.ingestion.frequencies:
        name = f"{freq.lower()}_fetch_manifest.json"
        if not staging.exists(name):
            log.error("No fetch manifest for %s - the fetch task did not complete", freq)
            continue
        for entry in staging.get(name):
            if entry["status"] in ("SUCCESS", "NO_DATA"):
                problems = _validate_staged_entry(storage, entry)
                if problems:
                    entry.update(status="INVALID", error_message="; ".join(problems)[:2000])
                    log.error("INVALID response %s %s: %s", freq, entry["partition_key"], problems[:3])
            entries.append(entry)
    staging.put("validated_manifest.json", entries)
    summary = _count_statuses(entries)
    log.info("Validation summary: %s", summary)
    invalid = [e for e in entries if e["status"] == "INVALID"]
    if invalid:
        raise IIPApiResponseError(f"{len(invalid)} responses failed validation, e.g. "
                                  f"{invalid[0]['partition_key']}: {invalid[0]['error_message']}")
    return summary


def _validate_staged_entry(storage, entry: dict) -> list[str]:
    try:
        payloads = [parse_page_bytes(storage.get_bytes(k)) for k in entry["staged_keys"]]
    except RawParseError as exc:
        return [f"unparseable page: {exc}"]
    if entry["status"] == "NO_DATA":
        return [] if payloads and is_no_data(payloads[0]) else ["NO_DATA entry has records"]
    problems = []
    try:
        count = validate_pages_consistency(payloads)
        if count != entry["record_count"]:
            problems.append(f"record count changed: staged {count} vs fetched {entry['record_count']}")
    except IIPApiResponseError as exc:
        problems.append(str(exc))
    for payload in payloads:
        problems.extend(record_shape_problems(payload["data"], entry["frequency"]))
    return problems


def upload_raw_to_minio(settings: Settings, storage, db, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    entries = staging.get("validated_manifest.json")
    previous = {}
    if settings.ingestion.skip_unchanged:
        if db is not None:
            from src.database import audit_repository as audit  # needs psycopg2
            previous = audit.latest_successful_ingestions(db, settings.source_system)
        else:
            previous = latest_ingestions_from_storage(storage, settings.minio.raw_prefix)
    uploaded_records = 0
    for entry in entries:
        if entry["status"] != "SUCCESS":
            continue
        bodies = [storage.get_bytes(k) for k in entry["staged_keys"]]
        sha = hashlib.sha256(b"".join(bodies)).hexdigest()
        entry["content_sha256"] = sha
        prev = previous.get((entry["frequency"], entry["partition_key"]))
        if prev and prev["content_sha256"] == sha:
            entry.update(status="SKIPPED_UNCHANGED", object_storage_path=prev["object_storage_path"],
                         object_keys=[])
            log.info("Unchanged since last ingestion, not stored again: %s %s",
                     entry["frequency"], entry["partition_key"])
            continue
        folder = raw_folder(settings.minio.raw_prefix, entry["frequency"], entry["partition"],
                            datetime.fromisoformat(entry["ingestion_timestamp"]))
        keys = []
        for page_number, body in enumerate(bodies, start=1):
            key = folder + page_object_name(page_number)
            storage.put_bytes(key, body, overwrite=False)   # raw objects are immutable
            keys.append(key)
        entry.update(object_storage_path=folder, object_keys=keys)
        metadata = _object_metadata(settings, ctx, entry)
        # _metadata.json is written LAST: its presence marks the folder as complete for DAG 2
        storage.put_bytes(folder + METADATA_FILE, json.dumps(metadata, indent=2).encode("utf-8"),
                          overwrite=False)
        uploaded_records += entry["record_count"]
        log.info("Stored raw %s (%d records)", folder, entry["record_count"])

    staging.put("upload_manifest.json", entries)
    summary = _count_statuses(entries)
    summary["records_uploaded"] = uploaded_records
    log.info("Upload summary: %s", summary)
    return summary


def latest_ingestions_from_storage(storage, raw_prefix: str) -> dict[tuple[str, str], dict]:
    """Without a database: find the newest stored ingestion per partition from the
    ``_metadata.json`` files themselves (used for the 'skip unchanged' check)."""
    latest: dict[tuple[str, str], dict] = {}
    for obj in storage.list_objects(raw_prefix.rstrip("/") + "/"):
        if not obj.key.endswith("/" + METADATA_FILE):
            continue
        meta = storage.get_json(obj.key)
        key = (meta["frequency"], meta["partition_key"])
        if key not in latest or meta["ingestion_timestamp"] > latest[key]["ingestion_timestamp"]:
            latest[key] = {"content_sha256": meta["content_sha256"], "record_count": meta["record_count"],
                           "ingestion_timestamp": meta["ingestion_timestamp"],
                           "object_storage_path": obj.key[: -len(METADATA_FILE)]}
    return latest


def _object_metadata(settings: Settings, ctx: RunContext, entry: dict) -> dict:
    return {
        "source_api": SOURCE_API,
        "source_system": settings.source_system,
        "source_endpoint": settings.api.data_endpoint,
        "source_url": settings.api.data_url,
        "frequency": entry["frequency"],
        "request_params": entry["request_params"],
        "partition_key": entry["partition_key"],
        "ingestion_timestamp": entry["ingestion_timestamp"],
        "pipeline_run_id": ctx.pipeline_run_id,
        "airflow_dag_id": ctx.dag_id,
        "airflow_task_id": ctx.task_id,
        "http_status": entry["http_status"],
        "api_message": entry["api_message"],
        "total_records_reported": entry["total_records_reported"],
        "record_count": entry["record_count"],
        "page_count": entry["page_count"],
        "object_storage_path": f"s3://{settings.minio.bucket}/{entry['object_storage_path']}",
        "object_keys": entry["object_keys"],
        "content_sha256": entry["content_sha256"],
        "is_synthetic_mock_data": settings.api.use_mock,
    }


def save_ingestion_metadata(settings: Settings, storage, db, ctx: RunContext) -> dict:
    """Runs even when earlier tasks failed (trigger_rule=all_done) so failures are recorded too."""
    staging = _staging(settings, storage, ctx)
    if staging.exists("upload_manifest.json"):
        entries = staging.get("upload_manifest.json")
    elif staging.exists("validated_manifest.json"):
        entries = staging.get("validated_manifest.json")
        _mark_not_uploaded(entries, "upload task did not complete")
    else:
        entries = []
        for freq in settings.ingestion.frequencies:
            name = f"{freq.lower()}_fetch_manifest.json"
            if staging.exists(name):
                entries.extend(staging.get(name))
        _mark_not_uploaded(entries, "validation task did not complete")
    if not entries:
        raise IIPApiError("No manifest found: nothing was fetched in this run")

    from src.database import audit_repository as audit  # needs psycopg2
    rows = [{
        **e,
        "pipeline_run_id": ctx.pipeline_run_id,
        "airflow_dag_id": ctx.dag_id,
        "airflow_task_id": ctx.task_id,
        "source_system": settings.source_system,
        "source_api": SOURCE_API,
        "source_endpoint": settings.api.data_endpoint,
    } for e in entries]
    audit.upsert_ingestion_metadata(db, rows)

    summary = _count_statuses(entries)
    stored = [e for e in entries if e["status"] == "SUCCESS"]
    audit.record_lineage(
        db, ctx, source_layer="api", source_objects=settings.api.data_url, target_layer="raw",
        target_objects=f"s3://{settings.minio.bucket}/{settings.minio.raw_prefix}/",
        records_in=sum(e["record_count"] for e in entries),
        records_out=sum(e["record_count"] for e in stored),
        transformation_version=settings.transformation_version,
        status="FAILED" if any(e["status"] in FINAL_FAILURE_STATUSES for e in entries) else "SUCCESS",
        details=summary)
    staging.put("final_manifest.json", entries)
    log.info("Ingestion metadata saved: %s", summary)
    return summary


def _mark_not_uploaded(entries: list[dict], reason: str) -> None:
    for e in entries:
        if e["status"] == "SUCCESS":
            e.update(status="FAILED", error_message=f"Fetched but not stored: {reason}")


def finalize_ingestion(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    entries = staging.get("final_manifest.json")
    bad = [e for e in entries if e["status"] in FINAL_FAILURE_STATUSES]
    if bad:
        raise IIPApiError(f"Ingestion run has {len(bad)} failed partitions; downstream DAG not triggered")
    removed = staging.cleanup()
    summary = _count_statuses(entries)
    log.info("Ingestion complete: %s (removed %d staging objects)", summary, removed)
    return summary


def _count_statuses(entries: list[dict]) -> dict:
    counts: dict = {}
    for e in entries:
        counts[e["status"]] = counts.get(e["status"], 0) + 1
    counts["total_requests"] = len(entries)
    return counts
