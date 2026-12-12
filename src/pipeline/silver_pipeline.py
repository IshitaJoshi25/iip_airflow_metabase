"""DAG 2 logic: MinIO raw layer -> PostgreSQL silver.

Each step reads the previous step's output from the run's staging area and
writes its own, so every intermediate result can be inspected in MinIO.
"""
from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd

from src.database import audit_repository as audit
from src.database.postgres_client import as_json, execute_values, load_sql
from src.ingestion.minio_writer import METADATA_FILE, group_raw_folders
from src.pipeline.common import RunStaging
from src.transformations import silver_transformer as st
from src.transformations.raw_parser import RawParseError, flatten_parsed_pages, parse_page_bytes
from src.utils.config import Settings
from src.utils.logger import get_logger
from src.utils.run_context import RunContext, utc_now
from src.validation import data_quality as dq

log = get_logger("silver")

FREQUENCIES = ("Monthly", "Annually")
TABLE = {"Monthly": "silver.iip_monthly", "Annually": "silver.iip_annual"}
UPSERT_SQL = {"Monthly": "silver/dml/upsert_iip_monthly.sql", "Annually": "silver/dml/upsert_iip_annual.sql"}
MONTHLY_COLUMNS = ["base_year", "calendar_year", "month_number", "month_name", "period_date", "financial_year",
                   "index_type", "category", "sub_category", "hierarchy_level", "sector_group",
                   "index_value", "source_growth_rate_pct", "record_hash"]
ANNUAL_COLUMNS = ["base_year", "financial_year", "fy_start_year", "index_type", "category", "sub_category",
                  "hierarchy_level", "sector_group", "index_value", "source_growth_rate_pct", "record_hash"]
LINEAGE_COLUMNS = ["source_system", "source_endpoint", "source_frequency", "source_object_path",
                   "source_record_number", "ingestion_timestamp", "processing_timestamp", "pipeline_run_id",
                   "airflow_dag_id", "airflow_task_id", "transformation_version"]


def _staging(settings: Settings, storage, ctx: RunContext) -> RunStaging:
    return RunStaging(storage, settings.minio.staging_prefix, "silver", ctx.run_slug)


def _frame_to_records(df: pd.DataFrame) -> list[dict]:
    if df.empty:
        return []
    out = df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
    for row in out:
        for k, v in row.items():
            if isinstance(v, date):
                row[k] = v.isoformat()
    return out


# ------------------------------------------------------------------ 1. list
def list_raw_objects(settings: Settings, storage, db, ctx: RunContext) -> dict:
    prefix = settings.minio.raw_prefix.rstrip("/") + "/"
    folders = group_raw_folders(storage.list_objects(prefix))
    complete = {f: objs for f, objs in folders.items() if any(o.key.endswith("/" + METADATA_FILE) for o in objs)}
    incomplete = sorted(set(folders) - set(complete))
    if incomplete:
        log.warning("%d raw folders have no _metadata.json yet (ingestion incomplete) - skipped: %s",
                    len(incomplete), incomplete[:5])
    done = audit.processed_folders(db)
    eligible = []
    for folder in sorted(set(complete) - done):
        pages = sorted(o.key for o in complete[folder] if not o.key.endswith("/" + METADATA_FILE))
        frequency = "Monthly" if "/frequency=monthly/" in folder else "Annually"
        eligible.append({"folder": folder, "frequency": frequency, "page_keys": pages})
    _staging(settings, storage, ctx).put("01_eligible.json", eligible)
    summary = {"raw_folders": len(folders), "already_processed": len(set(complete) & done),
               "incomplete": len(incomplete), "eligible": len(eligible)}
    log.info("Raw objects: %s", summary)
    return summary


# ------------------------------------------------------------------ 2. download
def download_raw_data(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    bundles = []
    for item in staging.get("01_eligible.json"):
        metadata = storage.get_json(item["folder"] + METADATA_FILE)
        pages = [{"object_key": k, "raw_text": storage.get_bytes(k).decode("utf-8", errors="replace")}
                 for k in item["page_keys"]]
        bundles.append({**item, "metadata": metadata, "pages": pages})
    staging.put("02_downloaded.json", bundles)
    summary = {"folders": len(bundles), "objects": sum(len(b["pages"]) for b in bundles)}
    log.info("Downloaded %s", summary)
    return summary


# ------------------------------------------------------------------ 3. parse
def parse_json(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    parsed, file_rejects = [], []
    for bundle in staging.get("02_downloaded.json"):
        meta = bundle["metadata"]
        for page in bundle["pages"]:
            try:
                payload = parse_page_bytes(page["raw_text"])
            except RawParseError as exc:
                file_rejects.append({"source_object_path": page["object_key"], "source_record_number": 0,
                                     "source_frequency": bundle["frequency"], "stage": "parse",
                                     "reasons": [f"UNPARSEABLE_OBJECT: {exc}"], "raw_record": None,
                                     "folder": bundle["folder"]})
                log.error("Cannot parse %s: %s", page["object_key"], exc)
                continue
            parsed.append({
                "object_key": page["object_key"],
                "ingestion_folder": bundle["folder"],
                "frequency": bundle["frequency"],
                "ingestion_timestamp": meta["ingestion_timestamp"],
                "source_endpoint": meta.get("source_endpoint"),
                "payload": payload,
            })
    staging.put("03_parsed.json", {"pages": parsed, "file_rejects": file_rejects})
    summary = {"pages_parsed": len(parsed), "unparseable_objects": len(file_rejects)}
    log.info("Parsed %s", summary)
    return summary


# ------------------------------------------------------------------ 4. flatten
def flatten_records(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    parsed = staging.get("03_parsed.json")
    rows = flatten_parsed_pages(parsed["pages"])
    staging.put("04_flattened.json", {"rows": rows, "file_rejects": parsed["file_rejects"]})
    summary = {f: sum(r["_source_frequency"] == f for r in rows) for f in FREQUENCIES}
    log.info("Flattened records: %s", summary)
    return summary


# ------------------------------------------------------------------ 5. validate
def _valid_base_years(settings: Settings, storage) -> list[str]:
    key = f"{settings.minio.reference_prefix}/base_years/latest.json"
    if storage.exists(key):
        years = storage.get_json(key).get("base_years") or []
        if years:
            return years
    log.warning("No base-year reference data in MinIO; using configured fallback list")
    return list(settings.quality.fallback_base_years)


def validate_data(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    flat = staging.get("04_flattened.json")
    base_years = _valid_base_years(settings, storage)
    valid, rejected, dq_results = {}, [], []
    for freq in FREQUENCIES:
        rows = [r for r in flat["rows"] if r["_source_frequency"] == freq]
        ok, bad = st.validate_records(rows, freq, valid_frequencies=settings.quality.valid_frequencies,
                                      valid_index_types=settings.quality.valid_index_types,
                                      valid_base_years=base_years)
        valid[freq] = ok
        rejected.extend(bad)
        dq_results += [r.as_dict() for r in dq.row_level_results(len(rows), bad, TABLE[freq])]
        log.info("%s: %d valid, %d rejected", freq, len(ok), len(bad))
    staging.put("05_validated.json", {"valid": valid, "rejected": rejected, "dq": dq_results,
                                      "file_rejects": flat["file_rejects"]})
    return {"valid": {f: len(v) for f, v in valid.items()}, "rejected": len(rejected)}


# ------------------------------------------------------------------ 6. clean
def clean_and_transform(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    validated = staging.get("05_validated.json")
    cleaned = {}
    for freq in FREQUENCIES:
        df = st.clean_and_transform(validated["valid"][freq], freq, sector_groups=settings.sector_groups)
        cleaned[freq] = _frame_to_records(df)
    staging.put("06_cleaned.json", cleaned)
    summary = {f: len(v) for f, v in cleaned.items()}
    log.info("Cleaned records: %s", summary)
    return summary


# ------------------------------------------------------------------ 7. dedupe
def remove_duplicates(settings: Settings, storage, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    cleaned = staging.get("06_cleaned.json")
    raw_lookup = {(r["_source_object_path"], r["_source_record_number"]): r["_raw_record"]
                  for r in staging.get("04_flattened.json")["rows"]}
    out, dup_rejects, dq_results, stats_all = {}, [], [], {}
    for freq in FREQUENCIES:
        df = pd.DataFrame(cleaned[freq])
        deduped, dups, stats = st.remove_duplicates(df, freq)
        out[freq] = _frame_to_records(deduped)
        stats_all[freq] = stats
        for d in _frame_to_records(dups):
            dup_rejects.append({
                "row": {"_source_object_path": d["source_object_path"],
                        "_source_record_number": d["source_record_number"],
                        "_source_frequency": freq,
                        "_raw_record": raw_lookup.get((d["source_object_path"], d["source_record_number"]))},
                "reasons": ["DUPLICATE_IN_SOURCE_RESPONSE"], "stage": "deduplication"})
        dq_results.append(dq.duplicate_result(len(df), stats, TABLE[freq]).as_dict())
        log.info("%s duplicates: %s", freq, stats)
    staging.put("07_deduplicated.json", {"records": out, "rejected": dup_rejects, "dq": dq_results,
                                         "stats": stats_all})
    return stats_all


# ------------------------------------------------------------------ 8. load
def _row_tuple(rec: dict, freq: str, settings: Settings, ctx: RunContext, processed_at) -> tuple:
    cols = MONTHLY_COLUMNS if freq == "Monthly" else ANNUAL_COLUMNS
    lineage = {
        "source_system": settings.source_system,
        "source_endpoint": rec.get("source_endpoint") or settings.api.data_endpoint,
        "source_frequency": rec["source_frequency"],
        "source_object_path": rec["source_object_path"],
        "source_record_number": rec["source_record_number"],
        "ingestion_timestamp": rec["ingestion_timestamp"],
        "processing_timestamp": processed_at,
        "pipeline_run_id": ctx.pipeline_run_id,
        "airflow_dag_id": ctx.dag_id,
        "airflow_task_id": ctx.task_id,
        "transformation_version": settings.transformation_version,
    }
    return tuple(rec[c] for c in cols) + tuple(lineage[c] for c in LINEAGE_COLUMNS)


def _rejected_rows(validated: dict, dedup: dict) -> list[dict]:
    out = []
    for item in validated["rejected"] + dedup["rejected"]:
        row = item["row"]
        out.append({"source_object_path": row["_source_object_path"],
                    "source_record_number": row["_source_record_number"],
                    "source_frequency": row.get("_source_frequency"),
                    "stage": item["stage"], "reasons": item["reasons"],
                    "raw_record": row.get("_raw_record")})
    out.extend(validated["file_rejects"])
    return out


def load_silver_tables(settings: Settings, storage, db, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    eligible = staging.get("01_eligible.json")
    flat_rows = staging.get("04_flattened.json")["rows"]
    validated = staging.get("05_validated.json")
    dedup = staging.get("07_deduplicated.json")
    rejected = _rejected_rows(validated, dedup)
    processed_at = utc_now()
    result: dict[str, Any] = {}

    with db.transaction() as conn:   # one transaction: data, rejects and file tracking commit together
        for freq in FREQUENCIES:
            rows = [_row_tuple(r, freq, settings, ctx, processed_at) for r in dedup["records"][freq]]
            returned = execute_values(conn, load_sql(UPSERT_SQL[freq]), rows, fetch=True)
            inserted = sum(1 for r in returned if r[0])
            result[freq] = {"candidates": len(rows), "inserted": inserted,
                            "updated": len(returned) - inserted,
                            "skipped_older_than_existing": len(rows) - len(returned)}

        execute_values(conn, """
            INSERT INTO silver.rejected_records (source_object_path, source_record_number, source_frequency,
                rejection_stage, rejection_reasons, raw_record, pipeline_run_id, airflow_dag_id)
            VALUES %s
            ON CONFLICT ON CONSTRAINT uq_rejected DO UPDATE SET
                rejection_reasons = EXCLUDED.rejection_reasons, raw_record = EXCLUDED.raw_record,
                pipeline_run_id = EXCLUDED.pipeline_run_id, rejected_at = now()
        """, [(r["source_object_path"], r["source_record_number"], r["source_frequency"], r["stage"],
               as_json(r["reasons"]), as_json(r["raw_record"]), ctx.pipeline_run_id, ctx.dag_id)
              for r in rejected])

        file_rows = []
        failed_folders = {r["folder"] for r in validated["file_rejects"]}
        for item in eligible:
            folder = item["folder"]
            read = sum(1 for r in flat_rows if r["_ingestion_folder"] == folder)
            rej = sum(1 for r in rejected if r["source_object_path"].startswith(folder)
                      and r["source_record_number"] > 0)
            ts = next((r["_ingestion_timestamp"] for r in flat_rows if r["_ingestion_folder"] == folder), None)
            file_rows.append((folder, item["frequency"], as_json(item["page_keys"]), ts, read, read - rej, rej,
                              "FAILED" if folder in failed_folders else "SUCCESS", ctx.pipeline_run_id))
        execute_values(conn, """
            INSERT INTO silver.processed_files (object_folder, source_frequency, object_keys, ingestion_timestamp,
                records_read, records_loaded, records_rejected, status, pipeline_run_id)
            VALUES %s
            ON CONFLICT (object_folder) DO UPDATE SET
                records_read = EXCLUDED.records_read, records_loaded = EXCLUDED.records_loaded,
                records_rejected = EXCLUDED.records_rejected, status = EXCLUDED.status,
                pipeline_run_id = EXCLUDED.pipeline_run_id, processed_at = now()
        """, file_rows)

        audit.record_lineage(
            db, ctx, source_layer="raw",
            source_objects=f"{len(eligible)} folders under s3://{settings.minio.bucket}/{settings.minio.raw_prefix}/",
            target_layer="silver", target_objects="silver.iip_monthly, silver.iip_annual, silver.rejected_records",
            records_in=len(flat_rows),
            records_out=sum(len(dedup["records"][f]) for f in FREQUENCIES),
            transformation_version=settings.transformation_version,
            status="SUCCESS" if eligible else "NO_NEW_DATA",
            details={"load": result, "rejected": len(rejected), "dedup": dedup["stats"]}, conn=conn)

    result.update({"rejected_records": len(rejected), "folders_processed": len(eligible)})
    log.info("Silver load: %s", result)
    return result


# ------------------------------------------------------------------ 9. data quality
def record_data_quality_metrics(settings: Settings, storage, db, ctx: RunContext) -> dict:
    staging = _staging(settings, storage, ctx)
    validated = staging.get("05_validated.json")
    dedup = staging.get("07_deduplicated.json")
    flat_rows = staging.get("04_flattened.json")["rows"]
    results = list(validated["dq"]) + list(dedup["dq"])

    total = len(flat_rows)
    rejected = len(validated["rejected"]) + len(validated["file_rejects"])
    ratio_result = dq.rejected_ratio_result(total, rejected, settings.quality.max_rejected_ratio, "silver.*")
    results.append(ratio_result.as_dict())

    for freq in FREQUENCIES:
        results.append(dq.base_year_range_results(dedup["records"][freq], freq,
                                                  settings.quality.base_year_ranges, TABLE[freq]).as_dict())

    # Post-load checks on the whole silver table
    periods = db.fetch_all("""SELECT base_year, calendar_year, month_number FROM silver.iip_monthly
                              WHERE hierarchy_level = 'GENERAL' AND source_system = %s""",
                           (settings.source_system,))
    series: dict = {}
    for p in periods:
        series.setdefault(p["base_year"], []).append((p["calendar_year"], p["month_number"]))
    results.append(dq.missing_months_result(series, "silver.iip_monthly").as_dict())

    ingestion_runs = {b["metadata"]["pipeline_run_id"] for b in staging.get("02_downloaded.json")}
    changes = [c for run in ingestion_runs for c in audit.record_count_changes(db, run)]
    results.append(dq.record_count_change_result(
        changes, settings.quality.record_count_drop_threshold_pct, "silver.ingestion_metadata").as_dict())

    for table in TABLE.values():
        nulls = db.fetch_one(f"""SELECT COUNT(*) AS n,
                 COUNT(*) FILTER (WHERE base_year IS NULL OR index_type IS NULL OR category IS NULL
                                  OR index_value IS NULL OR source_object_path IS NULL) AS bad
                 FROM {table}""")
        results.append(dq.DQResult("silver_required_columns_not_null", table, nulls["n"], nulls["n"] - nulls["bad"],
                                   nulls["bad"], dq.PASS if nulls["bad"] == 0 else dq.FAIL).as_dict())

    audit.insert_dq_results(db, ctx, results)
    statuses = {s: sum(r["status"] == s for r in results) for s in (dq.PASS, dq.WARN, dq.FAIL)}
    log.info("Data quality: %s", statuses)
    for r in results:
        if r["status"] != dq.PASS:
            log.warning("DQ %s on %s: %s failed of %s (%s)", r["check_name"], r["table_name"],
                        r["records_failed"], r["records_checked"], r["status"])
    failed = [r for r in results if r["status"] == dq.FAIL]
    if failed:
        raise ValueError(f"{len(failed)} data-quality checks FAILED: {[f['check_name'] for f in failed]}. "
                         "Results are stored in silver.data_quality_results.")
    return statuses


def finalize_silver(settings: Settings, storage, ctx: RunContext) -> dict:
    removed = _staging(settings, storage, ctx).cleanup()
    log.info("Silver run complete; removed %d staging objects", removed)
    return {"staging_objects_removed": removed}
