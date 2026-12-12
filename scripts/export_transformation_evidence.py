"""Export 3 CSV files that show, record by record, what each DAG changed.

    exports/1_dag1_iip_api_ingestion_raw.csv      API response  -> raw layer (MinIO)
    exports/2_dag2_iip_raw_to_silver.csv          raw JSON      -> silver.iip_monthly (before | after)
    exports/3_dag3_iip_silver_to_gold.csv         silver        -> gold.monthly_iip_summary (before | after)

Files 1 and 2 follow the same month's records (default: the latest month in silver), so the
same row can be followed from the API all the way to the warehouse. File 3 shows the
whole current base-year series, because growth rates need previous months.

Data is read from the running stack (MinIO + warehouse), never invented. Run:
    docker compose exec airflow-scheduler python scripts/export_transformation_evidence.py
    docker compose exec airflow-scheduler python scripts/export_transformation_evidence.py --month 2025-03
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.ingestion.minio_writer import METADATA_FILE  # noqa: E402
from src.pipeline.common import build_db, build_settings, build_storage  # noqa: E402
from src.utils.logger import get_logger  # noqa: E402

log = get_logger("export_evidence")
OUT_DIR = Path(__file__).resolve().parents[1] / "exports"


def _fmt(value) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value)


def _write(name: str, rows: list[dict]) -> Path:
    OUT_DIR.mkdir(exist_ok=True)
    path = OUT_DIR / name
    # utf-8-sig so Excel shows characters like "&" and "–" correctly
    with path.open("w", newline="", encoding="utf-8-sig") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows({k: _fmt(v) for k, v in r.items()} for r in rows)
    log.info("Wrote %-45s %4d rows", name, len(rows))
    return path


def _json_text(value) -> str:
    """How the value literally appeared in the API JSON (text in quotes, null, number)."""
    return json.dumps(value, ensure_ascii=False)


def silver_rows_for_month(db, period: str) -> list[dict]:
    return db.fetch_all(
        """SELECT * FROM silver.iip_monthly
           WHERE period_date = %s::date
           ORDER BY source_object_path, source_record_number""",
        (period,),
    )


def build_dag1_and_dag2(storage, silver: list[dict]) -> tuple[list[dict], list[dict]]:
    dag1, dag2 = [], []
    for object_path in sorted({r["source_object_path"] for r in silver}):
        folder = object_path.rsplit("/", 1)[0] + "/"
        meta = storage.get_json(folder + METADATA_FILE)
        body = json.loads(storage.get_bytes(object_path))
        request_url = f"{meta['source_url']}?{urlencode(meta['request_params'])}"
        records = body["data"]

        # ---------- DAG 1: what the API sent, and how it was stored ----------
        for n, rec in enumerate(records, start=1):
            dag1.append({
                "api_request_url": request_url,
                "http_status": meta["http_status"],
                "api_message": body.get("msg"),
                "api_total_records": meta["total_records_reported"],
                "record_number_in_response": n,
                "api_base_year": _json_text(rec.get("base_year")),
                "api_year": _json_text(rec.get("year")),
                "api_month": _json_text(rec.get("month")),
                "api_type": _json_text(rec.get("type")),
                "api_category": _json_text(rec.get("category")),
                "api_sub_category": _json_text(rec.get("sub_category")),
                "api_index": _json_text(rec.get("index")),
                "api_growth_rate": _json_text(rec.get("growth_rate")),
                "original_json_record": json.dumps(rec, ensure_ascii=False),
                # what DAG 1 added
                "stored_as_minio_object": f"s3://{storage_bucket(storage)}/{object_path}",
                "partition_folder": meta["partition_key"],
                "ingestion_timestamp_utc": meta["ingestion_timestamp"],
                "file_sha256_fingerprint": meta["content_sha256"],
                "pipeline_run_id": meta["pipeline_run_id"],
                "dag_task": f"{meta['airflow_dag_id']}.{meta['airflow_task_id']}",
                "what_dag1_did": "Called API for one month, validated the response, saved the JSON "
                                 "unchanged in MinIO in a dated folder + _metadata.json (no values changed)",
            })

        # ---------- DAG 2: raw value -> cleaned silver value ----------
        by_number = {r["source_record_number"]: r for r in silver if r["source_object_path"] == object_path}
        for n, rec in enumerate(records, start=1):
            s = by_number.get(n)
            if s is None:  # rejected or a duplicate - shown as such, not hidden
                dag2.append({"raw_record_number": n, "raw_index": _json_text(rec.get("index")),
                             "changes_applied": "NOT LOADED (rejected or duplicate) - see silver.rejected_records"})
                continue
            dag2.append({
                "raw_record_number": n,
                # BEFORE (raw JSON, exactly as received)
                "raw_base_year": rec.get("base_year"),
                "raw_year": _json_text(rec.get("year")),
                "raw_month": _json_text(rec.get("month")),
                "raw_type": rec.get("type"),
                "raw_category": rec.get("category"),
                "raw_sub_category": _json_text(rec.get("sub_category")),
                "raw_index": _json_text(rec.get("index")),
                "raw_growth_rate": _json_text(rec.get("growth_rate")),
                # AFTER (silver.iip_monthly)
                "silver_record_id": s["record_id"],
                "silver_base_year": s["base_year"],
                "silver_calendar_year": s["calendar_year"],
                "silver_month_number": s["month_number"],
                "silver_month_name": s["month_name"],
                "silver_period_date": s["period_date"],
                "silver_financial_year": s["financial_year"],
                "silver_index_type": s["index_type"],
                "silver_category": s["category"],
                "silver_sub_category": s["sub_category"] if s["sub_category"] is not None else "(NULL)",
                "silver_hierarchy_level": s["hierarchy_level"],
                "silver_sector_group": s["sector_group"] if s["sector_group"] is not None else "(NULL)",
                "silver_index_value": s["index_value"],
                "silver_source_growth_rate_pct": s["source_growth_rate_pct"]
                if s["source_growth_rate_pct"] is not None else "(NULL)",
                "silver_record_hash": s["record_hash"],
                "silver_source_object_path": s["source_object_path"],
                "silver_source_record_number": s["source_record_number"],
                "silver_ingestion_timestamp": s["ingestion_timestamp"],
                "silver_processing_timestamp": s["processing_timestamp"],
                "silver_transformation_version": s["transformation_version"],
                "changes_applied": dag2_changes(rec, s),
            })
    return dag1, dag2


def dag2_changes(rec: dict, s: dict) -> str:
    changes = [
        f"index text {_json_text(rec.get('index'))} -> number {_fmt(s['index_value'])}",
        f"month {_json_text(rec.get('month'))} -> month_number {s['month_number']} + period_date {s['period_date']}",
        f"financial_year {s['financial_year']} derived (Apr-Mar)",
    ]
    gr = rec.get("growth_rate")
    changes.append("growth_rate null kept as NULL" if gr is None
                   else f"growth_rate text {_json_text(gr)} -> number {_fmt(s['source_growth_rate_pct'])}")
    if rec.get("sub_category") in ("", None):
        changes.append(f'empty sub_category "" -> NULL; level = {s["hierarchy_level"]}')
    else:
        changes.append(f"level = {s['hierarchy_level']}")
    if s["sector_group"] and s["sector_group"] != rec.get("category"):
        changes.append(f"category '{rec.get('category')}' -> sector_group '{s['sector_group']}'")
    changes.append("fingerprint (record_hash) + lineage columns added")
    return "; ".join(changes)


def storage_bucket(storage) -> str:
    return getattr(storage, "bucket", "iip-data-lake")


def build_dag3(db) -> list[dict]:
    rows = db.fetch_all(
        """WITH silver_month AS (
               SELECT base_year, period_date,
                      count(*)                                           AS silver_rows_that_month,
                      max(index_value) FILTER (WHERE hierarchy_level = 'GENERAL')            AS silver_general_index,
                      max(source_growth_rate_pct) FILTER (WHERE hierarchy_level = 'GENERAL') AS silver_published_growth
               FROM silver.iip_monthly
               GROUP BY base_year, period_date)
           SELECT g.base_year, g.period_date, g.financial_year, g.month_name, g.calendar_year,
                  s.silver_rows_that_month, s.silver_general_index, s.silver_published_growth,
                  g.iip_index, g.prev_month_index, g.mom_change, g.mom_growth_pct,
                  g.prev_year_index, g.yoy_growth_pct, g.source_growth_rate_pct,
                  g.yoy_vs_source_diff_pct, g.is_latest_base_year,
                  g.source_tables, g.transformation_version, g.gold_run_id, g.calculated_at
           FROM gold.monthly_iip_summary g
           JOIN silver_month s USING (base_year, period_date)
           WHERE g.is_latest_base_year
           ORDER BY g.period_date""")
    out = []
    for r in rows:
        if r["prev_year_index"] is not None:
            how = (f"YoY = ({_fmt(r['iip_index'])} - {_fmt(r['prev_year_index'])}) / "
                   f"{_fmt(r['prev_year_index'])} x 100 = {_fmt(r['yoy_growth_pct'])}%; "
                   f"MoSPI published {_fmt(r['source_growth_rate_pct'])}%")
        elif r["prev_month_index"] is not None:
            how = "No month 12 months earlier in this base-year series -> YoY left blank (not guessed)"
        else:
            how = "First month of the series -> no previous month or year to compare"
        out.append({
            "base_year": r["base_year"],
            "period_date": r["period_date"],
            "month": f"{r['month_name']} {r['calendar_year']}",
            "financial_year": r["financial_year"],
            # BEFORE (silver)
            "silver_rows_that_month": r["silver_rows_that_month"],
            "silver_general_index_used": r["silver_general_index"],
            "silver_published_growth_pct": r["silver_published_growth"],
            # AFTER (gold)
            "gold_iip_index": r["iip_index"],
            "gold_prev_month_index": r["prev_month_index"],
            "gold_mom_change": r["mom_change"],
            "gold_mom_growth_pct": r["mom_growth_pct"],
            "gold_prev_year_index": r["prev_year_index"],
            "gold_yoy_growth_pct_computed": r["yoy_growth_pct"],
            "gold_published_growth_pct": r["source_growth_rate_pct"],
            "gold_computed_minus_published": r["yoy_vs_source_diff_pct"],
            "gold_is_latest_base_year": r["is_latest_base_year"],
            "gold_source_tables": r["source_tables"],
            "gold_transformation_version": r["transformation_version"],
            "gold_run_id": r["gold_run_id"],
            "gold_calculated_at": r["calculated_at"],
            "how_yoy_was_calculated": how,
        })
    return out


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--month", help="YYYY-MM to trace through DAG 1 and DAG 2 (default: latest)")
    args = parser.parse_args()

    settings = build_settings()
    storage, db = build_storage(settings), build_db(settings)

    if args.month:
        period = f"{args.month}-01"
    else:
        period = str(db.fetch_all("SELECT max(period_date) AS p FROM silver.iip_monthly")[0]["p"])
    silver = silver_rows_for_month(db, period)
    if not silver:
        raise SystemExit(f"No silver rows for {period}")
    log.info("Tracing %d silver records for %s back to their raw files", len(silver), period[:7])

    dag1, dag2 = build_dag1_and_dag2(storage, silver)
    _write("1_dag1_iip_api_ingestion_raw.csv", dag1)
    _write("2_dag2_iip_raw_to_silver.csv", dag2)
    _write("3_dag3_iip_silver_to_gold.csv", build_dag3(db))
    log.info("CSV files are in %s", OUT_DIR)


if __name__ == "__main__":
    main()
