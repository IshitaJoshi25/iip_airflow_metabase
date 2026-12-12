"""Read/write helpers for the audit tables: ingestion metadata, lineage,
data-quality results, processed files and rejected records."""
from __future__ import annotations

from typing import Iterable

from src.database.postgres_client import PostgresClient, as_json, execute_values
from src.utils.run_context import RunContext


# ------------------------------------------------------------ ingestion metadata
def upsert_ingestion_metadata(db: PostgresClient, rows: list[dict]) -> int:
    sql = """
        INSERT INTO silver.ingestion_metadata (
            pipeline_run_id, airflow_dag_id, airflow_task_id, source_system, source_api, source_endpoint,
            source_frequency, partition_key, request_params, ingestion_timestamp, http_status, api_message,
            total_records_reported, record_count, page_count, object_storage_path, object_keys,
            content_sha256, status, error_message)
        VALUES %s
        ON CONFLICT ON CONSTRAINT uq_ingestion_run_partition DO UPDATE SET
            airflow_task_id = EXCLUDED.airflow_task_id, status = EXCLUDED.status,
            http_status = EXCLUDED.http_status, api_message = EXCLUDED.api_message,
            total_records_reported = EXCLUDED.total_records_reported, record_count = EXCLUDED.record_count,
            page_count = EXCLUDED.page_count, object_storage_path = EXCLUDED.object_storage_path,
            object_keys = EXCLUDED.object_keys, content_sha256 = EXCLUDED.content_sha256,
            error_message = EXCLUDED.error_message, ingestion_timestamp = EXCLUDED.ingestion_timestamp,
            recorded_at = now()
    """
    values = [(
        r["pipeline_run_id"], r["airflow_dag_id"], r["airflow_task_id"], r["source_system"], r["source_api"],
        r["source_endpoint"], r["frequency"], r["partition_key"], as_json(r["request_params"]),
        r["ingestion_timestamp"], r.get("http_status"), r.get("api_message"), r.get("total_records_reported"),
        r.get("record_count", 0), r.get("page_count", 0), r.get("object_storage_path"),
        as_json(r.get("object_keys") or []), r.get("content_sha256"), r["status"], r.get("error_message"),
    ) for r in rows]
    with db.transaction() as conn:
        execute_values(conn, sql, values)
    return len(values)


def latest_successful_ingestions(db: PostgresClient, source_system: str) -> dict[tuple[str, str], dict]:
    """(frequency, partition_key) -> latest SUCCESS ingestion row (hash + record count)."""
    rows = db.fetch_all("""
        SELECT DISTINCT ON (source_frequency, partition_key)
               source_frequency, partition_key, content_sha256, record_count, object_storage_path
        FROM silver.ingestion_metadata
        WHERE status = 'SUCCESS' AND source_system = %s
        ORDER BY source_frequency, partition_key, ingestion_timestamp DESC
    """, (source_system,))
    return {(r["source_frequency"], r["partition_key"]): r for r in rows}


def record_count_changes(db: PostgresClient, run_id: str) -> list[dict]:
    """For partitions ingested in ``run_id``, compare record_count with the previous SUCCESS ingestion."""
    return db.fetch_all("""
        SELECT cur.source_frequency || ' ' || cur.partition_key AS partition,
               prev.record_count AS previous, cur.record_count AS current
        FROM silver.ingestion_metadata cur
        JOIN LATERAL (
            SELECT p.record_count FROM silver.ingestion_metadata p
            WHERE p.source_frequency = cur.source_frequency AND p.partition_key = cur.partition_key
              AND p.status = 'SUCCESS' AND p.ingestion_timestamp < cur.ingestion_timestamp
            ORDER BY p.ingestion_timestamp DESC LIMIT 1
        ) prev ON TRUE
        WHERE cur.pipeline_run_id = %s AND cur.status = 'SUCCESS'
    """, (run_id,))


# ------------------------------------------------------------ lineage
def record_lineage(db: PostgresClient, ctx: RunContext, *, source_layer: str, source_objects: str,
                   target_layer: str, target_objects: str, records_in: int | None, records_out: int | None,
                   transformation_version: str, status: str, details: dict | None = None, conn=None) -> None:
    sql = """
        INSERT INTO silver.pipeline_lineage (pipeline_run_id, airflow_dag_id, airflow_task_id, source_layer,
            source_objects, target_layer, target_objects, record_count_in, record_count_out,
            transformation_version, processing_status, details)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """
    params = (ctx.pipeline_run_id, ctx.dag_id, ctx.task_id, source_layer, source_objects, target_layer,
              target_objects, records_in, records_out, transformation_version, status, as_json(details or {}))
    if conn is not None:
        with conn.cursor() as cur:
            cur.execute(sql, params)
    else:
        db.execute(sql, params)


# ------------------------------------------------------------ data quality
def insert_dq_results(db: PostgresClient, ctx: RunContext, results: Iterable[dict]) -> int:
    values = [(r["check_name"], r["table_name"], r["records_checked"], r["records_passed"], r["records_failed"],
               r["status"], as_json(r.get("details") or {}), ctx.pipeline_run_id, ctx.dag_id, ctx.task_id)
              for r in results]
    sql = """
        INSERT INTO silver.data_quality_results (check_name, table_name, records_checked, records_passed,
            records_failed, status, details, pipeline_run_id, airflow_dag_id, airflow_task_id)
        VALUES %s
    """
    with db.transaction() as conn:
        execute_values(conn, sql, values)
    return len(values)


# ------------------------------------------------------------ processed files
def processed_folders(db: PostgresClient) -> set[str]:
    return {r["object_folder"] for r in db.fetch_all(
        "SELECT object_folder FROM silver.processed_files WHERE status = 'SUCCESS'")}
