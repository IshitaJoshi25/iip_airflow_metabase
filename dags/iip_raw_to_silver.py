"""
### DAG 2 - iip_raw_to_silver  (MinIO raw -> PostgreSQL silver)

Runs automatically when `iip_api_ingestion` publishes new raw data (Airflow
Dataset scheduling) or manually. Only raw folders that are **complete**
(their `_metadata.json` exists) and **not yet processed** (not in
`silver.processed_files`) are read, so processing is incremental.

Steps: list -> download -> parse -> flatten -> validate -> clean -> de-duplicate
-> UPSERT into `silver.iip_monthly` / `silver.iip_annual` (one transaction)
-> data-quality results into `silver.data_quality_results`.
Rejected records are stored in `silver.rejected_records`.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from src.pipeline import silver_pipeline as sp
from src.pipeline.common import RAW_DATASET_URI, SILVER_DATASET_URI, build_db, build_settings, build_storage
from src.utils.run_context import RunContext

RAW_DATASET = Dataset(RAW_DATASET_URI)
SILVER_DATASET = Dataset(SILVER_DATASET_URI)


def _schedule():
    value = os.getenv("IIP_SILVER_SCHEDULE", "dataset").strip()
    if value.lower() == "dataset":
        return [RAW_DATASET]
    return None if value.lower() in ("", "none", "manual") else value


def _setup(context):
    s = build_settings()
    return RunContext.from_airflow(context), s, build_storage(s)


def list_raw_objects(**context):
    ctx, s, st = _setup(context)
    return sp.list_raw_objects(s, st, build_db(s), ctx)


def download_raw_data(**context):
    ctx, s, st = _setup(context)
    return sp.download_raw_data(s, st, ctx)


def parse_json(**context):
    ctx, s, st = _setup(context)
    return sp.parse_json(s, st, ctx)


def flatten_records(**context):
    ctx, s, st = _setup(context)
    return sp.flatten_records(s, st, ctx)


def validate_data(**context):
    ctx, s, st = _setup(context)
    return sp.validate_data(s, st, ctx)


def clean_and_transform(**context):
    ctx, s, st = _setup(context)
    return sp.clean_and_transform(s, st, ctx)


def remove_duplicates(**context):
    ctx, s, st = _setup(context)
    return sp.remove_duplicates(s, st, ctx)


def load_silver_tables(**context):
    ctx, s, st = _setup(context)
    return sp.load_silver_tables(s, st, build_db(s), ctx)


def record_data_quality_metrics(**context):
    ctx, s, st = _setup(context)
    return sp.record_data_quality_metrics(s, st, build_db(s), ctx)


def finalize(**context):
    ctx, s, st = _setup(context)
    return sp.finalize_silver(s, st, ctx)


with DAG(
    dag_id="iip_raw_to_silver",
    description="MinIO raw -> PostgreSQL silver",
    doc_md=__doc__,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=_schedule(),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["iip", "silver", "transformation"],
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")
    steps = [
        PythonOperator(task_id="list_raw_objects", python_callable=list_raw_objects),
        PythonOperator(task_id="download_raw_data", python_callable=download_raw_data),
        PythonOperator(task_id="parse_json", python_callable=parse_json),
        PythonOperator(task_id="flatten_records", python_callable=flatten_records),
        PythonOperator(task_id="validate_data", python_callable=validate_data),
        PythonOperator(task_id="clean_and_transform", python_callable=clean_and_transform),
        PythonOperator(task_id="remove_duplicates", python_callable=remove_duplicates),
        PythonOperator(task_id="load_silver_tables", python_callable=load_silver_tables),
        PythonOperator(task_id="record_data_quality_metrics", python_callable=record_data_quality_metrics,
                       retries=0),
    ]
    end_pipeline = PythonOperator(task_id="end_pipeline", python_callable=finalize, outlets=[SILVER_DATASET])

    previous = start_pipeline
    for step in steps:
        previous >> step
        previous = step
    previous >> end_pipeline
