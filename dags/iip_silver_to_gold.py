"""
### DAG 3 - iip_silver_to_gold  (PostgreSQL silver -> gold)

Runs when `iip_raw_to_silver` publishes the `silver` Dataset, or manually.
Each `calculate_*` task rebuilds one table in the `gold_stage` schema with SQL
(`sql/gold/transforms`). `load_gold_tables` then replaces `gold.*` from
`gold_stage.*` in **one transaction** (safe full refresh: Metabase never sees
half-loaded tables, and there can be no duplicate analytical rows).
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

from src.pipeline.common import GOLD_DATASET_URI, SILVER_DATASET_URI, build_db, build_settings
from src.transformations import gold_aggregator as ga
from src.utils.run_context import RunContext

SILVER_DATASET = Dataset(SILVER_DATASET_URI)
GOLD_DATASET = Dataset(GOLD_DATASET_URI)


def _schedule():
    value = os.getenv("IIP_GOLD_SCHEDULE", "dataset").strip()
    if value.lower() == "dataset":
        return [SILVER_DATASET]
    return None if value.lower() in ("", "none", "manual") else value


def _setup(context):
    s = build_settings()
    return RunContext.from_airflow(context), s, build_db(s)


def validate_silver_data(**context):
    ctx, s, db = _setup(context)
    return ga.validate_silver_data(s, db, ctx)


def make_step(step_name):
    def _run(**context):
        ctx, s, db = _setup(context)
        return ga.run_step(step_name, s, db, ctx)
    _run.__name__ = step_name
    return _run


def load_gold_tables(**context):
    ctx, s, db = _setup(context)
    return ga.load_gold_tables(s, db, ctx)


def validate_gold_tables(**context):
    ctx, s, db = _setup(context)
    return ga.validate_gold_tables(s, db, ctx)


with DAG(
    dag_id="iip_silver_to_gold",
    description="PostgreSQL silver -> gold analytics tables",
    doc_md=__doc__,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=_schedule(),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["iip", "gold", "analytics"],
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")
    t_validate_silver = PythonOperator(task_id="validate_silver_data", python_callable=validate_silver_data,
                                       retries=0)
    t_monthly = PythonOperator(task_id="calculate_monthly_metrics",
                               python_callable=make_step("calculate_monthly_metrics"))
    t_annual = PythonOperator(task_id="calculate_annual_metrics",
                              python_callable=make_step("calculate_annual_metrics"))
    t_sector = PythonOperator(task_id="calculate_sector_performance",
                              python_callable=make_step("calculate_sector_performance"))
    t_category = PythonOperator(task_id="calculate_category_analysis",
                                python_callable=make_step("calculate_category_analysis"))
    t_growth = PythonOperator(task_id="calculate_growth_rates",
                              python_callable=make_step("calculate_growth_rates"))
    t_load = PythonOperator(task_id="load_gold_tables", python_callable=load_gold_tables)
    t_validate_gold = PythonOperator(task_id="validate_gold_tables", python_callable=validate_gold_tables,
                                     retries=0)
    end_pipeline = EmptyOperator(task_id="end_pipeline", outlets=[GOLD_DATASET])

    start_pipeline >> t_validate_silver >> [t_monthly, t_annual, t_sector, t_category] >> t_growth
    t_growth >> t_load >> t_validate_gold >> end_pipeline
