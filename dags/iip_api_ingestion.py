"""
### DAG 1 - iip_api_ingestion  (MoSPI API -> MinIO raw layer)

Calls `GET https://api.mospi.gov.in/api/iip/getIIPData` once per partition
(Monthly: one calendar month, Annually: one financial year), handles pagination
(`page`/`limit<=200`), retries, rate limits and "No Data Found" responses, and
stores the **original** JSON responses in `s3://iip-data-lake/raw/iip/...`.

**Trigger with config** (all optional) to change the window for one run, e.g.

```json
{"monthly_mode": "backfill", "annual_mode": "backfill"}
{"monthly_mode": "explicit", "monthly_years": [2024], "monthly_months": [4, 5, 6]}
```

On success it updates the `raw` Dataset, which triggers `iip_raw_to_silver`.
"""
from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.datasets import Dataset
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from src.ingestion.api_client import IIPApiClient
from src.pipeline import ingestion_pipeline as ip
from src.pipeline.common import RAW_DATASET_URI, build_db, build_settings, build_storage
from src.utils.run_context import RunContext

RAW_DATASET = Dataset(RAW_DATASET_URI)
OVERRIDE_KEYS = ("frequencies", "monthly_mode", "monthly_lookback_months", "monthly_years", "monthly_months",
                 "annual_mode", "annual_lookback_years", "annual_financial_years", "base_years", "skip_unchanged")


def _schedule():
    value = os.getenv("IIP_INGESTION_SCHEDULE", "0 6 * * *").strip()
    return None if value.lower() in ("", "none", "manual") else value


def _setup(context):
    ctx = RunContext.from_airflow(context)
    params = context.get("params") or {}
    conf = {k: params.get(k) for k in OVERRIDE_KEYS if params.get(k) not in (None, "", [])}
    return ctx, build_settings(conf)


def validate_api_configuration(**context):
    ctx, s = _setup(context)
    return ip.validate_api_configuration(s, IIPApiClient(s.api), build_storage(s), ctx)


def fetch_monthly(**context):
    ctx, s = _setup(context)
    return ip.fetch_and_stage("Monthly", s, IIPApiClient(s.api), build_storage(s), ctx)


def fetch_annual(**context):
    ctx, s = _setup(context)
    return ip.fetch_and_stage("Annually", s, IIPApiClient(s.api), build_storage(s), ctx)


def validate_api_response(**context):
    ctx, s = _setup(context)
    return ip.validate_api_responses(s, build_storage(s), ctx)


def upload_raw(**context):
    ctx, s = _setup(context)
    return ip.upload_raw_to_minio(s, build_storage(s), build_db(s), ctx)


def save_metadata(**context):
    ctx, s = _setup(context)
    return ip.save_ingestion_metadata(s, build_storage(s), build_db(s), ctx)


def finalize(**context):
    ctx, s = _setup(context)
    return ip.finalize_ingestion(s, build_storage(s), ctx)


with DAG(
    dag_id="iip_api_ingestion",
    description="MoSPI IIP API -> MinIO raw layer",
    doc_md=__doc__,
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule=_schedule(),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["iip", "bronze", "ingestion"],
    params={
        "monthly_mode": Param(None, type=["null", "string"],
                              description="incremental | backfill | explicit (empty = use .env)"),
        "monthly_years": Param(None, type=["null", "array"], description="explicit mode, e.g. [2024, 2025]"),
        "monthly_months": Param(None, type=["null", "array"], description="explicit mode, 1-12"),
        "monthly_lookback_months": Param(None, type=["null", "integer"]),
        "annual_mode": Param(None, type=["null", "string"], description="incremental | backfill | explicit"),
        "annual_financial_years": Param(None, type=["null", "array"], description='e.g. ["2024-25"]'),
        "annual_lookback_years": Param(None, type=["null", "integer"]),
        "frequencies": Param(None, type=["null", "array"], description='["Monthly", "Annually"]'),
        "base_years": Param(None, type=["null", "array"], description='e.g. ["2022-23"]'),
        "skip_unchanged": Param(None, type=["null", "boolean"]),
    },
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")
    t_validate_cfg = PythonOperator(task_id="validate_api_configuration", python_callable=validate_api_configuration)
    t_fetch_monthly = PythonOperator(task_id="fetch_monthly_iip_data", python_callable=fetch_monthly,
                                     execution_timeout=timedelta(hours=1))
    t_fetch_annual = PythonOperator(task_id="fetch_annual_iip_data", python_callable=fetch_annual,
                                    execution_timeout=timedelta(minutes=30))
    # all_done: validate/upload whatever WAS fetched even if one fetch task failed,
    # so good data is preserved and the failure is still recorded and reported.
    t_validate_resp = PythonOperator(task_id="validate_api_response", python_callable=validate_api_response,
                                     trigger_rule=TriggerRule.ALL_DONE, retries=0)
    t_upload = PythonOperator(task_id="upload_raw_data_to_minio", python_callable=upload_raw,
                              trigger_rule=TriggerRule.ALL_DONE)
    t_metadata = PythonOperator(task_id="save_ingestion_metadata", python_callable=save_metadata,
                                trigger_rule=TriggerRule.ALL_DONE)
    # all_success (default): only a fully successful run publishes the Dataset event.
    end_pipeline = PythonOperator(task_id="end_pipeline", python_callable=finalize, outlets=[RAW_DATASET],
                                  retries=0)

    start_pipeline >> t_validate_cfg >> [t_fetch_monthly, t_fetch_annual] >> t_validate_resp
    t_validate_resp >> t_upload >> t_metadata >> end_pipeline
