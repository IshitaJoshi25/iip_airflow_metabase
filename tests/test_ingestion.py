"""DAG 1 flow with the mock API and an in-memory object store (no network, no MinIO)."""
import json
from dataclasses import replace
from datetime import date

import pytest

from src.ingestion.api_client import IIPApiClient
from src.ingestion.minio_writer import InMemoryStorage, ObjectAlreadyExistsError
from src.pipeline import ingestion_pipeline as ip
from src.utils.config import apply_run_overrides
from src.utils.run_context import RunContext


def configured(settings, **conf):
    s = apply_run_overrides(settings, conf)
    return replace(s, ingestion=replace(s.ingestion, skip_unchanged=False))


def test_plan_incremental_monthly_and_annual(settings):
    s = configured(settings, monthly_mode="incremental", monthly_lookback_months=3,
                   annual_mode="incremental", annual_lookback_years=2)
    plan = ip.plan_requests(s, date(2026, 2, 15))
    monthly = [p.partition_key for p in plan if p.frequency == "Monthly"]
    annual = [p.partition_key for p in plan if p.frequency == "Annually"]
    assert monthly == ["year=2025/month=12", "year=2026/month=01", "year=2026/month=02"]
    assert annual == ["financial_year=2024-25", "financial_year=2025-26"]   # Feb 2026 is in FY 2025-26


def test_plan_backfill_stops_at_current_month(settings):
    s = configured(settings, monthly_mode="backfill", annual_mode="backfill", frequencies=["Monthly"])
    plan = ip.plan_requests(s, date(2026, 12, 11))
    assert plan[0].partition_key == "year=1994/month=01"
    assert plan[-1].partition_key == "year=2026/month=12"
    assert all(p.frequency == "Monthly" for p in plan)


def test_plan_explicit_with_base_year_filter(settings):
    s = configured(settings, monthly_mode="explicit", monthly_years=[2024], monthly_months=[4, 5],
                   frequencies=["Monthly"], base_years=["2022-23"])
    plan = ip.plan_requests(s, date(2026, 12, 11))
    assert [p.filters for p in plan] == [{"base_year": "2022-23", "year": 2024, "month_code": 4},
                                         {"base_year": "2022-23", "year": 2024, "month_code": 5}]


def test_invalid_override_rejected(settings):
    with pytest.raises(ValueError):
        apply_run_overrides(settings, {"monthly_mode": "sometimes"})


def run_dag1_without_db(s, storage, ctx):
    client = IIPApiClient(s.api, sleep=lambda x: None)
    ip.validate_api_configuration(s, client, storage, ctx, today=date(2026, 12, 11))
    ip.fetch_and_stage("Monthly", s, client, storage, ctx)
    ip.fetch_and_stage("Annually", s, client, storage, ctx)
    ip.validate_api_responses(s, storage, ctx)
    return ip.upload_raw_to_minio(s, storage, None, ctx)


def test_monthly_and_annual_ingestion_to_raw_layer(mock_settings):
    s = configured(mock_settings, monthly_mode="explicit", monthly_years=[2025], monthly_months=[4, 5],
                   annual_mode="explicit", annual_financial_years=["2024-25"])
    storage = InMemoryStorage()
    ctx = RunContext("manual__test", "iip_api_ingestion", "upload_raw_data_to_minio")
    summary = run_dag1_without_db(s, storage, ctx)
    assert summary["SUCCESS"] == 3 and summary["records_uploaded"] == 24

    raw_keys = [k for k in storage.objects if k.startswith("raw/iip_mock/")]
    assert all("/frequency=monthly/year=2025/month=0" in k or "/frequency=annually/financial_year=2024-25/" in k
               for k in raw_keys)
    meta_key = next(k for k in raw_keys if k.endswith("_metadata.json") and "month=04" in k)
    meta = json.loads(storage.objects[meta_key])
    # lineage metadata required by the raw layer
    for field in ("source_api", "source_endpoint", "frequency", "request_params", "ingestion_timestamp",
                  "pipeline_run_id", "http_status", "record_count", "object_storage_path", "content_sha256"):
        assert field in meta
    assert meta["is_synthetic_mock_data"] is True and meta["record_count"] == 8
    # original API bytes preserved
    body = json.loads(storage.objects[meta_key.replace("_metadata.json", "response.json")])
    assert body["msg"].startswith("SYNTHETIC") and len(body["data"]) == 8


def test_rerun_never_overwrites_raw_objects(mock_settings):
    s = configured(mock_settings, monthly_mode="explicit", monthly_years=[2025], monthly_months=[4],
                   frequencies=["Monthly"])
    storage = InMemoryStorage()
    run_dag1_without_db(s, storage, RunContext("run_1", "iip_api_ingestion", "t"))
    first = {k for k in storage.objects if k.startswith("raw/")}
    run_dag1_without_db(s, storage, RunContext("run_2", "iip_api_ingestion", "t"))
    second = {k for k in storage.objects if k.startswith("raw/")}
    assert first < second and len(second) == 2 * len(first)    # history kept, new timestamped folder added
    with pytest.raises(ObjectAlreadyExistsError):
        storage.put_bytes(next(iter(first)), b"{}", overwrite=False)


class FailingSession:
    headers: dict = {}

    def get(self, *a, **k):
        import requests
        raise requests.ConnectionError("network down")


def test_failed_requests_are_recorded_and_raise(mock_settings):
    s = configured(mock_settings, monthly_mode="explicit", monthly_years=[2025], monthly_months=[4],
                   frequencies=["Monthly"])
    s = replace(s, api=replace(s.api, max_retries=0))
    storage = InMemoryStorage()
    ctx = RunContext("run_fail", "iip_api_ingestion", "t")
    ip.validate_api_configuration(s, IIPApiClient(s.api, sleep=lambda x: None), storage, ctx,
                                  today=date(2026, 12, 11))
    with pytest.raises(Exception, match="1 of 1 Monthly requests failed"):
        ip.fetch_and_stage("Monthly", s, IIPApiClient(s.api, session=FailingSession(), sleep=lambda x: None),
                           storage, ctx)
    manifest = storage.get_json(f"staging/ingestion/run_fail/monthly_fetch_manifest.json")
    assert manifest[0]["status"] == "FAILED" and "network down" in manifest[0]["error_message"]
