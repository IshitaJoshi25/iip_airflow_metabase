"""Integration tests against the real PostgreSQL warehouse (and MinIO) containers.

They use a SEPARATE database (iip_warehouse_test) and bucket (iip-data-lake-test),
so they never touch your real data. Run inside the Airflow container:

    docker compose exec airflow-scheduler pytest -m integration
"""
from dataclasses import replace
from datetime import date

import psycopg2
import pytest

from src.database.postgres_client import PostgresClient, execute_values, load_sql
from src.database.schema_manager import apply_schema, missing_tables
from src.ingestion.api_client import IIPApiClient
from src.ingestion.minio_writer import InMemoryStorage, MinioStorage, ObjectAlreadyExistsError
from src.pipeline import ingestion_pipeline as ip
from src.pipeline import silver_pipeline as sp
from src.transformations import gold_aggregator as ga
from src.utils.config import apply_run_overrides
from src.utils.run_context import RunContext

pytestmark = pytest.mark.integration
TEST_DB = "iip_warehouse_test"


@pytest.fixture(scope="module")
def test_db(request):
    from src.utils.config import load_settings
    pg = load_settings().postgres
    try:
        admin = psycopg2.connect(host=pg.host, port=pg.port, dbname="postgres", user=pg.user,
                                 password=pg.password, connect_timeout=5)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"warehouse not reachable: {exc}")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {TEST_DB}")
    db = PostgresClient(replace(pg, database=TEST_DB))
    apply_schema(db)
    yield db
    with admin.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
    admin.close()


@pytest.fixture
def s(mock_settings, test_db):
    base = replace(mock_settings, postgres=test_db.settings)
    return apply_run_overrides(base, {"monthly_mode": "explicit", "monthly_years": [2024, 2025],
                                      "monthly_months": [3, 4], "annual_mode": "explicit",
                                      "annual_financial_years": ["2023-24", "2024-25"]})


def ctx(run, task="t", dag="test"):
    return RunContext(run, dag, task)


def run_dag1(s, storage, db, run):
    client = IIPApiClient(s.api, sleep=lambda x: None)
    c = ctx(run, dag="iip_api_ingestion")
    ip.validate_api_configuration(s, client, storage, c, today=date(2026, 12, 11))
    for freq in ("Monthly", "Annually"):
        ip.fetch_and_stage(freq, s, client, storage, c)
    ip.validate_api_responses(s, storage, c)
    ip.upload_raw_to_minio(s, storage, db, c)
    ip.save_ingestion_metadata(s, storage, db, c)
    return ip.finalize_ingestion(s, storage, c)


def run_dag2(s, storage, db, run):
    c = ctx(run, dag="iip_raw_to_silver")
    listed = sp.list_raw_objects(s, storage, db, c)
    for step in (sp.download_raw_data, sp.parse_json, sp.flatten_records, sp.validate_data,
                 sp.clean_and_transform, sp.remove_duplicates):
        step(s, storage, c)
    loaded = sp.load_silver_tables(s, storage, db, c.for_task("load_silver_tables"))
    sp.record_data_quality_metrics(s, storage, db, c)
    sp.finalize_silver(s, storage, c)
    return listed, loaded


def run_dag3(s, db, run):
    c = ctx(run, dag="iip_silver_to_gold")
    ga.validate_silver_data(s, db, c)
    for step in ga.STEPS:
        ga.run_step(step, s, db, c)
    ga.load_gold_tables(s, db, c)
    return ga.validate_gold_tables(s, db, c)


def test_schema_created(test_db):
    assert missing_tables(test_db) == []


def test_end_to_end_pipeline_is_idempotent(s, test_db):
    storage, db = InMemoryStorage(), test_db

    summary = run_dag1(s, storage, db, "run_a")
    assert summary == {"SUCCESS": 6, "total_requests": 6}
    listed, loaded = run_dag2(s, storage, db, "run_a")
    assert listed["eligible"] == 6
    assert loaded["Monthly"]["inserted"] == 32 and loaded["Annually"]["inserted"] == 16
    assert run_dag3(s, db, "run_a")["FAIL"] == 0

    # --- lineage: every silver row points at an existing raw object
    rows = db.fetch_all("SELECT DISTINCT source_object_path, pipeline_run_id, airflow_dag_id, "
                        "transformation_version FROM silver.iip_monthly")
    assert rows and all(r["source_object_path"] in storage.objects for r in rows)
    assert {r["airflow_dag_id"] for r in rows} == {"iip_raw_to_silver"}
    layers = {(r["source_layer"], r["target_layer"]) for r in
              db.fetch_all("SELECT DISTINCT source_layer, target_layer FROM silver.pipeline_lineage")}
    assert {("api", "raw"), ("raw", "silver"), ("silver", "gold")} <= layers
    assert db.fetch_value("SELECT COUNT(*) FROM silver.ingestion_metadata WHERE status = 'SUCCESS'") == 6
    assert db.fetch_value("SELECT COUNT(*) FROM silver.data_quality_results") > 10
    assert db.fetch_value("SELECT COUNT(*) FROM gold.monthly_iip_summary") == 4   # General: 2 years x 2 months
    assert db.fetch_value("SELECT COUNT(*) FROM gold.iip_kpis WHERE kpi_name = 'latest_iip_index'") == 1

    # --- re-run everything: nothing duplicated, unchanged raw data not stored again
    raw_before = len([k for k in storage.objects if k.startswith("raw/")])
    summary2 = run_dag1(s, storage, db, "run_b")
    assert summary2.get("SKIPPED_UNCHANGED") == 6
    assert len([k for k in storage.objects if k.startswith("raw/")]) == raw_before
    listed2, _ = run_dag2(s, storage, db, "run_b")
    assert listed2["eligible"] == 0
    run_dag3(s, db, "run_b")
    assert db.fetch_value("SELECT COUNT(*) FROM silver.iip_monthly") == 32
    assert db.fetch_value("SELECT COUNT(*) FROM gold.monthly_iip_summary") == 4


def test_upsert_newer_ingestion_wins_older_ignored(s, test_db):
    sql = load_sql("silver/dml/upsert_iip_annual.sql")

    def row(value, ts):
        return ("2022-23", "2030-31", 2030, "General", "General", None, "GENERAL", "General", value, None,
                "h" * 64, "UPSERT_TEST", "/api", "Annually", "raw/x", 1, ts, ts, "r", "d", "t", "1")

    with test_db.transaction() as conn:
        execute_values(conn, sql, [row(100, "2026-01-01T00:00:00Z")])
    with test_db.transaction() as conn:
        execute_values(conn, sql, [row(105, "2026-02-01T00:00:00Z")])   # newer -> replaces
    with test_db.transaction() as conn:
        execute_values(conn, sql, [row(90, "2025-12-01T00:00:00Z")])    # older -> ignored
    values = test_db.fetch_all("SELECT index_value FROM silver.iip_annual WHERE source_system = 'UPSERT_TEST'")
    assert [float(v["index_value"]) for v in values] == [105.0]


def _insert_general(db, source_system, points):
    cols = ("base_year, calendar_year, month_number, month_name, period_date, financial_year, index_type, "
            "category, sub_category, hierarchy_level, sector_group, index_value, source_growth_rate_pct, "
            "record_hash, source_system, source_endpoint, source_frequency, source_object_path, "
            "source_record_number, ingestion_timestamp, processing_timestamp, pipeline_run_id, airflow_dag_id, "
            "airflow_task_id, transformation_version")
    rows = [("2099-00", y, m, date(y, m, 1).strftime("%B"), date(y, m, 1),
             f"{y if m >= 4 else y - 1}-{(y + 1 if m >= 4 else y) % 100:02d}", "General", "General", None,
             "GENERAL", "General", v, None, "h" * 64, source_system, "/api", "Monthly", "raw/x", 1,
             "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", "r", "d", "t", "1") for y, m, v in points]
    with db.transaction() as conn:
        execute_values(conn, f"INSERT INTO silver.iip_monthly ({cols}) VALUES %s", rows)


def test_growth_rate_calculations(s, test_db):
    s2 = replace(s, source_system="GROWTH_TEST")
    # Feb 2025 is deliberately missing (a gap)
    _insert_general(test_db, "GROWTH_TEST", [(2024, 1, 100), (2024, 2, 110), (2024, 3, 121),
                                             (2025, 1, 120), (2025, 3, 133.1)])
    c = ctx("growth")
    ga.run_step("calculate_monthly_metrics", s2, test_db, c)
    ga.run_step("calculate_growth_rates", s2, test_db, c)
    got = {(r["period_date"].year, r["period_date"].month): r for r in test_db.fetch_all(
        "SELECT * FROM gold_stage.monthly_iip_summary")}
    assert float(got[(2024, 2)]["mom_growth_pct"]) == 10.00          # (110-100)/100
    assert float(got[(2024, 3)]["mom_growth_pct"]) == 10.00          # (121-110)/110
    assert got[(2024, 1)]["mom_growth_pct"] is None                  # no previous month
    assert float(got[(2025, 1)]["yoy_growth_pct"]) == 20.00          # (120-100)/100
    assert got[(2025, 1)]["mom_growth_pct"] is None                  # Dec 2024 missing
    assert got[(2025, 3)]["mom_growth_pct"] is None                  # Feb 2025 missing -> no wrong comparison
    assert float(got[(2025, 3)]["yoy_growth_pct"]) == 10.00          # (133.1-121)/121
    assert got[(2024, 1)]["yoy_growth_pct"] is None                  # no previous year


def test_minio_upload_and_immutability(s):
    storage = MinioStorage(replace(s.minio, bucket="iip-data-lake-test"))
    try:
        storage.ensure_bucket()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"MinIO not reachable: {exc}")
    key = "raw/test/ingestion_ts=1/response.json"
    storage.delete_prefix("raw/test/")
    storage.put_bytes(key, b'{"data": []}', overwrite=False)
    assert storage.exists(key) and storage.get_bytes(key) == b'{"data": []}'
    with pytest.raises(ObjectAlreadyExistsError):
        storage.put_bytes(key, b"other", overwrite=False)
    assert [o.key for o in storage.list_objects("raw/test/")] == [key]
    assert storage.delete_prefix("raw/test/") == 1
