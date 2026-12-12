"""DAG structure tests. They need Airflow, so they run inside the Airflow container
and are skipped elsewhere."""
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"

EXPECTED = {
    "iip_api_ingestion": ["start_pipeline", "validate_api_configuration", "fetch_monthly_iip_data",
                          "fetch_annual_iip_data", "validate_api_response", "upload_raw_data_to_minio",
                          "save_ingestion_metadata", "end_pipeline"],
    "iip_raw_to_silver": ["start_pipeline", "list_raw_objects", "download_raw_data", "parse_json",
                          "flatten_records", "validate_data", "clean_and_transform", "remove_duplicates",
                          "load_silver_tables", "record_data_quality_metrics", "end_pipeline"],
    "iip_silver_to_gold": ["start_pipeline", "validate_silver_data", "calculate_monthly_metrics",
                           "calculate_annual_metrics", "calculate_sector_performance",
                           "calculate_category_analysis", "calculate_growth_rates", "load_gold_tables",
                           "validate_gold_tables", "end_pipeline"],
}


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


@pytest.mark.parametrize("dag_id", EXPECTED)
def test_dag_tasks(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag is not None
    assert sorted(dag.task_ids) == sorted(EXPECTED[dag_id])
    assert dag.max_active_runs == 1 and dag.catchup is False


def test_dataset_chain(dagbag):
    ingest = dagbag.get_dag("iip_api_ingestion")
    silver = dagbag.get_dag("iip_raw_to_silver")
    gold = dagbag.get_dag("iip_silver_to_gold")
    raw_uri = ingest.get_task("end_pipeline").outlets[0].uri
    silver_uri = silver.get_task("end_pipeline").outlets[0].uri
    def triggers(dag):
        return {uri for uri, _ in dag.timetable.dataset_condition.iter_datasets()}

    assert raw_uri in triggers(silver)
    assert silver_uri in triggers(gold)
