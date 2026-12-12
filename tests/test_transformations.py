"""Raw parsing, flattening, validation, cleaning, de-duplication and raw-layer layout."""
from datetime import date, datetime, timezone

import pandas as pd
import pytest

from src.ingestion.minio_writer import ObjectInfo, group_raw_folders, page_object_name, raw_folder
from src.transformations import silver_transformer as st
from src.transformations.raw_parser import RawParseError, flatten_parsed_pages, flatten_record, parse_page_bytes
from tests.conftest import annual_record, envelope, monthly_record

VALIDATION_ARGS = dict(valid_frequencies=["Monthly", "Annually"],
                       valid_index_types=["General", "Sectoral", "Use-based category"],
                       valid_base_years=["1993-94", "2004-05", "2011-12", "2022-23"])
SECTORS = {"Mining & Quarrying": "Mining", "Electricity & Gas Supply": "Electricity"}


def rows_from(records, frequency="Monthly", key="raw/iip/f/ingestion_ts=1/response.json", ts="2026-12-11T06:00:00+00:00"):
    page = {"object_key": key, "ingestion_folder": key.rsplit("/", 1)[0] + "/", "frequency": frequency,
            "ingestion_timestamp": ts, "source_endpoint": "/api/iip/getIIPData", "payload": envelope(records)}
    return flatten_parsed_pages([page])


# ---------------------------------------------------------------- parsing / flattening
def test_parse_page_bytes_valid_and_invalid():
    assert parse_page_bytes(b'{"data": [], "msg": "No Data Found", "statusCode": true}')["data"] == []
    with pytest.raises(RawParseError):
        parse_page_bytes(b"not json")
    with pytest.raises(RawParseError):
        parse_page_bytes(b'{"unexpected": 1}')


def test_flatten_nested_json():
    flat = flatten_record({"a": 1, "b": {"c": 2, "d": {"e": 3}}, "f": [1, 2]})
    assert flat == {"a": 1, "b_c": 2, "b_d_e": 3, "f": "[1, 2]"}


def test_flatten_attaches_lineage():
    rows = rows_from([monthly_record(), monthly_record(sub="Fuel Minerals")])
    assert [r["_source_record_number"] for r in rows] == [1, 2]
    assert rows[0]["_source_object_path"].endswith("response.json")
    assert rows[0]["_raw_record"]["index"] == "126.3"


# ---------------------------------------------------------------- validation
def test_valid_records_pass():
    ok, bad = st.validate_records(rows_from([monthly_record()]), "Monthly", **VALIDATION_ARGS)
    assert len(ok) == 1 and bad == []


@pytest.mark.parametrize("change, reason", [
    ({"index": None}, "MISSING_REQUIRED_FIELD:index"),
    ({"index": "abc"}, "INVALID_INDEX_VALUE"),
    ({"index": "-5"}, "INVALID_INDEX_VALUE"),
    ({"growth_rate": "n/a"}, "INVALID_GROWTH_RATE"),
    ({"month": "Smarch"}, "INVALID_MONTH"),
    ({"year": 1850}, "INVALID_YEAR"),
    ({"base_year": "1999-00"}, "UNKNOWN_BASE_YEAR"),
    ({"type": "Weird"}, "UNKNOWN_INDEX_TYPE"),
])
def test_invalid_monthly_records_rejected_with_reason(change, reason):
    ok, bad = st.validate_records(rows_from([{**monthly_record(), **change}]), "Monthly", **VALIDATION_ARGS)
    assert ok == []
    assert reason in bad[0]["reasons"]
    assert bad[0]["row"]["_raw_record"] is not None      # kept for debugging


def test_invalid_financial_year_rejected():
    rows = rows_from([annual_record(fy="2025-27"), annual_record(fy="2025")], frequency="Annually")
    ok, bad = st.validate_records(rows, "Annually", **VALIDATION_ARGS)
    assert ok == [] and all("INVALID_FINANCIAL_YEAR" in b["reasons"] for b in bad)


def test_null_growth_rate_is_allowed():
    ok, _ = st.validate_records(rows_from([monthly_record(growth=None)]), "Monthly", **VALIDATION_ARGS)
    assert len(ok) == 1


# ---------------------------------------------------------------- cleaning
@pytest.mark.parametrize("year, month, fy", [(2026, 10, "2026-27"), (2026, 3, "2025-26"), (2026, 4, "2026-27"),
                                             (1999, 12, "1999-00")])
def test_financial_year_derivation(year, month, fy):
    assert st.financial_year_for(year, month) == fy


def test_clean_monthly_types_and_derived_columns():
    rows = rows_from([monthly_record(),
                      monthly_record(typ="Sectoral", category="Mining & Quarrying", sub=" Fuel  Minerals "),
                      monthly_record(typ="Use-based category", category="Capital Goods", growth=None)])
    df = st.clean_and_transform(rows, "Monthly", sector_groups=SECTORS)
    first = df.iloc[0]
    assert first.index_value == 126.3 and first.source_growth_rate_pct == 13.2
    assert first.month_number == 10 and first.period_date == date(2026, 10, 1)
    assert first.financial_year == "2026-27" and first.hierarchy_level == "GENERAL"
    assert first.sub_category is None                       # '' -> NULL
    assert df.iloc[1].sub_category == "Fuel Minerals"       # whitespace normalised
    assert df.iloc[1].sector_group == "Mining" and df.iloc[1].hierarchy_level == "SUB_CATEGORY"
    assert df.iloc[2].sector_group is None and pd.isna(df.iloc[2].source_growth_rate_pct)
    assert len(first.record_hash) == 64


def test_clean_annual():
    df = st.clean_and_transform(rows_from([annual_record()], frequency="Annually"), "Annually", sector_groups={})
    assert df.iloc[0].financial_year == "2025-26" and df.iloc[0].fy_start_year == 2025


# ---------------------------------------------------------------- de-duplication
def test_duplicates_inside_one_response_removed_and_reported():
    rows = rows_from([monthly_record(), monthly_record(), monthly_record(sub="X")])
    df = st.clean_and_transform(rows, "Monthly", sector_groups={})
    deduped, dups, stats = st.remove_duplicates(df, "Monthly")
    assert len(deduped) == 2
    assert len(dups) == 1 and dups.iloc[0].source_record_number == 2
    assert stats == {"source_duplicates": 1, "conflicting_duplicates": 0, "superseded": 0}


def test_conflicting_duplicates_detected():
    rows = rows_from([monthly_record(index="100"), monthly_record(index="101")])
    df = st.clean_and_transform(rows, "Monthly", sector_groups={})
    _, _, stats = st.remove_duplicates(df, "Monthly")
    assert stats["conflicting_duplicates"] == 1


def test_newest_ingestion_wins_across_reingestion():
    old = rows_from([monthly_record(index="120.0")], key="raw/a/ingestion_ts=1/response.json",
                    ts="2026-11-01T00:00:00+00:00")
    new = rows_from([monthly_record(index="121.5")], key="raw/a/ingestion_ts=2/response.json",
                    ts="2026-12-01T00:00:00+00:00")
    df = st.clean_and_transform(old + new, "Monthly", sector_groups={})
    deduped, dups, stats = st.remove_duplicates(df, "Monthly")
    assert len(deduped) == 1 and deduped.iloc[0].index_value == 121.5
    assert stats["superseded"] == 1 and dups.empty


# ---------------------------------------------------------------- raw layout
def test_raw_folder_layout():
    ts = datetime(2026, 12, 11, 6, 1, 2, 123456, tzinfo=timezone.utc)
    assert raw_folder("raw/iip", "Monthly", {"year": 2023, "month": 4}, ts) == \
        "raw/iip/frequency=monthly/year=2023/month=04/ingestion_ts=20261211T060102123456Z/"
    assert raw_folder("raw/iip", "Annually", {"financial_year": "2023-24"}, ts).startswith(
        "raw/iip/frequency=annually/financial_year=2023-24/ingestion_ts=")
    assert page_object_name(1) == "response.json" and page_object_name(2) == "response_page_002.json"


def test_group_raw_folders():
    objs = [ObjectInfo("raw/iip/frequency=monthly/year=2023/month=04/ingestion_ts=A/response.json", 1),
            ObjectInfo("raw/iip/frequency=monthly/year=2023/month=04/ingestion_ts=A/_metadata.json", 1),
            ObjectInfo("raw/iip/frequency=monthly/year=2023/month=04/ingestion_ts=B/response.json", 1)]
    groups = group_raw_folders(objs)
    assert len(groups) == 2 and len(groups["raw/iip/frequency=monthly/year=2023/month=04/ingestion_ts=A/"]) == 2
