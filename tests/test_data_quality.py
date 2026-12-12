"""Data-quality result calculations."""
from src.validation import data_quality as dq


def test_row_level_results_count_each_check_once_per_record():
    rejected = [{"reasons": ["MISSING_REQUIRED_FIELD:index", "MISSING_REQUIRED_FIELD:type"]},
                {"reasons": ["INVALID_INDEX_VALUE"]}]
    results = {r.check_name: r for r in dq.row_level_results(10, rejected, "silver.iip_monthly")}
    assert results["required_fields_not_null"].records_failed == 1
    assert results["required_fields_not_null"].records_passed == 9
    assert results["numeric_values_valid"].records_failed == 1
    assert results["valid_frequency"].status == dq.PASS
    assert results["required_fields_not_null"].status == dq.WARN   # kept in rejected_records, not fatal


def test_rejected_ratio_threshold():
    assert dq.rejected_ratio_result(100, 0, 0.05, "t").status == dq.PASS
    assert dq.rejected_ratio_result(100, 3, 0.05, "t").status == dq.WARN
    assert dq.rejected_ratio_result(100, 6, 0.05, "t").status == dq.FAIL
    assert dq.rejected_ratio_result(0, 0, 0.05, "t").status == dq.PASS


def test_missing_months_detected():
    series = {"2022-23": [(2025, 11), (2025, 12), (2026, 2)]}   # January 2026 missing
    result = dq.missing_months_result(series, "silver.iip_monthly")
    assert result.records_checked == 4 and result.records_failed == 1
    assert result.details["missing_periods"] == ["2022-23:2026-01"]
    assert result.status == dq.WARN


def test_missing_months_complete_series():
    series = {"2011-12": [(2012, m) for m in range(4, 13)] + [(2013, m) for m in range(1, 4)]}
    assert dq.missing_months_result(series, "t").status == dq.PASS


def test_record_count_drop_flagged():
    changes = [{"partition": "a", "previous": 76, "current": 76},
               {"partition": "b", "previous": 76, "current": 40}]
    result = dq.record_count_change_result(changes, 20, "t")
    assert result.records_failed == 1 and result.details["flagged"][0]["partition"] == "b"


def test_duplicate_result():
    ok = dq.duplicate_result(100, {"source_duplicates": 0, "conflicting_duplicates": 0, "superseded": 0}, "t")
    warn = dq.duplicate_result(100, {"source_duplicates": 3, "conflicting_duplicates": 0, "superseded": 0}, "t")
    fail = dq.duplicate_result(100, {"source_duplicates": 2, "conflicting_duplicates": 1, "superseded": 0}, "t")
    assert (ok.status, warn.status, fail.status) == (dq.PASS, dq.WARN, dq.FAIL)


def test_base_year_range_warns_outside_documented_years():
    ranges = {"2022-23": {"monthly": [2023, 2026]}}
    rows = [{"base_year": "2022-23", "calendar_year": 2024}, {"base_year": "2022-23", "calendar_year": 2030}]
    result = dq.base_year_range_results(rows, "Monthly", ranges, "t")
    assert result.records_failed == 1 and result.status == dq.WARN
