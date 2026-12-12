"""Data-quality checks. Every check produces one ``DQResult`` row for
silver.data_quality_results, so data quality is auditable run by run.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field

from src.transformations.silver_transformer import REASON_TO_CHECK

PASS, WARN, FAIL = "PASS", "WARN", "FAIL"

# Row-level checks whose failures mean the record was rejected.
ROW_LEVEL_CHECKS = [
    "required_fields_not_null",
    "numeric_values_valid",
    "valid_dates_and_financial_years",
    "valid_frequency",
    "valid_reference_values",
]


@dataclass
class DQResult:
    check_name: str
    table_name: str
    records_checked: int
    records_passed: int
    records_failed: int
    status: str
    details: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return asdict(self)


def _status(failed: int, fail_on_any: bool = True) -> str:
    if failed == 0:
        return PASS
    return FAIL if fail_on_any else WARN


def row_level_results(total_rows: int, rejected: list[dict], table_name: str) -> list[DQResult]:
    """Summarise rejection reasons into one result per check (a record can fail several checks)."""
    failed_per_check: Counter = Counter()
    reason_counts: Counter = Counter()
    for item in rejected:
        checks_hit = set()
        for reason in item["reasons"]:
            code = reason.split(":")[0]
            reason_counts[reason] += 1
            checks_hit.add(REASON_TO_CHECK.get(code, "other"))
        failed_per_check.update(checks_hit)
    results = []
    for check in ROW_LEVEL_CHECKS:
        failed = failed_per_check.get(check, 0)
        details = {r: c for r, c in reason_counts.items() if REASON_TO_CHECK.get(r.split(":")[0]) == check}
        # Rejected rows are kept in silver.rejected_records -> WARN. Whether the run
        # fails is decided by rejected_ratio_result (configurable threshold).
        results.append(DQResult(check, table_name, total_rows, total_rows - failed, failed,
                                _status(failed, fail_on_any=False), details))
    return results


def duplicate_result(total_rows: int, stats: dict, table_name: str) -> DQResult:
    """Duplicates inside one API response are removed (and kept in rejected_records): WARN, not FAIL.
    Conflicting duplicates (same key, different values) are a real source problem: FAIL."""
    failed = stats["source_duplicates"]
    status = FAIL if stats["conflicting_duplicates"] else _status(failed, fail_on_any=False)
    return DQResult("duplicate_records", table_name, total_rows, total_rows - failed, failed, status,
                    {**stats, "rule": "first occurrence kept; newest ingestion wins across re-ingestions"})


def base_year_range_results(rows: list[dict], frequency: str, ranges: dict, table_name: str) -> DQResult:
    """WARN when a record's year falls outside the coverage MoSPI documents for its base year."""
    outside = []
    for r in rows:
        rng = ranges.get(r.get("base_year"), {})
        if frequency == "Monthly" and "monthly" in rng:
            lo, hi = rng["monthly"]
            if not lo <= int(r["calendar_year"]) <= hi:
                outside.append(f"{r['base_year']}:{r['calendar_year']}")
        elif frequency == "Annually" and "annual" in rng:
            lo, hi = rng["annual"]
            if not lo <= r["financial_year"] <= hi:
                outside.append(f"{r['base_year']}:{r['financial_year']}")
    return DQResult("year_within_documented_base_year_range", table_name, len(rows),
                    len(rows) - len(outside), len(outside), _status(len(outside), fail_on_any=False),
                    {"examples": sorted(set(outside))[:20]})


def rejected_ratio_result(total_rows: int, rejected_count: int, threshold: float, table_name: str) -> DQResult:
    ratio = (rejected_count / total_rows) if total_rows else 0.0
    status = FAIL if ratio > threshold else (WARN if rejected_count else PASS)
    return DQResult("rejected_record_ratio", table_name, total_rows, total_rows - rejected_count,
                    rejected_count, status, {"ratio": round(ratio, 6), "threshold": threshold})


def missing_months_result(series_periods: dict[str, list[tuple[int, int]]], table_name: str) -> DQResult:
    """``series_periods``: base_year -> list of (year, month) present for the General index.
    Every month between the first and last period of a series is expected."""
    missing, expected_total = [], 0
    for base_year, periods in series_periods.items():
        if not periods:
            continue
        present = set(periods)
        (y, m), (y_end, m_end) = min(present), max(present)
        while (y, m) <= (y_end, m_end):
            expected_total += 1
            if (y, m) not in present:
                missing.append(f"{base_year}:{y}-{m:02d}")
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return DQResult("missing_expected_monthly_records", table_name, expected_total,
                    expected_total - len(missing), len(missing), _status(len(missing), fail_on_any=False),
                    {"missing_periods": missing[:50]})


def record_count_change_result(changes: list[dict], threshold_pct: float, table_name: str) -> DQResult:
    """``changes``: [{partition, previous, current}] for re-ingested partitions."""
    flagged = []
    for c in changes:
        prev, cur = c["previous"], c["current"]
        if prev and prev > 0 and (prev - cur) / prev * 100 > threshold_pct:
            flagged.append(c)
    return DQResult("unexpected_record_count_change", table_name, len(changes), len(changes) - len(flagged),
                    len(flagged), _status(len(flagged), fail_on_any=False),
                    {"threshold_pct": threshold_pct, "flagged": flagged[:20]})
