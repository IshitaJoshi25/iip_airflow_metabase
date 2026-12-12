"""Silver transformations: validate -> clean/standardise -> de-duplicate.

All functions are pure (no I/O) so they can be unit tested with plain lists/DataFrames.
"""
from __future__ import annotations

import hashlib
import math
import re
from datetime import date, datetime, timezone
from typing import Any, Iterable

import pandas as pd

MONTHS = {name: i for i, name in enumerate(
    ["January", "February", "March", "April", "May", "June", "July",
     "August", "September", "October", "November", "December"], start=1)}
FY_PATTERN = re.compile(r"^(\d{4})-(\d{2})$")

MONTHLY_KEY = ["base_year", "calendar_year", "month_number", "index_type", "category", "sub_category"]
ANNUAL_KEY = ["base_year", "financial_year", "index_type", "category", "sub_category"]

# Rejection reason code -> data-quality check that reports it
REASON_TO_CHECK = {
    "MISSING_REQUIRED_FIELD": "required_fields_not_null",
    "INVALID_INDEX_VALUE": "numeric_values_valid",
    "INVALID_GROWTH_RATE": "numeric_values_valid",
    "INVALID_YEAR": "valid_dates_and_financial_years",
    "INVALID_MONTH": "valid_dates_and_financial_years",
    "INVALID_FINANCIAL_YEAR": "valid_dates_and_financial_years",
    "UNEXPECTED_FREQUENCY": "valid_frequency",
    "UNKNOWN_BASE_YEAR": "valid_reference_values",
    "UNKNOWN_INDEX_TYPE": "valid_reference_values",
    "DUPLICATE_IN_SOURCE_RESPONSE": "duplicate_records",
}


# ---------------------------------------------------------------- helpers
def to_number(value: Any) -> float | None:
    """'126.3' -> 126.3 ; None/'' -> None ; raises ValueError on garbage/NaN/inf."""
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return None
    number = float(str(value).strip().replace(",", ""))
    if math.isnan(number) or math.isinf(number):
        raise ValueError(f"non-finite number {value!r}")
    return number


def financial_year_for(calendar_year: int, month_number: int) -> str:
    """Indian financial year runs April-March: Oct 2026 -> 2026-27, Feb 2026 -> 2025-26."""
    start = calendar_year if month_number >= 4 else calendar_year - 1
    return f"{start}-{(start + 1) % 100:02d}"


def is_valid_financial_year(fy: Any) -> bool:
    match = FY_PATTERN.match(str(fy or ""))
    if not match:
        return False
    start, end = int(match.group(1)), int(match.group(2))
    return (start + 1) % 100 == end and 1900 < start < 2100


def _blank(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


# ---------------------------------------------------------------- validation
def validate_records(rows: Iterable[dict], frequency: str, *, valid_frequencies: Iterable[str],
                     valid_index_types: Iterable[str], valid_base_years: Iterable[str],
                     max_year: int | None = None) -> tuple[list[dict], list[dict]]:
    """Split rows into (valid, rejected). Rejected rows keep the original record and reason codes."""
    valid_frequencies, valid_index_types = set(valid_frequencies), set(valid_index_types)
    valid_base_years = set(valid_base_years)
    max_year = max_year or datetime.now(timezone.utc).year + 1
    required = ["base_year", "year", "type", "category", "index"] + (["month"] if frequency == "Monthly" else [])

    valid, rejected = [], []
    for row in rows:
        reasons = []
        if frequency not in valid_frequencies or row.get("_source_frequency") not in valid_frequencies:
            reasons.append("UNEXPECTED_FREQUENCY")
        for field in required:
            if _blank(row.get(field)):
                reasons.append(f"MISSING_REQUIRED_FIELD:{field}")
        if not _blank(row.get("index")):
            try:
                idx = to_number(row["index"])
                if idx is None or idx <= 0:
                    reasons.append("INVALID_INDEX_VALUE")
            except ValueError:
                reasons.append("INVALID_INDEX_VALUE")
        try:
            to_number(row.get("growth_rate"))
        except ValueError:
            reasons.append("INVALID_GROWTH_RATE")
        if not _blank(row.get("base_year")) and row["base_year"] not in valid_base_years:
            reasons.append("UNKNOWN_BASE_YEAR")
        if not _blank(row.get("type")) and row["type"] not in valid_index_types:
            reasons.append("UNKNOWN_INDEX_TYPE")
        if frequency == "Monthly":
            if not _blank(row.get("year")):
                try:
                    year = int(str(row["year"]).strip())
                    if not 1990 <= year <= max_year:
                        reasons.append("INVALID_YEAR")
                except ValueError:
                    reasons.append("INVALID_YEAR")
            if not _blank(row.get("month")) and str(row["month"]).strip().title() not in MONTHS:
                reasons.append("INVALID_MONTH")
        else:
            if not _blank(row.get("year")) and not is_valid_financial_year(row["year"]):
                reasons.append("INVALID_FINANCIAL_YEAR")

        if reasons:
            rejected.append({"row": row, "reasons": reasons, "stage": "validation"})
        else:
            valid.append(row)
    return valid, rejected


# ---------------------------------------------------------------- cleaning
def _hierarchy_level(index_type: str, sub_category: str | None) -> str:
    if index_type == "General":
        return "GENERAL"
    return "SUB_CATEGORY" if sub_category else "CATEGORY"


def _sector_group(index_type: str, category: str, sector_groups: dict) -> str | None:
    if index_type == "General":
        return "General"
    if index_type == "Sectoral":
        return sector_groups.get(category, category)
    return None


def _record_hash(values: list[Any]) -> str:
    return hashlib.sha256("|".join("" if v is None else str(v) for v in values).encode("utf-8")).hexdigest()


def clean_and_transform(rows: list[dict], frequency: str, *, sector_groups: dict) -> pd.DataFrame:
    """Standardise names/types and derive analytical attributes. Input rows must be validated."""
    out = []
    for r in rows:
        index_type = str(r["type"]).strip()
        category = " ".join(str(r["category"]).split())
        sub_category = None if _blank(r.get("sub_category")) else " ".join(str(r["sub_category"]).split())
        base = {
            "base_year": str(r["base_year"]).strip(),
            "index_type": index_type,
            "category": category,
            "sub_category": sub_category,
            "hierarchy_level": _hierarchy_level(index_type, sub_category),
            "sector_group": _sector_group(index_type, category, sector_groups),
            "index_value": round(to_number(r["index"]), 4),
            "source_growth_rate_pct": (None if to_number(r.get("growth_rate")) is None
                                       else round(to_number(r.get("growth_rate")), 4)),
            "source_object_path": r["_source_object_path"],
            "source_record_number": int(r["_source_record_number"]),
            "source_frequency": r["_source_frequency"],
            "source_endpoint": r.get("_source_endpoint"),
            "ingestion_timestamp": r["_ingestion_timestamp"],
        }
        if frequency == "Monthly":
            year = int(str(r["year"]).strip())
            month_name = str(r["month"]).strip().title()
            month = MONTHS[month_name]
            base.update({
                "calendar_year": year,
                "month_number": month,
                "month_name": month_name,
                "period_date": date(year, month, 1),
                "financial_year": financial_year_for(year, month),
            })
            key_values = [base[k] for k in MONTHLY_KEY]
        else:
            fy = str(r["year"]).strip()
            base.update({"financial_year": fy, "fy_start_year": int(fy[:4])})
            key_values = [base[k] for k in ANNUAL_KEY]
        base["record_hash"] = _record_hash(key_values + [base["index_value"], base["source_growth_rate_pct"]])
        out.append(base)
    return pd.DataFrame(out)


# ---------------------------------------------------------------- de-duplication
def remove_duplicates(df: pd.DataFrame, frequency: str) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Return (deduplicated, source_duplicates, stats).

    * Same natural key twice inside ONE raw object -> a duplicate in the source
      response. The first occurrence is kept; the others are returned so they can
      be stored in silver.rejected_records (never silently dropped).
    * Same natural key in DIFFERENT raw objects -> the partition was re-ingested
      (MoSPI revises recent months). The newest ingestion wins; older versions are
      counted as 'superseded' (they remain available in the raw layer).
    """
    key = MONTHLY_KEY if frequency == "Monthly" else ANNUAL_KEY
    if df.empty:
        return df, df.copy(), {"source_duplicates": 0, "conflicting_duplicates": 0, "superseded": 0}

    work = df.copy()
    work["_key_sub"] = work["sub_category"].fillna("")
    group_cols = [c if c != "sub_category" else "_key_sub" for c in key]

    work = work.sort_values(group_cols + ["source_object_path", "source_record_number"])
    dup_in_object = work.duplicated(group_cols + ["source_object_path"], keep="first")
    source_dups = work[dup_in_object]
    conflicting = 0
    if not source_dups.empty:
        hashes = work.groupby(group_cols + ["source_object_path"])["record_hash"].nunique()
        conflicting = int((hashes > 1).sum())
    work = work[~dup_in_object]

    work = work.sort_values(group_cols + ["ingestion_timestamp"], ascending=[True] * len(group_cols) + [False])
    superseded_mask = work.duplicated(group_cols, keep="first")
    stats = {
        "source_duplicates": int(len(source_dups)),
        "conflicting_duplicates": conflicting,
        "superseded": int(superseded_mask.sum()),
    }
    deduped = work[~superseded_mask].drop(columns=["_key_sub"]).reset_index(drop=True)
    return deduped, source_dups.drop(columns=["_key_sub"]).reset_index(drop=True), stats
