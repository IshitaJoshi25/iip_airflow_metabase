"""Validation of MoSPI API responses against the documented contract.

Envelope (verified against the live API and the official OpenAPI spec):
    success : {"data": [...], "meta_data": {page, totalRecords, totalPages, recordPerPage},
               "msg": "Data fetched successfully", "statusCode": true}
    no data : {"data": [], "msg": "No Data Found", "statusCode": true}   (HTTP 200!)
"""
from __future__ import annotations

from typing import Any

from src.ingestion.exceptions import IIPApiResponseError

VALID_FREQUENCIES = ("Monthly", "Annually")
NO_DATA_MESSAGE = "No Data Found"

# Fields every record must carry, per frequency (from the IipRecord schema).
REQUIRED_RECORD_FIELDS = {
    "Monthly": ("base_year", "year", "month", "type", "category", "sub_category", "index", "growth_rate"),
    "Annually": ("base_year", "year", "type", "category", "sub_category", "index", "growth_rate"),
}
META_FIELDS = ("page", "totalRecords", "totalPages", "recordPerPage")


def validate_frequency(frequency: str) -> None:
    if frequency not in VALID_FREQUENCIES:
        raise ValueError(f"frequency must be one of {VALID_FREQUENCIES}, got '{frequency}'")


def is_no_data(payload: dict) -> bool:
    """True for the documented 'valid request, no matching rows' response."""
    return isinstance(payload.get("data"), list) and len(payload["data"]) == 0


def validate_envelope(payload: Any) -> None:
    """Raise IIPApiResponseError unless ``payload`` matches the documented envelope."""
    if not isinstance(payload, dict):
        raise IIPApiResponseError(f"Expected a JSON object, got {type(payload).__name__}")
    if "data" not in payload or not isinstance(payload["data"], list):
        raise IIPApiResponseError(f"Response has no 'data' list. Keys: {sorted(payload)}")
    if payload.get("statusCode") is not True:
        raise IIPApiResponseError(f"statusCode is not true (msg={payload.get('msg')!r})")
    if payload["data"]:
        meta = payload.get("meta_data")
        if not isinstance(meta, dict):
            raise IIPApiResponseError("Non-empty response is missing 'meta_data'")
        missing = [f for f in META_FIELDS if not isinstance(meta.get(f), int)]
        if missing:
            raise IIPApiResponseError(f"meta_data fields missing or not integers: {missing}")
        if not all(isinstance(r, dict) for r in payload["data"]):
            raise IIPApiResponseError("Every element of 'data' must be a JSON object")


def record_shape_problems(records: list[dict], frequency: str) -> list[str]:
    """Return human-readable problems with record structure (empty list = OK)."""
    required = REQUIRED_RECORD_FIELDS[frequency]
    problems = []
    for i, rec in enumerate(records):
        missing = [f for f in required if f not in rec]
        if missing:
            problems.append(f"record {i}: missing fields {missing}")
        if frequency == "Annually" and "month" in rec:
            problems.append(f"record {i}: annual record unexpectedly has 'month'")
    return problems


def validate_pages_consistency(pages_payloads: list[dict]) -> int:
    """Check that the pages of one request add up to ``totalRecords``. Returns the record count."""
    if not pages_payloads:
        raise IIPApiResponseError("No pages fetched")
    if is_no_data(pages_payloads[0]):
        return 0
    expected = pages_payloads[0]["meta_data"]["totalRecords"]
    total_pages = pages_payloads[0]["meta_data"]["totalPages"]
    got = sum(len(p["data"]) for p in pages_payloads)
    if len(pages_payloads) != total_pages:
        raise IIPApiResponseError(f"Fetched {len(pages_payloads)} pages but API reported {total_pages}")
    if got != expected:
        raise IIPApiResponseError(f"Fetched {got} records but API reported totalRecords={expected}")
    return got
