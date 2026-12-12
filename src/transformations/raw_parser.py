"""Raw layer -> Python records.

Turns the immutable raw JSON objects stored in MinIO back into one flat row per
source record, attaching the lineage needed to trace every row to its raw object.
"""
from __future__ import annotations

import json
from typing import Any

from src.ingestion.exceptions import IIPApiResponseError
from src.validation.api_validator import validate_envelope


class RawParseError(Exception):
    """A raw object could not be parsed as the documented API envelope."""


def parse_page_bytes(raw: bytes | str) -> dict:
    """Parse one raw response object and verify it is the documented envelope."""
    try:
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        payload = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RawParseError(f"Not valid UTF-8 JSON: {exc}") from exc
    try:
        validate_envelope(payload)
    except IIPApiResponseError as exc:
        raise RawParseError(str(exc)) from exc
    return payload


def flatten_record(record: dict, parent_key: str = "", sep: str = "_") -> dict[str, Any]:
    """Flatten nested objects: {"a": {"b": 1}} -> {"a_b": 1}. Lists are kept as JSON strings.

    The IIP API currently returns flat records, so this is a safety net: if MoSPI
    ever nests a field, the pipeline keeps the data instead of crashing.
    """
    flat: dict[str, Any] = {}
    for key, value in record.items():
        new_key = f"{parent_key}{sep}{key}" if parent_key else str(key)
        if isinstance(value, dict):
            flat.update(flatten_record(value, new_key, sep))
        elif isinstance(value, list):
            flat[new_key] = json.dumps(value, ensure_ascii=False)
        else:
            flat[new_key] = value
    return flat


def flatten_parsed_pages(parsed_pages: list[dict]) -> list[dict]:
    """``parsed_pages`` items: {object_key, frequency, ingestion_timestamp, ingestion_folder,
    source_endpoint, payload}. Returns flat rows carrying lineage fields prefixed with ``_``.
    """
    rows = []
    for page in parsed_pages:
        for position, record in enumerate(page["payload"].get("data", []), start=1):
            row = flatten_record(record)
            row.update({
                "_source_object_path": page["object_key"],
                "_source_record_number": position,
                "_source_frequency": page["frequency"],
                "_ingestion_timestamp": page["ingestion_timestamp"],
                "_ingestion_folder": page["ingestion_folder"],
                "_source_endpoint": page.get("source_endpoint"),
                "_raw_record": record,
            })
            rows.append(row)
    return rows
