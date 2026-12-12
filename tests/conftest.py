"""Shared test fixtures.

The sample payloads below copy the STRUCTURE of real MoSPI responses (field
names, types, envelope). Unit tests never call the live API.
"""
from __future__ import annotations

import json
import sys
from dataclasses import replace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.utils.config import load_settings  # noqa: E402


def monthly_record(index="126.3", growth="13.2", year=2026, month="October", typ="General",
                   category="General", sub=""):
    return {"base_year": "2022-23", "year": year, "month": month, "type": typ, "category": category,
            "sub_category": sub, "index": index, "growth_rate": growth}


def annual_record(index="117.7", growth="4.3", fy="2025-26", typ="General", category="General", sub=""):
    return {"base_year": "2022-23", "year": fy, "type": typ, "category": category, "sub_category": sub,
            "index": index, "growth_rate": growth}


def envelope(records, page=1, total=None, per_page=200):
    total = len(records) if total is None else total
    if not records:
        return {"data": [], "msg": "No Data Found", "statusCode": True}
    return {"data": records,
            "meta_data": {"page": page, "totalRecords": total, "totalPages": max(1, -(-total // per_page)),
                          "recordPerPage": per_page},
            "msg": "Data fetched successfully", "statusCode": True}


class FakeResponse:
    def __init__(self, status_code=200, body=None, text=None, headers=None, url="https://api.test/x"):
        self.status_code = status_code
        self.text = text if text is not None else json.dumps(body)
        self.content = self.text.encode("utf-8")
        self.headers = headers or {}
        self.url = url

    def json(self):
        return json.loads(self.text)


class FakeSession:
    """Returns queued responses (or raises queued exceptions) and records calls."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": dict(params or {})})
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


@pytest.fixture
def settings():
    s = load_settings()
    api = replace(s.api, max_retries=2, backoff_seconds=0, request_delay_seconds=0, use_mock=False)
    return replace(s, api=api)


@pytest.fixture
def mock_settings(settings):
    """Settings in SYNTHETIC mock mode (no network)."""
    return replace(settings, api=replace(settings.api, use_mock=True), source_system="SYNTHETIC_MOCK",
                   minio=replace(settings.minio, raw_prefix="raw/iip_mock"))
