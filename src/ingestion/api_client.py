"""HTTP client for the MoSPI eSankhyiki IIP API.

Verified API behaviour (live API + official OpenAPI spec, Dec 2026):
  * GET https://api.mospi.gov.in/api/iip/getIIPData, no authentication required
  * required ``frequency`` = Monthly | Annually
  * pagination: ``page`` (1-based) and ``limit`` (1..200; >200 -> HTTP 400)
  * no matching rows -> HTTP 200 with {"data": [], "msg": "No Data Found"}
  * rate limit -> HTTP 429 with {"retryAfter": <seconds>}
"""
from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from typing import Any, Callable

import requests

from src.ingestion.exceptions import (
    IIPApiError,
    IIPApiHTTPError,
    IIPApiRateLimitError,
    IIPApiResponseError,
)
from src.utils.config import ApiSettings
from src.utils.logger import get_logger
from src.utils.run_context import utc_now
from src.validation.api_validator import (
    NO_DATA_MESSAGE,
    is_no_data,
    validate_envelope,
    validate_frequency,
    validate_pages_consistency,
)

log = get_logger("api_client")

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


@dataclass
class PageResponse:
    """One HTTP response, kept byte-for-byte so the raw layer preserves the original."""

    page: int
    url: str
    request_params: dict
    status_code: int
    raw_body: bytes
    payload: dict
    fetched_at: str

    @property
    def records(self) -> list[dict]:
        return self.payload.get("data") or []


@dataclass
class FetchResult:
    """All pages for one logical request (one partition)."""

    frequency: str
    filters: dict
    status: str  # SUCCESS | NO_DATA
    pages: list[PageResponse] = field(default_factory=list)
    total_records_reported: int | None = None
    api_message: str | None = None

    @property
    def record_count(self) -> int:
        return sum(len(p.records) for p in self.pages)


class IIPApiClient:
    def __init__(
        self,
        settings: ApiSettings,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.settings = settings
        self.sleep = sleep
        if session is None:
            if settings.use_mock:
                from src.ingestion.mock_data import MockIIPSession

                session = MockIIPSession()
                log.warning("IIP_USE_MOCK=true: using SYNTHETIC data, NOT real MoSPI statistics")
            else:
                session = requests.Session()
        self.session = session
        self.session.headers.update({"Accept": "application/json", "User-Agent": "iip-data-pipeline/1.0"})
        if settings.bearer_token:
            self.session.headers["Authorization"] = f"Bearer {settings.bearer_token}"

    # ------------------------------------------------------------------ HTTP
    def _get(self, url: str, params: dict) -> requests.Response:
        attempts = self.settings.max_retries + 1
        for attempt in range(1, attempts + 1):
            last = attempt == attempts
            try:
                resp = self.session.get(url, params=params, timeout=self.settings.timeout_seconds)
            except (requests.Timeout, requests.ConnectionError) as exc:
                if last:
                    raise IIPApiError(f"Network error after {attempts} attempts: {exc}") from exc
                wait = self.settings.backoff_seconds * 2 ** (attempt - 1)
                log.warning("Network error (%s). Retry %d/%d in %.1fs", exc, attempt, attempts - 1, wait)
                self.sleep(wait)
                continue

            if resp.status_code < 400:
                return resp

            body = resp.text[:500]
            if resp.status_code in RETRYABLE_STATUS and not last:
                wait = self._retry_wait(resp, attempt)
                log.warning("HTTP %s from API. Retry %d/%d in %.1fs. Body: %s",
                            resp.status_code, attempt, attempts - 1, wait, body)
                self.sleep(wait)
                continue
            if resp.status_code == 429:
                raise IIPApiRateLimitError("Rate limited by API", resp.status_code, body)
            raise IIPApiHTTPError(f"HTTP {resp.status_code} for params {params}: {body}", resp.status_code, body)
        raise IIPApiError("unreachable")  # pragma: no cover

    def _retry_wait(self, resp: requests.Response, attempt: int) -> float:
        if resp.status_code == 429:
            try:
                return float(resp.json().get("retryAfter"))
            except Exception:  # noqa: BLE001 - fall back to header / backoff
                header = resp.headers.get("Retry-After")
                if header and header.isdigit():
                    return float(header)
        return self.settings.backoff_seconds * 2 ** (attempt - 1)

    # ------------------------------------------------------------------ API
    def fetch_page(self, frequency: str, filters: dict, page: int) -> PageResponse:
        validate_frequency(frequency)
        params = {"frequency": frequency, **filters, "limit": self.settings.page_limit, "page": page}
        resp = self._get(self.settings.data_url, params)
        try:
            payload = resp.json()
        except (ValueError, json.JSONDecodeError) as exc:
            raise IIPApiResponseError(f"Response is not JSON: {resp.text[:200]!r}") from exc
        validate_envelope(payload)
        return PageResponse(
            page=page,
            url=resp.url,
            request_params=params,
            status_code=resp.status_code,
            raw_body=resp.content,
            payload=payload,
            fetched_at=utc_now().isoformat(),
        )

    def fetch_all(self, frequency: str, filters: dict | None = None) -> FetchResult:
        """Fetch every page for one request and verify the record count."""
        filters = {k: v for k, v in (filters or {}).items() if v not in (None, "", [])}
        first = self.fetch_page(frequency, filters, page=1)
        if is_no_data(first.payload):
            msg = first.payload.get("msg")
            if msg != NO_DATA_MESSAGE:
                log.warning("Empty data with unexpected msg %r for %s", msg, filters)
            return FetchResult(frequency, filters, "NO_DATA", [first], 0, msg)

        pages = [first]
        total_pages = first.payload["meta_data"]["totalPages"]
        for page in range(2, total_pages + 1):
            self.sleep(self.settings.request_delay_seconds)
            pages.append(self.fetch_page(frequency, filters, page))
        validate_pages_consistency([p.payload for p in pages])
        return FetchResult(
            frequency,
            filters,
            "SUCCESS",
            pages,
            first.payload["meta_data"]["totalRecords"],
            first.payload.get("msg"),
        )

    def fetch_base_years(self) -> list[str]:
        """Reference data: base years the API currently publishes."""
        resp = self._get(self.settings.base_year_url, {})
        try:
            payload: Any = resp.json()
            return [row["base_year"] for row in payload["data"]["base_year"]]
        except (ValueError, KeyError, TypeError) as exc:
            raise IIPApiResponseError(f"Unexpected base-year response: {resp.text[:200]!r}") from exc

    def ping(self) -> None:
        """Cheap request that proves the API is reachable and answers with the documented envelope."""
        page = self.fetch_page("Annually", {}, page=1)
        log.info("API reachable: %s (totalRecords=%s)", page.url,
                 page.payload.get("meta_data", {}).get("totalRecords"))
