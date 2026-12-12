"""SYNTHETIC mock mode - used only when IIP_USE_MOCK=true (e.g. the API is unreachable).

The generated numbers are random and are NOT MoSPI statistics. They are clearly
labelled in three places:
  * every response carries msg="SYNTHETIC MOCK DATA - NOT REAL MoSPI STATISTICS"
  * raw objects are written under raw/iip_mock/ (never raw/iip/)
  * silver/gold rows get source_system = SYNTHETIC_MOCK
The response *shape* copies the real API envelope so the rest of the pipeline is exercised.
"""
from __future__ import annotations

import json
import random
from urllib.parse import urlencode

MOCK_MESSAGE = "SYNTHETIC MOCK DATA - NOT REAL MoSPI STATISTICS"
MOCK_BASE_YEAR = "2022-23"
MONTH_NAMES = ["January", "February", "March", "April", "May", "June", "July",
               "August", "September", "October", "November", "December"]

# (type, category, sub_category) combinations modelled on the real API's labels.
_MOCK_SERIES = [
    ("General", "General", ""),
    ("Sectoral", "Mining & Quarrying", ""),
    ("Sectoral", "Mining & Quarrying", "Fuel Minerals"),
    ("Sectoral", "Manufacturing", ""),
    ("Sectoral", "Manufacturing", "Manufacture of Food Products"),
    ("Sectoral", "Electricity & Gas Supply", ""),
    ("Use-based category", "Capital Goods", ""),
    ("Use-based category", "Consumer Durables", ""),
]


def _value(*key) -> float:
    rng = random.Random("|".join(map(str, key)))
    return round(rng.uniform(90, 140), 1)


def mock_records(frequency: str, filters: dict) -> list[dict]:
    rows = []
    if frequency == "Monthly":
        years = [int(y) for y in str(filters.get("year", "2025")).split(",")]
        months = [int(m) for m in str(filters.get("month_code", "1,2,3,4,5,6,7,8,9,10,11,12")).split(",")]
        for year in years:
            for month in months:
                for typ, cat, sub in _MOCK_SERIES:
                    rows.append({
                        "base_year": MOCK_BASE_YEAR, "year": year, "month": MONTH_NAMES[month - 1],
                        "type": typ, "category": cat, "sub_category": sub,
                        "index": str(_value(year, month, cat, sub)),
                        "growth_rate": str(round(_value(year, month, cat, sub, "g") / 20 - 5, 1)),
                    })
    else:
        fys = str(filters.get("financial_year", "2024-25")).split(",")
        for fy in fys:
            for typ, cat, sub in _MOCK_SERIES:
                rows.append({
                    "base_year": MOCK_BASE_YEAR, "year": fy, "type": typ, "category": cat,
                    "sub_category": sub, "index": str(_value(fy, cat, sub)),
                    "growth_rate": str(round(_value(fy, cat, sub, "g") / 20 - 5, 1)),
                })
    return rows


class MockResponse:
    def __init__(self, url: str, status_code: int, body: dict):
        self.url = url
        self.status_code = status_code
        self.content = json.dumps(body).encode("utf-8")
        self.text = self.content.decode("utf-8")
        self.headers: dict = {}

    def json(self):
        return json.loads(self.text)


class MockIIPSession:
    """Drop-in replacement for requests.Session implementing the documented API behaviour."""

    def __init__(self):
        self.headers: dict = {}

    def get(self, url: str, params: dict | None = None, timeout: float | None = None) -> MockResponse:
        params = dict(params or {})
        full_url = f"{url}?{urlencode(params)}" if params else url
        if url.endswith("getIipBaseYear"):
            return MockResponse(full_url, 200, {"data": {"base_year": [{"base_year": MOCK_BASE_YEAR}]},
                                                "msg": MOCK_MESSAGE, "statusCode": True})
        frequency = params.pop("frequency", None)
        if frequency is None:
            return MockResponse(full_url, 400, {"error": "Missing required parameters: frequency", "received": {}})
        if frequency not in ("Monthly", "Annually"):
            return MockResponse(full_url, 500, {"error": "Please check the input parameters passed"})
        limit = int(params.pop("limit", 10))
        if limit > 200:
            return MockResponse(full_url, 400, {"success": False, "message": "Limit cannot be greater than 200"})
        page = int(params.pop("page", 1))
        rows = mock_records(frequency, params)
        if not rows:
            return MockResponse(full_url, 200, {"data": [], "msg": "No Data Found", "statusCode": True})
        total_pages = (len(rows) + limit - 1) // limit
        chunk = rows[(page - 1) * limit: page * limit]
        return MockResponse(full_url, 200, {
            "data": chunk,
            "meta_data": {"page": page, "totalRecords": len(rows), "totalPages": total_pages,
                          "recordPerPage": limit},
            "msg": MOCK_MESSAGE,
            "statusCode": True,
        })
