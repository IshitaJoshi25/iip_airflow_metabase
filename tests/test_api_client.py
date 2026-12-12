"""API client: parsing, pagination, empty results, retries and error handling (no network)."""
import pytest
import requests

from src.ingestion.api_client import IIPApiClient
from src.ingestion.exceptions import IIPApiHTTPError, IIPApiRateLimitError, IIPApiResponseError
from src.validation.api_validator import record_shape_problems
from tests.conftest import FakeResponse, FakeSession, annual_record, envelope, monthly_record


def client(settings, responses):
    session = FakeSession(responses)
    return IIPApiClient(settings.api, session=session, sleep=lambda s: None), session


def test_monthly_single_page_parsed(settings):
    c, session = client(settings, [FakeResponse(body=envelope([monthly_record(), monthly_record(sub="x")]))])
    result = c.fetch_all("Monthly", {"year": 2026, "month_code": 10})
    assert result.status == "SUCCESS"
    assert result.record_count == 2
    assert result.pages[0].records[0]["index"] == "126.3"
    params = session.calls[0]["params"]
    assert params == {"frequency": "Monthly", "year": 2026, "month_code": 10, "limit": 200, "page": 1}


def test_annual_request(settings):
    c, _ = client(settings, [FakeResponse(body=envelope([annual_record()]))])
    result = c.fetch_all("Annually", {"financial_year": "2025-26"})
    assert result.status == "SUCCESS" and result.pages[0].records[0]["year"] == "2025-26"


def test_pagination_fetches_all_pages(settings):
    rows = [monthly_record(index=str(100 + i)) for i in range(5)]
    pages = [FakeResponse(body={**envelope(rows[0:2], page=1, total=5, per_page=2)}),
             FakeResponse(body={**envelope(rows[2:4], page=2, total=5, per_page=2)}),
             FakeResponse(body={**envelope(rows[4:5], page=3, total=5, per_page=2)})]
    c, session = client(settings, pages)
    result = c.fetch_all("Monthly", {})
    assert result.record_count == 5
    assert [call["params"]["page"] for call in session.calls] == [1, 2, 3]


def test_incomplete_pagination_is_an_error(settings):
    rows = [monthly_record() for _ in range(3)]
    pages = [FakeResponse(body=envelope(rows[0:2], page=1, total=5, per_page=2)),
             FakeResponse(body=envelope(rows[2:3], page=2, total=5, per_page=2)),
             FakeResponse(body=envelope([monthly_record()], page=3, total=5, per_page=2))]
    c, _ = client(settings, pages)
    with pytest.raises(IIPApiResponseError, match="totalRecords"):
        c.fetch_all("Monthly", {})


def test_no_data_found_is_not_success(settings):
    c, _ = client(settings, [FakeResponse(body={"data": [], "msg": "No Data Found", "statusCode": True})])
    result = c.fetch_all("Monthly", {"year": 1990})
    assert result.status == "NO_DATA"
    assert result.record_count == 0


def test_rate_limit_respects_retry_after(settings):
    waits = []
    session = FakeSession([
        FakeResponse(429, {"msg": "Too many requests", "statusCode": False, "retryAfter": 7}),
        FakeResponse(body=envelope([monthly_record()])),
    ])
    c = IIPApiClient(settings.api, session=session, sleep=waits.append)
    assert c.fetch_all("Monthly", {}).record_count == 1
    assert waits == [7.0]


def test_rate_limit_exhausted_raises(settings):
    body = {"msg": "Too many requests", "statusCode": False, "retryAfter": 1}
    c, _ = client(settings, [FakeResponse(429, body)] * 3)
    with pytest.raises(IIPApiRateLimitError):
        c.fetch_all("Monthly", {})


def test_server_error_retried_then_succeeds(settings):
    c, session = client(settings, [FakeResponse(503, {"error": "busy"}), FakeResponse(body=envelope([monthly_record()]))])
    assert c.fetch_all("Monthly", {}).status == "SUCCESS"
    assert len(session.calls) == 2


def test_timeout_retried(settings):
    c, _ = client(settings, [requests.Timeout("slow"), FakeResponse(body=envelope([monthly_record()]))])
    assert c.fetch_all("Monthly", {}).status == "SUCCESS"


def test_client_error_not_retried(settings):
    c, session = client(settings, [FakeResponse(400, {"success": False, "message": "Limit cannot be greater than 200"})])
    with pytest.raises(IIPApiHTTPError) as exc:
        c.fetch_all("Monthly", {})
    assert exc.value.status_code == 400 and len(session.calls) == 1


def test_non_json_body_rejected(settings):
    c, _ = client(settings, [FakeResponse(text="<html>error</html>")])
    with pytest.raises(IIPApiResponseError, match="not JSON"):
        c.fetch_all("Monthly", {})


@pytest.mark.parametrize("body", [
    {"msg": "x", "statusCode": True},                         # no data list
    {"data": [{"a": 1}], "statusCode": True},                  # missing meta_data
    {"data": [], "msg": "error", "statusCode": False},         # statusCode false
    [1, 2, 3],                                                 # not an object
])
def test_unexpected_structures_rejected(settings, body):
    c, _ = client(settings, [FakeResponse(body=body)])
    with pytest.raises(IIPApiResponseError):
        c.fetch_all("Monthly", {})


def test_invalid_frequency_rejected_before_request(settings):
    c, session = client(settings, [])
    with pytest.raises(ValueError):
        c.fetch_all("Weekly", {})
    assert session.calls == []


def test_raw_body_preserved_byte_for_byte(settings):
    text = '{"data": [], "msg": "No Data Found", "statusCode": true}'
    c, _ = client(settings, [FakeResponse(text=text)])
    assert c.fetch_all("Monthly", {}).pages[0].raw_body == text.encode()


def test_record_shape_problems():
    assert record_shape_problems([monthly_record()], "Monthly") == []
    bad = monthly_record()
    del bad["index"]
    assert "missing fields ['index']" in record_shape_problems([bad], "Monthly")[0]


def test_mock_mode_is_labelled_synthetic(mock_settings):
    c = IIPApiClient(mock_settings.api, sleep=lambda s: None)
    result = c.fetch_all("Monthly", {"year": 2025, "month_code": 4})
    assert result.status == "SUCCESS"
    assert "SYNTHETIC" in result.api_message
    assert c.fetch_base_years() == ["2022-23"]
