"""Regression tests for SQL injection prevention."""

import pytest


SQL_INJECTION_PAYLOADS = [
    "admin' OR '1'='1",
    "admin'; DROP TABLE users; --",
    "admin\" OR \"1\"=\"1",
    "admin\\' OR 1=1 --",
    "'; SELECT * FROM information_schema.tables; --",
    "admin /* comment */",
]

ENDPOINTS_WITH_USERNAME = [
    "/api/tweets/by-date?date=2025-01-01&username={}",
    "/api/analytics/sentiment?username={}",
    "/api/analytics/activity-heatmap?username={}",
]

ENDPOINTS_WITH_HASHTAG = [
    "/api/tweets/by-date?date=2025-01-01&hashtag={}",
    "/api/analytics/sentiment?hashtag={}",
]


@pytest.mark.parametrize("payload", SQL_INJECTION_PAYLOADS)
@pytest.mark.parametrize("endpoint_template", ENDPOINTS_WITH_USERNAME)
def test_sql_injection_blocked_username(client, payload, endpoint_template):
    url = endpoint_template.format(payload)
    resp = client.get(url)
    assert resp.status_code == 400, f"Expected 400 for payload {payload!r}, got {resp.status_code}"
    assert "Invalid characters" in resp.json().get("detail", "")


@pytest.mark.parametrize("payload", SQL_INJECTION_PAYLOADS)
@pytest.mark.parametrize("endpoint_template", ENDPOINTS_WITH_HASHTAG)
def test_sql_injection_blocked_hashtag(client, payload, endpoint_template):
    url = endpoint_template.format(payload)
    resp = client.get(url)
    assert resp.status_code == 400, f"Expected 400 for payload {payload!r}, got {resp.status_code}"
    assert "Invalid characters" in resp.json().get("detail", "")
