import json
from email.utils import formatdate
from types import SimpleNamespace

import pytest

import main
from src.driver import webdriver_setup as setup


@pytest.fixture
def clock(monkeypatch):
    clock = SimpleNamespace(now=0.0, epoch=1_700_000_000.0, sleeps=[])

    def sleep(seconds):
        clock.sleeps.append(seconds)
        clock.now += seconds

    monkeypatch.setattr(setup.time, "monotonic", lambda: clock.now)
    monkeypatch.setattr(setup.time, "time", lambda: clock.epoch + clock.now)
    monkeypatch.setattr(setup.time, "sleep", sleep)
    monkeypatch.setattr(setup, "_navigation_pacer", setup.NavigationPacer())
    monkeypatch.setattr(setup.webdriver.Chrome, "get", lambda driver, url: driver.visits.append((url, clock.now)))
    return clock


class Driver(setup.ScraperChrome):
    def __init__(self):
        self.visits = []
        self.logs = []
        self._switch_to = SimpleNamespace(window=lambda handle: None)

    def get_log(self, name):
        assert name == "performance"
        logs, self.logs = self.logs, []
        return logs

    def execute_script(self, script):
        self.visits.append((script, setup.time.monotonic()))


def response(status=429, headers=None, url="https://x.com/i/api/graphql/id/SearchTimeline"):
    return {"url": url, "status": status, "headers": headers or {}}


def log_entry(response):
    return {"message": json.dumps({"message": {
        "method": "Network.responseReceived", "params": {"response": response},
    }})}


def test_profiles_hashtags_and_post_checks_share_one_navigation_budget(clock):
    driver = Driver()
    driver.get("https://x.com/profile")
    pool = main.TabPool.__new__(main.TabPool)
    pool.driver, pool.handles = driver, ["first", "second"]
    claims = []
    pool.dispatch(["https://x.com/user1", "https://x.com/user2"], before_navigate=lambda url: claims.append(clock.now))
    driver.get("https://x.com/search?q=test")
    driver.get("https://x.com/user/status/123")
    assert [when for _, when in driver.visits] == [0, 14, 28, 42, 56]
    assert claims == [14, 28]


def test_webdriver_reconnection_keeps_pacing_and_cooldown(clock):
    first = Driver()
    first.logs = [log_entry(response(headers={"Retry-After": "90"}))]
    first.get("https://x.com/profile")
    second = Driver()
    second.get("https://x.com/search")
    assert first.visits[0][1] == 91
    assert second.visits[0][1] == 105
    assert max(clock.sleeps) <= 60


@pytest.mark.parametrize("headers,expected", [
    ({"X-Rate-Limit-Reset": "1700000090"}, 91),
    ({"Retry-After": "30"}, 31),
    ({"retry-after": formatdate(1_700_000_040, usegmt=True)}, 41),
    ({"x-rate-limit-reset": "1700000090", "retry-after": "120"}, 121),
    ({"x-rate-limit-reset": "1699999999"}, 60),
    ({"x-rate-limit-reset": "NaN", "retry-after": "infinity"}, 60),
    ({"retry-after": "invalid"}, 60),
    ({}, 60),
])
def test_rate_limit_headers_are_honored_and_invalid_values_back_off(clock, headers, expected):
    driver = Driver()
    driver.logs = [log_entry(response(headers=headers))]
    driver.get("https://x.com/search")
    assert driver.visits[0][1] == expected


def test_repeated_429s_back_off_once_per_cooldown_window(clock):
    driver = Driver()
    for expected in (60, 180, 420):
        driver.logs = [log_entry(response()), log_entry(response())]
        driver.get("https://x.com/search")
        assert driver.visits[-1][1] == expected


def test_404s_and_third_party_limits_do_not_trigger_account_cooldown(clock):
    driver = Driver()
    driver.logs = [
        {"message": "malformed"},
        log_entry(response(status=404)),
        log_entry(response(url="https://example.com/asset")),
    ]
    driver.get("https://x.com/search")
    assert driver.visits[0][1] == 0
    assert clock.sleeps == []


def test_cooldown_logs_do_not_expose_query_parameters(clock, caplog):
    setup._navigation_pacer.observe(response(url="https://x.com/i/api/search?token=secret"))
    assert "HTTP 429" in caplog.text
    assert "secret" not in caplog.text


def test_linux_restart_stops_chrome_using_a_literal_option_pattern(monkeypatch):
    calls = []
    monkeypatch.setattr(main.os, "name", "posix")
    monkeypatch.setattr(main.subprocess, "run", lambda args, **kwargs: calls.append(args))
    main._stop_chrome_on_port(9222, SimpleNamespace(warning=lambda *args: None))
    assert calls == [["pkill", "-f", "--", "--remote-debugging-port=9222"]]
