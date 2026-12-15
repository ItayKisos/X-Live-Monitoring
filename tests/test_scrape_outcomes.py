"""Unit tests for ``src/scraper/failure_classifier.py``.

No Selenium dependency — tests feed canned HTML fragments + stand-in
exceptions and assert the classifier returns the expected outcome.
Covers every member of :class:`ScrapeOutcome` at least once.
"""

from __future__ import annotations

import pytest

from src.scraper.failure_classifier import classify_failure
from src.scraper.models import ScrapeOutcome


# ---------------------------------------------------------------------------
# Stand-in exceptions. Named to match the classes the classifier expects so
# we do not have to import selenium/urllib3/requests at test time.
# ---------------------------------------------------------------------------


class WebDriverException(Exception):
    pass


class SessionNotCreatedException(WebDriverException):
    pass


class TimeoutException(Exception):
    pass


class ConnectionError(Exception):  # noqa: A001 — shadowing builtin on purpose
    pass


class MaxRetryError(Exception):
    pass


class NewConnectionError(ConnectionError):
    pass


# ---------------------------------------------------------------------------
# Canned page sources. Small so each test reads clearly.
# ---------------------------------------------------------------------------


HTML_HEALTHY_TIMELINE = """
<html><body>
<div data-testid="primaryColumn">
  <article data-testid="tweet">hello world</article>
  <article data-testid="tweet">hello again</article>
</div>
</body></html>
"""

HTML_LOGIN_PROMPT = """
<html><body>
<div>
  <h1>Sign up for Twitter today.</h1>
  <a href="/i/flow/login" data-testid="LoginButton">Sign in</a>
</div>
</body></html>
"""

HTML_RATE_LIMIT_BANNER = """
<html><body>
<div>
  <span>You are being rate limited. Try again later.</span>
</div>
</body></html>
"""

HTML_DOM_DRIFT = """
<html><body>
<!-- primary column rendered, but X silently renamed tweet selector -->
<div data-testid="primaryColumn">
  <article data-testid="newTweetType">hello world</article>
</div>
<footer>x.com</footer>
</body></html>
"""

HTML_DOM_DRIFT_NO_PRIMARY = """
<html><body>
<!-- full X branding but neither primaryColumn nor tweet appears anywhere -->
<header>Welcome to Twitter</header>
<main>Something completely different.</main>
<footer>x.com</footer>
</body></html>
"""

HTML_EMPTY_BODY = "<html><body></body></html>"


# ---------------------------------------------------------------------------
# Outcome tests
# ---------------------------------------------------------------------------


def test_rate_limited_via_empty_body_flag():
    # The classic throttle screen: body text is effectively empty.
    assert (
        classify_failure(HTML_EMPTY_BODY, exc=None, empty_body=True)
        is ScrapeOutcome.RATE_LIMITED
    )


def test_rate_limited_via_banner_text():
    assert (
        classify_failure(HTML_RATE_LIMIT_BANNER, exc=None)
        is ScrapeOutcome.RATE_LIMITED
    )


def test_login_required_via_body():
    assert (
        classify_failure(HTML_LOGIN_PROMPT, exc=None) is ScrapeOutcome.LOGIN_REQUIRED
    )


def test_login_required_via_url_redirect():
    # No login markers in body but the URL redirected to /i/flow/login.
    assert (
        classify_failure(
            "<html><body>redirecting...</body></html>",
            exc=None,
            url="https://x.com/i/flow/login?redirect_after_login=%2Fhome",
        )
        is ScrapeOutcome.LOGIN_REQUIRED
    )


@pytest.mark.parametrize("visible_text", [
    "Something went wrong. Try reloading. Retry",
    "Something went wrong",
    "Try again later",
])
def test_generic_error_is_not_evidence_of_a_rate_limit(visible_text):
    assert classify_failure(
        HTML_RATE_LIMIT_BANNER,
        visible_text=visible_text,
        empty_body=len(visible_text) < 50,
    ) is ScrapeOutcome.NETWORK_ERROR


def test_login_redirect_wins_over_blank_body_and_unused_error_strings():
    assert classify_failure(
        HTML_RATE_LIMIT_BANNER,
        visible_text="",
        empty_body=True,
        url="https://x.com/i/flow/login",
    ) is ScrapeOutcome.LOGIN_REQUIRED


def test_unused_rate_limit_strings_do_not_override_visible_page_state():
    assert classify_failure(
        HTML_DOM_DRIFT + '<script>const label = "rate limit";</script>',
        visible_text="The search page did not load",
    ) is ScrapeOutcome.DOM_CHANGED


@pytest.mark.parametrize("scraper_name", ["SearchScrapper", "UserProfileScraper"])
def test_scrapers_classify_visible_error_instead_of_unused_html_strings(scraper_name):
    from types import SimpleNamespace

    from src.scraper.tweet_scraper import SearchScrapper
    from src.scraper.user_scraper import UserProfileScraper

    driver = SimpleNamespace(
        page_source=HTML_RATE_LIMIT_BANNER,
        current_url="https://x.com/search",
        find_element=lambda *args: SimpleNamespace(text="Something went wrong. Try reloading. Retry"),
    )
    scraper = {"SearchScrapper": SearchScrapper, "UserProfileScraper": UserProfileScraper}[scraper_name](driver)
    assert scraper._classify_page() is ScrapeOutcome.NETWORK_ERROR


def test_dom_drift_primary_column_without_tweet():
    assert classify_failure(HTML_DOM_DRIFT, exc=None) is ScrapeOutcome.DOM_CHANGED


def test_dom_drift_branding_without_selectors():
    assert (
        classify_failure(HTML_DOM_DRIFT_NO_PRIMARY, exc=None)
        is ScrapeOutcome.DOM_CHANGED
    )


def test_driver_crash_from_webdriver_exception():
    exc = WebDriverException("chrome not reachable")
    assert classify_failure(None, exc=exc) is ScrapeOutcome.DRIVER_CRASH


def test_driver_crash_from_session_not_created():
    exc = SessionNotCreatedException("could not start a new session")
    assert classify_failure(None, exc=exc) is ScrapeOutcome.DRIVER_CRASH


def test_network_error_from_connection_reset():
    exc = ConnectionError("connection reset by peer")
    assert classify_failure(None, exc=exc) is ScrapeOutcome.NETWORK_ERROR


def test_network_error_from_max_retry():
    exc = MaxRetryError("ran out of retries")
    assert classify_failure(None, exc=exc) is ScrapeOutcome.NETWORK_ERROR


def test_network_error_preempts_page_signals():
    # Even if the body looks like a login prompt, a network-level
    # exception wins because the page we're reading is probably stale.
    exc = NewConnectionError("dns failure")
    assert (
        classify_failure(HTML_LOGIN_PROMPT, exc=exc) is ScrapeOutcome.NETWORK_ERROR
    )


def test_driver_crash_preempts_page_signals():
    exc = WebDriverException("invalid session id")
    assert (
        classify_failure(HTML_RATE_LIMIT_BANNER, exc=exc)
        is ScrapeOutcome.DRIVER_CRASH
    )


def test_unknown_from_bare_timeout_without_page_signals():
    # Selenium timed out with nothing distinctive on the page.
    exc = TimeoutException("waited 15s")
    assert classify_failure("<html><body>loading</body></html>", exc=exc) is ScrapeOutcome.UNKNOWN


def test_unknown_from_random_exception():
    class _Weird(Exception):
        pass

    assert classify_failure(None, exc=_Weird("???")) is ScrapeOutcome.UNKNOWN


def test_unknown_from_empty_inputs():
    assert classify_failure(None, exc=None) is ScrapeOutcome.UNKNOWN


# ---------------------------------------------------------------------------
# Enum meta-behaviour
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "outcome,expected",
    [
        (ScrapeOutcome.SUCCESS, True),
        (ScrapeOutcome.NO_NEW_CONTENT, True),
        (ScrapeOutcome.RATE_LIMITED, False),
        (ScrapeOutcome.LOGIN_REQUIRED, False),
        (ScrapeOutcome.DOM_CHANGED, False),
        (ScrapeOutcome.DRIVER_CRASH, False),
        (ScrapeOutcome.NETWORK_ERROR, False),
        (ScrapeOutcome.UNKNOWN, False),
    ],
)
def test_is_healthy(outcome: ScrapeOutcome, expected: bool):
    assert outcome.is_healthy is expected


@pytest.mark.parametrize(
    "outcome,expected",
    [
        (ScrapeOutcome.RATE_LIMITED, True),
        (ScrapeOutcome.DRIVER_CRASH, True),
        (ScrapeOutcome.NETWORK_ERROR, True),
        (ScrapeOutcome.SUCCESS, False),
        (ScrapeOutcome.LOGIN_REQUIRED, False),
        (ScrapeOutcome.DOM_CHANGED, False),
        (ScrapeOutcome.UNKNOWN, False),
    ],
)
def test_is_transient(outcome: ScrapeOutcome, expected: bool):
    assert outcome.is_transient is expected


@pytest.mark.parametrize(
    "outcome,expected",
    [
        (ScrapeOutcome.LOGIN_REQUIRED, True),
        (ScrapeOutcome.DOM_CHANGED, True),
        (ScrapeOutcome.RATE_LIMITED, False),
        (ScrapeOutcome.SUCCESS, False),
    ],
)
def test_needs_operator(outcome: ScrapeOutcome, expected: bool):
    assert outcome.needs_operator is expected


def test_str_value_stable():
    # These strings are persisted to `scraper_metrics_<suffix>.notes`
    # and used as Prometheus labels; any change is a schema change.
    assert ScrapeOutcome.SUCCESS.value == "success"
    assert ScrapeOutcome.RATE_LIMITED.value == "rate_limited"
    assert ScrapeOutcome.DOM_CHANGED.value == "dom_changed"
    assert ScrapeOutcome.LOGIN_REQUIRED.value == "login_required"
    assert ScrapeOutcome.DRIVER_CRASH.value == "driver_crash"
    assert ScrapeOutcome.NETWORK_ERROR.value == "network_error"
    assert ScrapeOutcome.UNKNOWN.value == "unknown"
    assert ScrapeOutcome.NO_NEW_CONTENT.value == "no_new_content"
