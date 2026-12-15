"""Classify scrape failures into :class:`ScrapeOutcome` values.

Pure-Python helper with **no Selenium dependency** — it only inspects
strings (the page source or the repr of an exception). That keeps it
cheap to unit test: feed canned HTML + a stand-in exception and assert
the expected outcome.

Design notes
------------
- False negatives (classifying a real failure as ``UNKNOWN``) are
  acceptable; false positives are not. If in doubt, return ``UNKNOWN``
  and let the caller log the raw exception.
- Heuristics are ordered from most specific to most general.
- Matching is case-insensitive and tolerant to whitespace variations
  because X.com occasionally A/B-tests wording.
"""

from __future__ import annotations

import logging
from typing import Any

from .models import ScrapeOutcome

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Page-source fingerprints
# ---------------------------------------------------------------------------

# Throttle / rate-limit markers observed in the wild. The empty-body
# heuristic is handled separately by callers via ``_is_page_throttled``.
_RATE_LIMIT_MARKERS: tuple[str, ...] = (
    "rate limit",
    "you are being rate limited",
    "retry limit",
)

# Login / auth markers — the session lost its cookie or Chrome was
# restarted into a clean profile.
_LOGIN_MARKERS: tuple[str, ...] = (
    "sign up for twitter",
    "sign in to twitter",
    "log in to x",
    "sign in to x",
    'data-testid="loginbutton"',
    'data-testid="loginButton"'.lower(),
    "/i/flow/login",
    '"loggedin":false',
    "create your account",
)

# DOM-drift markers — the page loaded (non-empty, not a login prompt)
# but the selectors the scraper expects are absent.
_PRIMARY_COLUMN_SELECTOR = 'data-testid="primarycolumn"'
_TWEET_SELECTOR = 'data-testid="tweet"'

# Network-layer exception names. Checked by class-name match so we
# avoid importing selenium/urllib3/requests in this module.
_NETWORK_EXC_NAMES: frozenset[str] = frozenset(
    {
        "ConnectionError",
        "ConnectionResetError",
        "ConnectionRefusedError",
        "MaxRetryError",
        "NewConnectionError",
        "NameResolutionError",
        "TimeoutError",
        "ReadTimeoutError",
        "ProtocolError",
    }
)

# Driver-crash exception names.
_DRIVER_EXC_NAMES: frozenset[str] = frozenset(
    {
        "WebDriverException",
        "SessionNotCreatedException",
        "InvalidSessionIdException",
        "NoSuchWindowException",
        "NoSuchSessionException",
    }
)


def _norm(text: str | None) -> str:
    if not text:
        return ""
    return text.lower()


def _looks_like_login(body_lower: str) -> bool:
    # X sometimes renders the login prompt inside the primary column even
    # for logged-out sessions. Require at least one strong marker.
    return any(m in body_lower for m in _LOGIN_MARKERS)


def _looks_like_rate_limit(body_lower: str) -> bool:
    return any(m in body_lower for m in _RATE_LIMIT_MARKERS)


def _looks_like_dom_drift(body_lower: str) -> bool:
    # Page rendered (has <body>), not login, not throttled — but the
    # expected selectors are gone. That is the DOM-drift signature.
    if not body_lower:
        return False
    if _PRIMARY_COLUMN_SELECTOR in body_lower and _TWEET_SELECTOR not in body_lower:
        return True
    # Also treat a fully-populated body that lacks *both* selectors as
    # drift if it is clearly an X.com page (mentions twitter/x branding).
    brand_hit = ("twitter" in body_lower) or ("x corp" in body_lower) or ("x.com" in body_lower)
    if brand_hit and _PRIMARY_COLUMN_SELECTOR not in body_lower and _TWEET_SELECTOR not in body_lower:
        return True
    return False


def _exc_chain_names(exc: BaseException | None) -> list[str]:
    if exc is None:
        return []
    seen = []
    cur: BaseException | None = exc
    while cur is not None and len(seen) < 5:
        seen.append(type(cur).__name__)
        cur = cur.__cause__ or cur.__context__
    return seen


def _exc_str(exc: BaseException | None) -> str:
    if exc is None:
        return ""
    try:
        return f"{type(exc).__name__}: {exc}"
    except Exception:
        return type(exc).__name__ if exc else ""


def classify_failure(
    page_source: str | None,
    exc: BaseException | None = None,
    *,
    empty_body: bool = False,
    url: str | None = None,
    visible_text: str | None = None,
) -> ScrapeOutcome:
    """Return the :class:`ScrapeOutcome` best matching the evidence.

    Parameters
    ----------
    page_source : str | None
        Full HTML of the page, or just the visible ``body.innerText``.
        May be ``None`` if the driver was unable to read the page.
    exc : BaseException | None
        The exception the scraper caught (if any). ``WebDriverException``
        and friends map to :attr:`ScrapeOutcome.DRIVER_CRASH`.
    empty_body : bool
        Pass ``True`` when the caller has already determined the body
        is effectively empty (the classic throttle screen). Returns
        ``RATE_LIMITED`` after checking exceptions, login redirects and
        visible error messages.
    url : str | None
        Current URL at the time of failure. Used to detect login
        redirects when the page source is unavailable.
    visible_text : str | None
        Rendered body text for banner checks, excluding unused strings in scripts.
    """
    exc_names = _exc_chain_names(exc)
    body = _norm(page_source)
    banner = body if visible_text is None else _norm(visible_text)
    url_lower = _norm(url)

    # -------------------------------------------------------------
    # 1. Exception class gates — the strongest signal.
    # -------------------------------------------------------------
    if any(n in _NETWORK_EXC_NAMES for n in exc_names):
        return ScrapeOutcome.NETWORK_ERROR
    if any(n in _DRIVER_EXC_NAMES for n in exc_names):
        return ScrapeOutcome.DRIVER_CRASH

    # -------------------------------------------------------------
    # 2. Login redirects take precedence over blank/error pages.
    # -------------------------------------------------------------
    if "/i/flow/login" in url_lower or "/login" in url_lower.split("?", 1)[0]:
        return ScrapeOutcome.LOGIN_REQUIRED
    if _looks_like_login(banner):
        return ScrapeOutcome.LOGIN_REQUIRED

    if _looks_like_rate_limit(banner):
        return ScrapeOutcome.RATE_LIMITED
    if any(marker in banner for marker in ("something went wrong", "try again later", "temporarily restricted")):
        return ScrapeOutcome.NETWORK_ERROR
    if empty_body:
        return ScrapeOutcome.RATE_LIMITED

    # -------------------------------------------------------------
    # 4. DOM drift — page rendered but selectors are gone.
    # -------------------------------------------------------------
    if _looks_like_dom_drift(body):
        return ScrapeOutcome.DOM_CHANGED

    # -------------------------------------------------------------
    # 5. TimeoutException with no other signal — treat as UNKNOWN so
    #    the operator investigates. (It's often DOM drift without any
    #    branding hit, but we don't want to cry wolf.)
    # -------------------------------------------------------------
    if any(n == "TimeoutException" for n in exc_names):
        return ScrapeOutcome.UNKNOWN

    if exc is not None:
        logger.debug("classify_failure could not classify %s", _exc_str(exc))

    return ScrapeOutcome.UNKNOWN


__all__ = ["classify_failure"]
