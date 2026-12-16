"""
Resilience primitives: default httpx timeouts, tenacity retry helpers,
and the slowapi Limiter used across the API.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Callable

import httpx

logger = logging.getLogger("xmonitor.resilience")


# ---------------------------------------------------------------------------
# HTTP client with explicit timeouts
# ---------------------------------------------------------------------------

DEFAULT_TIMEOUT = httpx.Timeout(
    float(os.environ.get("HTTP_TIMEOUT_READ", "5.0")),
    connect=float(os.environ.get("HTTP_TIMEOUT_CONNECT", "2.0")),
)


def http_client(**overrides: Any) -> httpx.Client:
    """Sync httpx client with sane timeouts. Callers still use context manager."""
    kwargs: dict[str, Any] = {"timeout": DEFAULT_TIMEOUT, "follow_redirects": True}
    kwargs.update(overrides)
    return httpx.Client(**kwargs)


def async_http_client(**overrides: Any) -> httpx.AsyncClient:
    kwargs: dict[str, Any] = {"timeout": DEFAULT_TIMEOUT, "follow_redirects": True}
    kwargs.update(overrides)
    return httpx.AsyncClient(**kwargs)


# ---------------------------------------------------------------------------
# Tenacity retry decorator (graceful fallback if tenacity missing)
# ---------------------------------------------------------------------------


def with_retries(
    *,
    attempts: int = 3,
    min_wait: float = 0.5,
    max_wait: float = 5.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable:
    """Decorator applying exponential backoff with jitter.

    Falls back to a plain pass-through decorator when tenacity is not
    installed so imports never fail in stripped-down environments.
    """
    try:
        from tenacity import (  # type: ignore
            before_sleep_log,
            retry,
            retry_if_exception_type,
            stop_after_attempt,
            wait_exponential_jitter,
        )
    except Exception:
        def _noop(fn: Callable) -> Callable:
            return fn
        return _noop

    return retry(
        reraise=True,
        stop=stop_after_attempt(attempts),
        wait=wait_exponential_jitter(initial=min_wait, max=max_wait),
        retry=retry_if_exception_type(exceptions),
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )


# ---------------------------------------------------------------------------
# slowapi limiter (graceful fallback)
# ---------------------------------------------------------------------------


def build_limiter():
    """Return a slowapi Limiter or a no-op shim with the same surface."""
    try:
        from slowapi import Limiter
        from slowapi.util import get_remote_address
    except Exception:
        class _NoopLimiter:
            def limit(self, *_args, **_kwargs):
                def deco(fn):
                    return fn
                return deco

            def shared_limit(self, *_args, **_kwargs):
                def deco(fn):
                    return fn
                return deco

            def exempt(self, fn):
                return fn

            @property
            def enabled(self) -> bool:
                return False

        return _NoopLimiter()

    default_limits = [os.environ.get("RATE_LIMIT_DEFAULT", "60/minute")]
    return Limiter(
        key_func=get_remote_address,
        default_limits=default_limits,
        headers_enabled=True,
    )


limiter = build_limiter()


def register_limiter(app) -> None:
    """Attach slowapi's state, middleware, and 429 handler to a FastAPI app."""
    try:
        from slowapi import _rate_limit_exceeded_handler  # type: ignore
        from slowapi.errors import RateLimitExceeded
        from slowapi.middleware import SlowAPIMiddleware
    except Exception:
        return

    app.state.limiter = limiter
    app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)
    app.add_middleware(SlowAPIMiddleware)


HEAVY_RATE = os.environ.get("RATE_LIMIT_HEAVY", "1/second")


__all__ = [
    "DEFAULT_TIMEOUT",
    "http_client",
    "async_http_client",
    "with_retries",
    "limiter",
    "register_limiter",
    "HEAVY_RATE",
]
