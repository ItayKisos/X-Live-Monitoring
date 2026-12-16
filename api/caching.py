"""
Response cache + ETag helpers.

We use `fastapi-cache2` when available (in-memory backend for now, Redis
can be swapped in with a single env switch later), and fall back to a
no-op decorator so the API still runs without the dep.
"""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any, Callable

from fastapi import FastAPI, Request, Response

logger = logging.getLogger("xmonitor.caching")

_CACHE_INITIALISED = False


def init_cache(app: FastAPI) -> bool:
    """Register fastapi-cache2 on startup; return True if it initialised."""
    global _CACHE_INITIALISED
    try:
        from fastapi_cache import FastAPICache
        from fastapi_cache.backends.inmemory import InMemoryBackend
    except Exception:
        logger.info("fastapi-cache2 not installed, response cache disabled")
        return False

    @app.on_event("startup")  # type: ignore[misc]
    async def _init():
        global _CACHE_INITIALISED
        if _CACHE_INITIALISED:
            return
        FastAPICache.init(InMemoryBackend(), prefix="xmonitor")
        _CACHE_INITIALISED = True
        logger.info("response cache initialised (inmemory backend)")

    return True


def cache(expire: int = 30) -> Callable:
    """Thin wrapper around fastapi-cache's @cache decorator.

    When fastapi-cache is missing we return a pass-through.
    """
    try:
        from fastapi_cache.decorator import cache as _cache  # type: ignore

        return _cache(expire=expire)
    except Exception:
        def _noop(fn: Callable) -> Callable:
            return fn
        return _noop


def compute_etag(payload: Any) -> str:
    """Stable ETag for JSON-serialisable payloads."""
    if isinstance(payload, (bytes, bytearray)):
        body = bytes(payload)
    else:
        body = json.dumps(payload, sort_keys=True, default=str).encode("utf-8")
    return 'W/"' + hashlib.sha1(body).hexdigest()[:16] + '"'


def etag_response(
    request: Request,
    payload: Any,
    *,
    max_age: int = 30,
) -> Response:
    """Serve a payload with ETag + Cache-Control, honouring If-None-Match."""
    etag = compute_etag(payload)
    inm = request.headers.get("if-none-match") if request else None
    headers = {
        "etag": etag,
        "cache-control": f"public, max-age={max_age}",
    }
    if inm and inm == etag:
        return Response(status_code=304, headers=headers)

    body = json.dumps(payload, default=str).encode("utf-8")
    headers["content-type"] = "application/json"
    return Response(content=body, headers=headers)


__all__ = ["init_cache", "cache", "compute_etag", "etag_response"]
