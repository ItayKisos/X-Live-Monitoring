"""Shared FastAPI dependencies.

Keep this module tiny. Anything heavier belongs in `api/services/`.
"""

from __future__ import annotations

import os
import time
from collections import defaultdict, deque

from fastapi import Header, HTTPException, Request

# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------
# Optional shared-secret auth. Set X_API_KEY in the environment to enable.
# When unset, the dependency is a no-op — preserves local-dev ergonomics.

_API_KEY = os.environ.get("X_API_KEY", "").strip()


def require_api_key(x_api_key: str | None = Header(default=None, alias="X-API-Key")) -> None:
    """FastAPI dependency: enforce X-API-Key when X_API_KEY env var is set.

    Use via `Depends(require_api_key)` on routes or routers. Safe to apply
    globally: when `X_API_KEY` is empty, every request passes.
    """
    if not _API_KEY:
        return
    if not x_api_key or x_api_key != _API_KEY:
        raise HTTPException(status_code=401, detail="Missing or invalid API key")


# ---------------------------------------------------------------------------
# Rate limit (lightweight, in-process)
# ---------------------------------------------------------------------------
# A minimal sliding-window limiter so /api/suspicious/* and other heavy
# endpoints can't be hammered. No Redis dep — fine for single-process dev
# and small academic deployments. Replace with `slowapi` if we scale out.

_WINDOW_SECONDS = 60
_BUCKETS: dict[str, deque[float]] = defaultdict(deque)


def rate_limit(max_per_minute: int):
    """Factory: returns a FastAPI dependency limiting the caller to N/min.

    Keyed by client host; trust the first header hop since the dashboard
    runs on the same box.
    """

    def _dep(request: Request) -> None:
        if max_per_minute <= 0:
            return
        key = request.client.host if request.client else "anon"
        now = time.monotonic()
        bucket = _BUCKETS[key]
        # Drop old entries (O(k) amortised because the window is small).
        cutoff = now - _WINDOW_SECONDS
        while bucket and bucket[0] < cutoff:
            bucket.popleft()
        if len(bucket) >= max_per_minute:
            raise HTTPException(
                status_code=429,
                detail=f"Rate limit exceeded ({max_per_minute}/min). Try again soon.",
            )
        bucket.append(now)

    return _dep
