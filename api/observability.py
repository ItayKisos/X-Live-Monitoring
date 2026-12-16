"""
Observability primitives: structured JSON logging, request-id propagation,
latency tracking, Sentry and Prometheus bootstrap.

All dependencies are optional; if a library is missing the feature degrades
to a no-op so the API can still start in lean environments.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from collections import defaultdict, deque
from contextvars import ContextVar
from typing import Any, Callable, Iterable, Optional

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import BaseHTTPMiddleware

_request_id_ctx: ContextVar[Optional[str]] = ContextVar("request_id", default=None)
_route_ctx: ContextVar[Optional[str]] = ContextVar("route", default=None)


class _JsonFormatter(logging.Formatter):
    """Minimal JSON renderer that keeps the stdlib logger interface."""

    _RESERVED = {
        "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
        "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
        "created", "msecs", "relativeCreated", "thread", "threadName",
        "processName", "process", "message",
    }

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        rid = _request_id_ctx.get()
        if rid:
            payload["request_id"] = rid
        route = _route_ctx.get()
        if route:
            payload["route"] = route
        for key, value in record.__dict__.items():
            if key in self._RESERVED or key.startswith("_"):
                continue
            if key in payload:
                continue
            try:
                json.dumps(value)
            except TypeError:
                value = repr(value)
            payload[key] = value
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(level: str | int = logging.INFO) -> None:
    """Swap the root stdlib logger for a JSON handler on stdout.

    Leaves pre-existing handlers (e.g. uvicorn.access) alone so framework
    output is not duplicated.
    """
    fmt = _JsonFormatter()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(fmt)

    root = logging.getLogger()
    for h in list(root.handlers):
        # Replace default basicConfig handler, keep anything with a name tag.
        if getattr(h, "_xmonitor_json", False):
            return
        root.removeHandler(h)
    handler._xmonitor_json = True  # type: ignore[attr-defined]
    root.addHandler(handler)
    root.setLevel(level)

    # Align uvicorn/fastapi noise with our JSON output.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "fastapi"):
        lg = logging.getLogger(name)
        lg.handlers = [handler]
        lg.propagate = False


# ---------------------------------------------------------------------------
# Latency tracking (rolling window for SLO reporting)
# ---------------------------------------------------------------------------


class _RollingLatency:
    """Per-group rolling window of request durations in milliseconds.

    Uses a bounded deque of (timestamp, duration_ms) so memory is capped
    and the p95 reflects the last `window_seconds` only.
    """

    def __init__(self, window_seconds: int = 300, max_samples: int = 2000) -> None:
        self._window = window_seconds
        self._max = max_samples
        self._samples: dict[str, deque[tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=self._max)
        )

    def observe(self, group: str, duration_ms: float) -> None:
        self._samples[group].append((time.time(), duration_ms))

    def snapshot(self) -> dict[str, dict[str, float | int]]:
        now = time.time()
        cutoff = now - self._window
        out: dict[str, dict[str, float | int]] = {}
        for group, samples in self._samples.items():
            while samples and samples[0][0] < cutoff:
                samples.popleft()
            if not samples:
                continue
            durations = sorted(d for _, d in samples)
            n = len(durations)
            p50 = durations[int(n * 0.5)] if n else 0.0
            p95 = durations[min(int(n * 0.95), n - 1)] if n else 0.0
            out[group] = {
                "count": n,
                "p50_ms": round(p50, 1),
                "p95_ms": round(p95, 1),
                "max_ms": round(durations[-1], 1),
            }
        return out


latency_tracker = _RollingLatency()


_SLO_THRESHOLDS_MS = {
    "tweets": 800,
    "profiles": 800,
    "changes": 1200,
    "analytics": 1500,
    "network": 1500,
    "suspicious": 1200,
    "chameleons": 1200,
    "other": 2000,
}


def _route_group(path: str) -> str:
    p = path.lstrip("/")
    if p.startswith("api/"):
        p = p[4:]
    segment = p.split("/", 1)[0] or "root"
    if segment in _SLO_THRESHOLDS_MS:
        return segment
    return "other"


def health_slo_snapshot() -> dict[str, Any]:
    """Return p95 latency per route group and a degraded flag for /api/health."""
    stats = latency_tracker.snapshot()
    degraded_groups = []
    for group, s in stats.items():
        limit = _SLO_THRESHOLDS_MS.get(group, _SLO_THRESHOLDS_MS["other"])
        if s["p95_ms"] > limit:
            degraded_groups.append(group)
    return {
        "window_seconds": 300,
        "groups": stats,
        "thresholds_ms": _SLO_THRESHOLDS_MS,
        "degraded_groups": degraded_groups,
    }


# ---------------------------------------------------------------------------
# Middleware
# ---------------------------------------------------------------------------


class RequestContextMiddleware(BaseHTTPMiddleware):
    """Attach a request id, record access logs + latency for every request."""

    def __init__(self, app, access_logger_name: str = "xmonitor.access") -> None:
        super().__init__(app)
        self._log = logging.getLogger(access_logger_name)

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        incoming = request.headers.get("x-request-id")
        rid = incoming or uuid.uuid4().hex[:16]
        path = request.url.path
        group = _route_group(path)
        tok_rid = _request_id_ctx.set(rid)
        tok_route = _route_ctx.set(f"{request.method} {path}")
        start = time.perf_counter()
        status_code = 500
        try:
            response: Response = await call_next(request)
            status_code = response.status_code
            response.headers["x-request-id"] = rid
            return response
        finally:
            duration_ms = (time.perf_counter() - start) * 1000
            latency_tracker.observe(group, duration_ms)
            try:
                self._log.info(
                    "request",
                    extra={
                        "method": request.method,
                        "path": path,
                        "group": group,
                        "status": status_code,
                        "duration_ms": round(duration_ms, 1),
                        "client": request.client.host if request.client else None,
                    },
                )
            except Exception:
                pass
            _request_id_ctx.reset(tok_rid)
            _route_ctx.reset(tok_route)


# ---------------------------------------------------------------------------
# Sentry
# ---------------------------------------------------------------------------


def init_sentry(service: str) -> bool:
    dsn = os.environ.get("SENTRY_DSN")
    if not dsn:
        return False
    try:
        import sentry_sdk
        from sentry_sdk.integrations.fastapi import FastApiIntegration
        from sentry_sdk.integrations.logging import LoggingIntegration
    except Exception:
        logging.getLogger("xmonitor.observability").warning(
            "SENTRY_DSN set but sentry_sdk is not installed; skipping"
        )
        return False

    traces = float(os.environ.get("SENTRY_TRACES_SAMPLE_RATE", "0.1"))
    environment = os.environ.get("SENTRY_ENVIRONMENT", os.environ.get("ENV", "development"))
    release = os.environ.get("SENTRY_RELEASE") or os.environ.get("GIT_SHA")

    def before_send(event, hint):
        msg = (event.get("message") or "") or ""
        if isinstance(msg, str) and len(msg) > 2000:
            event["message"] = msg[:2000] + "... [truncated]"
        for crumb in event.get("breadcrumbs", {}).get("values", []) or []:
            data = crumb.get("data")
            if isinstance(data, dict):
                for k, v in list(data.items()):
                    if isinstance(v, str) and len(v) > 2000:
                        data[k] = v[:2000] + "... [truncated]"
        return event

    sentry_sdk.init(
        dsn=dsn,
        environment=environment,
        release=release,
        traces_sample_rate=traces,
        send_default_pii=False,
        integrations=[
            FastApiIntegration(),
            LoggingIntegration(level=logging.INFO, event_level=logging.ERROR),
        ],
        before_send=before_send,
    )
    sentry_sdk.set_tag("service", service)
    return True


# ---------------------------------------------------------------------------
# Prometheus
# ---------------------------------------------------------------------------


def init_prometheus(app: FastAPI, metrics_path: str = "/metrics") -> bool:
    try:
        from prometheus_fastapi_instrumentator import Instrumentator
    except Exception:
        return False

    Instrumentator(
        should_group_status_codes=True,
        should_ignore_untemplated=True,
        excluded_handlers=[metrics_path, "/api/health"],
    ).instrument(app).expose(app, endpoint=metrics_path, include_in_schema=False)
    return True


# ---------------------------------------------------------------------------
# Public setup entrypoint
# ---------------------------------------------------------------------------


def setup_observability(
    app: FastAPI,
    *,
    service: str = "api",
    log_level: str | int = logging.INFO,
    enable_metrics: bool = True,
) -> dict[str, bool]:
    configure_logging(log_level)
    sentry_on = init_sentry(service)
    metrics_on = init_prometheus(app) if enable_metrics else False
    app.add_middleware(RequestContextMiddleware)
    logging.getLogger("xmonitor.observability").info(
        "observability_initialized",
        extra={"sentry": sentry_on, "metrics": metrics_on, "service": service},
    )
    return {"sentry": sentry_on, "metrics": metrics_on}


__all__ = [
    "configure_logging",
    "setup_observability",
    "latency_tracker",
    "health_slo_snapshot",
    "RequestContextMiddleware",
]
