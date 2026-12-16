"""Tiny background-job manager.

Use this for endpoints that kick off long-running work (sentiment compute,
chameleon detection, coordination, network rebuild). Stores state in a MySQL
`jobs_<suffix>` table so the dashboard can poll `GET /api/jobs/{id}` without
race conditions across reload/workers.

Design choices:
- No Redis / Celery — keeps deps minimal for an academic project.
- Single-process FastAPI + `BackgroundTasks` is sufficient today; swap to
  RQ later if we go multi-worker and want cross-worker visibility.
- DB-backed state means `--workers 2` and crash recovery still show the
  job list correctly on the dashboard.
"""

from __future__ import annotations

import json
import logging
import traceback
import uuid
from datetime import datetime
from typing import Any, Callable

from sqlalchemy import text

from api.db import get_engine, get_suffix

logger = logging.getLogger("xmonitor.jobs")


def _jobs_table() -> str:
    return f"jobs_{get_suffix()}"


def ensure_jobs_table() -> None:
    tbl = _jobs_table()
    ddl = (
        f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
        f"  id VARCHAR(36) PRIMARY KEY,"
        f"  kind VARCHAR(64) NOT NULL,"
        f"  status ENUM('pending','running','success','error','cancelled') NOT NULL DEFAULT 'pending',"
        f"  progress FLOAT NOT NULL DEFAULT 0,"
        f"  message TEXT,"
        f"  payload JSON,"
        f"  result JSON,"
        f"  error TEXT,"
        f"  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  started_at DATETIME NULL,"
        f"  finished_at DATETIME NULL,"
        f"  INDEX idx_status (status),"
        f"  INDEX idx_kind_status (kind, status)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    )
    with get_engine().begin() as conn:
        conn.execute(text(ddl))


def create_job(kind: str, payload: dict | None = None) -> str:
    ensure_jobs_table()
    job_id = str(uuid.uuid4())
    with get_engine().begin() as conn:
        conn.execute(
            text(
                f"INSERT INTO `{_jobs_table()}` (id, kind, status, payload) "
                f"VALUES (:id, :kind, 'pending', :payload)"
            ),
            {"id": job_id, "kind": kind, "payload": json.dumps(payload or {})},
        )
    return job_id


def update_job(
    job_id: str,
    *,
    status: str | None = None,
    progress: float | None = None,
    message: str | None = None,
    result: Any = None,
    error: str | None = None,
) -> None:
    sets: list[str] = []
    params: dict[str, Any] = {"id": job_id}
    if status is not None:
        sets.append("status = :status")
        params["status"] = status
        if status == "running":
            sets.append("started_at = COALESCE(started_at, NOW())")
        if status in ("success", "error", "cancelled"):
            sets.append("finished_at = NOW()")
    if progress is not None:
        sets.append("progress = :progress")
        params["progress"] = max(0.0, min(1.0, float(progress)))
    if message is not None:
        sets.append("message = :message")
        params["message"] = message[:5000]
    if result is not None:
        sets.append("result = :result")
        params["result"] = json.dumps(result, default=str)
    if error is not None:
        sets.append("error = :error")
        params["error"] = error[:5000]

    if not sets:
        return
    with get_engine().begin() as conn:
        conn.execute(
            text(f"UPDATE `{_jobs_table()}` SET {', '.join(sets)} WHERE id = :id"),
            params,
        )


def get_job(job_id: str) -> dict | None:
    with get_engine().connect() as conn:
        row = conn.execute(
            text(f"SELECT * FROM `{_jobs_table()}` WHERE id = :id"),
            {"id": job_id},
        ).mappings().first()
    if not row:
        return None
    return _row_to_dict(row)


def list_jobs(limit: int = 50, kind: str | None = None) -> list[dict]:
    where = ""
    params: dict[str, Any] = {"lim": limit}
    if kind:
        where = "WHERE kind = :kind "
        params["kind"] = kind
    with get_engine().connect() as conn:
        rows = conn.execute(
            text(
                f"SELECT * FROM `{_jobs_table()}` {where}"
                f"ORDER BY created_at DESC LIMIT :lim"
            ),
            params,
        ).mappings().all()
    return [_row_to_dict(r) for r in rows]


def _row_to_dict(row) -> dict:
    d = dict(row)
    for k in ("created_at", "started_at", "finished_at"):
        if isinstance(d.get(k), datetime):
            d[k] = d[k].isoformat()
    for k in ("payload", "result"):
        if d.get(k) and isinstance(d[k], str):
            try:
                d[k] = json.loads(d[k])
            except json.JSONDecodeError:
                pass
    return d


def run_as_job(kind: str, payload: dict | None = None):
    """Decorator to turn a `def fn(job_id, **kwargs) -> dict` into a
    FastAPI BackgroundTasks-compatible runner.

    Usage:

        @router.post("/api/foo/compute")
        def foo_compute(background: BackgroundTasks):
            job_id = create_job("foo")
            background.add_task(_run, job_id)
            return {"job_id": job_id}

        @run_as_job("foo")
        def _run(job_id, ...):
            ...
            return {"some": "result"}
    """

    def decorator(fn: Callable):
        def wrapper(job_id: str, *args, **kwargs):
            update_job(job_id, status="running", progress=0.0)
            try:
                result = fn(job_id, *args, **kwargs)
                update_job(job_id, status="success", progress=1.0, result=result)
            except Exception as exc:  # noqa: BLE001 — we log everything
                logger.exception("Job %s (%s) failed", job_id, kind)
                update_job(
                    job_id,
                    status="error",
                    error=f"{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}",
                )

        wrapper.__wrapped__ = fn  # type: ignore[attr-defined]
        return wrapper

    return decorator
