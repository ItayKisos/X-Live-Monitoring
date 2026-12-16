"""
FastAPI admin backend for the X Monitor project.
Provides endpoints for health checks, config management, scraper control,
data browsing, log viewing, and database management.
"""

from __future__ import annotations

import asyncio
import csv
import difflib
import io
import json
import logging
import os
import re
import signal
import socket
import subprocess
import sys
import time
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("xmonitor.api")

import httpx
import yaml
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel
from sqlalchemy import MetaData, Table, BigInteger, Column, Date, DateTime, Integer, JSON, String, Text, create_engine, func, select, text
from sqlalchemy.exc import SQLAlchemyError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# Shared DB helpers live in api/db.py so both api/main.py and future routers
# can import them without circular dependencies.  The underscore-prefixed
# aliases are kept for backward compatibility with the rest of this module.
from api.db import (
    check_sql_param as _check_sql_param,
    get_engine as _get_engine,
    get_suffix as _get_suffix,
    get_table as _table,
    reflect_tables as _reflect_tables,
    reset_engine as _reset_engine,
    safe_value as _safe_value,
)
from api.deps import rate_limit, require_api_key
from api.helpers.sql import (
    union_tweets as _union_tweets_helper,
    union_tweets_user as _union_tweets_user_helper,
)

# Canonical edit-artifact classifiers live in src/scraper/change_detection.py
# and are imported here to eliminate the legacy duplicates that drifted
# over time. Any endpoint or background task that used to rely on the
# module-local ``_classify_change_category`` / ``_is_truncation_artifact``
# / ``_is_translation_artifact_api`` / ``_is_capture_artifact`` aliases
# now calls these. See docs/methodology/change-detection.md.
from src.scraper.change_detection import (
    classify_change_category as _classify_change_category,
    is_capture_artifact as _is_capture_artifact,
    is_translation_artifact as _is_translation_artifact_api,
    is_truncation_artifact as _is_truncation_artifact,
)
from src.config.config import load_config
from src.scraper.profile_schedule import daily_discovery_sql
from src.scraper.profile_schedule import table_name as _profile_schedule_table

CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"
FAST_TEST_CONFIG = PROJECT_ROOT / "config" / "config-fast-test.yaml"
LOG_PATH = PROJECT_ROOT / "logs" / "scraper.log"
MAIN_PY = PROJECT_ROOT / "main.py"
SCRAPER_PIDFILE = PROJECT_ROOT / "data" / "scraper.pid"
VENV_PYTHON = PROJECT_ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python3")
SCRAPER_WORKERS = ("hashtags", "users", "post-changes")
_SCRAPER_PROCESS_SPECS = {
    "all": (SCRAPER_PIDFILE, "scraper_stdout.log"),
    "hashtags": (PROJECT_ROOT / "data" / "hashtags_worker.pid", "hashtags_worker_stdout.log"),
    "users": (PROJECT_ROOT / "data" / "users_worker.pid", "users_worker_stdout.log"),
    "post-changes": (
        PROJECT_ROOT / "data" / "post_changes_worker.pid",
        "post_changes_worker_stdout.log",
    ),
}
_WORKER_CHROME_PORTS = {"hashtags": 9222, "users": 9223, "post-changes": 9224}

DB_URL = os.environ.get(
    "DATABASE_URL",
    "mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live",
)

ALLOWED_TWEET_TABLES = {"tweets_users_posts", "tweets_hashtags_posts"}

# CORS origins are configurable so the dashboard can run from ngrok tunnels,
# a VM hostname, or a production domain without code changes.
_default_cors = "http://localhost:3000,http://127.0.0.1:3000"
_cors_origins = [
    o.strip() for o in os.environ.get("CORS_ORIGINS", _default_cors).split(",") if o.strip()
]

app = FastAPI(title="X Monitor Admin API", version="1.0.0")

# Observability: JSON logging + request IDs + Sentry + Prometheus /metrics.
# Controlled by env vars so it stays opt-in in dev:
#   SENTRY_DSN=...            → enable Sentry error reporting
#   ENABLE_PROMETHEUS=1       → mount /metrics endpoint
#   DISABLE_JSON_LOGGING=1    → skip JSON logging (keeps plain basicConfig)
try:
    from api.observability import setup_observability as _setup_observability
    _obs_enabled = os.environ.get("DISABLE_JSON_LOGGING", "").lower() not in {"1", "true", "yes"}
    _prom_enabled = os.environ.get("ENABLE_PROMETHEUS", "").lower() in {"1", "true", "yes"}
    if _obs_enabled:
        _setup_observability(app, service="api", enable_metrics=_prom_enabled)
except Exception:
    # Never let observability wiring crash the API at startup.
    logger.warning("setup_observability failed; continuing without instrumentation", exc_info=True)

app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount extracted routers
from api.routers.candidates import router as candidates_router
from api.routers.health import router as health_router
from api.routers.jobs import router as jobs_router
from api.routers.metrics import router as metrics_router
from api.routers.network import router as network_router
from api.routers.quality import router as quality_router
app.include_router(health_router)
app.include_router(jobs_router)
app.include_router(metrics_router)
app.include_router(network_router)
app.include_router(quality_router)
app.include_router(candidates_router)

# ---------------------------------------------------------------------------
# Database setup: helpers live in api/db.py and are re-exported above.
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Scraper process tracking
# ---------------------------------------------------------------------------

_scraper_procs: dict[str, subprocess.Popen] = {}
_scraper_log_fhs: dict[str, Any] = {}


def _pidfile_is_locked(path: Path) -> bool:
    """Return whether another process holds the scraper's lifetime lock."""
    try:
        if not path.exists() or path.stat().st_size == 0:
            return False
        with path.open("r+b") as fd:
            if os.name == "nt":
                import msvcrt

                fd.seek(0)
                try:
                    msvcrt.locking(fd.fileno(), msvcrt.LK_NBLCK, 1)
                except OSError:
                    return True
                fd.seek(0)
                msvcrt.locking(fd.fileno(), msvcrt.LK_UNLCK, 1)
                return False

            import fcntl

            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    except OSError:
        return path.exists()


def _read_pidfile(path: Path) -> Optional[int]:
    try:
        value = int(path.read_text(encoding="utf-8").strip())
        return value if value > 0 else None
    except (OSError, ValueError):
        return None


def _worker_process_status(worker: str) -> tuple[bool, Optional[int]]:
    """Return one worker's state, including workers orphaned by an API reload."""
    if worker not in _SCRAPER_PROCESS_SPECS:
        raise ValueError(f"Unknown scraper worker: {worker}")
    pidfile, _stdout_name = _SCRAPER_PROCESS_SPECS[worker]
    proc = _scraper_procs.get(worker)
    if _pidfile_is_locked(pidfile):
        return True, _read_pidfile(pidfile) or (proc.pid if proc else None)
    if proc and proc.poll() is None:
        return True, proc.pid
    return False, None


def _enabled_scraper_workers() -> tuple[str, ...]:
    try:
        config = load_config(CONFIG_PATH)
    except Exception:
        logger.warning("Could not read worker configuration; no workers enabled", exc_info=True)
        return ()
    return tuple(
        worker
        for worker in SCRAPER_WORKERS
        if getattr(config, f"{worker.replace('-', '_')}_worker_enabled")
    )


def _worker_cycle_reports() -> dict[str, dict[str, Any]]:
    reports = {
        worker: {
            "last_cycle_started_at": None,
            "last_cycle_at": None,
            "last_successful_cycle_at": None,
            "last_error_at": None,
            "last_error": None,
            "throughput": {
                "window_seconds": 3600,
                "cycles": 0,
                "tweets": 0,
                "profiles": 0,
                "changes": 0,
            },
        }
        for worker in SCRAPER_WORKERS
    }
    workers_sql = "'hashtags', 'users', 'post-changes'"
    try:
        table = f"scraper_metrics_{_get_suffix()}"
        cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1)
        with _get_engine().connect() as conn:
            rows = conn.execute(
                text(
                    f"SELECT worker, MAX(started_at) AS last_cycle_started_at, "
                    f"MAX(finished_at) AS last_cycle_at, "
                    f"MAX(CASE WHEN failures = 0 THEN finished_at END) AS last_successful_cycle_at, "
                    f"COALESCE(SUM(CASE WHEN started_at >= :cutoff THEN 1 ELSE 0 END), 0) AS cycles, "
                    f"COALESCE(SUM(CASE WHEN started_at >= :cutoff THEN tweets_fetched ELSE 0 END), 0) AS tweets, "
                    f"COALESCE(SUM(CASE WHEN started_at >= :cutoff THEN profiles_fetched ELSE 0 END), 0) AS profiles, "
                    f"COALESCE(SUM(CASE WHEN started_at >= :cutoff THEN changes_detected ELSE 0 END), 0) AS changes "
                    f"FROM `{table}` WHERE worker IN ({workers_sql}) GROUP BY worker"
                ),
                {"cutoff": cutoff},
            ).mappings().all()
            for row in rows:
                report = reports.get(row["worker"])
                if report is None:
                    continue
                report["last_cycle_started_at"] = row["last_cycle_started_at"]
                report["last_cycle_at"] = row["last_cycle_at"]
                report["last_successful_cycle_at"] = row["last_successful_cycle_at"]
                report["throughput"].update(
                    cycles=int(row["cycles"] or 0),
                    tweets=int(row["tweets"] or 0),
                    profiles=int(row["profiles"] or 0),
                    changes=int(row["changes"] or 0),
                )

            errors = conn.execute(
                text(
                    f"SELECT metrics.worker, metrics.finished_at, metrics.notes "
                    f"FROM `{table}` metrics JOIN ("
                    f"SELECT worker, MAX(id) AS id FROM `{table}` "
                    f"WHERE failures > 0 AND worker IN ({workers_sql}) GROUP BY worker"
                    f") latest ON latest.id = metrics.id"
                )
            ).mappings().all()
            for row in errors:
                report = reports.get(row["worker"])
                if report is not None:
                    report["last_error_at"] = row["finished_at"]
                    report["last_error"] = row["notes"] or "cycle failed"
    except Exception:
        logger.debug("Worker metrics unavailable", exc_info=True)
    return reports


def _worker_coverages() -> dict[str, dict[str, Any]]:
    coverages: dict[str, dict[str, Any]] = {}
    try:
        from src.scraper.profile_schedule import coverage

        coverages["users"] = coverage(_get_engine(), _get_suffix())
    except Exception:
        logger.debug("User worker coverage unavailable", exc_info=True)
    try:
        from src.scraper.post_check_schedule import coverage

        coverages["post-changes"] = coverage(_get_engine(), _get_suffix())
    except Exception:
        logger.debug("Post-change worker coverage unavailable", exc_info=True)
    return coverages


def _chrome_reachable(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.2):
            return True
    except OSError:
        return False


def _iso_utc(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat()


def _scraper_worker_statuses() -> dict[str, dict[str, Any]]:
    try:
        config = load_config(CONFIG_PATH)
        enabled = {
            worker
            for worker in SCRAPER_WORKERS
            if getattr(config, f"{worker.replace('-', '_')}_worker_enabled")
        }
    except Exception:
        logger.warning("Could not read worker configuration", exc_info=True)
        config = None
        enabled = set()
    reports = _worker_cycle_reports()
    coverages = _worker_coverages()
    configured_host = (
        config.chrome_debug_address.partition(":")[0] if config is not None else "127.0.0.1"
    ) or "127.0.0.1"
    statuses: dict[str, dict[str, Any]] = {}
    for worker in SCRAPER_WORKERS:
        running, pid = _worker_process_status(worker)
        proc = _scraper_procs.get(worker)
        tracked = bool(proc and proc.poll() is None and (pid is None or proc.pid == pid))
        prefix = worker.replace("-", "_")
        configured_interval = (
            getattr(config, f"{prefix}_worker_interval_seconds") if config is not None else None
        )
        default_interval = config.monitor_interval_seconds if config is not None else 60
        interval = max(
            30,
            configured_interval if configured_interval is not None else default_interval,
        )
        coverage = coverages.get(worker, {})
        throughput = dict(reports[worker]["throughput"])
        if worker == "users":
            throughput["subjects_attempted_24h"] = int(coverage.get("attempted_24h", 0))
            throughput["subjects_per_hour"] = float(coverage.get("actual_rate", 0.0))
            batch_policy = {
                "mode": "daily_dynamic",
                "size": None,
            }
            if config is not None and coverage.get("eligible") is not None:
                from src.scraper.profile_schedule import batch_size

                batch_policy["size"] = batch_size(int(coverage["eligible"]), interval)
        elif worker == "post-changes":
            throughput["successful_checks"] = int(coverage.get("successful_last_hour", 0))
            batch_policy = {
                "mode": "fixed",
                "size": config.max_post_checks_per_cycle if config is not None else None,
            }
        else:
            batch_policy = {
                "mode": "rotating",
                "size": config.hashtag_batch_size if config is not None else None,
            }
        last_cycle_at = reports[worker]["last_cycle_at"]
        last_cycle_started_at = reports[worker]["last_cycle_started_at"]
        port = _WORKER_CHROME_PORTS[worker]
        available = worker != "post-changes" or bool(config and config.db.enabled)
        status: dict[str, Any] = {
            "available": available,
            "enabled": worker in enabled,
            "running": running,
            "last_cycle_at": _iso_utc(last_cycle_at),
            "last_successful_cycle_at": _iso_utc(
                reports[worker]["last_successful_cycle_at"]
            ),
            "last_error_at": _iso_utc(reports[worker]["last_error_at"]),
            "last_error": reports[worker]["last_error"],
            "throughput": throughput,
            "backlog": (
                int(coverage["backlog"])
                if coverage.get("backlog") is not None
                else len(config.hashtags) if worker == "hashtags" and config is not None
                else None
            ),
            "next_due_at": _iso_utc(
                last_cycle_started_at + timedelta(seconds=interval)
                if last_cycle_started_at
                else None
            ),
            "interval_seconds": interval,
            "batch_policy": batch_policy,
            "chrome_debug_address": f"{configured_host}:{port}",
            "chrome_reachable": _chrome_reachable(configured_host, port),
            "log_name": f"{prefix}_worker.log",
            "stdout_log_name": _SCRAPER_PROCESS_SPECS[worker][1],
        }
        if not available:
            status["unavailable_reason"] = "Database persistence is disabled"
        if pid is not None:
            status["pid"] = pid
        if running and not tracked:
            status["external"] = True
        if proc and proc.poll() is not None:
            status["last_exit_code"] = proc.returncode
        statuses[worker] = status
    return statuses


def _scraper_process_status() -> tuple[bool, Optional[int]]:
    """Return aggregate state for the backward-compatible scraper endpoint."""
    legacy_running, legacy_pid = _worker_process_status("all")
    if legacy_running:
        return True, legacy_pid

    enabled = _enabled_scraper_workers()
    if not enabled:
        return False, None
    states = [_worker_process_status(worker) for worker in enabled]
    if not all(running for running, _pid in states):
        return False, None
    pids = [pid for _running, pid in states if pid is not None]
    return True, pids[0] if len(pids) == 1 else None


def _any_scraper_process_running() -> bool:
    return any(
        _worker_process_status(worker)[0]
        for worker in ("all", *SCRAPER_WORKERS)
    )


def _close_scraper_log(worker: str = "all") -> None:
    fh = _scraper_log_fhs.pop(worker, None)
    if fh is not None:
        try:
            fh.close()
        except Exception:
            logger.warning("Could not close %s worker stdout log", worker, exc_info=True)


def _spawn_scraper(worker: str, config_path: Path = CONFIG_PATH) -> subprocess.Popen:
    _close_scraper_log(worker)
    python = str(VENV_PYTHON) if VENV_PYTHON.exists() else sys.executable
    LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    _pidfile, stdout_name = _SCRAPER_PROCESS_SPECS[worker]
    log_fh = open(LOG_PATH.parent / stdout_name, "a", encoding="utf-8")
    command = [python, "-u", str(MAIN_PY), "--config", str(config_path)]
    if worker != "all":
        command.extend(["--worker", worker])
    kwargs = (
        {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        if os.name == "nt"
        else {}
    )
    try:
        proc = subprocess.Popen(
            command,
            cwd=str(PROJECT_ROOT),
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            **kwargs,
        )
    except Exception:
        log_fh.close()
        raise
    _scraper_log_fhs[worker] = log_fh
    _scraper_procs[worker] = proc
    return proc


def _start_scraper_worker(worker: str) -> dict[str, Any]:
    if worker not in SCRAPER_WORKERS:
        raise HTTPException(status_code=404, detail=f"Unknown scraper worker: {worker}")
    if worker not in _enabled_scraper_workers():
        return {"status": "disabled", "worker": worker}
    legacy_running, _legacy_pid = _worker_process_status("all")
    if legacy_running:
        raise HTTPException(
            status_code=409,
            detail="The legacy combined scraper is running; stop it before starting workers",
        )
    running, pid = _worker_process_status(worker)
    if running:
        return {"status": "already_running", "worker": worker, "pid": pid}
    proc = _spawn_scraper(worker)
    return {"status": "started", "worker": worker, "pid": proc.pid}


def _stop_scraper_worker(worker: str) -> dict[str, Any]:
    if worker not in _SCRAPER_PROCESS_SPECS:
        raise HTTPException(status_code=404, detail=f"Unknown scraper worker: {worker}")
    running, pid = _worker_process_status(worker)
    proc = _scraper_procs.get(worker)
    if not running:
        _close_scraper_log(worker)
        _scraper_procs.pop(worker, None)
        return {"status": "already_stopped", "worker": worker}

    pidfile, _stdout_name = _SCRAPER_PROCESS_SPECS[worker]
    try:
        if proc and proc.poll() is None and (pid is None or proc.pid == pid):
            graceful_signal = signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT
            proc.send_signal(graceful_signal)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        elif pid is not None:
            graceful_signal = signal.SIGTERM if os.name == "nt" else signal.SIGINT
            try:
                os.kill(pid, graceful_signal)
            except ProcessLookupError:
                pass
            except (OSError, ValueError):
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            deadline = time.monotonic() + 10
            while _pidfile_is_locked(pidfile) and time.monotonic() < deadline:
                time.sleep(0.1)
            if _pidfile_is_locked(pidfile):
                os.kill(pid, signal.SIGTERM if os.name == "nt" else signal.SIGKILL)
                deadline = time.monotonic() + 5
                while _pidfile_is_locked(pidfile) and time.monotonic() < deadline:
                    time.sleep(0.1)
                if _pidfile_is_locked(pidfile):
                    raise HTTPException(
                        status_code=500,
                        detail=f"{worker} worker did not stop",
                    )
        else:
            raise HTTPException(status_code=500, detail=f"Cannot determine {worker} worker PID")
    finally:
        _close_scraper_log(worker)
        _scraper_procs.pop(worker, None)
    return {"status": "stopped", "worker": worker, "pid": pid}


def _force_stop_scraper() -> dict[str, Any]:
    """Idempotently stop legacy and dedicated scraper processes."""
    return {"workers": _stop_all_scraper_workers()}


def _stop_all_scraper_workers() -> dict[str, dict[str, Any]]:
    results: dict[str, dict[str, Any]] = {}
    for worker in ("all", *SCRAPER_WORKERS):
        try:
            results[worker] = _stop_scraper_worker(worker)
        except Exception as exc:
            logger.warning("Failed to stop %s worker", worker, exc_info=True)
            results[worker] = {"status": "error", "worker": worker, "detail": str(exc)}
    return results


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------

class ConfigBody(BaseModel):
    content: str


class PaginatedResponse(BaseModel):
    data: list[dict[str, Any]]
    total: int
    page: int
    per_page: int


# ═══════════════════════════════════════════════════════════════════════════
# HEALTH  → moved to api/routers/health.py
# ═══════════════════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════════════════
# CONFIG
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/config")
def get_config():
    if not CONFIG_PATH.exists():
        raise HTTPException(status_code=404, detail="config.yaml not found")
    content = CONFIG_PATH.read_text(encoding="utf-8")
    try:
        parsed = yaml.safe_load(content) or {}
    except yaml.YAMLError as e:
        parsed = {"_parse_error": str(e)}
    return {"content": content, "parsed": parsed}


@app.put("/api/config")
def update_config(body: ConfigBody):
    try:
        parsed = yaml.safe_load(body.content)
        if not isinstance(parsed, dict):
            raise ValueError("Config must be a YAML mapping")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid YAML: {e}")

    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(body.content, encoding="utf-8")

    _reset_engine()

    return {"status": "saved", "parsed": parsed}


# ═══════════════════════════════════════════════════════════════════════════
# SETUP / ORCHESTRATION
# ═══════════════════════════════════════════════════════════════════════════

def _is_mysql_running() -> bool:
    try:
        eng = _get_engine()
        with eng.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


def _is_chrome_running() -> bool:
    import socket
    try:
        s = socket.create_connection(("127.0.0.1", 9222), timeout=2)
        s.close()
        return True
    except Exception:
        return False


@app.post("/api/setup/mysql")
def setup_mysql():
    if _is_mysql_running():
        return {"status": "already_running", "detail": "MySQL is already reachable"}

    compose_cmd = None
    for cmd in ["docker compose", "docker-compose"]:
        if subprocess.run(cmd.split() + ["version"], capture_output=True).returncode == 0:
            compose_cmd = cmd
            break
    if not compose_cmd:
        raise HTTPException(status_code=500, detail="Docker Compose not found on this system")

    proc = subprocess.run(
        compose_cmd.split() + ["up", "-d", "mysql", "adminer"],
        cwd=str(PROJECT_ROOT),
        capture_output=True, text=True, timeout=60,
    )
    if proc.returncode != 0:
        raise HTTPException(status_code=500, detail=f"docker compose failed: {proc.stderr[:500]}")

    for _ in range(15):
        time.sleep(2)
        if _is_mysql_running():
            return {"status": "started", "detail": "MySQL + Adminer are now running"}

    return {"status": "started_slow", "detail": "Docker containers started, but MySQL not yet reachable. Wait a few seconds and refresh."}


@app.post("/api/setup/start-all")
def setup_start_all(force: bool = Query(False, description="Stop any running scraper and start a fresh session. Data is never deleted.")):
    results: dict[str, Any] = {}

    # Step 0 (force only): stop the current scraper session, including any
    # stray processes from a previous API run. No data is touched — only
    # the running scraper subprocess is signalled and replaced.
    if force:
        results["stopped"] = _force_stop_scraper()

    # Step 1: MySQL
    if _is_mysql_running():
        results["mysql"] = {"status": "already_running"}
    else:
        try:
            r = setup_mysql()
            results["mysql"] = r
        except HTTPException as e:
            results["mysql"] = {"status": "error", "detail": e.detail}

    # Step 2: Chrome
    if _is_chrome_running():
        results["chrome"] = {"status": "already_running"}
    else:
        try:
            r = chrome_start()
            results["chrome"] = r
        except HTTPException as e:
            results["chrome"] = {"status": "error", "detail": e.detail}

    # Step 3: report the separately managed ID worker, then start every
    # enabled scraper worker that is not already running.
    from api.routers.health import _check_identity_worker

    results["identity_worker"] = _check_identity_worker()
    try:
        results["scraper"] = scraper_start()
    except HTTPException as e:
        results["scraper"] = {"status": "error", "detail": e.detail}

    return {"status": "ok", "forced": force, "steps": results}


# ═══════════════════════════════════════════════════════════════════════════
# STRUCTURED CONFIG
# ═══════════════════════════════════════════════════════════════════════════

class StructuredConfig(BaseModel):
    users: list[str] = []
    hashtags: list[str] = []
    profile_users: list[str] = []
    hashtag_taxonomy: dict[str, Any] = {}
    taxonomy_version: str | None = None
    settings: dict[str, Any] = {}


@app.get("/api/config/structured")
def get_config_structured():
    if not CONFIG_PATH.exists():
        return StructuredConfig().model_dump()
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}
    db_cfg = cfg.get("db", {}) or {}
    db_enabled = bool(db_cfg.get("enabled", False))
    legacy_interval = cfg.get("monitor_interval_seconds", 180)

    def worker_interval(key: str):
        value = cfg.get(key)
        return legacy_interval if value is None else value

    return {
        "users": cfg.get("users", []) or [],
        "hashtags": cfg.get("hashtags", []) or [],
        "profile_users": cfg.get("profile_users", []) or [],
        "hashtag_taxonomy": cfg.get("hashtag_taxonomy", {}),
        "taxonomy_version": cfg.get("taxonomy_version"),
        "settings": {
            "max_tweets_per_query": cfg.get("max_tweets_per_query", 50),
            "hashtag_batch_size": cfg.get("hashtag_batch_size", 3),
            "monitor_interval_seconds": legacy_interval,
            "hashtags_worker_enabled": cfg.get("hashtags_worker_enabled", True),
            "hashtags_worker_interval_seconds": worker_interval(
                "hashtags_worker_interval_seconds"
            ),
            "users_worker_enabled": cfg.get("users_worker_enabled", True),
            "users_worker_interval_seconds": worker_interval("users_worker_interval_seconds"),
            # Preserve the user's enable preference while DB availability is
            # reported separately by the worker-status endpoint.
            "post_changes_worker_enabled": bool(
                cfg.get("post_changes_worker_enabled", True)
            ),
            "post_changes_worker_interval_seconds": worker_interval(
                "post_changes_worker_interval_seconds"
            ),
            "change_check_first_days": cfg.get("change_check_first_days", 1),
            "change_check_early_days": cfg.get("change_check_early_days", 7),
            "change_check_late_days": cfg.get("change_check_late_days", 30),
            "scrape_user_posts": cfg.get("scrape_user_posts", True),
            "scrape_hashtag_posts": cfg.get("scrape_hashtag_posts", True),
            "scrape_user_reposts": cfg.get("scrape_user_reposts", True),
            "user_reposts_max_tweets": cfg.get("user_reposts_max_tweets", 30),
            "max_comments_per_post": cfg.get("max_comments_per_post", 500),
            "max_post_checks_per_cycle": cfg.get("max_post_checks_per_cycle", 20),
            "parallel_tabs": cfg.get("parallel_tabs", 3),
            "db_enabled": db_enabled,
        },
    }


@app.get("/api/config/monitored-users")
def get_monitored_users():
    """Read the scraper's current cohort without adding it to the static config."""
    try:
        with _get_engine().connect() as conn:
            users = conn.execute(text(
                f"SELECT username FROM `{_profile_schedule_table(_get_suffix())}` "
                "WHERE eligible = 1 ORDER BY username"
            )).scalars().all()
        return {"users": users}
    except SQLAlchemyError:
        logger.warning("Monitoring queue unavailable", exc_info=True)
        raise HTTPException(status_code=503, detail="Monitoring queue unavailable. Check the database and users worker.")


@app.put("/api/config/structured")
def update_config_structured(body: StructuredConfig):
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
    else:
        cfg = {}

    cfg["users"] = body.users
    cfg["hashtags"] = body.hashtags
    cfg["profile_users"] = body.profile_users

    db_enabled = body.settings.pop("db_enabled", None)
    for key, val in body.settings.items():
        cfg[key] = val

    if "output_dir" not in cfg:
        cfg["output_dir"] = "data/raw"
    if "chrome_debug_address" not in cfg:
        cfg["chrome_debug_address"] = "127.0.0.1:9222"
    if "db" not in cfg:
        cfg["db"] = {"enabled": True, "url": "mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live", "table_suffix": "live"}
    if db_enabled is not None:
        cfg["db"]["enabled"] = db_enabled

    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        yaml.dump(cfg, f, default_flow_style=False, allow_unicode=True, sort_keys=False)

    _reset_engine()

    return {"status": "saved"}


# ═══════════════════════════════════════════════════════════════════════════
# CHROME CONTROL
# ═══════════════════════════════════════════════════════════════════════════

@app.post("/api/chrome/start")
def chrome_start():
    import socket
    try:
        s = socket.create_connection(("127.0.0.1", 9222), timeout=2)
        s.close()
        return {"status": "already_running", "detail": "Chrome is already running on port 9222"}
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)

    start_script = PROJECT_ROOT / "start_chrome.sh"
    if start_script.exists():
        subprocess.Popen(["bash", str(start_script)], cwd=str(PROJECT_ROOT))
        return {"status": "started", "detail": "Chrome launch initiated via start_chrome.sh"}

    import shutil
    _MAC = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
    chrome = (
        shutil.which("google-chrome-stable")
        or shutil.which("google-chrome")
        or shutil.which("chromium-browser")
        or (_MAC if os.path.exists(_MAC) else None)
        or "google-chrome"
    )

    try:
        subprocess.Popen(
            [chrome, "--remote-debugging-port=9222",
             f"--user-data-dir={Path.home()}/chrome-selenium-profile",
             "--disable-features=Translate",
             "--new-window", "https://x.com"],
        )
        return {"status": "started", "detail": "Chrome launched with remote debugging on port 9222"}
    except FileNotFoundError:
        raise HTTPException(status_code=500, detail="Chrome not found on this system")


# ═══════════════════════════════════════════════════════════════════════════
# SCRAPER CONTROL
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/scraper/status")
def scraper_status():
    running, pid = _scraper_process_status()
    if running:
        return {"running": True, **({"pid": pid} if pid is not None else {"external": True})}
    exit_codes = [
        proc.returncode
        for proc in _scraper_procs.values()
        if proc.poll() is not None and proc.returncode is not None
    ]
    code = exit_codes[-1] if exit_codes else None
    return {"running": False, "last_exit_code": code}


@app.get("/api/scraper/workers")
def scraper_workers_status():
    return {"workers": _scraper_worker_statuses()}


@app.get("/api/scraper/workers/{worker}/status")
def scraper_worker_status(worker: str):
    if worker not in SCRAPER_WORKERS:
        raise HTTPException(status_code=404, detail=f"Unknown scraper worker: {worker}")
    return _scraper_worker_statuses()[worker]


@app.post("/api/scraper/workers/{worker}/start")
def scraper_worker_start(worker: str):
    return _start_scraper_worker(worker)


@app.post("/api/scraper/workers/{worker}/stop")
def scraper_worker_stop(worker: str):
    return _stop_scraper_worker(worker)


@app.post("/api/scraper/workers/{worker}/restart")
def scraper_worker_restart(worker: str):
    if worker not in SCRAPER_WORKERS:
        raise HTTPException(status_code=404, detail=f"Unknown scraper worker: {worker}")
    _stop_scraper_worker(worker)
    return _start_scraper_worker(worker)


@app.post("/api/scraper/start")
def scraper_start():
    legacy_running, legacy_pid = _worker_process_status("all")
    if legacy_running:
        return {"status": "already_running", "legacy": True, "pid": legacy_pid}

    workers: dict[str, dict[str, Any]] = {}
    for worker in _enabled_scraper_workers():
        try:
            workers[worker] = _start_scraper_worker(worker)
        except Exception as exc:
            logger.warning("Failed to start %s worker", worker, exc_info=True)
            detail = exc.detail if isinstance(exc, HTTPException) else str(exc)
            workers[worker] = {"status": "error", "worker": worker, "detail": detail}
    states = {result["status"] for result in workers.values()}
    if "error" in states:
        status = "partial" if states & {"started", "already_running"} else "error"
    elif "started" in states:
        status = "started"
    else:
        status = "already_running" if states == {"already_running"} else "disabled"
    return {"status": status, "workers": workers}


@app.post("/api/scraper/stop")
def scraper_stop():
    results = _stop_all_scraper_workers()
    stopped = any(result["status"] == "stopped" for result in results.values())
    errors = any(result["status"] == "error" for result in results.values())
    if errors:
        status = "partial" if stopped else "error"
    else:
        status = "stopped" if stopped else "already_stopped"
    return {"status": status, "workers": results}


@app.post("/api/scraper/restart")
def scraper_restart():
    scraper_stop()
    return scraper_start()


@app.post("/api/scraper/quick-test")
def scraper_quick_test():
    """Run a single scrape cycle using the fast-test config (populates all tables)."""
    if _any_scraper_process_running():
        raise HTTPException(status_code=409, detail="Scraper is already running")

    if not FAST_TEST_CONFIG.exists():
        raise HTTPException(status_code=404, detail="config-fast-test.yaml not found")

    proc = _spawn_scraper("all", FAST_TEST_CONFIG)
    return {"status": "started", "pid": proc.pid, "config": "config-fast-test.yaml"}


# ═══════════════════════════════════════════════════════════════════════════
# DATA BROWSING
# ═══════════════════════════════════════════════════════════════════════════

def _paginated_query(
    table_name: str,
    page: int = 1,
    per_page: int = 50,
    order_col: str | None = None,
    order_dir: str = "desc",
    filters: dict[str, Any] | None = None,
    search_col: str | None = None,
    search_text: str | None = None,
    extra_where: Any = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    date_col: str = "publication_date",
) -> dict:
    tbl = _table(table_name)
    eng = _get_engine()
    stmt = select(tbl)

    if filters:
        for col, val in filters.items():
            if val is not None and hasattr(tbl.c, col):
                stmt = stmt.where(tbl.c[col] == val)

    if search_text and search_col and hasattr(tbl.c, search_col):
        stmt = stmt.where(tbl.c[search_col].like(f"%{search_text}%"))

    if extra_where is not None:
        stmt = stmt.where(extra_where)

    if date_col and hasattr(tbl.c, date_col):
        dt_from = _parse_date_param(date_from)
        if dt_from is not None:
            stmt = stmt.where(tbl.c[date_col] >= dt_from)
        dt_to = _parse_date_param(date_to)
        if dt_to is not None:
            end = dt_to.replace(hour=23, minute=59, second=59, microsecond=999999)
            stmt = stmt.where(tbl.c[date_col] <= end)

    count_stmt = select(func.count()).select_from(stmt.subquery())

    if order_col and hasattr(tbl.c, order_col):
        col = tbl.c[order_col]
        stmt = stmt.order_by(col.desc() if order_dir == "desc" else col.asc())

    stmt = stmt.limit(per_page).offset((page - 1) * per_page)

    with eng.connect() as conn:
        total = conn.execute(count_stmt).scalar() or 0
        rows = conn.execute(stmt).mappings().all()

    data = []
    for row in rows:
        data.append({k: _safe_value(v) for k, v in row.items()})

    return {"data": data, "total": total, "page": page, "per_page": per_page}


@app.get("/api/tweets")
def get_tweets(
    table: str = Query("tweets_users_posts", description="Table base name without suffix, or 'all' for both"),
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
    username: Optional[str] = None,
    target: Optional[str] = None,
    hashtag: Optional[str] = None,
    tweet_id: Optional[str] = None,
    search: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    order_by: str = "publication_date",
    order_dir: str = "desc",
):
    suffix = _get_suffix()

    if table == "all":
        return _get_tweets_combined(
            suffix, page, per_page, username, target, hashtag,
            tweet_id, search, date_from, date_to, order_by, order_dir,
        )

    if table not in ALLOWED_TWEET_TABLES:
        raise HTTPException(status_code=400, detail=f"Invalid table. Allowed: {', '.join(sorted(ALLOWED_TWEET_TABLES))}")
    table_name = f"{table}_{suffix}"
    filters = {}
    if username:
        filters["username"] = username
    if target:
        filters["target"] = target
    if tweet_id:
        filters["id"] = tweet_id
    extra_where = None
    if hashtag:
        tag = hashtag if hashtag.startswith("#") else f"#{hashtag}"
        extra_where = text(f"JSON_CONTAINS(LOWER(hashtags), LOWER(:tag))")
        extra_where = extra_where.bindparams(tag=f'"{tag}"')
    return _paginated_query(
        table_name, page, per_page, order_by, order_dir,
        filters=filters, search_col="text", search_text=search,
        extra_where=extra_where,
        date_from=date_from, date_to=date_to,
    )


def _get_tweets_combined(
    suffix: str, page: int, per_page: int,
    username: Optional[str], target: Optional[str], hashtag: Optional[str],
    tweet_id: Optional[str], search: Optional[str],
    date_from: Optional[str], date_to: Optional[str],
    order_by: str, order_dir: str,
):
    """Query both tweet tables via UNION ALL, deduplicating by tweet id."""
    eng = _get_engine()
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"

    where_parts: list[str] = []
    params: dict = {}
    if username:
        where_parts.append("username = :username")
        params["username"] = username
    if target:
        where_parts.append("target = :target")
        params["target"] = target
    if tweet_id:
        where_parts.append("id = :tweet_id")
        params["tweet_id"] = tweet_id
    if search:
        where_parts.append("text LIKE :search")
        params["search"] = f"%{search}%"
    if date_from:
        dt = _parse_date_param(date_from)
        if dt:
            where_parts.append("publication_date >= :dt_from")
            params["dt_from"] = dt
    if date_to:
        dt = _parse_date_param(date_to)
        if dt:
            params["dt_to"] = dt.replace(hour=23, minute=59, second=59)
            where_parts.append("publication_date <= :dt_to")

    ht_clause_u = ""
    ht_clause_h = ""
    if hashtag:
        tag = hashtag if hashtag.startswith("#") else f"#{hashtag}"
        ht_clause_u = " AND JSON_CONTAINS(LOWER(hashtags), LOWER(:ht_tag))"
        ht_clause_h = " AND JSON_CONTAINS(LOWER(hashtags), LOWER(:ht_tag))"
        params["ht_tag"] = f'"{tag}"'

    where_sql = (" AND ".join(where_parts)) if where_parts else "1=1"

    direction = "DESC" if order_dir == "desc" else "ASC"
    safe_order = order_by if order_by in ("publication_date", "created_at", "likes", "retweets", "views", "replies") else "publication_date"

    cte_prefix = (
        f"WITH combined AS ("
        f"  SELECT *, 'user' as _source FROM `{u_tbl}` WHERE {where_sql}{ht_clause_u} "
        f"  UNION ALL "
        f"  SELECT *, 'hashtag' as _source FROM `{h_tbl}` WHERE {where_sql}{ht_clause_h}"
        f"), deduped AS ("
        f"  SELECT t.* FROM combined t "
        f"  INNER JOIN ("
        f"    SELECT id, MIN(_source) as _src FROM combined GROUP BY id"
        f"  ) keep ON t.id = keep.id AND t._source = keep._src"
        f")"
    )

    count_sql = f"{cte_prefix} SELECT COUNT(*) FROM deduped"
    data_sql = f"{cte_prefix} SELECT * FROM deduped ORDER BY {safe_order} {direction} LIMIT :lim OFFSET :off"

    params["lim"] = per_page
    params["off"] = (page - 1) * per_page

    with eng.connect() as conn:
        total = conn.execute(text(count_sql), params).scalar() or 0
        rows = conn.execute(text(data_sql), params).mappings().all()

    data = []
    for row in rows:
        data.append({k: _safe_value(v) for k, v in row.items() if k != "_source"})

    return {"data": data, "total": total, "page": page, "per_page": per_page}


@app.get("/api/tweets/by-date")
def get_tweets_by_date(
    date: str = Query(..., description="Date in YYYY-MM-DD format"),
    date_to: Optional[str] = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    emotion: Optional[str] = None,
    sentiment_min: Optional[float] = None,
    sentiment_max: Optional[float] = None,
    day_of_week: Optional[int] = Query(None, ge=0, le=6, description="0=Mon..6=Sun"),
    hour: Optional[int] = Query(None, ge=0, le=23),
    hate_category: Optional[str] = Query(None, description="Filter by hate speech: hateful, targeted, or aggressive (> 0.5)"),
    sentiment_label: Optional[str] = Query(None, description="Filter by sentiment label: positive, neutral, or negative"),
):
    """Return tweets from a specific date (or range) ordered by engagement, with sentiment data."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    _check_sql_param(emotion, "emotion")
    _check_sql_param(sentiment_label, "sentiment_label")
    _check_sql_param(hate_category, "hate_category")
    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    sent_tbl = f"tweet_sentiment_{suffix}"

    include_users = source != "hashtags"
    include_hashtags = source != "users"

    user_filter = f" AND t.username = '{username}'" if username else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER(t.hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""
    ht_filter = f" AND t.target = '{hashtag}'" if hashtag else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)
    if domain_json:
        ht_filter_json += domain_json.replace("JSON_CONTAINS", "JSON_CONTAINS")
        ht_filter += domain_target

    if date_to:
        date_clause = f"DATE(t.publication_date) >= '{date}' AND DATE(t.publication_date) <= '{date_to}'"
    else:
        date_clause = f"DATE(t.publication_date) = '{date}'"

    sentiment_filter = ""
    if emotion:
        sentiment_filter += f" AND s.dominant_emotion = '{emotion}'"
    if sentiment_min is not None:
        sentiment_filter += f" AND s.compound_score >= {float(sentiment_min)}"
    if sentiment_max is not None:
        sentiment_filter += f" AND s.compound_score <= {float(sentiment_max)}"
    if hate_category in ("hateful", "targeted", "aggressive"):
        sentiment_filter += f" AND s.{hate_category} > 0.5"
    if sentiment_label in ("positive", "neutral", "negative"):
        sentiment_filter += f" AND s.label = '{sentiment_label}'"

    time_filter = ""
    if day_of_week is not None:
        mysql_dow = ((day_of_week + 1) % 7) + 1  # Mon=0 -> MySQL DAYOFWEEK 2, Sun=6 -> 1
        time_filter += f" AND DAYOFWEEK(t.publication_date) = {mysql_dow}"
    if hour is not None:
        time_filter += f" AND HOUR(t.publication_date) = {int(hour)}"

    join_type = "JOIN" if (emotion or sentiment_min is not None or sentiment_max is not None or hate_category or sentiment_label) else "LEFT JOIN"

    parts = []
    if include_users:
        parts.append(
            f"SELECT t.id, t.text, t.username, t.url, t.publication_date, "
            f"  t.likes, t.retweets, t.views, t.replies, t.hashtags, 'user' as src, "
            f"  s.compound_score, s.label as sent_label, s.dominant_emotion, "
            f"  s.joy, s.sadness, s.anger, s.surprise, s.disgust, s.fear, s.hateful "
            f"FROM `{tweets_tbl}` t "
            f"{join_type} `{sent_tbl}` s ON t.id = s.tweet_id "
            f"WHERE {date_clause}{user_filter}{ht_filter_json}{sentiment_filter}{time_filter}"
        )
    if include_hashtags:
        parts.append(
            f"SELECT t.id, t.text, t.username, t.url, t.publication_date, "
            f"  t.likes, t.retweets, t.views, t.replies, t.hashtags, 'hashtag' as src, "
            f"  s.compound_score, s.label as sent_label, s.dominant_emotion, "
            f"  s.joy, s.sadness, s.anger, s.surprise, s.disgust, s.fear, s.hateful "
            f"FROM `{hashtags_tbl}` t "
            f"{join_type} `{sent_tbl}` s ON t.id = s.tweet_id "
            f"WHERE {date_clause}{user_filter}{ht_filter}{sentiment_filter}{time_filter}"
        )

    if not parts:
        return {"data": [], "total": 0, "date": date}

    # Deduplicate by tweet id when both legs are present so the same tweet
    # (which can appear in both tweets_users_posts and tweets_hashtags_posts)
    # is not double-counted in the total or returned twice. The user-table
    # leg always wins on collision; the hashtag leg adds a NOT EXISTS clause
    # so duplicates are silently dropped.
    if len(parts) == 1:
        union_sql = parts[0]
    else:
        ht_dedup = (
            f" AND NOT EXISTS "
            f"(SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = t.id)"
        )
        # Append the NOT EXISTS clause to the hashtag leg's existing WHERE.
        union_sql = f"{parts[0]} UNION ALL {parts[1]}{ht_dedup}"

    try:
        with eng.connect() as conn:
            count_row = conn.execute(text(f"SELECT COUNT(*) FROM ({union_sql}) combined")).scalar() or 0

            rows = conn.execute(text(
                f"SELECT * FROM ({union_sql}) combined "
                f"ORDER BY (COALESCE(likes,0) + COALESCE(retweets,0) + COALESCE(views,0)) DESC "
                f"LIMIT :lim OFFSET :off"
            ), {"lim": limit, "off": offset}).fetchall()

            data = []
            for r in rows:
                data.append({
                    "id": str(r[0]) if isinstance(r[0], int) and r[0] > _JS_MAX_SAFE_INT else r[0],
                    "text": r[1],
                    "username": r[2],
                    "url": r[3],
                    "publication_date": r[4].isoformat() if r[4] else None,
                    "likes": r[5],
                    "retweets": r[6],
                    "views": r[7],
                    "replies": r[8],
                    "hashtags": r[9],
                    "source": r[10],
                    "compound_score": round(float(r[11]), 4) if r[11] is not None else None,
                    "sentiment_label": r[12],
                    "dominant_emotion": r[13],
                    "joy": round(float(r[14]), 4) if r[14] is not None else None,
                    "sadness": round(float(r[15]), 4) if r[15] is not None else None,
                    "anger": round(float(r[16]), 4) if r[16] is not None else None,
                    "surprise": round(float(r[17]), 4) if r[17] is not None else None,
                    "disgust": round(float(r[18]), 4) if r[18] is not None else None,
                    "fear": round(float(r[19]), 4) if r[19] is not None else None,
                    "hateful": round(float(r[20]), 4) if r[20] is not None else None,
                })

            return {"data": data, "total": count_row, "date": date}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


@app.get("/api/tweets/{tweet_id}")
def get_tweet(tweet_id: int):
    """Fetch a single tweet by id, checking both tweet tables.

    A tweet can live in `tweets_users_posts_*` (from a user timeline) or
    in `tweets_hashtags_posts_*` (from a hashtag search) — or both. We try
    the user table first (canonical row) and fall back to the hashtag table
    so hashtag-only tweets aren't reported as 404.
    """
    suffix = _get_suffix()
    eng = _get_engine()
    user_tbl = _table(f"tweets_users_posts_{suffix}")
    with eng.connect() as conn:
        row = conn.execute(select(user_tbl).where(user_tbl.c.id == tweet_id)).mappings().first()
        if not row:
            ht_tbl = _table(f"tweets_hashtags_posts_{suffix}")
            row = conn.execute(select(ht_tbl).where(ht_tbl.c.id == tweet_id)).mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Tweet not found")
    return {k: _safe_value(v) for k, v in row.items()}


# ---------------------------------------------------------------------------
# Thread & Conversation Tracking
# ---------------------------------------------------------------------------

def _threads_union_cte(suffix: str, where_extra: str = "", params: dict | None = None) -> tuple[str, dict]:
    """Build a CTE that unions both tweet tables and deduplicates by id.

    Canonical project rule (see AGENTS.md): when a tweet exists in both
    tables, the **user-table** copy wins. Since 'hashtag' > 'user'
    lexicographically, ``MIN(_src)`` selects the user-table row.
    """
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    p = dict(params or {})
    cte = (
        f"WITH combined AS ("
        f"  SELECT *, 'user' AS _src FROM `{u_tbl}` WHERE 1=1 {where_extra} "
        f"  UNION ALL "
        f"  SELECT *, 'hashtag' AS _src FROM `{h_tbl}` WHERE 1=1 {where_extra}"
        f"), deduped AS ("
        f"  SELECT t.* FROM combined t "
        f"  INNER JOIN ("
        f"    SELECT id, MIN(_src) AS _s FROM combined GROUP BY id"
        f"  ) k ON t.id = k.id AND t._src = k._s"
        f")"
    )
    return cte, p


@app.get("/api/threads/hot")
def get_hot_threads(
    limit: int = Query(30, ge=1, le=100),
    username: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    sort: Optional[str] = Query("comments", pattern="^(comments|replies|likes|recent)$"),
):
    """Return top tweets by reply activity with expanded comments."""
    suffix = _get_suffix()
    eng = _get_engine()

    where_extra = ""
    params: dict = {}

    if username:
        where_extra += " AND username = :username"
        params["username"] = username
    if date_from:
        dt = _parse_date_param(date_from)
        if dt:
            where_extra += " AND publication_date >= :dt_from"
            params["dt_from"] = dt
    if date_to:
        dt = _parse_date_param(date_to)
        if dt:
            params["dt_to"] = dt.replace(hour=23, minute=59, second=59)
            where_extra += " AND publication_date <= :dt_to"

    cte, params = _threads_union_cte(suffix, where_extra, params)

    _has_comments = "JSON_TYPE(comments_json) = 'ARRAY' AND JSON_LENGTH(comments_json) > 0"

    _sort_clauses = {
        "comments": f"CASE WHEN {_has_comments} THEN JSON_LENGTH(comments_json) ELSE 0 END DESC, replies DESC, likes DESC",
        "replies": "replies DESC, likes DESC",
        "likes": "likes DESC, replies DESC",
        "recent": "publication_date DESC",
    }
    order_by = _sort_clauses.get(sort or "comments", _sort_clauses["comments"])

    count_sql = f"{cte} SELECT COUNT(*) FROM deduped WHERE (replies > 0 OR ({_has_comments}))"
    data_sql = (
        f"{cte} SELECT * FROM deduped "
        f"WHERE (replies > 0 OR ({_has_comments})) "
        f"ORDER BY {order_by} "
        f"LIMIT :lim"
    )
    params["lim"] = limit

    total_comments_sql = (
        f"{cte} SELECT COALESCE(SUM(JSON_LENGTH(comments_json)), 0) "
        f"FROM deduped WHERE {_has_comments}"
    )

    with eng.connect() as conn:
        total_threads = conn.execute(text(count_sql), params).scalar() or 0
        total_comments = conn.execute(text(total_comments_sql), params).scalar() or 0
        rows = conn.execute(text(data_sql), params).mappings().all()

    threads = []
    for row in rows:
        d = {k: _safe_value(v) for k, v in row.items() if k != "_src"}
        comments = []
        raw = d.get("comments_json")
        if raw:
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except Exception:
                    raw = []
            if isinstance(raw, list):
                comments = raw
        unique = set()
        for c in comments:
            if isinstance(c, dict) and c.get("author"):
                unique.add(c["author"])
        d["comments"] = comments
        d["comment_count"] = len(comments)
        d["unique_commenters"] = len(unique)
        del d["comments_json"]
        threads.append(d)

    return {
        "threads": threads,
        "total_threads": total_threads,
        "total_comments": int(total_comments),
    }


@app.get("/api/threads/reply-patterns")
def get_reply_patterns(
    username: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    """Aggregated reply analytics from in_reply_to and comments_json."""
    suffix = _get_suffix()
    eng = _get_engine()

    where_extra = ""
    extra_params: dict = {}
    if username:
        where_extra += " AND username = :rp_username"
        extra_params["rp_username"] = username
    if date_from:
        dt = _parse_date_param(date_from)
        if dt:
            where_extra += " AND publication_date >= :rp_date_from"
            extra_params["rp_date_from"] = dt
    if date_to:
        dt = _parse_date_param(date_to)
        if dt:
            where_extra += " AND publication_date <= :rp_date_to"
            extra_params["rp_date_to"] = dt.replace(hour=23, minute=59, second=59)

    cte, params = _threads_union_cte(suffix, where_extra=where_extra, params=extra_params)

    most_replied_to_sql = (
        f"{cte} SELECT in_reply_to AS username, COUNT(*) AS reply_count "
        f"FROM deduped WHERE is_reply = 1 AND in_reply_to IS NOT NULL AND in_reply_to != '' "
        f"GROUP BY in_reply_to ORDER BY reply_count DESC LIMIT 20"
    )

    heatmap_sql = (
        f"{cte} SELECT DAYOFWEEK(publication_date) AS dow, HOUR(publication_date) AS hr, COUNT(*) AS cnt "
        f"FROM deduped WHERE is_reply = 1 GROUP BY dow, hr"
    )

    comments_sql = (
        f"{cte} SELECT username AS tweet_author, comments_json "
        f"FROM deduped WHERE JSON_TYPE(comments_json) = 'ARRAY' AND JSON_LENGTH(comments_json) > 0"
    )

    total_replies_sql = (
        f"{cte} SELECT COUNT(*) FROM deduped WHERE is_reply = 1"
    )

    with eng.connect() as conn:
        most_replied_rows = conn.execute(text(most_replied_to_sql), params).mappings().all()
        heatmap_rows = conn.execute(text(heatmap_sql), params).mappings().all()
        comment_rows = conn.execute(text(comments_sql), params).mappings().all()
        total_replies = conn.execute(text(total_replies_sql), params).scalar() or 0

    most_replied_to = [
        {"username": str(r["username"]), "reply_count": int(r["reply_count"])}
        for r in most_replied_rows
    ]

    heatmap = [[0] * 24 for _ in range(7)]
    for r in heatmap_rows:
        dow = int(r["dow"]) - 1
        hr = int(r["hr"])
        if 0 <= dow < 7 and 0 <= hr < 24:
            heatmap[dow][hr] = int(r["cnt"])

    replier_counts: dict[str, int] = {}
    pair_counts: dict[tuple[str, str], int] = {}
    total_comments_scraped = 0
    unique_repliers_set: set[str] = set()
    threads_with_comments = 0

    for row in comment_rows:
        tweet_author = str(row["tweet_author"] or "")
        raw = row["comments_json"]
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except Exception:
                continue
        if not isinstance(raw, list):
            continue
        threads_with_comments += 1
        for c in raw:
            if not isinstance(c, dict):
                continue
            author = c.get("author")
            if not author:
                continue
            author = str(author)
            total_comments_scraped += 1
            unique_repliers_set.add(author)
            replier_counts[author] = replier_counts.get(author, 0) + 1
            if tweet_author:
                pair_key = (author, tweet_author)
                pair_counts[pair_key] = pair_counts.get(pair_key, 0) + 1

    top_repliers = sorted(replier_counts.items(), key=lambda x: -x[1])[:20]
    top_repliers_list = [{"username": u, "comment_count": c} for u, c in top_repliers]

    reply_pairs = sorted(pair_counts.items(), key=lambda x: -x[1])[:30]
    reply_pairs_list = [{"from": p[0], "to": p[1], "count": c} for (p, c) in reply_pairs]

    avg_replies = round(total_comments_scraped / max(threads_with_comments, 1), 1)

    return {
        "most_replied_to": most_replied_to,
        "top_repliers": top_repliers_list,
        "reply_heatmap": heatmap,
        "reply_pairs": reply_pairs_list,
        "stats": {
            "total_replies": int(total_replies),
            "total_comments_scraped": total_comments_scraped,
            "unique_repliers": len(unique_repliers_set),
            "avg_replies_per_thread": avg_replies,
            "threads_with_comments": threads_with_comments,
        },
    }


@app.get("/api/profiles")
def get_profiles(
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
    username: Optional[str] = None,
):
    suffix = _get_suffix()
    filters = {"username": username} if username else {}

    return _paginated_query(
        f"user_profiles_{suffix}", page, per_page,
        order_col="created_at", filters=filters,
    )


@app.get("/api/profiles/latest")
def get_profiles_latest(
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
    username: Optional[str] = None,
    domain: Optional[str] = None,
    label: Optional[str] = None,
    order_by: str = "followers",
    order_dir: str = "desc",
):
    """Return only the latest snapshot per user (MAX id), with snapshot_count."""
    suffix = _get_suffix()
    tbl = f"user_profiles_{suffix}"
    eng = _get_engine()

    where_clauses: list[str] = []
    params: dict = {}
    if username:
        where_clauses.append("username = :username")
        params["username"] = username

    if label:
        labels_tbl = f"user_labels_{suffix}"
        where_clauses.append(
            f"username IN (SELECT username FROM `{labels_tbl}` WHERE label = :label)"
        )
        params["label"] = label

    if domain:
        domain_users = _get_domain_usernames(domain)
        if not domain_users:
            return {"data": [], "total": 0, "page": page, "per_page": per_page}
        placeholders = ", ".join(f":du{i}" for i in range(len(domain_users)))
        where_clauses.append(f"username IN ({placeholders})")
        for i, u in enumerate(domain_users):
            params[f"du{i}"] = u

    user_filter = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

    safe_order = order_by if order_by in ("followers", "following", "username", "created_at") else "followers"
    direction = "DESC" if order_dir == "desc" else "ASC"

    cte_prefix = (
        f"WITH filtered AS ("
        f"  SELECT * FROM `{tbl}`{user_filter}"
        f"), latest AS ("
        f"  SELECT username, MAX(id) AS max_id, COUNT(*) AS snapshot_count "
        f"  FROM filtered GROUP BY username"
        f")"
    )

    count_sql = f"{cte_prefix} SELECT COUNT(*) FROM latest"
    data_sql = (
        f"{cte_prefix} SELECT f.*, latest.snapshot_count FROM filtered f "
        f"INNER JOIN latest ON f.id = latest.max_id "
        f"ORDER BY f.{safe_order} {direction}, f.username ASC "
        f"LIMIT :limit OFFSET :offset"
    )

    params["limit"] = per_page
    params["offset"] = (page - 1) * per_page

    with eng.connect() as conn:
        total = conn.execute(text(count_sql), params).scalar() or 0
        rows = conn.execute(text(data_sql), params).mappings().all()

    data = []
    for row in rows:
        data.append({k: _safe_value(v) for k, v in row.items()})

    return {"data": data, "total": total, "page": page, "per_page": per_page}


@app.get("/api/changes")
def get_changes(
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
    username: Optional[str] = None,
    change_type: Optional[str] = None,
    target: Optional[str] = None,
    significance: Optional[str] = None,
    change_category: Optional[str] = Query(None, description="Filter by category: url_artifact, translation_artifact, genuine_edit"),
    search: Optional[str] = Query(None, description="Text search within previous_text/current_text"),
    hide_truncation: bool = Query(False),
    hide_false_positives: bool = Query(True),
    hide_url_artifacts: bool = Query(True),
    hide_translations: bool = Query(True),
    hide_capture: bool = Query(True),
    verified: Optional[str] = Query(None, description="Filter: 'true' for verified, 'false' for unverified"),
    source: Optional[str] = Query(None, description="Filter by source: 'users' or 'hashtags'"),
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    tbl = _table(table_name)
    eng = _get_engine()
    stmt = select(tbl)

    if search and hasattr(tbl.c, "previous_text"):
        like_pat = f"%{search}%"
        stmt = stmt.where(
            (tbl.c.previous_text.like(like_pat)) | (tbl.c.current_text.like(like_pat))
        )
    if username:
        stmt = stmt.where(tbl.c.username == username)
    if change_type:
        stmt = stmt.where(tbl.c.change_type == change_type)
    if change_category and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(tbl.c.change_category == change_category)
    if target:
        stmt = stmt.where(tbl.c.target == target)
    if significance and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(tbl.c.change_significance == significance)
    if hide_truncation and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(
            (tbl.c.change_significance != "truncation_artifact") | (tbl.c.change_significance.is_(None))
        )
    if hide_false_positives and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(
            (tbl.c.change_significance != "false_positive") | (tbl.c.change_significance.is_(None))
        )
    if hide_url_artifacts and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(
            (tbl.c.change_category != "url_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_translations and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(
            (tbl.c.change_category != "translation_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_capture and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(
            (tbl.c.change_category != "capture_artifact") | (tbl.c.change_category.is_(None))
        )
    if verified is not None and hasattr(tbl.c, "verified"):
        if verified.lower() == "true":
            stmt = stmt.where(tbl.c.verified == 1)
        elif verified.lower() == "false":
            stmt = stmt.where(tbl.c.verified == 0)
    if source and hasattr(tbl.c, "source"):
        if source == "users":
            stmt = stmt.where(tbl.c.source.in_(["user", "user+hashtag"]))
        elif source == "hashtags":
            stmt = stmt.where(tbl.c.source.in_(["hashtag", "user+hashtag"]))
    if date_from:
        try:
            dt = datetime.fromisoformat(date_from)
            stmt = stmt.where(tbl.c.detected_at >= dt)
        except ValueError:
            pass
    if date_to:
        try:
            dt = datetime.fromisoformat(date_to)
            stmt = stmt.where(tbl.c.detected_at <= dt)
        except ValueError:
            pass

    count_stmt = select(func.count()).select_from(stmt.subquery())
    stmt = stmt.order_by(tbl.c.detected_at.desc())
    stmt = stmt.limit(per_page).offset((page - 1) * per_page)

    with eng.connect() as conn:
        total = conn.execute(count_stmt).scalar() or 0
        rows = conn.execute(stmt).mappings().all()

    hide_cats: set[str] = set()
    if hide_url_artifacts:
        hide_cats.add("url_artifact")
    if hide_translations:
        hide_cats.add("translation_artifact")
    if hide_capture:
        hide_cats.add("capture_artifact")

    data = []
    filtered_out = 0
    for row in rows:
        d = {k: _safe_value(v) for k, v in row.items()}
        if d.get("change_category") is None and str(d.get("change_type", "")).lower() == "edited" and hide_cats:
            cat = _classify_change_category(row.get("previous_text"), row.get("current_text"))
            d["change_category"] = cat
            if cat in hide_cats:
                filtered_out += 1
                continue
        data.append(d)

    return {"data": data, "total": max(total - filtered_out, 0), "page": page, "per_page": per_page}


@app.patch("/api/changes/{change_id}/notes")
def update_change_notes(change_id: int, body: dict):
    """Update the notes field for a specific change record."""
    notes_value = body.get("notes", "")
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    eng = _get_engine()
    try:
        with eng.begin() as conn:
            conn.execute(text(
                f"UPDATE `{table_name}` SET notes = :notes WHERE id = :id"
            ), {"notes": notes_value or None, "id": change_id})
        return {"status": "ok", "id": change_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


@app.get("/api/changes/summary")
def get_changes_summary(
    username: Optional[str] = None,
    target: Optional[str] = None,
    significance: Optional[str] = None,
    hide_truncation: bool = Query(False),
    hide_false_positives: bool = Query(True),
    hide_url_artifacts: bool = Query(True),
    hide_translations: bool = Query(True),
    hide_capture: bool = Query(True),
    source: Optional[str] = Query(None, description="Filter by source: 'users' or 'hashtags'"),
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    """Return aggregated counts of changes by type."""
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    tbl = _table(table_name)
    eng = _get_engine()
    where_clauses: list = []
    if username:
        where_clauses.append(tbl.c.username == username)
    if target:
        where_clauses.append(tbl.c.target == target)
    if significance and hasattr(tbl.c, "change_significance"):
        where_clauses.append(tbl.c.change_significance == significance)
    if hide_truncation and hasattr(tbl.c, "change_significance"):
        where_clauses.append(
            (tbl.c.change_significance != "truncation_artifact") | (tbl.c.change_significance.is_(None))
        )
    if hide_false_positives and hasattr(tbl.c, "change_significance"):
        where_clauses.append(
            (tbl.c.change_significance != "false_positive") | (tbl.c.change_significance.is_(None))
        )
    if hide_url_artifacts and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "url_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_translations and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "translation_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_capture and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "capture_artifact") | (tbl.c.change_category.is_(None))
        )
    if source and hasattr(tbl.c, "source"):
        if source == "users":
            where_clauses.append(tbl.c.source.in_(["user", "user+hashtag"]))
        elif source == "hashtags":
            where_clauses.append(tbl.c.source.in_(["hashtag", "user+hashtag"]))
    if date_from:
        try:
            where_clauses.append(tbl.c.detected_at >= datetime.fromisoformat(date_from))
        except ValueError:
            pass
    if date_to:
        try:
            where_clauses.append(tbl.c.detected_at <= datetime.fromisoformat(date_to))
        except ValueError:
            pass
    base = select(tbl.c.change_type, func.count().label("cnt"))
    for clause in where_clauses:
        base = base.where(clause)
    base = base.group_by(tbl.c.change_type)

    hide_cats: set[str] = set()
    if hide_url_artifacts:
        hide_cats.add("url_artifact")
    if hide_translations:
        hide_cats.add("translation_artifact")
    if hide_capture:
        hide_cats.add("capture_artifact")

    with eng.connect() as conn:
        rows = conn.execute(base).fetchall()
        artifact_adj = 0
        if hide_cats and hasattr(tbl.c, "change_category"):
            null_q = select(tbl.c.previous_text, tbl.c.current_text).where(
                tbl.c.change_type == "edited",
                tbl.c.change_category.is_(None),
            )
            for clause in where_clauses:
                null_q = null_q.where(clause)
            null_rows = conn.execute(null_q).fetchall()
            for nr in null_rows:
                cat = _classify_change_category(nr[0], nr[1])
                if cat in hide_cats:
                    artifact_adj += 1

    counts = {str(r[0]): r[1] for r in rows if r[0]}
    edited = max(counts.get("edited", 0) - artifact_adj, 0)
    return {
        "total": sum(counts.values()) - artifact_adj,
        "edited": edited,
        "deleted": counts.get("deleted", 0),
    }


@app.get("/api/changes/stats")
def get_changes_stats(
    username: Optional[str] = None,
    target: Optional[str] = None,
    significance: Optional[str] = None,
    change_type: Optional[str] = None,
    hide_truncation: bool = Query(False),
    hide_false_positives: bool = Query(True),
    hide_url_artifacts: bool = Query(True),
    hide_translations: bool = Query(True),
    hide_capture: bool = Query(True),
    source: Optional[str] = Query(None),
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    """Per-user edit/deletion breakdown for the Changes mini-dashboard."""
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    tbl = _table(table_name)
    eng = _get_engine()

    where_clauses: list = []
    if change_type:
        ct = change_type.strip().lower()
        if ct in ("edited", "deleted"):
            where_clauses.append(func.lower(tbl.c.change_type) == ct)
    if username:
        where_clauses.append(tbl.c.username == username)
    if target:
        where_clauses.append(tbl.c.target == target)
    if significance and hasattr(tbl.c, "change_significance"):
        where_clauses.append(tbl.c.change_significance == significance)
    if hide_truncation and hasattr(tbl.c, "change_significance"):
        where_clauses.append(
            (tbl.c.change_significance != "truncation_artifact") | (tbl.c.change_significance.is_(None))
        )
    if hide_false_positives and hasattr(tbl.c, "change_significance"):
        where_clauses.append(
            (tbl.c.change_significance != "false_positive") | (tbl.c.change_significance.is_(None))
        )
    if hide_url_artifacts and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "url_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_translations and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "translation_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_capture and hasattr(tbl.c, "change_category"):
        where_clauses.append(
            (tbl.c.change_category != "capture_artifact") | (tbl.c.change_category.is_(None))
        )
    if source and hasattr(tbl.c, "source"):
        if source == "users":
            where_clauses.append(tbl.c.source.in_(["user", "user+hashtag"]))
        elif source == "hashtags":
            where_clauses.append(tbl.c.source.in_(["hashtag", "user+hashtag"]))
    if date_from:
        try:
            where_clauses.append(tbl.c.detected_at >= datetime.fromisoformat(date_from))
        except ValueError:
            pass
    if date_to:
        try:
            where_clauses.append(tbl.c.detected_at <= datetime.fromisoformat(date_to))
        except ValueError:
            pass

    stmt = select(
        tbl.c.username, tbl.c.change_type, func.count().label("cnt")
    ).where(tbl.c.username.isnot(None))
    for clause in where_clauses:
        stmt = stmt.where(clause)
    stmt = stmt.group_by(tbl.c.username, tbl.c.change_type)

    hide_cats: set[str] = set()
    if hide_url_artifacts:
        hide_cats.add("url_artifact")
    if hide_translations:
        hide_cats.add("translation_artifact")
    if hide_capture:
        hide_cats.add("capture_artifact")

    with eng.connect() as conn:
        rows = conn.execute(stmt).fetchall()
        null_artifacts: dict[str, int] = {}
        if hide_cats and hasattr(tbl.c, "change_category"):
            null_q = select(tbl.c.username, tbl.c.previous_text, tbl.c.current_text).where(
                tbl.c.change_type == "edited",
                tbl.c.change_category.is_(None),
                tbl.c.username.isnot(None),
            )
            for clause in where_clauses:
                null_q = null_q.where(clause)
            for nr in conn.execute(null_q).fetchall():
                cat = _classify_change_category(nr[1], nr[2])
                if cat in hide_cats:
                    u = str(nr[0])
                    null_artifacts[u] = null_artifacts.get(u, 0) + 1

    user_map: dict[str, dict[str, int]] = {}
    for uname, ctype, cnt in rows:
        uname = str(uname)
        if uname not in user_map:
            user_map[uname] = {"edits": 0, "deletions": 0}
        if ctype == "edited":
            user_map[uname]["edits"] = max(cnt - null_artifacts.get(uname, 0), 0)
        elif ctype == "deleted":
            user_map[uname]["deletions"] = cnt

    top_changers = sorted(
        [
            {"username": u, "edits": v["edits"], "deletions": v["deletions"], "total": v["edits"] + v["deletions"]}
            for u, v in user_map.items()
        ],
        key=lambda x: x["total"],
        reverse=True,
    )[:10]

    top_deleter = max(
        ({"username": u, "count": v["deletions"]} for u, v in user_map.items() if v["deletions"] > 0),
        key=lambda x: x["count"],
        default=None,
    )

    return {"top_changers": top_changers, "top_deleter": top_deleter}


@app.get("/api/changes/timeline")
def get_changes_timeline(
    hide_truncation: bool = Query(False),
    hide_false_positives: bool = Query(True),
    hide_url_artifacts: bool = Query(True),
    hide_translations: bool = Query(True),
    hide_capture: bool = Query(True),
):
    """Return daily counts of changes for the timeline chart."""
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    eng = _get_engine()
    hide_cats = []
    if hide_url_artifacts:
        hide_cats.append("url_artifact")
    if hide_translations:
        hide_cats.append("translation_artifact")
    if hide_capture:
        hide_cats.append("capture_artifact")

    cat_filter = ""
    if hide_cats:
        placeholders = ", ".join(f"'{c}'" for c in hide_cats)
        cat_filter = f" AND (change_category IS NULL OR change_category NOT IN ({placeholders}))"
    sig_filter = ""
    if hide_truncation:
        sig_filter += " AND (change_significance IS NULL OR change_significance != 'truncation_artifact')"
    if hide_false_positives:
        sig_filter += " AND (change_significance IS NULL OR change_significance != 'false_positive')"

    sql = (
        f"SELECT DATE(detected_at) AS d, change_type, COUNT(*) AS cnt "
        f"FROM `{table_name}` WHERE detected_at IS NOT NULL{cat_filter}{sig_filter} "
        f"GROUP BY DATE(detected_at), change_type ORDER BY d"
    )
    with eng.connect() as conn:
        rows = conn.execute(text(sql)).fetchall()
    day_map: dict[str, dict[str, int]] = {}
    for d, ct, cnt in rows:
        ds = str(d)
        if ds not in day_map:
            day_map[ds] = {"date": ds, "edited": 0, "deleted": 0}
        if ct == "edited":
            day_map[ds]["edited"] = cnt
        elif ct == "deleted":
            day_map[ds]["deleted"] = cnt
    return list(day_map.values())


@app.get("/api/changes/targets")
def get_change_targets():
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    tbl = _table(table_name)
    eng = _get_engine()
    with eng.connect() as conn:
        rows = conn.execute(
            select(tbl.c.target).where(tbl.c.target.isnot(None)).distinct()
        ).fetchall()
    return {"targets": sorted(set(str(r[0]) for r in rows if r[0]))}


@app.get("/api/changes/by-date")
def get_changes_by_date(
    date: str = Query(..., description="Date in YYYY-MM-DD format"),
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
):
    """Return post changes for a specific date (or range), ordered by detected_at."""
    _check_sql_param(username, "username")
    eng = _get_engine()
    suffix = _get_suffix()
    changes_tbl = f"post_changes_{suffix}"

    if date_to:
        date_clause = f"DATE(detected_at) >= '{date}' AND DATE(detected_at) <= '{date_to}'"
    else:
        date_clause = f"DATE(detected_at) = '{date}'"

    user_filter = f" AND username = '{username}'" if username else ""

    has_ed = False
    try:
        with eng.connect() as conn:
            has_ed = bool(conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'edit_distance'"
            ), {"tbl": changes_tbl}).scalar())
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)

    ed_cols = ", edit_distance, edit_distance_normalized, change_significance" if has_ed else ""

    try:
        with eng.connect() as conn:
            base_sql = (
                f"SELECT id, tweet_id, username, target, source, change_type, "
                f"previous_text, current_text, detected_at{ed_cols} "
                f"FROM `{changes_tbl}` WHERE {date_clause}{user_filter}"
            )
            count_row = conn.execute(text(f"SELECT COUNT(*) FROM ({base_sql}) t")).scalar() or 0
            rows = conn.execute(text(
                f"{base_sql} ORDER BY detected_at DESC LIMIT :lim OFFSET :off"
            ), {"lim": limit, "off": offset}).fetchall()

            data = []
            for r in rows:
                item: dict[str, Any] = {
                    "id": r[0],
                    "tweet_id": str(r[1]) if isinstance(r[1], int) and r[1] > _JS_MAX_SAFE_INT else r[1],
                    "username": r[2],
                    "target": r[3],
                    "source": r[4],
                    "change_type": r[5],
                    "old_text": r[6],
                    "new_text": r[7],
                    "detected_at": r[8].isoformat() if r[8] else None,
                }
                if has_ed:
                    item["edit_distance"] = r[9]
                    item["edit_distance_normalized"] = round(float(r[10]), 4) if r[10] is not None else None
                    item["change_significance"] = r[11]
                data.append(item)

            return {"data": data, "total": count_row, "date": date}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


@app.post("/api/changes/backfill-distance")
def backfill_edit_distance():
    """Compute edit distance for existing change rows that lack it."""
    import editdistance as _ed

    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        with eng.connect() as conn:
            exists = conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'edit_distance'"
            ), {"tbl": table_name}).scalar()
            if not exists:
                for col_name, col_def in [
                    ("edit_distance", "INT NULL"),
                    ("edit_distance_normalized", "FLOAT NULL"),
                    ("change_significance", "VARCHAR(32) NULL"),
                    ("notes", "TEXT NULL"),
                ]:
                    conn.execute(text(f"ALTER TABLE `{table_name}` ADD COLUMN {col_name} {col_def}"))
            else:
                notes_exists = conn.execute(text(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'notes'"
                ), {"tbl": table_name}).scalar()
                if not notes_exists:
                    conn.execute(text(f"ALTER TABLE `{table_name}` ADD COLUMN notes TEXT NULL"))

        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, previous_text, current_text FROM `{table_name}` "
                f"WHERE change_type = 'edited' AND edit_distance IS NULL "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL"
            )).fetchall()

        updated = 0
        for r in rows:
            row_id, prev, curr = r[0], r[1], r[2]
            dist = _ed.eval(prev, curr)
            max_len = max(len(prev), len(curr))
            norm = dist / max_len if max_len > 0 else 0.0
            if norm < 0.05:
                sig = "typo"
            elif norm < 0.20:
                sig = "minor_edit"
            elif norm < 0.50:
                sig = "significant_edit"
            else:
                sig = "major_rewrite"
            with eng.begin() as conn:
                conn.execute(text(
                    f"UPDATE `{table_name}` SET edit_distance = :ed, "
                    f"edit_distance_normalized = :norm, change_significance = :sig "
                    f"WHERE id = :id"
                ), {"ed": dist, "norm": round(norm, 4), "sig": sig, "id": row_id})
            updated += 1

        return {"status": "ok", "updated": updated}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


# The edit-artifact classifiers (`_is_truncation_artifact`,
# `_is_translation_artifact_api`, `_is_capture_artifact`,
# `_classify_change_category`) and their private regex helpers used to
# live here as a near-duplicate of ``src/scraper/change_detection.py``.
# They are now imported from the canonical module at the top of this
# file, so behaviour between the scraper ingest path and the API
# classifier cannot drift.


@app.post("/api/changes/cleanup-truncations")
def cleanup_truncation_artifacts():
    """Re-scan existing 'edited' changes and mark truncation artifacts."""
    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        with eng.connect() as conn:
            exists = conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'change_significance'"
            ), {"tbl": table_name}).scalar()
            if not exists:
                conn.execute(text(
                    f"ALTER TABLE `{table_name}` ADD COLUMN change_significance VARCHAR(32) NULL"
                ))
                conn.commit()

        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, previous_text, current_text FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL "
                f"AND (change_significance IS NULL OR change_significance NOT IN "
                f"('truncation_artifact', 'false_positive'))"
            )).fetchall()

        cleaned = 0
        for r in rows:
            row_id, prev, curr = r[0], r[1], r[2]
            if _is_truncation_artifact(prev, curr):
                with eng.begin() as conn:
                    conn.execute(text(
                        f"UPDATE `{table_name}` SET change_significance = 'truncation_artifact' "
                        f"WHERE id = :id"
                    ), {"id": row_id})
                cleaned += 1

        return {"status": "ok", "cleaned": cleaned}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


@app.post("/api/changes/validate")
def validate_change_records():
    """Audit existing change records: remove no-ops, backfill significance, flag artifacts."""
    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        with eng.connect() as conn:
            exists = conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'change_significance'"
            ), {"tbl": table_name}).scalar()
            if not exists:
                conn.execute(text(
                    f"ALTER TABLE `{table_name}` ADD COLUMN change_significance VARCHAR(32) NULL"
                ))
                conn.commit()

        removed_noops = 0
        with eng.begin() as conn:
            removed_noops = conn.execute(text(
                f"DELETE FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL "
                f"AND TRIM(previous_text) = TRIM(current_text)"
            )).rowcount

        backfilled_sig = 0
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, edit_distance_normalized FROM `{table_name}` "
                f"WHERE change_significance IS NULL "
                f"AND edit_distance_normalized IS NOT NULL"
            )).fetchall()

        for r in rows:
            row_id, norm = r[0], float(r[1])
            if norm < 0.05:
                sig = "truncation_artifact"
            elif norm < 0.15:
                sig = "minor_edit"
            elif norm < 0.50:
                sig = "significant_edit"
            else:
                sig = "major_rewrite"
            with eng.begin() as conn:
                conn.execute(text(
                    f"UPDATE `{table_name}` SET change_significance = :sig WHERE id = :id"
                ), {"sig": sig, "id": row_id})
            backfilled_sig += 1

        marked_artifacts = 0
        with eng.connect() as conn:
            edited_rows = conn.execute(text(
                f"SELECT id, previous_text, current_text FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL "
                f"AND (change_significance IS NULL OR change_significance != 'truncation_artifact')"
            )).fetchall()

        for r in edited_rows:
            row_id, prev, curr = r[0], r[1], r[2]
            if _is_truncation_artifact(prev, curr):
                with eng.begin() as conn:
                    conn.execute(text(
                        f"UPDATE `{table_name}` SET change_significance = 'truncation_artifact' "
                        f"WHERE id = :id"
                    ), {"id": row_id})
                marked_artifacts += 1

        return {
            "status": "ok",
            "removed_noops": removed_noops,
            "backfilled_significance": backfilled_sig,
            "marked_artifacts": marked_artifacts,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


@app.post("/api/changes/reclassify-categories")
def reclassify_change_categories():
    """One-time migration: assign change_category to all edited records and deduplicate."""
    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        with eng.begin() as conn:
            exists = conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'change_category'"
            ), {"tbl": table_name}).scalar()
            if not exists:
                conn.execute(text(
                    f"ALTER TABLE `{table_name}` ADD COLUMN change_category VARCHAR(32) NULL"
                ))

        # Phase 1: Classify all edited records that lack a change_category
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, previous_text, current_text FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL"
            )).fetchall()

        classified = 0
        for r in rows:
            row_id, prev, curr = r[0], r[1], r[2]
            cat = _classify_change_category(prev, curr)
            with eng.begin() as conn:
                conn.execute(text(
                    f"UPDATE `{table_name}` SET change_category = :cat WHERE id = :id"
                ), {"cat": cat, "id": row_id})
            classified += 1

        # Phase 2: Deduplicate — for each tweet_id with multiple edit records,
        # remove later records that have identical current_text to an earlier one
        deduped = 0
        with eng.connect() as conn:
            dup_candidates = conn.execute(text(
                f"SELECT tweet_id FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"GROUP BY tweet_id HAVING COUNT(*) > 1"
            )).fetchall()

        for (tid,) in dup_candidates:
            with eng.connect() as conn:
                records = conn.execute(text(
                    f"SELECT id, current_text FROM `{table_name}` "
                    f"WHERE tweet_id = :tid AND change_type = 'edited' ORDER BY id"
                ), {"tid": tid}).fetchall()
            seen_texts: set[str] = set()
            ids_to_remove: list[int] = []
            for row_id, curr in records:
                t = (curr or "").strip()
                if t in seen_texts:
                    ids_to_remove.append(row_id)
                else:
                    seen_texts.add(t)
            if ids_to_remove:
                with eng.begin() as conn:
                    for rem_id in ids_to_remove:
                        conn.execute(text(
                            f"DELETE FROM `{table_name}` WHERE id = :id"
                        ), {"id": rem_id})
                deduped += len(ids_to_remove)

        return {"status": "ok", "classified": classified, "deduplicated": deduped}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


_STOPWORDS = frozenset(
    "a an the and or but in on of to for is it at by as be was were are "
    "this that with from not no so if do does did has have had he she we they "
    "i me my you your his her its our their will can all been would could "
    "should about up out than them then what when how which who whom where "
    # Hebrew stopwords
    "את של על עם כי גם או אם לא כל יש זה זו אל מ ב ל ה ו את הוא היא הם הן "
    "אני אנחנו אתה אתם שלי שלו שלה שלהם".split()
)


def _content_overlap(prev_text: str, curr_text: str) -> float:
    """Word overlap after removing stopwords. Returns 0.0-1.0."""
    wa = set(re.findall(r'\w+', prev_text.lower())) - _STOPWORDS
    wb = set(re.findall(r'\w+', curr_text.lower())) - _STOPWORDS
    mx = max(len(wa), len(wb))
    if mx == 0:
        return 0.0
    return len(wa & wb) / mx


@app.post("/api/changes/cleanup-false-positives")
def cleanup_false_positives(overlap_threshold: float = Query(0.25)):
    """Flag existing change records with low content-word overlap as false_positive."""
    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        _ensure_col(eng, table_name, "verified", "INT NOT NULL DEFAULT 0")
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, previous_text, current_text, change_significance, "
                f"edit_distance_normalized, verified "
                f"FROM `{table_name}` "
                f"WHERE change_type = 'edited' "
                f"AND previous_text IS NOT NULL AND current_text IS NOT NULL "
                f"AND (change_significance IS NULL OR change_significance NOT IN "
                f"('truncation_artifact', 'false_positive'))"
            )).fetchall()

        flagged = 0
        for r in rows:
            row_id = r[0]
            prev = r[1] or ""
            curr = r[2] or ""
            sig = r[3] or ""
            norm_dist = float(r[4]) if r[4] is not None else 0.0
            verified = int(r[5]) if r[5] is not None else 0

            if verified == 1:
                continue
            if sig == "false_positive":
                continue

            should_flag = False
            overlap = _content_overlap(prev, curr)
            if overlap < overlap_threshold:
                should_flag = True

            if not should_flag and sig == "major_rewrite" and norm_dist > 0.65:
                should_flag = True

            if should_flag:
                with eng.begin() as conn:
                    conn.execute(text(
                        f"UPDATE `{table_name}` SET change_significance = 'false_positive', "
                        f"verified = 0 WHERE id = :id"
                    ), {"id": row_id})
                flagged += 1

        return {"status": "ok", "flagged_false_positives": flagged, "total_checked": len(rows)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


def _ensure_col(eng, table_name: str, col_name: str, col_def: str):
    """Utility: add a column if it doesn't already exist."""
    with eng.connect() as conn:
        exists = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = :col"
        ), {"tbl": table_name, "col": col_name}).scalar() or 0
        if not exists:
            with eng.begin() as inner:
                inner.execute(text(f"ALTER TABLE `{table_name}` ADD COLUMN {col_name} {col_def}"))


def _extract_oembed_text(html: str) -> str:
    """Extract plain text from oEmbed HTML blockquote."""
    m = re.search(r'<p[^>]*>(.*?)</p>', html, re.DOTALL)
    if not m:
        return ""
    inner = m.group(1)
    inner = re.sub(r'<br\s*/?>', ' ', inner)
    inner = re.sub(r'<a[^>]*>#(\w+)</a>', r'#\1', inner)
    inner = re.sub(r'<a[^>]*>@(\w+)</a>', r'@\1', inner)
    inner = re.sub(r'<a[^>]*>pic\.twitter\.com/\w+</a>', '', inner)
    inner = re.sub(r'<a[^>]*>https?://t\.co/\w+</a>', '', inner)
    inner = re.sub(r'<a[^>]*>(.*?)</a>', r'\1', inner)
    inner = re.sub(r'&amp;', '&', inner)
    inner = re.sub(r'&lt;', '<', inner)
    inner = re.sub(r'&gt;', '>', inner)
    inner = re.sub(r'&quot;', '"', inner)
    inner = re.sub(r'&#39;', "'", inner)
    inner = re.sub(r'&mdash;', '—', inner)
    inner = re.sub(r'&hellip;', '…', inner)
    inner = re.sub(r'<[^>]+>', '', inner)
    return re.sub(r'\s+', ' ', inner).strip()


def _text_similarity(a: str, b: str) -> float:
    """Normalized word overlap between two texts. Returns 0.0-1.0."""
    if not a or not b:
        return 0.0
    wa = set(re.findall(r'\w+', a.lower()))
    wb = set(re.findall(r'\w+', b.lower()))
    mx = max(len(wa), len(wb))
    if mx == 0:
        return 0.0
    return len(wa & wb) / mx


@app.post("/api/changes/verify-live")
def verify_live_links():
    """Verify each change record by fetching the live tweet text from X's oEmbed API.

    For each edited record:
    - If tweet is deleted/unavailable: set link_status='deleted'
    - If live text matches current_text better: verified real edit
    - If live text matches previous_text better: false positive (never edited)
    """
    eng = _get_engine()
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"

    try:
        _ensure_col(eng, table_name, "link_status", "VARCHAR(32) NOT NULL DEFAULT 'unknown'")

        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT id, tweet_id, username, previous_text, current_text, "
                f"change_type, change_significance "
                f"FROM `{table_name}` "
                f"WHERE change_significance != 'truncation_artifact' OR change_significance IS NULL"
            )).fetchall()

        checked = 0
        verified_real = 0
        flagged_fp = 0
        marked_deleted = 0
        marked_live = 0

        with httpx.Client(timeout=10.0, follow_redirects=True) as client:
            for r in rows:
                row_id = r[0]
                tweet_id = str(r[1])
                username = r[2]
                prev_text = r[3] or ""
                curr_text = r[4] or ""
                change_type = r[5] or ""
                sig = r[6] or ""

                if not username or not tweet_id:
                    continue

                oembed_url = f"https://publish.twitter.com/oembed?url=https://x.com/{username}/status/{tweet_id}"
                link_status = "unknown"
                live_text = ""
                try:
                    resp = client.get(oembed_url)
                    if resp.status_code == 200:
                        link_status = "live"
                        marked_live += 1
                        data = resp.json()
                        live_text = _extract_oembed_text(data.get("html", ""))
                    elif resp.status_code in (404, 403):
                        link_status = "deleted"
                        marked_deleted += 1
                    else:
                        link_status = "unavailable"
                except httpx.HTTPError:
                    link_status = "unavailable"

                new_sig = sig
                new_verified = 0

                if link_status == "deleted":
                    if change_type != "deleted":
                        new_sig = sig if sig else "deleted_post"
                elif link_status == "live" and live_text and change_type == "edited":
                    sim_curr = _text_similarity(live_text, curr_text)
                    sim_prev = _text_similarity(live_text, prev_text)

                    if sim_curr > sim_prev and sim_curr > 0.4:
                        new_verified = 1
                        verified_real += 1
                        if not new_sig or new_sig == "false_positive":
                            new_sig = "significant_edit"
                    elif sim_prev > sim_curr:
                        new_sig = "false_positive"
                        flagged_fp += 1
                    else:
                        new_sig = "false_positive"
                        flagged_fp += 1

                with eng.begin() as conn:
                    conn.execute(text(
                        f"UPDATE `{table_name}` SET link_status = :link, "
                        f"change_significance = :sig, verified = :v WHERE id = :id"
                    ), {"link": link_status, "sig": new_sig, "v": new_verified, "id": row_id})
                checked += 1

        return {
            "status": "ok",
            "checked": checked,
            "verified_real": verified_real,
            "flagged_false_positive": flagged_fp,
            "marked_deleted": marked_deleted,
            "marked_live": marked_live,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:300])


# ═══════════════════════════════════════════════════════════════════════════
# LOGS
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/logs")
def get_logs(
    lines: int = Query(200, ge=1, le=5000),
    worker: str = Query("all"),
):
    log_path = _worker_log_path(worker)
    if not log_path.exists():
        return {"worker": worker, "log_name": log_path.name, "lines": [], "total_lines": 0}
    max_bytes = 512 * 1024  # read at most 512 KB from the end
    file_size = log_path.stat().st_size
    with open(log_path, "rb") as f:
        if file_size > max_bytes:
            f.seek(-max_bytes, 2)
            f.readline()  # discard partial first line
        chunk = f.read().decode("utf-8", errors="replace")
    all_lines = chunk.splitlines()
    tail = all_lines[-lines:]
    return {
        "worker": worker,
        "log_name": log_path.name,
        "lines": tail,
        "total_lines": len(all_lines),
    }


def _worker_log_path(worker: str) -> Path:
    if worker == "all":
        return LOG_PATH
    if worker not in SCRAPER_WORKERS:
        raise HTTPException(status_code=400, detail=f"Unknown scraper worker: {worker}")
    return PROJECT_ROOT / "logs" / f"{worker.replace('-', '_')}_worker.log"


@app.get("/api/logs/stream")
async def stream_logs(worker: str = Query("all")):
    log_path = _worker_log_path(worker)

    async def event_generator():
        if not log_path.exists():
            yield "data: Waiting for log file...\n\n"
            while not log_path.exists():
                await asyncio.sleep(2)

        with open(log_path, "r", encoding="utf-8", errors="replace") as f:
            f.seek(0, 2)
            while True:
                line = f.readline()
                if line:
                    yield f"data: {line.rstrip()}\n\n"
                else:
                    await asyncio.sleep(1)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


# ═══════════════════════════════════════════════════════════════════════════
# DB MANAGEMENT
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/db/stats")
def db_stats():
    eng = _get_engine()
    suffix = _get_suffix()
    table_names = [
        f"tweets_users_posts_{suffix}",
        f"tweets_hashtags_posts_{suffix}",
        f"post_changes_{suffix}",
        f"user_profiles_{suffix}",
        f"user_features_{suffix}",
    ]
    stats = {}
    with eng.connect() as conn:
        for name in table_names:
            try:
                count = conn.execute(text(f"SELECT COUNT(*) FROM `{name}`")).scalar()
                stats[name] = count
            except Exception:
                stats[name] = None
    return {"tables": stats}


@app.post("/api/db/clean")
def db_clean(table_name: Optional[str] = None):
    eng = _get_engine()
    suffix = _get_suffix()

    if table_name:
        if not table_name.endswith(f"_{suffix}"):
            table_name = f"{table_name}_{suffix}"
        base = table_name.replace(f"_{suffix}", "") if table_name.endswith(f"_{suffix}") else table_name
        allowed_bases = ALLOWED_TWEET_TABLES | {"post_changes", "user_profiles", "user_features"}
        if base not in allowed_bases:
            raise HTTPException(status_code=400, detail=f"Invalid table name")
        with eng.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE `{table_name}`"))
        return {"status": "cleaned", "tables": [table_name]}
    else:
        all_tables = [
            f"tweets_users_posts_{suffix}",
            f"tweets_hashtags_posts_{suffix}",
            f"post_changes_{suffix}",
            f"user_profiles_{suffix}",
            f"user_features_{suffix}",
        ]
        with eng.begin() as conn:
            for name in all_tables:
                try:
                    conn.execute(text(f"TRUNCATE TABLE `{name}`"))
                except Exception:
                    pass
        return {"status": "cleaned", "tables": all_tables}


def _all_post_usernames_sql(suffix: str) -> str:
    return (
        f"SELECT username FROM `tweets_users_posts_{suffix}` UNION "
        f"SELECT username FROM `tweets_hashtags_posts_{suffix}`"
    )


@app.get("/api/db/usernames")
def db_usernames():
    """Returns distinct usernames found across both tweet tables for filter dropdowns."""
    eng = _get_engine()
    suffix = _get_suffix()
    try:
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"{_all_post_usernames_sql(suffix)} ORDER BY username"
            )).fetchall()
        return {"usernames": [r[0] for r in rows if r[0]]}
    except Exception:
        logger.warning("Endpoint failed", exc_info=True)
        return {"usernames": []}


@app.get("/api/db/search-users")
def db_search_users(
    q: str = Query("", description="Username prefix/substring to search for"),
    limit: int = Query(30, ge=1, le=100),
):
    """Fast server-side user search with follower counts, sorted by followers desc."""
    _check_sql_param(q, "q")
    eng = _get_engine()
    suffix = _get_suffix()
    users_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"

    try:
        with eng.connect() as conn:
            if q.strip():
                like = f"%{q.strip()}%"
                rows = conn.execute(text(
                    f"SELECT u.username, COALESCE(p.followers, 0) as followers "
                    f"FROM ("
                    f"  SELECT DISTINCT username FROM `{users_tbl}` WHERE username LIKE :q "
                    f"  UNION "
                    f"  SELECT DISTINCT username FROM `{hashtags_tbl}` WHERE username LIKE :q "
                    f") u "
                    f"LEFT JOIN ("
                    f"  SELECT username, followers, ROW_NUMBER() OVER (PARTITION BY username ORDER BY id DESC) as rn "
                    f"  FROM `{profiles_tbl}`"
                    f") p ON p.username = u.username AND p.rn = 1 "
                    f"ORDER BY followers DESC "
                    f"LIMIT :lim"
                ), {"q": like, "lim": limit}).fetchall()
            else:
                rows = conn.execute(text(
                    f"SELECT u.username, COALESCE(p.followers, 0) as followers "
                    f"FROM ("
                    f"  SELECT DISTINCT username FROM `{users_tbl}` "
                    f"  UNION "
                    f"  SELECT DISTINCT username FROM `{hashtags_tbl}` "
                    f") u "
                    f"LEFT JOIN ("
                    f"  SELECT username, followers, ROW_NUMBER() OVER (PARTITION BY username ORDER BY id DESC) as rn "
                    f"  FROM `{profiles_tbl}`"
                    f") p ON p.username = u.username AND p.rn = 1 "
                    f"ORDER BY followers DESC "
                    f"LIMIT :lim"
                ), {"lim": limit}).fetchall()
        return {
            "users": [
                {"username": r[0], "followers": r[1] or 0}
                for r in rows if r[0]
            ]
        }
    except Exception:
        logger.warning("search-users failed", exc_info=True)
        return {"users": []}


@app.get("/api/db/profile-usernames")
def db_profile_usernames():
    """Returns distinct usernames that have profile snapshots (from user_profiles table)."""
    eng = _get_engine()
    suffix = _get_suffix()
    name = f"user_profiles_{suffix}"
    try:
        with eng.connect() as conn:
            rows = conn.execute(
                text(f"SELECT DISTINCT username FROM `{name}` ORDER BY username")
            ).fetchall()
        return {"usernames": [r[0] for r in rows if r[0]]}
    except Exception:
        logger.warning("Endpoint failed", exc_info=True)
        return {"usernames": []}


# ═══════════════════════════════════════════════════════════════════════════
# ANALYTICS
# ═══════════════════════════════════════════════════════════════════════════

def _parse_date_param(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val)
    except ValueError:
        return None


def _date_clause(column: str, dt_from: datetime | None, dt_to: datetime | None) -> str:
    """Build a SQL WHERE fragment for a date range (inclusive)."""
    parts = []
    if dt_from:
        parts.append(f"{column} >= '{dt_from.strftime('%Y-%m-%d')}'")
    if dt_to:
        parts.append(f"{column} <= '{dt_to.strftime('%Y-%m-%d')} 23:59:59'")
    return " AND ".join(parts) if parts else "1=1"


VALID_GRANULARITIES = {"daily", "weekly", "monthly"}


def _date_bucket(column: str, granularity: str = "daily") -> str:
    """Return a SQL expression that buckets a datetime column by the given granularity."""
    if granularity == "weekly":
        return f"DATE({column} - INTERVAL WEEKDAY({column}) DAY)"
    if granularity == "monthly":
        return f"DATE(DATE_FORMAT({column}, '%Y-%m-01'))"
    return f"DATE({column})"


def _domain_to_filters(domain: str | None, level: str | None = None) -> tuple[str, str]:
    """Convert a domain name to (hashtag_filter_json, hashtag_filter) clauses.

    Returns filter clauses for tweets_users_posts (JSON_CONTAINS OR chain)
    and tweets_hashtags_posts (target IN (...)) respectively.
    When *level* is provided, only hashtags from that taxonomy level are included.
    """
    if not domain:
        return ("", "")
    taxonomy = _load_taxonomy()
    levels = taxonomy.get(domain, {})
    all_tags: list[str] = []
    if level and level in levels:
        all_tags.extend(levels[level])
    else:
        for tags in levels.values():
            all_tags.extend(tags)
    if not all_tags:
        return ("", "")

    json_parts = [f"JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{t.lower()}\"'))" for t in all_tags]
    json_filter = f" AND ({' OR '.join(json_parts)})"

    target_list = ", ".join(f"'{t.lower()}'" for t in all_tags)
    target_filter = f" AND LOWER(target) IN ({target_list})"

    return (json_filter, target_filter)


@app.get("/api/analytics/overview")
def analytics_overview(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    compare: bool = False,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    granularity: Optional[str] = "daily",
):
    """Aggregated stats for the analytics dashboard with optional date range and comparison."""
    eng = _get_engine()
    suffix = _get_suffix()
    gran = granularity if granularity in VALID_GRANULARITIES else "daily"

    dt_from = _parse_date_param(date_from)
    dt_to = _parse_date_param(date_to)

    result = _analytics_for_range(
        eng, suffix, dt_from, dt_to, username, hashtag, domain, taxonomy_level, source, gran,
        include_posting_rates=True,
    )

    if compare and dt_from and dt_to:
        span = dt_to - dt_from
        prev_to = dt_from - __import__("datetime").timedelta(days=1)
        prev_from = prev_to - span
        result["previous"] = _analytics_for_range(eng, suffix, prev_from, prev_to, username, hashtag, domain, taxonomy_level, source, gran)
    elif compare and dt_from:
        span = datetime.now() - dt_from
        prev_to = dt_from - __import__("datetime").timedelta(days=1)
        prev_from = prev_to - span
        result["previous"] = _analytics_for_range(eng, suffix, prev_from, prev_to, username, hashtag, domain, taxonomy_level, source, gran)

    return result


def _posting_rates(
    conn, suffix: str, posts_sql: str, dt_from: datetime | None, dt_to: datetime | None, username: str | None,
) -> dict[str, Any]:
    rows = conn.execute(text(
        "SELECT author, SUM(daily_posts) AS post_count, MAX(daily_posts) AS peak_daily_posts, "
        "MIN(post_day) AS first_day, MAX(post_day) AS last_day FROM ("
        "SELECT LOWER(TRIM(username)) AS author, DATE(publication_date) AS post_day, COUNT(*) AS daily_posts "
        f"FROM ({posts_sql}) posts GROUP BY author, post_day"
        ") daily GROUP BY author"
    ).columns(first_day=Date(), last_day=Date())).all()
    start = dt_from.date() if dt_from else min((row.first_day for row in rows), default=None)
    end = dt_to.date() if dt_to else max((row.last_day for row in rows), default=None)
    authors_by_peak = Counter(row.peak_daily_posts for row in rows if row.author)
    try:
        discovery_threshold = load_config(CONFIG_PATH).profile_discovery_min_daily_posts
    except (OSError, ValueError, yaml.YAMLError):
        logger.warning("Daily discovery threshold unavailable", exc_info=True)
        discovery_threshold = None
    rates: dict[str, Any] = {
        "profile_discovery_min_daily_posts": discovery_threshold,
        "authors_by_peak_daily_posts": authors_by_peak,
        "users_with_three_post_day": sum(count for peak, count in authors_by_peak.items() if peak >= 3),
        "total_post_authors": conn.execute(text(
            "SELECT COUNT(DISTINCT NULLIF(LOWER(TRIM(username)), '')) "
            f"FROM ({_all_post_usernames_sql(suffix)}) authors"
        )).scalar_one(),
        "avg_posts_per_user_per_day": None,
        "avg_posts_per_tracked_user_per_day": None,
        "avg_posts_per_day_by_user": [],
    }
    if start is None or end is None or end < start:
        return rates

    days = (end - start).days + 1
    counts = {row.author: int(row.post_count) for row in rows if row.author}
    if counts:
        rates["avg_posts_per_user_per_day"] = sum(counts.values()) / (len(counts) * days)

    try:
        queued = conn.execute(text(
            f"SELECT username FROM `{_profile_schedule_table(suffix)}` WHERE eligible = 1"
        )).scalars()
        selected = username.lower() if username else None
        handles = [handle for handle in queued if selected is None or handle.lower() == selected]
        handles.sort(key=lambda handle: (-counts.get(handle.lower(), 0), handle.lower()))
        rates["avg_posts_per_day_by_user"] = [
            {"username": handle, "avg_posts_per_day": counts.get(handle.lower(), 0) / days}
            for handle in handles
        ]
    except SQLAlchemyError:
        logger.warning("Monitoring queue posting rates unavailable", exc_info=True)
        rates["avg_posts_per_day_by_user"] = None
        return rates

    if handles and discovery_threshold is not None:
        try:
            # The queue records eligibility but no admission reason. Recover daily discovery from saved posts.
            discovered = set(conn.execute(text(
                f"SELECT DISTINCT username FROM ({daily_discovery_sql(suffix)}) discovered WHERE post_day IS NOT NULL"
            ), {"min_daily_posts": discovery_threshold}).scalars())
            tracked = [handle.lower() for handle in handles if handle.lower() in discovered]
            if tracked:
                rates["avg_posts_per_tracked_user_per_day"] = sum(counts.get(handle, 0) for handle in tracked) / (
                    len(tracked) * days
                )
        except SQLAlchemyError:
            logger.warning("Discovered user posting rate unavailable", exc_info=True)

    return rates


def _analytics_for_range(
    eng, suffix: str, dt_from: datetime | None, dt_to: datetime | None,
    username: str | None = None, hashtag: str | None = None,
    domain: str | None = None, taxonomy_level: str | None = None,
    source: str | None = None, granularity: str = "daily", *, include_posting_rates: bool = False,
) -> dict[str, Any]:
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    result: dict[str, Any] = {}
    changes_tbl = f"post_changes_{suffix}"
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"

    changes_where = _date_clause("detected_at", dt_from, dt_to)
    tweets_where = _date_clause("publication_date", dt_from, dt_to)
    ht_where = _date_clause("publication_date", dt_from, dt_to)
    profiles_where = _date_clause("created_at", dt_from, dt_to)

    user_filter_changes = f" AND username = '{username}'" if username else ""
    user_filter_tweets = f" AND username = '{username}'" if username else ""
    user_filter_ht = f" AND username = '{username}'" if username else ""
    hashtag_filter = f" AND target = '{hashtag}'" if hashtag else ""
    hashtag_filter_json = f" AND JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)
    if domain_json:
        hashtag_filter_json += domain_json
        hashtag_filter += domain_target

    include_users = source != "hashtags"
    include_hashtags = source != "users"

    artifact_filter = " AND (change_category IS NULL OR change_category NOT IN ('url_artifact','translation_artifact','capture_artifact'))"

    with eng.connect() as conn:
        # Changes by day
        bucket_changes = _date_bucket("detected_at", granularity)
        try:
            rows = conn.execute(text(
                f"SELECT {bucket_changes} as day, change_type, COUNT(*) as cnt "
                f"FROM `{changes_tbl}` WHERE {changes_where}{user_filter_changes}{artifact_filter} "
                f"GROUP BY day, change_type ORDER BY day"
            )).fetchall()
            result["changes_by_day"] = [
                {"date": r[0].isoformat() if r[0] else None, "type": r[1], "count": r[2]} for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["changes_by_day"] = []

        # Top changed users
        try:
            rows = conn.execute(text(
                f"SELECT username, COUNT(*) as cnt FROM `{changes_tbl}` "
                f"WHERE {changes_where}{user_filter_changes}{artifact_filter} "
                f"GROUP BY username ORDER BY cnt DESC LIMIT 10"
            )).fetchall()
            result["top_changed_users"] = [{"username": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["top_changed_users"] = []

        # Top users found via hashtag searches (potential bots)
        if include_hashtags:
            try:
                ht_where_posts = _date_clause("publication_date", dt_from, dt_to)
                rows = conn.execute(text(
                    f"SELECT username, COUNT(*) as cnt FROM `{hashtags_tbl}` "
                    f"WHERE {ht_where_posts} AND username IS NOT NULL{user_filter_ht}{hashtag_filter} "
                    f"GROUP BY username ORDER BY cnt DESC LIMIT 20"
                )).fetchall()
                result["top_hashtag_users"] = [{"username": r[0], "count": r[1]} for r in rows]
            except Exception:
                result["top_hashtag_users"] = []
        else:
            result["top_hashtag_users"] = []

        # Tweets per day (combined from user + hashtag tables, deduplicated)
        dedup_ht = f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = `{hashtags_tbl}`.id)"
        bucket_pub = _date_bucket("publication_date", granularity)
        try:
            parts = []
            if include_users:
                parts.append(
                    f"SELECT {bucket_pub} as day, COUNT(*) as cnt "
                    f"FROM `{tweets_tbl}` WHERE {tweets_where}{user_filter_tweets}{hashtag_filter_json} "
                    f"GROUP BY day"
                )
            if include_hashtags:
                parts.append(
                    f"SELECT {bucket_pub} as day, COUNT(*) as cnt "
                    f"FROM `{hashtags_tbl}` WHERE {_date_clause('publication_date', dt_from, dt_to)}{user_filter_ht}{hashtag_filter}{dedup_ht} "
                    f"GROUP BY day"
                )
            if parts:
                union = " UNION ALL ".join(parts)
                rows = conn.execute(text(
                    f"SELECT day, SUM(cnt) as cnt FROM ({union}) combined GROUP BY day ORDER BY day"
                )).fetchall()
                result["tweets_per_day"] = [{"date": r[0].isoformat() if r[0] else None, "count": r[1]} for r in rows]
            else:
                result["tweets_per_day"] = []
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["tweets_per_day"] = []

        if include_posting_rates:
            try:
                posts_sql = _union_tweets_helper(
                    suffix, "id, username, publication_date",
                    where=f"AND {tweets_where}{user_filter_tweets} AND publication_date IS NOT NULL",
                    user_extra=hashtag_filter_json, hashtag_extra=hashtag_filter, source=source,
                )
                result.update(_posting_rates(conn, suffix, posts_sql, dt_from, dt_to, username))
            except SQLAlchemyError:
                logger.warning("Posting rates unavailable", exc_info=True)
                result.update(
                    authors_by_peak_daily_posts=None,
                    profile_discovery_min_daily_posts=None,
                    users_with_three_post_day=None,
                    total_post_authors=None,
                    avg_posts_per_user_per_day=None,
                    avg_posts_per_tracked_user_per_day=None,
                    avg_posts_per_day_by_user=None,
                )

        # Tweets by source (users vs hashtags)
        try:
            by_source: dict[str, dict] = {}
            if include_users:
                user_rows = conn.execute(text(
                    f"SELECT {bucket_pub} as day, COUNT(*) as cnt "
                    f"FROM `{tweets_tbl}` WHERE {tweets_where}{user_filter_tweets}{hashtag_filter_json} "
                    f"GROUP BY day ORDER BY day"
                )).fetchall()
                for r in user_rows:
                    d = r[0].isoformat() if r[0] else "unknown"
                    by_source.setdefault(d, {"date": d, "users": 0, "hashtags": 0})["users"] = r[1]
            if include_hashtags:
                ht_rows = conn.execute(text(
                    f"SELECT {bucket_pub} as day, COUNT(*) as cnt "
                    f"FROM `{hashtags_tbl}` WHERE {ht_where}{user_filter_ht}{hashtag_filter}{dedup_ht} "
                    f"GROUP BY day ORDER BY day"
                )).fetchall()
                for r in ht_rows:
                    d = r[0].isoformat() if r[0] else "unknown"
                    by_source.setdefault(d, {"date": d, "users": 0, "hashtags": 0})["hashtags"] = r[1]
            result["tweets_by_source"] = sorted(by_source.values(), key=lambda x: x["date"])
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["tweets_by_source"] = []

        # Top hashtags — counted in MySQL via JSON_TABLE to avoid loading all rows into Python
        try:
            tag_parts = []
            if include_users:
                tag_parts.append(
                    f"SELECT TRIM(LEADING '#' FROM LOWER(jt.tag)) as tag, COUNT(*) as cnt "
                    f"FROM `{tweets_tbl}`, JSON_TABLE(hashtags, '$[*]' COLUMNS(tag VARCHAR(255) PATH '$')) jt "
                    f"WHERE hashtags IS NOT NULL AND JSON_LENGTH(hashtags) > 0 AND {tweets_where}{user_filter_tweets}{hashtag_filter_json} "
                    f"GROUP BY tag"
                )
            if include_hashtags:
                tag_parts.append(
                    f"SELECT TRIM(LEADING '#' FROM LOWER(jt.tag)) as tag, COUNT(*) as cnt "
                    f"FROM `{hashtags_tbl}`, JSON_TABLE(hashtags, '$[*]' COLUMNS(tag VARCHAR(255) PATH '$')) jt "
                    f"WHERE hashtags IS NOT NULL AND JSON_LENGTH(hashtags) > 0 AND {ht_where}{user_filter_ht}{hashtag_filter}"
                    f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = `{hashtags_tbl}`.id) "
                    f"GROUP BY tag"
                )
            tag_query = (
                f"SELECT tag, SUM(cnt) as total FROM ({' UNION ALL '.join(tag_parts)}) combined "
                f"WHERE tag IS NOT NULL AND tag != '' "
                f"GROUP BY tag ORDER BY total DESC LIMIT 20"
            ) if tag_parts else None
            if tag_query:
                rows = conn.execute(text(tag_query)).fetchall()
                result["top_hashtags"] = [{"hashtag": r[0], "count": r[1]} for r in rows]
            else:
                result["top_hashtags"] = []
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["top_hashtags"] = []

        # Profile snapshot counts
        try:
            user_filter_p = f" AND username = '{username}'" if username else ""
            rows = conn.execute(text(
                f"SELECT username, COUNT(*) as cnt FROM `{profiles_tbl}` "
                f"WHERE {profiles_where}{user_filter_p} "
                f"GROUP BY username ORDER BY cnt DESC LIMIT 20"
            )).fetchall()
            result["profile_snapshot_counts"] = [{"username": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["profile_snapshot_counts"] = []

        # Username changes per user
        try:
            uc_user_filter = f" AND p.username = '{username}'" if username else ""
            rows = conn.execute(text(
                f"SELECT p.username, COALESCE(p.username_changes_count, 0) as changes "
                f"FROM `{profiles_tbl}` p "
                f"INNER JOIN (SELECT username, MAX(created_at) as max_ca FROM `{profiles_tbl}` WHERE {profiles_where} GROUP BY username) latest "
                f"ON p.username = latest.username AND p.created_at = latest.max_ca "
                f"WHERE {profiles_where}{uc_user_filter} "
                f"ORDER BY changes DESC, p.username ASC"
            )).fetchall()
            result["username_changes_per_user"] = [{"username": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["username_changes_per_user"] = []

        # Post changes by week
        try:
            rows = conn.execute(text(
                f"SELECT YEARWEEK(detected_at, 1) as yw, change_type, COUNT(*) as cnt "
                f"FROM `{changes_tbl}` WHERE {changes_where}{user_filter_changes}{artifact_filter} "
                f"GROUP BY yw, change_type ORDER BY yw"
            )).fetchall()
            result["post_changes_weekly"] = [{"week": str(r[0]), "type": r[1], "count": r[2]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["post_changes_weekly"] = []

        # Follower growth
        try:
            cfg_users: list[str] = []
            if CONFIG_PATH.exists():
                cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
                cfg_users = cfg.get("profile_users", []) or cfg.get("users", []) or []
            rows = conn.execute(text(
                f"SELECT p1.username, "
                f"  (SELECT followers FROM `{profiles_tbl}` WHERE username = p1.username AND {profiles_where} ORDER BY created_at DESC LIMIT 1) as latest_followers, "
                f"  (SELECT followers FROM `{profiles_tbl}` WHERE username = p1.username AND {profiles_where} ORDER BY created_at ASC LIMIT 1) as earliest_followers "
                f"FROM (SELECT DISTINCT username FROM `{profiles_tbl}` WHERE {profiles_where}) p1"
            )).fetchall()
            all_growth_raw = [
                {"username": r[0], "latest": r[1], "earliest": r[2], "delta": (r[1] or 0) - (r[2] or 0) if r[1] is not None and r[2] is not None else None}
                for r in rows
            ]
            all_growth = []
            for g in all_growth_raw:
                d = g["delta"]
                if d is None:
                    all_growth.append(g)
                    continue
                lo = min(abs(g["earliest"] or 0), abs(g["latest"] or 0))
                if lo > 0 and abs(d) > lo * 100:
                    continue
                all_growth.append(g)
            if username:
                result["follower_growth"] = [g for g in all_growth if g["username"].lower() == username.lower()]
            elif cfg_users:
                cfg_set = {u.lower() for u in cfg_users}
                result["follower_growth"] = [g for g in all_growth if g["username"].lower() in cfg_set]
            else:
                result["follower_growth"] = all_growth
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["follower_growth"] = []

        # Summary counts for stat cards
        try:
            user_count = 0
            ht_count = 0
            if include_users:
                user_count = conn.execute(text(
                    f"SELECT COUNT(*) FROM `{tweets_tbl}` WHERE {tweets_where}{user_filter_tweets}{hashtag_filter_json}"
                )).scalar() or 0
            if include_hashtags:
                ht_count = conn.execute(text(
                    f"SELECT COUNT(*) FROM `{hashtags_tbl}` WHERE {ht_where}{user_filter_ht}{hashtag_filter}{dedup_ht}"
                )).scalar() or 0
            result["total_tweets"] = user_count + ht_count
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["total_tweets"] = 0

        try:
            result["total_changes"] = conn.execute(text(
                f"SELECT COUNT(*) FROM `{changes_tbl}` WHERE {changes_where}{user_filter_changes}{artifact_filter}"
            )).scalar() or 0
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["total_changes"] = 0

        user_filter_profiles = f" AND username = '{username}'" if username else ""
        try:
            result["total_snapshots"] = conn.execute(text(
                f"SELECT COUNT(*) FROM `{profiles_tbl}` WHERE {profiles_where}{user_filter_profiles}"
            )).scalar() or 0
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["total_snapshots"] = 0

        try:
            result["total_profiles_tracked"] = conn.execute(text(
                f"SELECT COUNT(DISTINCT username) FROM `{profiles_tbl}` WHERE {profiles_where}{user_filter_profiles}"
            )).scalar() or 0
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["total_profiles_tracked"] = 0

    return result


@app.get("/api/analytics/engagement")
def analytics_engagement(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    granularity: Optional[str] = "daily",
):
    """Average engagement metrics (likes, retweets, views) over time + top tweets."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    eng = _get_engine()
    suffix = _get_suffix()
    gran = granularity if granularity in VALID_GRANULARITIES else "daily"
    dt_from = _parse_date_param(date_from)
    dt_to = _parse_date_param(date_to)

    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    where = _date_clause("publication_date", dt_from, dt_to)
    user_filter = f" AND username = '{username}'" if username else ""
    ht_filter = f" AND target = '{hashtag}'" if hashtag else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)
    if domain_json:
        ht_filter_json += domain_json
        ht_filter += domain_target

    include_users = source != "hashtags"
    include_hashtags = source != "users"
    bucket = _date_bucket("publication_date", gran)
    dedup_ht = f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = `{hashtags_tbl}`.id)"

    with eng.connect() as conn:
        # Engagement over time (deduplicated)
        parts = []
        if include_users:
            parts.append(
                f"SELECT {bucket} as day, likes, retweets, views FROM `{tweets_tbl}` "
                f"WHERE {where}{user_filter}{ht_filter_json}"
            )
        if include_hashtags:
            parts.append(
                f"SELECT {bucket} as day, likes, retweets, views FROM `{hashtags_tbl}` "
                f"WHERE {_date_clause('publication_date', dt_from, dt_to)}{user_filter}{ht_filter}{dedup_ht}"
            )

        engagement_over_time = []
        if parts:
            union = " UNION ALL ".join(parts)
            try:
                rows = conn.execute(text(
                    f"SELECT day, AVG(likes) as avg_likes, AVG(retweets) as avg_retweets, "
                    f"AVG(views) as avg_views, COUNT(*) as cnt "
                    f"FROM ({union}) t GROUP BY day ORDER BY day"
                )).fetchall()
                engagement_over_time = [
                    {"date": r[0].isoformat() if r[0] else None, "avg_likes": round(float(r[1] or 0), 1),
                     "avg_retweets": round(float(r[2] or 0), 1), "avg_views": round(float(r[3] or 0), 1),
                     "count": int(r[4])}
                    for r in rows
                ]
            except Exception:
                pass

        # Top tweets by engagement (deduplicated)
        top_parts = []
        if include_users:
            top_parts.append(
                f"SELECT id, username, text, likes, retweets, views, publication_date, "
                f"COALESCE(likes,0)+COALESCE(retweets,0) as engagement "
                f"FROM `{tweets_tbl}` WHERE {where}{user_filter}{ht_filter_json}"
            )
        if include_hashtags:
            top_parts.append(
                f"SELECT id, username, text, likes, retweets, views, publication_date, "
                f"COALESCE(likes,0)+COALESCE(retweets,0) as engagement "
                f"FROM `{hashtags_tbl}` WHERE {_date_clause('publication_date', dt_from, dt_to)}{user_filter}{ht_filter}{dedup_ht}"
            )

        top_tweets = []
        if top_parts:
            union_top = " UNION ALL ".join(top_parts)
            try:
                rows = conn.execute(text(
                    f"SELECT id, username, text, likes, retweets, views, publication_date "
                    f"FROM ({union_top}) t ORDER BY engagement DESC LIMIT 10"
                )).fetchall()
                top_tweets = [
                    {"id": str(r[0]), "username": r[1], "text": (r[2] or "")[:200],
                     "likes": r[3], "retweets": r[4], "views": r[5],
                     "date": r[6].isoformat() if r[6] else None}
                    for r in rows
                ]
            except Exception:
                pass

    return {"engagement_over_time": engagement_over_time, "top_tweets": top_tweets}


# ── Comment Analytics ──────────────────────────────────────────────────

def _ensure_comment_sentiment_table(eng, tbl: str):
    """Create the comment_sentiment table if it doesn't exist."""
    with eng.begin() as conn:
        conn.execute(text(
            f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
            f"  tweet_id BIGINT NOT NULL,"
            f"  comment_id VARCHAR(64) NOT NULL,"
            f"  compound_score FLOAT,"
            f"  positive FLOAT,"
            f"  negative FLOAT,"
            f"  neutral FLOAT,"
            f"  label VARCHAR(16),"
            f"  model_used VARCHAR(64),"
            f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
            f"  translated_text TEXT NULL,"
            f"  source_lang VARCHAR(8) NULL,"
            f"  joy FLOAT NULL,"
            f"  sadness FLOAT NULL,"
            f"  anger FLOAT NULL,"
            f"  surprise FLOAT NULL,"
            f"  disgust FLOAT NULL,"
            f"  fear FLOAT NULL,"
            f"  others_emotion FLOAT NULL,"
            f"  dominant_emotion VARCHAR(16) NULL,"
            f"  hateful FLOAT NULL,"
            f"  targeted FLOAT NULL,"
            f"  aggressive FLOAT NULL,"
            f"  is_hateful TINYINT(1) NULL,"
            f"  PRIMARY KEY (tweet_id, comment_id)"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
        ))


def _bulk_upsert_comment_sentiment(eng, table_name: str, rows: list[dict]):
    """Bulk INSERT ... ON DUPLICATE KEY UPDATE for comment sentiment rows."""
    if not rows:
        return
    from datetime import datetime as _dt, timezone as _tz
    now = _dt.now(_tz.utc).strftime("%Y-%m-%d %H:%M:%S")

    all_cols = [
        "tweet_id", "comment_id", "compound_score", "positive", "negative", "neutral",
        "label", "model_used", "computed_at",
        "translated_text", "source_lang",
        "joy", "sadness", "anger", "surprise", "disgust", "fear", "others_emotion",
        "dominant_emotion", "hateful", "targeted", "aggressive", "is_hateful",
    ]

    def _sql_val(v):
        if v is None:
            return "NULL"
        if isinstance(v, (int, float)):
            return str(v)
        s = str(v).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{s}'"

    values_parts = []
    for r in rows:
        vals = []
        for c in all_cols:
            if c == "computed_at":
                vals.append(f"'{now}'")
            else:
                vals.append(_sql_val(r.get(c)))
        values_parts.append(f"({','.join(vals)})")

    values_sql = ",".join(values_parts)
    update_cols = [c for c in all_cols if c not in ("tweet_id", "comment_id")]
    update_parts = ",".join(f"{c}=VALUES({c})" for c in update_cols)

    sql = (
        f"INSERT INTO `{table_name}` ({','.join(all_cols)}) "
        f"VALUES {values_sql} "
        f"ON DUPLICATE KEY UPDATE {update_parts}"
    )
    with eng.begin() as conn:
        conn.execute(text(sql))


def _comment_json_table_sub(tbl: str, alias: str, date_clause: str,
                             user_filter: str, ht_filter: str,
                             commenter_filter: str) -> str:
    """Build a subquery that unnests comments_json via JSON_TABLE."""
    return (
        f"SELECT {alias}.id AS tweet_id, {alias}.username AS tweet_author, "
        f"  {alias}.text AS tweet_text, {alias}.publication_date, "
        f"  {alias}.url AS tweet_url, "
        f"  jt.author AS commenter, jt.comment_text AS comment_text, "
        f"  jt.ts AS comment_ts, jt.comment_type, jt.comment_id "
        f"FROM `{tbl}` {alias}, "
        f"JSON_TABLE({alias}.comments_json, '$[*]' COLUMNS( "
        f"  author VARCHAR(255) PATH '$.author', "
        f"  comment_text TEXT PATH '$.text', "
        f"  ts VARCHAR(64) PATH '$.timestamp', "
        f"  comment_type VARCHAR(32) PATH '$.type', "
        f"  comment_id VARCHAR(64) PATH '$.id' "
        f")) jt "
        f"WHERE JSON_TYPE({alias}.comments_json) = 'ARRAY' "
        f"  AND JSON_LENGTH({alias}.comments_json) > 0 "
        f"  AND jt.author IS NOT NULL "
        f"  AND {date_clause}"
        f"{user_filter}{ht_filter}{commenter_filter}"
    )


@app.get("/api/analytics/comments")
def analytics_comments(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    granularity: Optional[str] = "daily",
    commenter: Optional[str] = None,
):
    """Aggregated comment analytics from comments_json."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    _check_sql_param(commenter, "commenter")
    eng = _get_engine()
    suffix = _get_suffix()
    gran = granularity if granularity in VALID_GRANULARITIES else "daily"
    dt_from = _parse_date_param(date_from)
    dt_to = _parse_date_param(date_to)

    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    csent_tbl = f"comment_sentiment_{suffix}"

    date_where = _date_clause("publication_date", dt_from, dt_to)
    user_filter = f" AND {{}}.username = '{username}'" if username else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER({{}}.hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""
    ht_filter_target = f" AND {{}}.target = '{hashtag}'" if hashtag else ""
    commenter_filter = f" AND jt.author = '{commenter}'" if commenter else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)

    include_users = source != "hashtags"
    include_hashtags = source != "users"

    dedup_ht = f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = sh.id)"

    parts = []
    if include_users:
        uf = user_filter.format("su") if user_filter else ""
        hf = ht_filter_json.format("su") if ht_filter_json else ""
        if domain_json:
            hf += domain_json.replace("hashtags", "su.hashtags").replace("LOWER(su.hashtags.hashtags)", "LOWER(su.hashtags)")
            hf = hf.replace("JSON_CONTAINS(LOWER(su.hashtags)", "JSON_CONTAINS(LOWER(su.hashtags)")
        parts.append(_comment_json_table_sub(tweets_tbl, "su", date_where, uf, hf, commenter_filter))
    if include_hashtags:
        uf = user_filter.format("sh") if user_filter else ""
        hf = ht_filter_target.format("sh") if ht_filter_target else ""
        if domain_target:
            hf += domain_target.replace("target", "sh.target")
        parts.append(_comment_json_table_sub(hashtags_tbl, "sh", date_where.replace("publication_date", "sh.publication_date") if "publication_date" in date_where else date_where, uf, hf + dedup_ht, commenter_filter))

    if not parts:
        return _empty_comment_analytics()

    union_sql = " UNION ALL ".join(parts)
    cte = f"WITH comments AS ({union_sql})"

    result: dict[str, Any] = {}

    with eng.connect() as conn:
        # Total comments & unique commenters
        try:
            row = conn.execute(text(
                f"{cte} SELECT COUNT(*) AS total, COUNT(DISTINCT commenter) AS uniq FROM comments"
            )).fetchone()
            result["total_comments"] = int(row[0]) if row else 0
            result["total_unique_commenters"] = int(row[1]) if row else 0
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["total_comments"] = 0
            result["total_unique_commenters"] = 0

        # Comments per day (bucketed by comment timestamp when available, else publication_date)
        bucket_expr = _date_bucket("COALESCE(STR_TO_DATE(comment_ts, '%Y-%m-%dT%H:%i:%s.000Z'), publication_date)", gran)
        try:
            rows = conn.execute(text(
                f"{cte} SELECT {bucket_expr} AS day, COUNT(*) AS cnt "
                f"FROM comments GROUP BY day ORDER BY day"
            )).fetchall()
            result["comments_per_day"] = [
                {"date": r[0].isoformat() if r[0] else None, "count": int(r[1])} for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["comments_per_day"] = []

        # Top commenters
        try:
            rows = conn.execute(text(
                f"{cte} SELECT commenter, COUNT(*) AS cnt "
                f"FROM comments GROUP BY commenter ORDER BY cnt DESC LIMIT 15"
            )).fetchall()
            result["top_commenters"] = [{"author": r[0], "count": int(r[1])} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["top_commenters"] = []

        # All unique commenters (for filter dropdown)
        try:
            rows = conn.execute(text(
                f"{cte} SELECT DISTINCT commenter FROM comments ORDER BY commenter"
            )).fetchall()
            result["all_commenters"] = [r[0] for r in rows if r[0]]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["all_commenters"] = []

        # Comments per monitored user (whose posts get the most comments)
        try:
            rows = conn.execute(text(
                f"{cte} SELECT tweet_author, COUNT(*) AS total, "
                f"  COUNT(DISTINCT commenter) AS uniq_commenters, "
                f"  COUNT(*) / COUNT(DISTINCT tweet_id) AS avg_per_post "
                f"FROM comments GROUP BY tweet_author ORDER BY total DESC LIMIT 15"
            )).fetchall()
            result["comments_per_user"] = [
                {"username": r[0], "total_comments": int(r[1]),
                 "unique_commenters": int(r[2]),
                 "avg_per_post": round(float(r[3]), 1)} for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["comments_per_user"] = []

        # Comment type breakdown (reply vs quote_tweet)
        try:
            rows = conn.execute(text(
                f"{cte} SELECT COALESCE(comment_type, 'reply') AS ctype, COUNT(*) AS cnt "
                f"FROM comments GROUP BY ctype ORDER BY cnt DESC"
            )).fetchall()
            result["type_breakdown"] = [{"type": r[0], "count": int(r[1])} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["type_breakdown"] = []

        # Top commented posts
        try:
            rows = conn.execute(text(
                f"{cte} SELECT tweet_id, tweet_author, tweet_text, COUNT(*) AS cnt, "
                f"  MAX(tweet_url) AS tweet_url "
                f"FROM comments GROUP BY tweet_id, tweet_author, tweet_text "
                f"ORDER BY cnt DESC LIMIT 10"
            )).fetchall()
            result["top_commented_posts"] = [
                {"tweet_id": str(r[0]), "username": r[1],
                 "text": (r[2] or "")[:200], "comment_count": int(r[3]),
                 "tweet_url": r[4] or ""} for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["top_commented_posts"] = []

        # Comment sentiment summary (if table exists)
        result["comment_sentiment_summary"] = None
        result["daily_comment_sentiment"] = None
        result["comment_emotion_counts"] = []
        result["comment_daily_emotions"] = []
        result["comment_hate_stats"] = None
        result["comment_daily_hate"] = []
        result["comment_top_negative"] = []
        result["comment_top_positive"] = []
        result["comment_top_hateful"] = []
        result["comment_sentiment_by_commenter"] = []
        result["comment_sentiment_distribution"] = []
        cs_join = (
            f"INNER JOIN `{csent_tbl}` cs "
            f"ON c.tweet_id = cs.tweet_id AND c.comment_id COLLATE utf8mb4_unicode_ci = cs.comment_id"
        )
        try:
            _ensure_comment_sentiment_table(eng, csent_tbl)
            row = conn.execute(text(
                f"{cte} SELECT "
                f"  SUM(CASE WHEN cs.label = 'positive' THEN 1 ELSE 0 END) AS pos, "
                f"  SUM(CASE WHEN cs.label = 'neutral' THEN 1 ELSE 0 END) AS neu, "
                f"  SUM(CASE WHEN cs.label = 'negative' THEN 1 ELSE 0 END) AS neg, "
                f"  AVG(cs.compound_score) AS avg_compound "
                f"FROM comments c {cs_join}"
            )).fetchone()
            if row and row[0] is not None and (int(row[0]) + int(row[1]) + int(row[2])) > 0:
                result["comment_sentiment_summary"] = {
                    "positive": int(row[0]), "neutral": int(row[1]),
                    "negative": int(row[2]),
                    "avg_compound": round(float(row[3] or 0), 4),
                }

            # Daily comment sentiment
            rows = conn.execute(text(
                f"{cte} SELECT {bucket_expr.replace('comment_ts', 'c.comment_ts').replace('publication_date', 'c.publication_date') if 'c.' not in bucket_expr else bucket_expr} AS day, "
                f"  AVG(cs.compound_score) AS avg_compound, COUNT(*) AS cnt "
                f"FROM comments c {cs_join} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            if rows:
                result["daily_comment_sentiment"] = [
                    {"date": r[0].isoformat() if r[0] else None,
                     "avg_compound": round(float(r[1] or 0), 4),
                     "count": int(r[2])} for r in rows
                ]

            # Emotion counts
            rows = conn.execute(text(
                f"{cte} SELECT cs.dominant_emotion, COUNT(*) AS cnt "
                f"FROM comments c {cs_join} "
                f"WHERE cs.dominant_emotion IS NOT NULL "
                f"GROUP BY cs.dominant_emotion ORDER BY cnt DESC"
            )).fetchall()
            result["comment_emotion_counts"] = [
                {"emotion": r[0], "count": int(r[1])} for r in rows if r[0]
            ]

            # Daily emotions
            rows = conn.execute(text(
                f"{cte} SELECT {bucket_expr.replace('comment_ts', 'c.comment_ts').replace('publication_date', 'c.publication_date') if 'c.' not in bucket_expr else bucket_expr} AS day, "
                f"  AVG(cs.joy) AS joy, AVG(cs.sadness) AS sadness, AVG(cs.anger) AS anger, "
                f"  AVG(cs.surprise) AS surprise, AVG(cs.fear) AS fear, COUNT(*) AS cnt "
                f"FROM comments c {cs_join} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            if rows:
                result["comment_daily_emotions"] = [
                    {"date": r[0].isoformat() if r[0] else None,
                     "joy": round(float(r[1] or 0), 4), "sadness": round(float(r[2] or 0), 4),
                     "anger": round(float(r[3] or 0), 4), "surprise": round(float(r[4] or 0), 4),
                     "fear": round(float(r[5] or 0), 4), "count": int(r[6])} for r in rows
                ]

            # Hate speech stats
            row = conn.execute(text(
                f"{cte} SELECT "
                f"  SUM(CASE WHEN cs.is_hateful = 1 THEN 1 ELSE 0 END), "
                f"  SUM(CASE WHEN cs.targeted > 0.5 THEN 1 ELSE 0 END), "
                f"  SUM(CASE WHEN cs.aggressive > 0.5 THEN 1 ELSE 0 END) "
                f"FROM comments c {cs_join}"
            )).fetchone()
            if row and any(r is not None for r in row):
                result["comment_hate_stats"] = {
                    "total_hateful": int(row[0] or 0),
                    "total_targeted": int(row[1] or 0),
                    "total_aggressive": int(row[2] or 0),
                }

            # Daily hate
            rows = conn.execute(text(
                f"{cte} SELECT {bucket_expr.replace('comment_ts', 'c.comment_ts').replace('publication_date', 'c.publication_date') if 'c.' not in bucket_expr else bucket_expr} AS day, "
                f"  SUM(CASE WHEN cs.is_hateful = 1 THEN 1 ELSE 0 END) AS hateful, "
                f"  SUM(CASE WHEN cs.targeted > 0.5 THEN 1 ELSE 0 END) AS targeted, "
                f"  SUM(CASE WHEN cs.aggressive > 0.5 THEN 1 ELSE 0 END) AS aggressive "
                f"FROM comments c {cs_join} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            if rows:
                result["comment_daily_hate"] = [
                    {"date": r[0].isoformat() if r[0] else None,
                     "hateful": int(r[1] or 0), "targeted": int(r[2] or 0),
                     "aggressive": int(r[3] or 0)} for r in rows
                ]

            # Top negative comments
            rows = conn.execute(text(
                f"{cte} SELECT c.comment_id, c.commenter, c.comment_text, cs.compound_score, "
                f"  c.tweet_author, c.tweet_url, c.comment_ts "
                f"FROM comments c {cs_join} "
                f"WHERE cs.compound_score IS NOT NULL "
                f"ORDER BY cs.compound_score ASC LIMIT 10"
            )).fetchall()
            result["comment_top_negative"] = [
                {"comment_id": r[0] or "", "author": r[1] or "", "text": (r[2] or "")[:200],
                 "compound": round(float(r[3]), 4), "tweet_author": r[4] or "",
                 "tweet_url": r[5] or "", "timestamp": r[6] or ""} for r in rows
            ]

            # Top positive comments
            rows = conn.execute(text(
                f"{cte} SELECT c.comment_id, c.commenter, c.comment_text, cs.compound_score, "
                f"  c.tweet_author, c.tweet_url, c.comment_ts "
                f"FROM comments c {cs_join} "
                f"WHERE cs.compound_score IS NOT NULL "
                f"ORDER BY cs.compound_score DESC LIMIT 10"
            )).fetchall()
            result["comment_top_positive"] = [
                {"comment_id": r[0] or "", "author": r[1] or "", "text": (r[2] or "")[:200],
                 "compound": round(float(r[3]), 4), "tweet_author": r[4] or "",
                 "tweet_url": r[5] or "", "timestamp": r[6] or ""} for r in rows
            ]

            # Top hateful comments
            rows = conn.execute(text(
                f"{cte} SELECT c.comment_id, c.commenter, c.comment_text, "
                f"  cs.hateful, cs.targeted, cs.aggressive, "
                f"  c.tweet_author, c.tweet_url, c.comment_ts "
                f"FROM comments c {cs_join} "
                f"WHERE cs.hateful IS NOT NULL "
                f"ORDER BY cs.hateful DESC LIMIT 10"
            )).fetchall()
            result["comment_top_hateful"] = [
                {"comment_id": r[0] or "", "author": r[1] or "", "text": (r[2] or "")[:200],
                 "hateful": round(float(r[3] or 0), 4), "targeted": round(float(r[4] or 0), 4),
                 "aggressive": round(float(r[5] or 0), 4), "tweet_author": r[6] or "",
                 "tweet_url": r[7] or "", "timestamp": r[8] or ""} for r in rows
            ]

            # Per-commenter sentiment breakdown
            rows = conn.execute(text(
                f"{cte} SELECT c.commenter, AVG(cs.compound_score) AS avg_c, "
                f"  STDDEV(cs.compound_score) AS std_c, COUNT(*) AS cnt, "
                f"  SUM(CASE WHEN cs.label='positive' THEN 1 ELSE 0 END) AS pos, "
                f"  SUM(CASE WHEN cs.label='neutral' THEN 1 ELSE 0 END) AS neu, "
                f"  SUM(CASE WHEN cs.label='negative' THEN 1 ELSE 0 END) AS neg "
                f"FROM comments c {cs_join} "
                f"GROUP BY c.commenter ORDER BY cnt DESC LIMIT 15"
            )).fetchall()
            result["comment_sentiment_by_commenter"] = [
                {"author": r[0] or "", "avg_compound": round(float(r[1] or 0), 4),
                 "std": round(float(r[2] or 0), 4), "count": int(r[3]),
                 "positive": int(r[4]), "neutral": int(r[5]), "negative": int(r[6])} for r in rows
            ]

            # Sentiment distribution histogram
            rows = conn.execute(text(
                f"{cte} SELECT "
                f"  CASE "
                f"    WHEN cs.compound_score < -0.6 THEN 'Very Negative' "
                f"    WHEN cs.compound_score < -0.2 THEN 'Negative' "
                f"    WHEN cs.compound_score < 0.2 THEN 'Neutral' "
                f"    WHEN cs.compound_score < 0.6 THEN 'Positive' "
                f"    ELSE 'Very Positive' "
                f"  END AS bucket, COUNT(*) AS cnt "
                f"FROM comments c {cs_join} "
                f"WHERE cs.compound_score IS NOT NULL "
                f"GROUP BY bucket ORDER BY MIN(cs.compound_score)"
            )).fetchall()
            result["comment_sentiment_distribution"] = [
                {"bucket": r[0], "count": int(r[1])} for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

    return result


def _empty_comment_analytics() -> dict:
    return {
        "total_comments": 0,
        "total_unique_commenters": 0,
        "comments_per_day": [],
        "top_commenters": [],
        "comments_per_user": [],
        "type_breakdown": [],
        "top_commented_posts": [],
        "all_commenters": [],
        "comment_sentiment_summary": None,
        "daily_comment_sentiment": None,
        "comment_emotion_counts": [],
        "comment_daily_emotions": [],
        "comment_hate_stats": None,
        "comment_daily_hate": [],
        "comment_top_negative": [],
        "comment_top_positive": [],
        "comment_top_hateful": [],
        "comment_sentiment_by_commenter": [],
        "comment_sentiment_distribution": [],
    }


@app.get("/api/comments/by-date")
def get_comments_by_date(
    date: str = Query(..., description="Date in YYYY-MM-DD format"),
    date_to: Optional[str] = None,
    limit: int = Query(50, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    commenter: Optional[str] = None,
    sentiment_label: Optional[str] = None,
    comment_type: Optional[str] = None,
    tweet_id: Optional[str] = None,
    emotion: Optional[str] = None,
    hate_type: Optional[str] = None,
):
    """Return individual comments for a given date (or range) for drill-down."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    _check_sql_param(commenter, "commenter")
    _check_sql_param(emotion, "emotion")
    _check_sql_param(sentiment_label, "sentiment_label")
    _check_sql_param(hate_type, "hate_type")
    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    csent_tbl = f"comment_sentiment_{suffix}"

    if date_to:
        date_where = f"publication_date >= '{date}' AND publication_date <= '{date_to} 23:59:59'"
    else:
        date_where = f"DATE(publication_date) = '{date}'"

    user_filter = f" AND {{}}.username = '{username}'" if username else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER({{}}.hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""
    ht_filter_target = f" AND {{}}.target = '{hashtag}'" if hashtag else ""
    commenter_filter = f" AND jt.author = '{commenter}'" if commenter else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)

    include_users = source != "hashtags"
    include_hashtags = source != "users"

    dedup_ht = f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = sh.id)"

    parts = []
    if include_users:
        uf = user_filter.format("su") if user_filter else ""
        hf = ht_filter_json.format("su") if ht_filter_json else ""
        if domain_json:
            hf += domain_json.replace("hashtags", "su.hashtags").replace("LOWER(su.hashtags.hashtags)", "LOWER(su.hashtags)")
        parts.append(_comment_json_table_sub(tweets_tbl, "su", date_where, uf, hf, commenter_filter))
    if include_hashtags:
        uf = user_filter.format("sh") if user_filter else ""
        hf = ht_filter_target.format("sh") if ht_filter_target else ""
        if domain_target:
            hf += domain_target.replace("target", "sh.target")
        parts.append(_comment_json_table_sub(
            hashtags_tbl, "sh",
            date_where.replace("publication_date", "sh.publication_date") if "publication_date" in date_where else date_where,
            uf, hf + dedup_ht, commenter_filter,
        ))

    if not parts:
        return {"data": [], "total": 0, "date": date}

    union_sql = " UNION ALL ".join(parts)
    cte = f"WITH comments AS ({union_sql})"

    extra_filter = ""
    if comment_type:
        extra_filter += f" AND COALESCE(c.comment_type, 'reply') = '{comment_type}'"
    if tweet_id:
        extra_filter += f" AND c.tweet_id = '{tweet_id}'"

    sent_join = ""
    sent_cols = ", NULL AS compound_score, NULL AS sent_label, NULL AS dominant_emotion, NULL AS hateful, NULL AS targeted, NULL AS aggressive"
    sent_filter = ""
    try:
        _ensure_comment_sentiment_table(eng, csent_tbl)
        sent_join = (
            f"LEFT JOIN `{csent_tbl}` cs "
            f"ON c.tweet_id = cs.tweet_id AND c.comment_id COLLATE utf8mb4_unicode_ci = cs.comment_id"
        )
        sent_cols = ", cs.compound_score, cs.label AS sent_label, cs.dominant_emotion, cs.hateful, cs.targeted, cs.aggressive"
        if sentiment_label in ("positive", "neutral", "negative"):
            sent_join = sent_join.replace("LEFT JOIN", "JOIN")
            sent_filter = f" AND cs.label = '{sentiment_label}'"
        if emotion:
            sent_join = sent_join.replace("LEFT JOIN", "JOIN")
            sent_filter += f" AND cs.dominant_emotion = '{emotion}'"
        if hate_type in ("hateful", "targeted", "aggressive"):
            sent_join = sent_join.replace("LEFT JOIN", "JOIN")
            sent_filter += f" AND cs.{hate_type} > 0.5"
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)

    try:
        with eng.connect() as conn:
            count_sql = (
                f"{cte} SELECT COUNT(*) FROM comments c {sent_join} "
                f"WHERE 1=1{extra_filter}{sent_filter}"
            )
            total = conn.execute(text(count_sql)).scalar() or 0

            data_sql = (
                f"{cte} SELECT c.comment_id, c.commenter AS author, c.comment_text AS text, "
                f"c.comment_ts AS timestamp, COALESCE(c.comment_type, 'reply') AS type, "
                f"c.tweet_id, c.tweet_author, c.tweet_text, c.tweet_url{sent_cols} "
                f"FROM comments c {sent_join} "
                f"WHERE 1=1{extra_filter}{sent_filter} "
                f"ORDER BY c.comment_ts DESC LIMIT :lim OFFSET :off"
            )
            rows = conn.execute(text(data_sql), {"lim": limit, "off": offset}).fetchall()

            data = []
            for r in rows:
                tid = str(r[5]) if r[5] else None
                tweet_url = r[8] or ""
                url = f"https://x.com/{r[1]}/status/{r[0]}" if r[0] and r[1] else None
                data.append({
                    "comment_id": r[0] or "",
                    "author": r[1] or "",
                    "text": r[2] or "",
                    "timestamp": r[3] or "",
                    "type": r[4] or "reply",
                    "tweet_id": tid,
                    "tweet_author": r[6] or "",
                    "tweet_text": (r[7] or "")[:200],
                    "tweet_url": tweet_url,
                    "url": url,
                    "compound_score": round(float(r[9]), 4) if r[9] is not None else None,
                    "sentiment_label": r[10] if r[10] else None,
                    "dominant_emotion": r[11] if r[11] else None,
                    "hateful": round(float(r[12]), 4) if r[12] is not None else None,
                    "targeted": round(float(r[13]), 4) if r[13] is not None else None,
                    "aggressive": round(float(r[14]), 4) if r[14] is not None else None,
                })

            return {"data": data, "total": total, "date": date}
    except Exception as exc:
        logger.error("get_comments_by_date failed", exc_info=True)
        return {"data": [], "total": 0, "date": date, "error": str(exc)}


@app.post("/api/sentiment/compute-comments")
def sentiment_compute_comments(
    batch_size: int = Query(500, ge=50, le=5000),
):
    """Score comments with pysentimiento (sentiment + emotion + hate speech)."""
    try:
        from src.nlp.sentiment import SentimentAnalyzer

        eng = _get_engine()
        suffix = _get_suffix()

        csent_tbl = f"comment_sentiment_{suffix}"
        tweets_tbl = f"tweets_users_posts_{suffix}"
        hashtags_tbl = f"tweets_hashtags_posts_{suffix}"

        _ensure_comment_sentiment_table(eng, csent_tbl)

        analyzer = SentimentAnalyzer()
        total_scored = 0
        total_translated = 0

        for tbl_name in [tweets_tbl, hashtags_tbl]:
            try:
                extract_sql = (
                    f"SELECT t.id AS tweet_id, jt.comment_id, jt.comment_text "
                    f"FROM `{tbl_name}` t, "
                    f"JSON_TABLE(t.comments_json, '$[*]' COLUMNS( "
                    f"  comment_id VARCHAR(64) PATH '$.id', "
                    f"  comment_text TEXT PATH '$.text' "
                    f")) jt "
                    f"WHERE JSON_TYPE(t.comments_json) = 'ARRAY' "
                    f"  AND JSON_LENGTH(t.comments_json) > 0 "
                    f"  AND jt.comment_id IS NOT NULL "
                    f"  AND jt.comment_text IS NOT NULL "
                    f"  AND LENGTH(TRIM(jt.comment_text)) > 0 "
                    f"  AND NOT EXISTS ( "
                    f"    SELECT 1 FROM `{csent_tbl}` cs "
                    f"    WHERE cs.tweet_id = t.id AND cs.comment_id = CONVERT(jt.comment_id USING utf8mb4) COLLATE utf8mb4_unicode_ci "
                    f"  ) "
                    f"LIMIT :limit"
                )

                with eng.connect() as conn:
                    rows = conn.execute(text(extract_sql), {"limit": batch_size}).fetchall()

                if not rows:
                    continue

                tweet_ids = [r[0] for r in rows]
                comment_ids = [r[1] for r in rows]
                texts = [r[2] or "" for r in rows]
                scores = analyzer.analyze_batch(texts)

                upsert_rows = []
                for tid, cid, score in zip(tweet_ids, comment_ids, scores):
                    row = _score_to_upsert_row(tid, score)
                    row["comment_id"] = cid
                    upsert_rows.append(row)
                    if score.get("translated_text"):
                        total_translated += 1

                if upsert_rows:
                    _bulk_upsert_comment_sentiment(eng, csent_tbl, upsert_rows)
                    total_scored += len(upsert_rows)
            except Exception:
                logger.warning("Comment scoring batch failed", exc_info=True)

        return {"status": "ok", "scored": total_scored, "translated": total_translated}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


@app.get("/api/analytics/activity-heatmap")
def analytics_activity_heatmap(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
):
    """Returns posting activity as a day-of-week x hour-of-day heatmap."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    eng = _get_engine()
    suffix = _get_suffix()
    dt_from = _parse_date_param(date_from)
    dt_to = _parse_date_param(date_to)

    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    where = _date_clause("publication_date", dt_from, dt_to)
    user_filter = f" AND username = '{username}'" if username else ""
    ht_filter = f" AND target = '{hashtag}'" if hashtag else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)
    if domain_json:
        ht_filter_json += domain_json
        ht_filter += domain_target

    grid = [[0] * 24 for _ in range(7)]

    try:
        with eng.connect() as conn:
            # Build a deduplicated union across both tweet tables (user-table
            # row wins on collision). Hashtag/domain filters differ between
            # the two tables (JSON vs target column), so the WHERE clause is
            # applied per-leg before dedup.
            user_where = f"{where}{user_filter}{ht_filter_json} AND publication_date IS NOT NULL"
            ht_where = f"{where}{user_filter}{ht_filter} AND publication_date IS NOT NULL"

            if source == "users":
                union_sql = (
                    f"SELECT publication_date FROM `{tweets_tbl}` WHERE {user_where}"
                )
            elif source == "hashtags":
                union_sql = (
                    f"SELECT publication_date FROM `{hashtags_tbl}` WHERE {ht_where}"
                )
            else:
                union_sql = (
                    f"SELECT publication_date FROM `{tweets_tbl}` WHERE {user_where} "
                    f"UNION ALL "
                    f"SELECT publication_date FROM `{hashtags_tbl}` _ht WHERE {ht_where} "
                    f"AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = _ht.id)"
                )

            rows = conn.execute(text(
                f"SELECT DAYOFWEEK(publication_date) as dow, HOUR(publication_date) as hr, COUNT(*) as cnt "
                f"FROM ({union_sql}) deduped "
                f"GROUP BY dow, hr"
            )).fetchall()
            for r in rows:
                dow = (r[0] - 1) % 7  # MySQL: 1=Sun -> 0=Sun; shift to Mon=0
                dow = (dow - 1) % 7    # Mon=0, Tue=1, ..., Sun=6
                grid[dow][r[1]] += r[2]
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)

    days = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    return {"days": days, "hours": list(range(24)), "grid": grid}


@app.get("/api/analytics/profile-history")
def analytics_profile_history(username: str = Query(..., description="Username to get history for")):
    """Returns all profile snapshots for a user, ordered by date, with contamination flags."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = _table(f"user_profiles_{suffix}")

    stmt = select(tbl).where(tbl.c.username == username).order_by(tbl.c.created_at.asc())
    with eng.connect() as conn:
        rows = conn.execute(stmt).mappings().all()

    data = []
    for row in rows:
        d = {}
        for k, v in row.items():
            d[k] = v.isoformat() if isinstance(v, datetime) else v
        data.append(d)

    # --- contamination detection (cross-user + dominant-value) ---
    contaminated_indices: set[int] = set()
    try:
        from collections import Counter as _Counter

        # Build known-names map from all profile users
        all_profiles_stmt = select(tbl.c.username, tbl.c.full_name)
        with eng.connect() as conn:
            all_rows = conn.execute(all_profiles_stmt).fetchall()

        per_user: dict[str, list[str]] = {}
        for u, fn in all_rows:
            if u:
                per_user.setdefault(u, []).append((fn or "").strip())

        known_names: dict[str, str] = {}
        for u, names in per_user.items():
            if len(names) < 5:
                continue
            counts = _Counter(n for n in names if n)
            if not counts:
                continue
            dom, cnt = counts.most_common(1)[0]
            if cnt / len(names) > 0.5 and dom.lower() not in known_names:
                known_names[dom.lower()] = u

        # Build tuples matching the feature extractor format: (bio, full_name, ...)
        snap_tuples = [(d.get("bio"), d.get("full_name")) for d in data]
        n = len(snap_tuples)

        # Strategy 1: dominant-value heuristic
        if n >= 3:
            nc: dict[str, int] = {}
            bc: dict[str, int] = {}
            for s in snap_tuples:
                nk = (s[1] or "").strip()
                bk = (s[0] or "").strip()
                nc[nk] = nc.get(nk, 0) + 1
                bc[bk] = bc.get(bk, 0) + 1
            dom_name = max(nc, key=nc.get) if nc else ""  # type: ignore[arg-type]
            dom_bio = max(bc, key=bc.get) if bc else ""  # type: ignore[arg-type]
            nd = dom_name and nc.get(dom_name, 0) / n > 0.5
            bd = dom_bio and bc.get(dom_bio, 0) / n > 0.5
            for idx, s in enumerate(snap_tuples):
                name = (s[1] or "").strip()
                bio = (s[0] or "").strip()
                nr = nd and name and name != dom_name and nc.get(name, 0) <= 2
                br = bd and bio and bio != dom_bio and bc.get(bio, 0) <= 2
                if nr or br:
                    contaminated_indices.add(idx)

        # Strategy 2: cross-user name validation
        for idx, s in enumerate(snap_tuples):
            if idx in contaminated_indices:
                continue
            name = (s[1] or "").strip()
            if not name:
                continue
            owner = known_names.get(name.lower())
            if owner and owner != username:
                contaminated_indices.add(idx)
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)

    for idx in contaminated_indices:
        if idx < len(data):
            data[idx]["is_contaminated"] = True

    return {
        "username": username,
        "snapshots": data,
        "contaminated_count": len(contaminated_indices),
    }


@app.post("/api/features/compute")
def features_compute():
    """Trigger feature extraction for all tracked users."""
    try:
        from src.features.feature_extractor import FeatureExtractor
        eng = _get_engine()
        suffix = _get_suffix()
        # Ensure user_features + user_features_raw tables exist. The raw
        # mirror is populated in lockstep with the rate-normalized table
        # (see FeatureExtractor.compute_all) and feeds the K-Means
        # clustering notebook in notebooks/.
        with eng.begin() as conn:
            conn.execute(text(
                f"CREATE TABLE IF NOT EXISTS `user_features_{suffix}` ("
                f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                f"  username VARCHAR(255) NOT NULL,"
                f"  feature_name VARCHAR(255) NOT NULL,"
                f"  value FLOAT,"
                f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"
                f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ))
            conn.execute(text(
                f"CREATE TABLE IF NOT EXISTS `user_features_raw_{suffix}` ("
                f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                f"  username VARCHAR(255) NOT NULL,"
                f"  feature_name VARCHAR(255) NOT NULL,"
                f"  value DOUBLE,"
                f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
                f"  taxonomy_version VARCHAR(16) NULL"
                f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ))
        _reflect_tables()
        fe = FeatureExtractor(eng, suffix)
        pivot = fe.compute_all()
        return {"status": "ok", "users": len(pivot.get("rows", [])), "features": len(pivot.get("columns", []))}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


_jupyter_proc: subprocess.Popen | None = None


@app.post("/api/ml/start-jupyter")
def ml_start_jupyter(port: int = 8888):
    """Launch JupyterLab as a background process and return the URL with token.

    If Jupyter is already running, returns the existing URL. Automatically
    creates the notebooks venv and installs dependencies if needed.
    """
    global _jupyter_proc
    import subprocess, time

    # Check if already running
    if _jupyter_proc and _jupyter_proc.poll() is None:
        try:
            list_result = subprocess.run(
                [sys.executable, "-m", "jupyter", "lab", "list"],
                capture_output=True, text=True, timeout=10, cwd=str(PROJECT_ROOT),
            )
            for line in list_result.stdout.splitlines():
                if f":{port}/" in line:
                    url = line.split(" :: ")[0].strip()
                    return {"status": "already_running", "url": url, "port": port}
        except Exception:
            pass
        return {"status": "already_running", "url": f"http://localhost:{port}", "port": port}

    # ── Ensure notebooks venv exists and has jupyter ────────────────────
    nb_venv = PROJECT_ROOT / ".venv-notebooks"
    nb_python = nb_venv / "bin" / "python3"
    nb_requirements = PROJECT_ROOT / "notebooks" / "requirements.txt"

    # Step 1: Create venv if it doesn't exist
    if not nb_python.exists():
        logger.info("Creating .venv-notebooks...")
        result = subprocess.run(
            [sys.executable, "-m", "venv", str(nb_venv)],
            capture_output=True, text=True, timeout=60,
        )
        if result.returncode != 0:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to create .venv-notebooks: {result.stderr[:300]}",
            )

    # Step 2: Check if jupyter is installed; if not, install requirements
    check = subprocess.run(
        [str(nb_python), "-c", "import jupyter"],
        capture_output=True, text=True, timeout=15,
    )
    if check.returncode != 0:
        logger.info("Installing notebook dependencies...")
        pip = nb_venv / "bin" / "pip"
        install_cmd = [str(pip), "install", "--only-binary=:all:"]
        if nb_requirements.exists():
            install_cmd += ["-r", str(nb_requirements)]
        else:
            # Fallback: install minimal set
            install_cmd += ["jupyterlab", "pandas", "numpy", "scikit-learn",
                            "sqlalchemy", "pymysql", "pyyaml", "plotly"]
        result = subprocess.run(
            install_cmd,
            capture_output=True, text=True, timeout=600,  # up to 10 min for install
            cwd=str(PROJECT_ROOT),
        )
        if result.returncode != 0:
            raise HTTPException(
                status_code=500,
                detail=f"Failed to install notebook deps: {result.stderr[-500:]}",
            )
        # Verify jupyter is now importable
        check2 = subprocess.run(
            [str(nb_python), "-c", "import jupyter"],
            capture_output=True, text=True, timeout=15,
        )
        if check2.returncode != 0:
            raise HTTPException(
                status_code=500,
                detail="Jupyter installed but still not importable. Check .venv-notebooks.",
            )

    # ── Launch Jupyter ──────────────────────────────────────────────────
    cmd = [
        str(nb_python), "-m", "jupyter", "lab",
        "--no-browser",
        f"--port={port}",
        "--ip=0.0.0.0",
        f"--notebook-dir={PROJECT_ROOT}",
        "--ServerApp.token=''",
        "--ServerApp.password=''",
    ]

    log_path = PROJECT_ROOT / "logs" / "jupyter.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_fh = open(log_path, "a")

    _jupyter_proc = subprocess.Popen(
        cmd,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        cwd=str(PROJECT_ROOT),
    )

    # Wait briefly for Jupyter to start
    time.sleep(4)

    if _jupyter_proc.poll() is not None:
        try:
            err = log_path.read_text()[-500:]
        except Exception:
            err = "unknown"
        raise HTTPException(status_code=500, detail=f"Jupyter failed to start: {err}")

    url = f"http://localhost:{port}/lab/tree/notebooks/candidate_clustering.ipynb"
    return {"status": "started", "url": url, "port": port, "pid": _jupyter_proc.pid}


@app.post("/api/ml/stop-jupyter")
def ml_stop_jupyter():
    """Stop the Jupyter background process if running."""
    global _jupyter_proc
    if not _jupyter_proc or _jupyter_proc.poll() is not None:
        return {"status": "not_running"}
    _jupyter_proc.terminate()
    try:
        _jupyter_proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        _jupyter_proc.kill()
    _jupyter_proc = None
    return {"status": "stopped"}


@app.post("/api/ml/run-clustering")
def ml_run_clustering(
    write_back: bool = False,
    min_tweets: int = 30,
    min_snapshots: int = 3,
):
    """Run K-Means behavioral clustering on monitored users.

    Calls scripts/run_clustering.py as a subprocess so it uses the same
    Python environment as the API. Returns a JSON summary with the
    archetype distribution and how many labels were written.

    Parameters
    ----------
    write_back : bool
        If True, writes archetype labels to user_labels_<suffix> via
        PUT /api/user-labels. Default False (dry run).
    min_tweets : int
        Minimum scraped tweets for quality gate (default 30).
    min_snapshots : int
        Minimum profile snapshots for quality gate (default 3).
    """
    import subprocess
    script = PROJECT_ROOT / "scripts" / "run_clustering.py"
    if not script.exists():
        raise HTTPException(status_code=500, detail="scripts/run_clustering.py not found")

    cmd = [sys.executable, str(script),
           "--min-tweets", str(min_tweets),
           "--min-snapshots", str(min_snapshots),
           "--api-base", "http://localhost:8000"]
    if write_back:
        cmd.append("--write-back")

    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=300, cwd=str(PROJECT_ROOT))
    except subprocess.TimeoutExpired:
        raise HTTPException(status_code=504, detail="Clustering timed out after 5 minutes")

    if result.returncode != 0:
        err = result.stderr.strip() or result.stdout.strip()
        # Try to extract structured detail from JSON output
        detail = err[:1000]
        try:
            parsed = json.loads(err)
            detail = parsed.get("detail", err[:1000])
        except Exception:
            pass
        # Include both streams for debugging
        if result.stdout.strip() and result.stderr.strip():
            detail = f"{detail}\n\nstdout: {result.stdout.strip()[:500]}"
        raise HTTPException(status_code=400, detail=detail)

    try:
        return json.loads(result.stdout)
    except Exception:
        raise HTTPException(status_code=500, detail=f"Could not parse clustering output: {result.stdout[:300]}")


@app.post("/api/features/snapshot")
def features_snapshot():
    """Snapshot the ML-relevant tables to a single sqlite file.

    Wraps ``scripts/snapshot_features.py``. Used by the dashboard's
    "Snapshot features" button so a developer on Mac can refresh the
    local fallback without SSHing to the Linux box. The script writes
    to ``data/snapshots/features_latest.sqlite`` (overwrites in place);
    the response surfaces the row counts and `meta.exported_at` so the
    UI can confirm freshness.
    """
    import subprocess
    from pathlib import Path

    project_root = Path(__file__).resolve().parent.parent
    out_path = project_root / "data" / "snapshots" / "features_latest.sqlite"
    out_path.parent.mkdir(parents=True, exist_ok=True)

    cmd = [sys.executable, str(project_root / "scripts" / "snapshot_features.py"), str(out_path)]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Snapshot subprocess failed: {exc!s}")
    if proc.returncode != 0:
        raise HTTPException(
            status_code=500,
            detail=f"snapshot_features.py exit {proc.returncode}: {proc.stderr[-400:]}",
        )

    # Surface a small summary by reading the meta + row counts.
    summary: dict[str, Any] = {
        "status": "ok",
        "path": str(out_path),
        "size_bytes": out_path.stat().st_size if out_path.exists() else 0,
        "stdout_tail": proc.stdout[-400:],
    }
    try:
        from sqlalchemy import create_engine, text as _text

        snap_eng = create_engine(f"sqlite:///{out_path}")
        with snap_eng.connect() as conn:
            meta_rows = conn.execute(_text("SELECT key, value FROM meta")).fetchall()
            summary["meta"] = {k: v for k, v in meta_rows}
    except Exception:
        # The script wrote successfully but we couldn't read the meta;
        # not fatal — surface what we have.
        logger.debug("Failed to read snapshot meta", exc_info=True)
    return summary


@app.get("/api/analytics/features")
def analytics_features():
    """Returns computed features as a pivot table."""
    try:
        from src.features.feature_extractor import FeatureExtractor
        eng = _get_engine()
        suffix = _get_suffix()
        fe = FeatureExtractor(eng, suffix)
        return fe.get_pivot()
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


@app.get("/api/analytics/follower-growth")
def analytics_follower_growth(username: str = Query(..., description="Username to get follower growth for")):
    """Returns follower/following time-series with deltas."""
    try:
        from src.features.feature_extractor import FeatureExtractor
        eng = _get_engine()
        suffix = _get_suffix()
        fe = FeatureExtractor(eng, suffix)
        return {"username": username, "series": fe.get_follower_growth(username)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


@app.get("/api/analytics/hashtag-overlap")
def analytics_hashtag_overlap(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
):
    """Returns hashtag co-occurrence data — which users share hashtags."""
    try:
        from src.features.feature_extractor import FeatureExtractor
        eng = _get_engine()
        suffix = _get_suffix()
        fe = FeatureExtractor(eng, suffix)
        return {"data": fe.get_hashtag_overlap(
            date_from=date_from, date_to=date_to,
            username=username, hashtag=hashtag,
            domain=domain, taxonomy_level=taxonomy_level,
            source=source,
        )}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


# ═══════════════════════════════════════════════════════════════════════════
# HASHTAG TAXONOMY & USER-DOMAIN CLASSIFICATION
# ═══════════════════════════════════════════════════════════════════════════

def _load_taxonomy() -> dict[str, dict[str, list[str]]]:
    """Load hashtag_taxonomy from config, returning {domain: {level: [tags]}}."""
    if not CONFIG_PATH.exists():
        return {}
    cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
    return cfg.get("hashtag_taxonomy", {})


def _taxonomy_hashtag_to_domain() -> dict[str, tuple[str, str]]:
    """Build a lowercase-hashtag → (domain, level) lookup from the taxonomy."""
    taxonomy = _load_taxonomy()
    mapping: dict[str, tuple[str, str]] = {}
    for domain, levels in taxonomy.items():
        for level, tags in levels.items():
            for tag in tags:
                mapping[tag.lower()] = (domain, level)
    return mapping


def _get_domain_usernames(domain: str) -> list[str]:
    """Return usernames classified under *domain* using the same rules as get_user_domains.

    The previous implementation streamed every tweet from both tables into
    Python and aggregated by hand, which scaled with total tweet count.
    This version pushes aggregation into MySQL: we build a deduplicated
    union of tweet rows (user-table wins on collision) joined to a
    boolean "matches this domain" column, then group by username.
    """
    taxonomy = _load_taxonomy()
    if domain not in taxonomy:
        return []
    domain_tags = set()
    for _level, tags in taxonomy[domain].items():
        for t in tags:
            domain_tags.add(t.lower())
    if not domain_tags:
        return []

    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    eng = _get_engine()

    # Bind the domain tags as parameters so values containing apostrophes
    # or other SQL metacharacters (unlikely but possible from config) can't
    # break out of the IN clause.
    tag_keys = [f"t_{i}" for i in range(len(domain_tags))]
    tag_params = dict(zip(tag_keys, sorted(domain_tags)))
    in_list = ", ".join(f":{k}" for k in tag_keys)

    # User-table leg: a tweet "matches" the domain if any of its hashtags
    # falls into the domain's tag set. We also collect the set of distinct
    # matching tags per user via GROUP_CONCAT for the >=2 distinct rule.
    sql = f"""
        WITH tweet_match AS (
            SELECT t.username AS u, t.id AS tid,
                   (SELECT MIN(jt.h)
                    FROM JSON_TABLE(LOWER(t.hashtags), '$[*]'
                         COLUMNS(h VARCHAR(255) PATH '$')) jt
                    WHERE jt.h IN ({in_list})) AS matched_tag
            FROM `{tweets_tbl}` t
            WHERE t.username IS NOT NULL
            UNION ALL
            SELECT _ht.username AS u, _ht.id AS tid,
                   CASE WHEN LOWER(_ht.target) IN ({in_list}) THEN LOWER(_ht.target) END
                   AS matched_tag
            FROM `{hashtags_tbl}` _ht
            WHERE _ht.username IS NOT NULL
            AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = _ht.id)
        )
        SELECT u,
               COUNT(*) AS total,
               COUNT(matched_tag) AS matched,
               COUNT(DISTINCT matched_tag) AS distinct_tags
        FROM tweet_match
        GROUP BY u
    """

    qualifying: list[str] = []
    with eng.connect() as conn:
        rows = conn.execute(text(sql), tag_params).fetchall()
    for uname, total, matched, distinct_tags in rows:
        total = int(total or 0)
        matched = int(matched or 0)
        distinct_tags = int(distinct_tags or 0)
        pct = (matched / total * 100) if total > 0 else 0
        if matched >= 5 or distinct_tags >= 2 or pct >= 20:
            qualifying.append(uname)
    return qualifying


@app.get("/api/hashtag-taxonomy")
def get_hashtag_taxonomy():
    """Return the structured taxonomy with live stats per hashtag."""
    from api.db import get_taxonomy_version as _get_taxonomy_version
    tax_version = _get_taxonomy_version()
    taxonomy = _load_taxonomy()
    if not taxonomy:
        return {"taxonomy": {}, "stats": [], "taxonomy_version": tax_version}

    ht_map = _taxonomy_hashtag_to_domain()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    eng = _get_engine()

    stats: list[dict[str, Any]] = []
    with eng.connect() as conn:
        for tag_lower, (domain, level) in ht_map.items():
            tag_json = f'"#{tag_lower}"'
            try:
                row = conn.execute(text(
                    f"SELECT COUNT(*) as cnt, COUNT(DISTINCT username) as users, "
                    f"DATEDIFF(MAX(publication_date), MIN(publication_date)) as days_span "
                    f"FROM ("
                    f"  SELECT id, username, publication_date FROM `{tweets_tbl}` "
                    f"  WHERE JSON_CONTAINS(LOWER(hashtags), LOWER(:tag))"
                    f"  UNION ALL "
                    f"  SELECT h.id, h.username, h.publication_date FROM `{hashtags_tbl}` h "
                    f"  WHERE LOWER(h.target) = :target"
                    f"    AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` u WHERE u.id = h.id)"
                    f") combined"
                ), {"tag": tag_json, "target": tag_lower}).first()
                stats.append({
                    "hashtag": tag_lower,
                    "domain": domain,
                    "level": level,
                    "tweets": row[0] if row else 0,
                    "unique_users": row[1] if row else 0,
                    "days_active": (row[2] or 0) if row else 0,
                })
            except Exception:
                stats.append({
                    "hashtag": tag_lower,
                    "domain": domain,
                    "level": level,
                    "tweets": 0,
                    "unique_users": 0,
                    "days_active": 0,
                })

    return {"taxonomy": taxonomy, "stats": stats, "taxonomy_version": tax_version}


@app.get("/api/user-domains")
def get_user_domains():
    """Classify users into domains based on their hashtag usage.

    Rules (any triggers membership):
      - ≥5 tweets with domain hashtags
      - ≥2 distinct hashtags from the domain
      - ≥20% of user's tweets reference the domain
    """
    taxonomy = _load_taxonomy()
    if not taxonomy:
        return {"users": [], "domains": list(taxonomy.keys())}

    ht_map = _taxonomy_hashtag_to_domain()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    eng = _get_engine()

    with eng.connect() as conn:
        user_rows = conn.execute(text(
            f"SELECT id, username, hashtags FROM `{tweets_tbl}` WHERE hashtags IS NOT NULL"
        )).fetchall()
        ht_rows = conn.execute(text(
            f"SELECT id, username, LOWER(target) as target FROM `{hashtags_tbl}` WHERE target IS NOT NULL"
        )).fetchall()

    import json as _json

    user_total: dict[str, int] = {}
    user_domain_count: dict[str, dict[str, int]] = {}
    user_domain_tags: dict[str, dict[str, set[str]]] = {}
    user_level_count: dict[str, dict[str, int]] = {}
    seen_tweet_ids: set = set()

    def _ensure_user(uname: str) -> None:
        if uname not in user_domain_count:
            user_domain_count[uname] = {}
            user_domain_tags[uname] = {}
            user_level_count[uname] = {}

    for tweet_id, uname, raw_ht in user_rows:
        if not uname:
            continue
        user_total[uname] = user_total.get(uname, 0) + 1
        seen_tweet_ids.add(tweet_id)
        tags: list[str] = []
        if isinstance(raw_ht, list):
            tags = raw_ht
        elif isinstance(raw_ht, str):
            try:
                tags = _json.loads(raw_ht)
            except Exception:
                tags = []
        domains_counted: set[str] = set()
        for t in tags:
            t_clean = str(t).strip().lstrip("#").lower()
            if t_clean in ht_map:
                domain, level = ht_map[t_clean]
                _ensure_user(uname)
                if domain not in user_domain_tags[uname]:
                    user_domain_tags[uname][domain] = set()
                user_domain_tags[uname][domain].add(t_clean)
                user_level_count[uname][level] = user_level_count[uname].get(level, 0) + 1
                if domain not in domains_counted:
                    domains_counted.add(domain)
                user_domain_count[uname][domain] = user_domain_count[uname].get(domain, 0) + 1

    for tweet_id, uname, target in ht_rows:
        if not uname:
            continue
        already_seen = tweet_id in seen_tweet_ids
        if not already_seen:
            user_total[uname] = user_total.get(uname, 0) + 1
            seen_tweet_ids.add(tweet_id)
        t_clean = str(target).strip().lstrip("#").lower()
        if t_clean in ht_map:
            domain, level = ht_map[t_clean]
            _ensure_user(uname)
            if domain not in user_domain_tags[uname]:
                user_domain_tags[uname][domain] = set()
            user_domain_tags[uname][domain].add(t_clean)
            user_level_count[uname][level] = user_level_count[uname].get(level, 0) + 1
            if not already_seen:
                user_domain_count[uname][domain] = user_domain_count[uname].get(domain, 0) + 1

    result: list[dict[str, Any]] = []
    domain_names = list(taxonomy.keys())

    for uname in sorted(user_total.keys()):
        total = user_total[uname]
        domains_matched: list[str] = []
        domain_detail: dict[str, dict[str, Any]] = {}

        for domain in domain_names:
            tweet_count = user_domain_count.get(uname, {}).get(domain, 0)
            distinct_tags = len(user_domain_tags.get(uname, {}).get(domain, set()))
            pct = (tweet_count / total * 100) if total > 0 else 0
            qualifies = tweet_count >= 5 or distinct_tags >= 2 or pct >= 20

            if qualifies:
                domains_matched.append(domain)
            domain_detail[domain] = {
                "tweets": tweet_count,
                "distinct_tags": distinct_tags,
                "pct": round(pct, 1),
                "qualifies": qualifies,
            }

        level_counts = user_level_count.get(uname, {})
        dominant_level = max(level_counts, key=level_counts.get) if level_counts else None
        if len(domains_matched) == 0:
            user_type = "unclassified"
        elif len(domains_matched) >= 3:
            user_type = "multi_domain_broad"
        elif len(domains_matched) >= 2:
            user_type = "multi_domain"
        elif dominant_level == "domain":
            user_type = "domain_user"
        elif dominant_level == "topic":
            user_type = "topic_user"
        elif dominant_level == "entity":
            user_type = "trend_user"
        else:
            user_type = "domain_user"

        result.append({
            "username": uname,
            "total_tweets": total,
            "domains": domains_matched,
            "primary_domain": domains_matched[0] if domains_matched else None,
            "domain_count": len(domains_matched),
            "user_type": user_type,
            "detail": domain_detail,
        })

    return {"users": result, "domains": domain_names}


# ═══════════════════════════════════════════════════════════════════════════
# SUSPICIOUS ACTIVITY DETECTION
# ═══════════════════════════════════════════════════════════════════════════

# Signal weights, severities, and the composite-score function live in
# api/services/suspicious_signals.py so the rules can be unit-tested and
# reused outside the FastAPI request cycle. The local aliases below are
# kept for backward compatibility with the rest of this module — they
# all delegate to the shared registry.
from api.services.suspicious_signals import (
    SIGNAL_WEIGHTS as _SIGNAL_WEIGHTS,
    bot_score_and_tier as _bot_score_and_tier,
)


@app.get("/api/suspicious")
def get_suspicious_activity(
    drop_signal: Optional[str] = Query(
        None,
        description=(
            "Ablation: name of one signal in SIGNAL_WEIGHTS to exclude from "
            "scoring. The signal's contribution is zeroed and it is dropped "
            "from each user's trigger count; tier thresholds stay identical. "
            "See paper/methodology/signal-weights.md and "
            "api/tests/test_suspicious_ablation.py."
        ),
    ),
):
    """Aggregate 15 categories of suspicious user behavior with composite bot scoring."""
    if drop_signal is not None and drop_signal not in _SIGNAL_WEIGHTS:
        raise HTTPException(
            status_code=400,
            detail=(
                f"Unknown signal '{drop_signal}'. Valid signals: "
                f"{sorted(_SIGNAL_WEIGHTS.keys())}"
            ),
        )
    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"
    changes_tbl = f"post_changes_{suffix}"
    sent_tbl = f"tweet_sentiment_{suffix}"

    skip_clause = " AND s.label != 'skipped'"

    signals: dict[str, Any] = {}

    def _union_tweets(cols: str) -> str:
        """Wrapper around api.helpers.sql.union_tweets bound to this suffix.

        Kept as a local closure so existing call sites read naturally.
        The actual SQL is generated by the shared helper which enforces
        the user-wins dedup rule documented in AGENTS.md.
        """
        return _union_tweets_helper(suffix, cols)

    def _empty_signal(label: str, desc: str, severity: str) -> dict:
        return {"label": label, "description": desc, "severity": severity, "users": []}

    with eng.connect() as conn:

        # ── 1. Low Sentiment Variance ────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT t.username, "
                f"  AVG(s.compound_score) as avg_c, "
                f"  STDDEV(s.compound_score) as std_c, "
                f"  COUNT(*) as cnt "
                f"FROM ({_union_tweets('id, username')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE t.username IS NOT NULL{skip_clause} "
                f"GROUP BY t.username "
                f"HAVING std_c < 0.05 AND cnt >= 5 "
                f"ORDER BY cnt DESC"
            )).fetchall()
            signals["low_sentiment_variance"] = {
                "label": "Low Sentiment Variance",
                "description": "Users with nearly identical sentiment scores across many tweets. Real users show varied opinions; bots repeat the same tone.",
                "severity": "medium",
                "users": [
                    {"username": r[0], "score": round(float(r[2] or 0), 4), "reason": f"std={float(r[2] or 0):.3f} across {r[3]} tweets", "tweets": r[3]}
                    for r in rows
                ],
            }
        except Exception:
            signals["low_sentiment_variance"] = _empty_signal("Low Sentiment Variance", "", "medium")

        # ── 2. Posting Bursts ────────────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, MAX(day_cnt) as peak, AVG(day_cnt) as avg_cnt, COUNT(*) as active_days "
                f"FROM ("
                f"  SELECT username, DATE(publication_date) as d, COUNT(*) as day_cnt "
                f"  FROM ({_union_tweets('username, publication_date')}) t "
                f"  WHERE username IS NOT NULL "
                f"  GROUP BY username, DATE(publication_date)"
                f") daily "
                f"GROUP BY username "
                f"HAVING peak > 20 OR (peak > 5 * avg_cnt AND peak >= 10) "
                f"ORDER BY peak DESC"
            )).fetchall()
            signals["posting_bursts"] = {
                "label": "Posting Bursts",
                "description": "Users who posted an unusually high number of tweets in a single day, far exceeding their own average.",
                "severity": "high",
                "users": [
                    {"username": r[0], "score": int(r[1]), "reason": f"Peak {int(r[1])} tweets/day (avg {float(r[2]):.1f})", "tweets": int(r[1])}
                    for r in rows
                ],
            }
        except Exception:
            signals["posting_bursts"] = _empty_signal("Posting Bursts", "", "high")

        # ── 3. Suspicious Follower Ratio (FIXED: lowered thresholds) ─────
        try:
            rows = conn.execute(text(
                f"SELECT p.username, COALESCE(p.followers, 0) as foll, p.following "
                f"FROM `{profiles_tbl}` p "
                f"INNER JOIN ("
                f"  SELECT username, MAX(id) as max_id FROM `{profiles_tbl}` GROUP BY username"
                f") latest ON p.id = latest.max_id "
                f"WHERE p.following > 10 "
                f"AND (COALESCE(p.followers, 0) = 0 OR p.following > 5 * COALESCE(p.followers, 1)) "
                f"ORDER BY (p.following / GREATEST(COALESCE(p.followers, 1), 1)) DESC"
            )).fetchall()
            signals["suspicious_follower_ratio"] = {
                "label": "Suspicious Follower Ratio",
                "description": "Users who follow far more accounts than follow them back. Common pattern for follow-bots or spam accounts.",
                "severity": "low",
                "users": [
                    {"username": r[0], "score": round(float(r[2]) / max(float(r[1]), 1), 1),
                     "reason": f"{r[1]} followers, {r[2]} following (ratio {float(r[2]) / max(float(r[1]), 1):.1f}x)", "tweets": 0}
                    for r in rows
                ],
            }
        except Exception:
            signals["suspicious_follower_ratio"] = _empty_signal("Suspicious Follower Ratio", "", "low")

        # ── 4. New Account + High Activity ──────────────────────────────
        # Uses account_created_at from profiles when available; otherwise
        # falls back to first-tweet date but excludes clearly established
        # accounts (verified or high follower count) to avoid false positives.
        try:
            median_row = conn.execute(text(
                f"SELECT AVG(cnt) FROM ("
                f"  SELECT COUNT(*) as cnt FROM ({_union_tweets('username')}) t "
                f"  WHERE username IS NOT NULL GROUP BY username"
                f") counts"
            )).scalar() or 10
            median_threshold = max(float(median_row) * 1.5, 10)
            rows = conn.execute(text(
                f"SELECT tc.username, tc.first_seen, "
                f"  DATEDIFF(NOW(), tc.first_seen) as age_days, tc.cnt, "
                f"  p.account_created_at, "
                f"  COALESCE(p.followers, 0) as followers, "
                f"  COALESCE(p.verified, 0) as verified "
                f"FROM ("
                f"  SELECT username, MIN(publication_date) as first_seen, COUNT(*) as cnt "
                f"  FROM ({_union_tweets('username, publication_date')}) t "
                f"  WHERE username IS NOT NULL GROUP BY username"
                f") tc "
                f"LEFT JOIN ("
                f"  SELECT username, MAX(id) as max_id FROM `{profiles_tbl}` GROUP BY username"
                f") latest ON tc.username = latest.username "
                f"LEFT JOIN `{profiles_tbl}` p ON latest.max_id = p.id "
                f"WHERE DATEDIFF(NOW(), tc.first_seen) <= 30 "
                f"AND tc.cnt > :threshold "
                f"ORDER BY tc.cnt DESC"
            ), {"threshold": median_threshold}).fetchall()

            new_acct_users = []
            for r in rows:
                uname, first_seen, age_days, cnt = r[0], r[1], r[2], int(r[3])
                acct_created = r[4]
                followers = int(r[5])
                verified = int(r[6])

                if acct_created:
                    reason = f"Account created '{acct_created}', {cnt} tweets (threshold: {int(median_threshold)})"
                else:
                    if verified or followers >= 10000:
                        continue
                    age_label = "today" if age_days == 0 else f"{age_days} days ago"
                    reason = f"First seen {age_label}, {cnt} tweets (threshold: {int(median_threshold)})"

                new_acct_users.append({
                    "username": uname, "score": cnt,
                    "reason": reason, "tweets": cnt,
                })

            signals["new_account_high_activity"] = {
                "label": "New Account + High Activity",
                "description": (
                    "Accounts created recently (or first observed recently with low follower counts) "
                    "posting far above average. Verified accounts and those with >10K followers are excluded."
                ),
                "severity": "high",
                "users": new_acct_users,
            }
        except Exception:
            signals["new_account_high_activity"] = _empty_signal("New Account + High Activity", "", "high")

        # ── 5. Emotion Monotony ──────────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT sub.username, sub.dominant_emotion, sub.emo_cnt, sub.total_cnt, "
                f"  ROUND(sub.emo_cnt / sub.total_cnt * 100, 1) as pct "
                f"FROM ("
                f"  SELECT t.username, s.dominant_emotion, "
                f"    COUNT(*) as emo_cnt, "
                f"    SUM(COUNT(*)) OVER (PARTITION BY t.username) as total_cnt "
                f"  FROM ({_union_tweets('id, username')}) t "
                f"  JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"  WHERE t.username IS NOT NULL AND s.dominant_emotion IS NOT NULL{skip_clause} "
                f"  GROUP BY t.username, s.dominant_emotion"
                f") sub "
                f"WHERE sub.total_cnt >= 5 AND sub.emo_cnt / sub.total_cnt > 0.80 "
                f"ORDER BY sub.total_cnt DESC, pct DESC"
            )).fetchall()
            signals["emotion_monotony"] = {
                "label": "Emotion Monotony",
                "description": "Users whose tweets overwhelmingly express a single emotion (>80%). Genuine users typically show a mix of emotions over time.",
                "severity": "medium",
                "users": [
                    {"username": r[0], "score": float(r[4]),
                     "reason": f"{r[1]} in {float(r[4]):.0f}% of {r[2]}/{r[3]} tweets", "tweets": int(r[3])}
                    for r in rows
                ],
            }
        except Exception:
            signals["emotion_monotony"] = _empty_signal("Emotion Monotony", "", "medium")

        # ── 6. Chameleon Users (identity-based: profile shifts from chameleon_events) ───
        try:
            chameleon_events_tbl = f"chameleon_events_{suffix}"
            cham_rows = conn.execute(text(
                f"SELECT username, MAX(chameleon_score) AS max_score, "
                f"COUNT(*) AS event_count, "
                f"GROUP_CONCAT(DISTINCT CONCAT(old_role, ' -> ', new_role) SEPARATOR ', ') AS transitions "
                f"FROM `{chameleon_events_tbl}` "
                f"WHERE chameleon_score >= 25 "
                f"GROUP BY username ORDER BY max_score DESC"
            )).fetchall()
            chameleon_users = []
            for r in cham_rows:
                chameleon_users.append({
                    "username": r[0],
                    "score": round(float(r[1]), 2),
                    "reason": f"{r[2]} identity shift(s): {r[3][:120]}" if r[3] else f"{r[2]} identity shift(s)",
                    "tweets": int(r[2]),
                })
            signals["chameleon_users"] = {
                "label": "Chameleon Users",
                "description": "Users who significantly changed their profile identity (bio, name, image). Detected via semantic analysis of profile snapshots.",
                "severity": "medium",
                "users": chameleon_users,
            }
        except Exception:
            signals["chameleon_users"] = _empty_signal("Chameleon Users", "", "medium")

        # ── 7. High Hate/Aggression (FIXED: lowered threshold from 0.3 to 0.12) ─
        try:
            rows = conn.execute(text(
                f"SELECT t.username, "
                f"  AVG(s.hateful) as avg_h, AVG(s.aggressive) as avg_a, COUNT(*) as cnt "
                f"FROM ({_union_tweets('id, username')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE t.username IS NOT NULL AND (s.hateful IS NOT NULL OR s.aggressive IS NOT NULL){skip_clause} "
                f"GROUP BY t.username "
                f"HAVING (avg_h > 0.12 OR avg_a > 0.12) AND cnt >= 5 "
                f"ORDER BY GREATEST(COALESCE(avg_h,0), COALESCE(avg_a,0)) DESC"
            )).fetchall()
            signals["high_hate_aggression"] = {
                "label": "High Hate / Aggression",
                "description": "Users whose tweets consistently score high on hate speech or aggression models. May indicate toxic or harmful accounts.",
                "severity": "high",
                "users": [
                    {"username": r[0], "score": round(max(float(r[1] or 0), float(r[2] or 0)), 3),
                     "reason": f"Avg hateful={float(r[1] or 0):.3f}, aggressive={float(r[2] or 0):.3f} across {r[3]} tweets", "tweets": int(r[3])}
                    for r in rows
                ],
            }
        except Exception:
            signals["high_hate_aggression"] = _empty_signal("High Hate / Aggression", "", "high")

        # ── 8. High Edit/Delete Rate ─────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT c.username, c.change_count, COALESCE(tc.tweet_count, 0) as tweet_count, "
                f"  ROUND(c.change_count / GREATEST(tc.tweet_count, 1) * 100, 1) as pct "
                f"FROM ("
                f"  SELECT username, COUNT(*) as change_count FROM `{changes_tbl}` "
                f"  WHERE username IS NOT NULL "
                f"  AND (change_significance IS NULL OR change_significance != 'truncation_artifact') "
                f"  AND (change_category IS NULL OR change_category NOT IN ('url_artifact', 'translation_artifact', 'capture_artifact')) "
                f"  GROUP BY username"
                f") c "
                f"LEFT JOIN ("
                f"  SELECT username, COUNT(*) as tweet_count "
                f"  FROM ({_union_tweets('username')}) t WHERE username IS NOT NULL GROUP BY username"
                f") tc ON c.username = tc.username "
                f"WHERE c.change_count >= 3 "
                f"AND c.change_count / GREATEST(COALESCE(tc.tweet_count, 1), 1) > 0.15 "
                f"ORDER BY pct DESC"
            )).fetchall()
            signals["high_edit_delete_rate"] = {
                "label": "High Edit / Delete Rate",
                "description": "Users who edit or delete a disproportionate number of their tweets. Frequent deletions may indicate attempts to cover tracks.",
                "severity": "low",
                "users": [
                    {"username": r[0], "score": float(r[3]),
                     "reason": f"{r[1]} changes out of {r[2]} tweets ({float(r[3]):.1f}%)", "tweets": int(r[2])}
                    for r in rows
                ],
            }
        except Exception:
            signals["high_edit_delete_rate"] = _empty_signal("High Edit / Delete Rate", "", "low")

        # ── 9. Frequent Username Changes (FIXED: also detect via profile diff) ─
        try:
            rows = conn.execute(text(
                f"SELECT p.username, COALESCE(p.username_changes_count, 0) as uc, "
                f"  COUNT(DISTINCT p2.full_name) as name_variants "
                f"FROM `{profiles_tbl}` p "
                f"INNER JOIN ("
                f"  SELECT username, MAX(id) as max_id FROM `{profiles_tbl}` GROUP BY username"
                f") latest ON p.id = latest.max_id "
                f"LEFT JOIN `{profiles_tbl}` p2 ON p.username = p2.username "
                f"GROUP BY p.username, p.username_changes_count "
                f"HAVING uc >= 2 OR name_variants >= 3 "
                f"ORDER BY GREATEST(uc, name_variants) DESC"
            )).fetchall()
            signals["frequent_username_changes"] = {
                "label": "Frequent Username Changes",
                "description": "Users who have changed their display name multiple times. Frequent renaming can be an evasion tactic.",
                "severity": "low",
                "users": [
                    {"username": r[0], "score": max(int(r[1]), int(r[2])),
                     "reason": f"{r[1]} username changes, {r[2]} name variants observed", "tweets": 0}
                    for r in rows
                ],
            }
        except Exception:
            signals["frequent_username_changes"] = _empty_signal("Frequent Username Changes", "", "low")

        # ── 10. Regular Posting Times ────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, STDDEV(HOUR(publication_date)) as hour_std, COUNT(*) as cnt, "
                f"  ROUND(AVG(HOUR(publication_date)), 1) as avg_hour "
                f"FROM ({_union_tweets('username, publication_date')}) t "
                f"WHERE username IS NOT NULL AND publication_date IS NOT NULL "
                f"GROUP BY username "
                f"HAVING hour_std < 2.0 AND cnt >= 10 "
                f"ORDER BY hour_std ASC, cnt DESC"
            )).fetchall()
            signals["regular_posting_times"] = {
                "label": "Regular Posting Times",
                "description": "Users who consistently post at the same hour of day. Bot accounts often operate on a fixed schedule.",
                "severity": "medium",
                "users": [
                    {"username": r[0], "score": round(float(r[1] or 0), 2),
                     "reason": f"Hour std={float(r[1] or 0):.2f}, avg hour={r[3]}, {r[2]} tweets", "tweets": int(r[2])}
                    for r in rows
                ],
            }
        except Exception:
            signals["regular_posting_times"] = _empty_signal("Regular Posting Times", "", "medium")

        # ── 11. Engagement Anomaly (NEW) ─────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, "
                f"  AVG(COALESCE(likes,0) + COALESCE(retweets,0) + COALESCE(replies,0)) as avg_eng, "
                f"  COUNT(*) as cnt "
                f"FROM ({_union_tweets('username, likes, retweets, replies')}) t "
                f"WHERE username IS NOT NULL "
                f"GROUP BY username "
                f"HAVING avg_eng < 1 AND cnt >= 10 "
                f"ORDER BY cnt DESC"
            )).fetchall()
            signals["engagement_anomaly"] = {
                "label": "Engagement Anomaly",
                "description": "Users posting many tweets that receive near-zero engagement (likes + retweets + replies). Real accounts typically receive some organic interaction.",
                "severity": "high",
                "users": [
                    {"username": r[0], "score": int(r[2]),
                     "reason": f"Avg engagement {float(r[1]):.2f} across {r[2]} tweets", "tweets": int(r[2])}
                    for r in rows
                ],
            }
        except Exception:
            signals["engagement_anomaly"] = _empty_signal("Engagement Anomaly", "", "high")

        # ── 12. Content Repetition (NEW) ─────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, COUNT(*) as dup_count, COUNT(DISTINCT dup_text) as unique_dups "
                f"FROM ("
                f"  SELECT username, text as dup_text, COUNT(*) as cnt "
                f"  FROM ({_union_tweets('username, text')}) t "
                f"  WHERE username IS NOT NULL AND text IS NOT NULL AND LENGTH(text) > 20 "
                f"  GROUP BY username, text HAVING cnt >= 2"
                f") dups "
                f"GROUP BY username "
                f"HAVING dup_count >= 3 "
                f"ORDER BY dup_count DESC"
            )).fetchall()
            signals["content_repetition"] = {
                "label": "Content Repetition",
                "description": "Users posting duplicate or near-duplicate tweets. Copy-paste behavior is a strong indicator of automated or spam accounts.",
                "severity": "high",
                "users": [
                    {"username": r[0], "score": int(r[1]),
                     "reason": f"{r[1]} duplicate tweets ({r[2]} unique repeated texts)", "tweets": int(r[1])}
                    for r in rows
                ],
            }
        except Exception:
            signals["content_repetition"] = _empty_signal("Content Repetition", "", "high")

        # ── 13. Hashtag Stuffing (NEW) ───────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, "
                f"  AVG(JSON_LENGTH(hashtags)) as avg_tags, COUNT(*) as cnt "
                f"FROM ({_union_tweets('username, hashtags')}) t "
                f"WHERE username IS NOT NULL AND hashtags IS NOT NULL AND JSON_LENGTH(hashtags) > 0 "
                f"GROUP BY username "
                f"HAVING avg_tags >= 5 AND cnt >= 5 "
                f"ORDER BY avg_tags DESC"
            )).fetchall()
            signals["hashtag_stuffing"] = {
                "label": "Hashtag Stuffing",
                "description": "Users averaging 5+ hashtags per tweet. Excessive hashtag use is a common spam and bot amplification tactic.",
                "severity": "medium",
                "users": [
                    {"username": r[0], "score": round(float(r[1]), 1),
                     "reason": f"Avg {float(r[1]):.1f} hashtags/tweet across {r[2]} tweets", "tweets": int(r[2])}
                    for r in rows
                ],
            }
        except Exception:
            signals["hashtag_stuffing"] = _empty_signal("Hashtag Stuffing", "", "medium")

        # ── 14. URL Spam Ratio (NEW) ─────────────────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, "
                f"  SUM(CASE WHEN text LIKE '%%http%%' THEN 1 ELSE 0 END) as url_cnt, "
                f"  COUNT(*) as total, "
                f"  ROUND(SUM(CASE WHEN text LIKE '%%http%%' THEN 1 ELSE 0 END) / COUNT(*) * 100, 1) as pct "
                f"FROM ({_union_tweets('username, text')}) t "
                f"WHERE username IS NOT NULL AND text IS NOT NULL "
                f"GROUP BY username "
                f"HAVING pct >= 70 AND total >= 5 "
                f"ORDER BY pct DESC"
            )).fetchall()
            signals["url_spam_ratio"] = {
                "label": "URL Spam Ratio",
                "description": "Users where 70%+ of tweets contain URLs. High link-sharing ratio is common in spam bots and promotional accounts.",
                "severity": "medium",
                "users": [
                    {"username": r[0], "score": float(r[3]),
                     "reason": f"{r[1]}/{r[2]} tweets contain URLs ({float(r[3]):.0f}%)", "tweets": int(r[2])}
                    for r in rows
                ],
            }
        except Exception:
            signals["url_spam_ratio"] = _empty_signal("URL Spam Ratio", "", "medium")

        # ── 15. Suspicious Username Pattern (NEW) ────────────────────────
        try:
            rows = conn.execute(text(
                f"SELECT username, COUNT(*) as cnt "
                f"FROM ({_union_tweets('username')}) t "
                f"WHERE username IS NOT NULL "
                f"AND (username REGEXP '[0-9]{{4,}}$' OR username REGEXP '^[a-z]+_[a-z]+[0-9]+$') "
                f"GROUP BY username "
                f"HAVING cnt >= 3 "
                f"ORDER BY cnt DESC"
            )).fetchall()
            signals["suspicious_username_pattern"] = {
                "label": "Suspicious Username Pattern",
                "description": "Usernames matching auto-generated patterns (trailing digits, letter_letter+number). Common in bot farms that create accounts programmatically.",
                "severity": "low",
                "users": [
                    {"username": r[0], "score": int(r[1]),
                     "reason": f"Auto-generated name pattern, {r[1]} tweets", "tweets": int(r[1])}
                    for r in rows
                ],
            }
        except Exception:
            signals["suspicious_username_pattern"] = _empty_signal("Suspicious Username Pattern", "", "low")

        # ── 16. Comment Campaigns ─────────────────────────────────────────
        try:
            _u_tbl = f"tweets_users_posts_{suffix}"
            _h_tbl = f"tweets_hashtags_posts_{suffix}"
            _MIN_CAMPAIGN_LEN = 50

            _zw = (
                "REPLACE(REPLACE(REPLACE(REPLACE(REPLACE("
                "TRIM(jt.comment_text)"
                ", UNHEX('E2808B'), '')"   # U+200B zero-width space
                ", UNHEX('E2808C'), '')"   # U+200C zero-width non-joiner
                ", UNHEX('E2808D'), '')"   # U+200D zero-width joiner
                ", UNHEX('EFBBBF'), '')"   # U+FEFF BOM
                ", UNHEX('C2AD'), '')"     # U+00AD soft hyphen
            )

            def _sig_comment_sub(tbl: str, alias: str) -> str:
                return (
                    f"SELECT {alias}.id AS parent_id, jt.author AS comment_author, "
                    f"  {_zw} AS comment_text "
                    f"FROM `{tbl}` {alias}, "
                    f"JSON_TABLE({alias}.comments_json, '$[*]' COLUMNS( "
                    f"  author VARCHAR(255) PATH '$.author', "
                    f"  comment_text TEXT PATH '$.text', "
                    f"  comment_type VARCHAR(32) PATH '$.type' "
                    f")) jt "
                    f"WHERE JSON_TYPE({alias}.comments_json) = 'ARRAY' "
                    f"  AND JSON_LENGTH({alias}.comments_json) > 0 "
                    f"  AND jt.comment_text IS NOT NULL "
                    f"  AND LENGTH(TRIM(jt.comment_text)) >= {_MIN_CAMPAIGN_LEN} "
                    f"  AND jt.author IS NOT NULL "
                    f"  AND LOWER(TRIM(jt.comment_text)) NOT LIKE '@grok%%'"
                    f"  AND COALESCE(jt.comment_type, 'reply') != 'quote_tweet'"
                )

            _sig_union = (
                f"({_sig_comment_sub(_u_tbl, 'su')} "
                f" UNION ALL "
                f" {_sig_comment_sub(_h_tbl, 'sh')} "
                f"   AND NOT EXISTS (SELECT 1 FROM `{_u_tbl}` _u WHERE _u.id = sh.id))"
            )

            campaign_sql = (
                f"SELECT comment_author, COUNT(DISTINCT comment_text) AS campaign_count, "
                f"  COUNT(DISTINCT parent_id) AS post_count, "
                f"  COUNT(*) AS total_dups "
                f"FROM {_sig_union} c "
                f"WHERE comment_text IN ( "
                f"  SELECT comment_text FROM ( "
                f"    SELECT comment_text "
                f"    FROM {_sig_union} _d "
                f"    GROUP BY comment_text "
                f"    HAVING COUNT(DISTINCT comment_author) >= 2 "
                f"  ) dup_texts "
                f") "
                f"GROUP BY comment_author "
                f"ORDER BY campaign_count DESC, total_dups DESC"
            )
            rows = conn.execute(text(campaign_sql)).fetchall()
            signals["comment_campaigns"] = {
                "label": "Comment Campaigns",
                "description": "Users posting identical comments that also appear from other accounts. Coordinated copy-paste commenting is a strong indicator of organized bot campaigns.",
                "severity": "high",
                "users": [
                    {"username": r[0], "score": int(r[1]),
                     "reason": f"Participated in {r[1]} duplicate-comment campaign{'s' if r[1] != 1 else ''} across {r[2]} posts ({r[3]} total duplicates)",
                     "tweets": int(r[3])}
                    for r in rows
                ],
            }
        except Exception:
            signals["comment_campaigns"] = _empty_signal("Comment Campaigns", "", "high")

    # ── 17-19. Coordination-based signals (from pre-computed groups) ──────
    import json as _coord_json
    coord_tbl = f"coordination_groups_{suffix}"
    _coord_type_map = {
        "temporal": ("temporal_coordination", "Temporal Coordination",
                     "Users who repeatedly post within narrow time windows alongside other accounts, suggesting automated or coordinated scheduling.",
                     "high"),
        "amplification": ("amplification_ring", "Amplification Ring",
                          "Users in mutual mention/retweet clusters where members repeatedly amplify each other, forming a closed echo chamber.",
                          "high"),
    }
    for gtype, (sig_key, label, desc, sev) in _coord_type_map.items():
        try:
            with eng.connect() as cconn:
                coord_rows = cconn.execute(text(
                    f"SELECT members, coordination_score, description FROM `{coord_tbl}` "
                    f"WHERE group_type = :gtype AND coordination_score >= 30"
                ), {"gtype": gtype}).fetchall()
            user_map: dict[str, dict] = {}
            for cr in coord_rows:
                members = _coord_json.loads(cr[0]) if isinstance(cr[0], str) else (cr[0] or [])
                cscore = cr[1]
                cdesc = cr[2] or ""
                for m in members:
                    ml = m.lower().strip()
                    if ml not in user_map or cscore > user_map[ml]["score"]:
                        user_map[ml] = {"score": round(cscore, 1), "reason": cdesc}
            signals[sig_key] = {
                "label": label, "description": desc, "severity": sev,
                "users": [
                    {"username": u, "score": d["score"], "reason": d["reason"], "tweets": 0}
                    for u, d in sorted(user_map.items(), key=lambda x: -x[1]["score"])
                ],
            }
        except Exception:
            signals[sig_key] = _empty_signal(label, desc, sev)

    # ── Build per-user summary with composite bot score ──────────────────
    # When ``drop_signal`` is set we still record the signal in
    # ``signal_details`` (so the UI can show "this was dropped") but we
    # exclude it from the user's trigger count and the score.
    user_signal_set: dict[str, set[str]] = {}
    user_signal_details: dict[str, dict] = {}
    for sig_key, sig_data in signals.items():
        weight = _SIGNAL_WEIGHTS.get(sig_key, 0)
        for u in sig_data.get("users", []):
            uname = u["username"]
            if uname not in user_signal_set:
                user_signal_set[uname] = set()
                user_signal_details[uname] = {}
            user_signal_set[uname].add(sig_key)
            user_signal_details[uname][sig_key] = {
                "weight": weight,
                "score": u.get("score"),
                "reason": u.get("reason", ""),
                "severity": sig_data.get("severity", "low"),
                "dropped": sig_key == drop_signal,
            }

    user_summary = []
    for uname, sigs_set in user_signal_set.items():
        sigs = list(sigs_set)
        bot_score, risk_tier = _bot_score_and_tier(sigs, drop_signal=drop_signal)
        effective_sigs = [s for s in sigs if s != drop_signal]
        user_summary.append({
            "username": uname,
            "signal_count": len(effective_sigs),
            "signals": effective_sigs,
            "bot_score": bot_score,
            "risk_tier": risk_tier,
            "signal_details": user_signal_details.get(uname, {}),
        })
    user_summary.sort(key=lambda x: (x["bot_score"], x["signal_count"]), reverse=True)

    return {
        "signals": signals,
        "user_summary": user_summary,
        "dropped_signal": drop_signal,
    }


@app.get("/api/suspicious/tweets")
def get_suspicious_tweets(
    tier: Optional[str] = Query(None, description="Risk tier: critical, high, moderate, low"),
    usernames: Optional[str] = Query(None, description="Comma-separated usernames"),
    signal: Optional[str] = Query(None, description="Signal key to filter by"),
    limit: int = Query(30, ge=1, le=100),
):
    """Return sample tweets from suspicious users, filterable by tier, usernames, or signal.

    Performance note: when ``usernames`` is supplied directly we skip the
    full 18-signal pipeline entirely (used to be re-run on every per-user
    request via ``get_suspicious_activity()`` with no args). The pipeline
    is only invoked when the caller filters by tier or signal, since both
    require the composite scoring to resolve usernames.
    """
    target_usernames: list[str] = []
    if usernames:
        target_usernames = [u.strip() for u in usernames.split(",") if u.strip()]
    elif (tier and tier in ("critical", "high", "moderate", "low")) or signal:
        suspicious = get_suspicious_activity()
        user_summary = suspicious["user_summary"]
        if tier and tier in ("critical", "high", "moderate", "low"):
            target_usernames = [u["username"] for u in user_summary if u["risk_tier"] == tier]
        elif signal:
            target_usernames = [u["username"] for u in user_summary if signal in u["signals"]]

    if not target_usernames:
        return {"data": [], "total": 0}

    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    sent_tbl = f"tweet_sentiment_{suffix}"

    # Bind usernames as parameters (parameterized IN list) instead of
    # f-string interpolation so a username containing a quote or other
    # SQL metacharacter cannot break out of the IN clause.
    capped = target_usernames[:200]
    user_keys = [f"u_{i}" for i in range(len(capped))]
    placeholders = ", ".join(f":{k}" for k in user_keys)
    user_params = dict(zip(user_keys, capped))
    user_clause = f"t.username IN ({placeholders})"

    union_sql = (
        f"SELECT t.id, t.text, t.username, t.url, t.publication_date, "
        f"  t.likes, t.retweets, t.views, t.replies, t.hashtags, 'user' as src, "
        f"  s.compound_score, s.label as sent_label, s.dominant_emotion, "
        f"  s.joy, s.sadness, s.anger, s.surprise, s.disgust, s.fear, s.hateful "
        f"FROM `{tweets_tbl}` t "
        f"LEFT JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
        f"WHERE {user_clause} "
        f"UNION ALL "
        f"SELECT t.id, t.text, t.username, t.url, t.publication_date, "
        f"  t.likes, t.retweets, t.views, t.replies, t.hashtags, 'hashtag' as src, "
        f"  s.compound_score, s.label as sent_label, s.dominant_emotion, "
        f"  s.joy, s.sadness, s.anger, s.surprise, s.disgust, s.fear, s.hateful "
        f"FROM `{hashtags_tbl}` t "
        f"LEFT JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
        f"WHERE {user_clause} "
        f"AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = t.id)"
    )

    try:
        with eng.connect() as conn:
            count_row = conn.execute(
                text(f"SELECT COUNT(*) FROM ({union_sql}) combined"),
                user_params,
            ).scalar() or 0
            rows = conn.execute(text(
                f"SELECT * FROM ({union_sql}) combined "
                f"ORDER BY (COALESCE(likes,0) + COALESCE(retweets,0) + COALESCE(views,0)) DESC "
                f"LIMIT :lim"
            ), {**user_params, "lim": limit}).fetchall()

            data = []
            for r in rows:
                data.append({
                    "id": str(r[0]) if isinstance(r[0], int) and r[0] > _JS_MAX_SAFE_INT else r[0],
                    "text": r[1], "username": r[2], "url": r[3],
                    "publication_date": r[4].isoformat() if r[4] else None,
                    "likes": r[5], "retweets": r[6], "views": r[7], "replies": r[8],
                    "hashtags": r[9], "source": r[10],
                    "compound_score": round(float(r[11]), 4) if r[11] is not None else None,
                    "sentiment_label": r[12], "dominant_emotion": r[13],
                    "joy": round(float(r[14]), 4) if r[14] is not None else None,
                    "sadness": round(float(r[15]), 4) if r[15] is not None else None,
                    "anger": round(float(r[16]), 4) if r[16] is not None else None,
                    "surprise": round(float(r[17]), 4) if r[17] is not None else None,
                    "disgust": round(float(r[18]), 4) if r[18] is not None else None,
                    "fear": round(float(r[19]), 4) if r[19] is not None else None,
                    "hateful": round(float(r[20]), 4) if r[20] is not None else None,
                })
            return {"data": data, "total": count_row}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/api/suspicious/campaigns")
def get_suspicious_campaigns():
    """Detect coordinated comment campaigns — identical comments posted by 2+ different authors."""
    eng = _get_engine()
    suffix = _get_suffix()
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"

    _MIN_CAMPAIGN_LEN = 50

    _ZW_STRIP = (
        "REPLACE(REPLACE(REPLACE(REPLACE(REPLACE("
        "TRIM(jt.comment_text)"
        ", UNHEX('E2808B'), '')"   # U+200B zero-width space
        ", UNHEX('E2808C'), '')"   # U+200C zero-width non-joiner
        ", UNHEX('E2808D'), '')"   # U+200D zero-width joiner
        ", UNHEX('EFBBBF'), '')"   # U+FEFF BOM / zero-width no-break space
        ", UNHEX('C2AD'), '')"     # U+00AD soft hyphen
    )

    def _comment_subquery(tbl: str, alias: str) -> str:
        return (
            f"SELECT {alias}.id AS parent_id, {alias}.username AS post_author, "
            f"  {alias}.url AS post_url, {alias}.text AS post_text, "
            f"  jt.author AS comment_author, {_ZW_STRIP} AS comment_text, "
            f"  jt.ts AS comment_ts "
            f"FROM `{tbl}` {alias}, "
            f"JSON_TABLE({alias}.comments_json, '$[*]' COLUMNS( "
            f"  author VARCHAR(255) PATH '$.author', "
            f"  comment_text TEXT PATH '$.text', "
            f"  ts VARCHAR(64) PATH '$.timestamp', "
            f"  comment_type VARCHAR(32) PATH '$.type' "
            f")) jt "
            f"WHERE JSON_TYPE({alias}.comments_json) = 'ARRAY' "
            f"  AND JSON_LENGTH({alias}.comments_json) > 0 "
            f"  AND jt.comment_text IS NOT NULL "
            f"  AND LENGTH(TRIM(jt.comment_text)) >= {_MIN_CAMPAIGN_LEN} "
            f"  AND jt.author IS NOT NULL "
            f"  AND LOWER(TRIM(jt.comment_text)) NOT LIKE '@grok%%'"
            f"  AND COALESCE(jt.comment_type, 'reply') != 'quote_tweet'"
        )

    comments_union = (
        f"({_comment_subquery(u_tbl, 'tu')} "
        f" UNION ALL "
        f" {_comment_subquery(h_tbl, 'th')} "
        f"   AND NOT EXISTS (SELECT 1 FROM `{u_tbl}` _u WHERE _u.id = th.id))"
    )

    try:
        with eng.connect() as conn:
            conn.execute(text("SET SESSION group_concat_max_len = 1000000"))

            campaign_sql = (
                f"SELECT "
                f"  comment_text, "
                f"  COUNT(DISTINCT comment_author) AS author_count, "
                f"  COUNT(DISTINCT parent_id) AS post_count, "
                f"  COUNT(*) AS total_occurrences, "
                f"  GROUP_CONCAT(DISTINCT comment_author ORDER BY comment_author) AS authors, "
                f"  GROUP_CONCAT(DISTINCT parent_id ORDER BY parent_id) AS parent_ids, "
                f"  MIN(comment_ts) AS first_seen, "
                f"  MAX(comment_ts) AS last_seen "
                f"FROM {comments_union} comments "
                f"GROUP BY comment_text "
                f"HAVING author_count >= 2 "
                f"ORDER BY author_count DESC, total_occurrences DESC "
                f"LIMIT 100"
            )
            campaign_rows = conn.execute(text(campaign_sql)).fetchall()

            parent_ids_needed: set[str] = set()
            for r in campaign_rows:
                if r[5]:
                    parent_ids_needed.update(str(pid) for pid in r[5].split(","))

            post_info: dict[str, dict] = {}
            post_comments: dict[str, list] = {}
            if parent_ids_needed:
                pids_str = ", ".join(parent_ids_needed)
                post_rows = conn.execute(text(
                    f"SELECT id, username, url, LEFT(text, 120) AS text_preview, comments_json "
                    f"FROM (SELECT id, username, url, text, comments_json FROM `{u_tbl}` WHERE id IN ({pids_str}) "
                    f"  UNION ALL "
                    f"  SELECT id, username, url, text, comments_json FROM `{h_tbl}` WHERE id IN ({pids_str}) "
                    f"    AND NOT EXISTS (SELECT 1 FROM `{u_tbl}` _u WHERE _u.id = `{h_tbl}`.id)"
                    f") _posts"
                )).fetchall()
                import json as _json
                for pr in post_rows:
                    pid_key = str(pr[0])
                    post_info[pid_key] = {
                        "id": str(pr[0]) if isinstance(pr[0], int) and pr[0] > 2**53 else pr[0],
                        "username": pr[1],
                        "url": pr[2],
                        "text_preview": pr[3],
                    }
                    try:
                        cj = pr[4]
                        if isinstance(cj, str):
                            cj = _json.loads(cj)
                        post_comments[pid_key] = cj or []
                    except Exception:
                        post_comments[pid_key] = []

            import hashlib
            campaigns = []
            all_authors: set[str] = set()
            total_dup_comments = 0
            for r in campaign_rows:
                comment_text = r[0] or ""
                author_count = r[1]
                post_count = r[2]
                total_occ = r[3]
                authors_str = r[4] or ""
                pids_str = r[5] or ""
                first_seen = r[6]
                last_seen = r[7]

                authors_list = [a for a in authors_str.split(",") if a]
                all_authors.update(authors_list)
                total_dup_comments += total_occ

                pid_list = [p.strip() for p in pids_str.split(",") if p.strip()]
                posts = [post_info.get(pid, {"id": pid}) for pid in pid_list]

                cid = hashlib.md5(comment_text.encode("utf-8", errors="replace")).hexdigest()[:12]

                member_details: list[dict] = []
                seen_member_urls: set[str] = set()
                for pid in pid_list:
                    for cmt in post_comments.get(pid, []):
                        cmt_author = cmt.get("author")
                        if cmt_author not in authors_list:
                            continue
                        cmt_url = cmt.get("url") or ""
                        if cmt_url in seen_member_urls:
                            continue
                        raw_text = cmt.get("text") or ""
                        stripped = raw_text.strip()
                        for ch in "\u200b\u200c\u200d\ufeff\u00ad":
                            stripped = stripped.replace(ch, "")
                        if stripped == comment_text or stripped[:400] == comment_text[:400]:
                            seen_member_urls.add(cmt_url)
                            member_details.append({
                                "author": cmt_author,
                                "comment_url": cmt_url,
                                "timestamp": cmt.get("timestamp"),
                                "type": cmt.get("type", "reply"),
                            })

                campaigns.append({
                    "id": cid,
                    "text": comment_text[:500],
                    "author_count": author_count,
                    "post_count": post_count,
                    "total_occurrences": total_occ,
                    "authors": authors_list,
                    "posts": posts,
                    "member_details": member_details,
                    "first_seen": first_seen,
                    "last_seen": last_seen,
                })

            from collections import Counter
            targeted_accounts: Counter = Counter()
            author_campaign_count: Counter = Counter()
            for c in campaigns:
                for p in c["posts"]:
                    u = p.get("username")
                    if u:
                        targeted_accounts[u] += 1
                for a in c["authors"]:
                    author_campaign_count[a] += 1

            most_targeted = [
                {"username": u, "campaign_count": n}
                for u, n in targeted_accounts.most_common(20)
            ]
            repeat_offenders = [
                {"username": a, "campaign_count": n}
                for a, n in author_campaign_count.most_common(20) if n > 1
            ]

            return {
                "campaigns": campaigns,
                "total_campaigns": len(campaigns),
                "total_suspicious_authors": len(all_authors),
                "total_duplicated_comments": total_dup_comments,
                "most_targeted": most_targeted,
                "repeat_offenders": repeat_offenders,
                "total_targeted_posts": len({pid for c in campaigns for p in c["posts"] for pid in [str(p.get("id",""))]}),
            }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════════════════
# COORDINATION DETECTION
# ═══════════════════════════════════════════════════════════════════════════


def _coord_severity(score: float) -> str:
    if score >= 75:
        return "critical"
    if score >= 50:
        return "high"
    if score >= 25:
        return "moderate"
    return "low"


@app.post("/api/suspicious/coordination/compute")
def compute_coordination():
    """Detect coordinated groups via temporal sync and amplification rings."""
    import json as _json
    import re as _re
    import hashlib as _hashlib
    from collections import defaultdict
    from datetime import timedelta

    eng = _get_engine()
    suffix = _get_suffix()
    coord_tbl = f"coordination_groups_{suffix}"
    tweets_u = f"tweets_users_posts_{suffix}"
    tweets_h = f"tweets_hashtags_posts_{suffix}"
    net_tbl = f"network_edges_{suffix}"

    all_groups: list[dict] = []

    # ── Union helper ──────────────────────────────────────────────────
    def _union_sql(cols: str) -> str:
        return (
            f"SELECT {cols} FROM `{tweets_u}` "
            f"UNION ALL "
            f"SELECT {cols} FROM `{tweets_h}` _ht "
            f"WHERE NOT EXISTS (SELECT 1 FROM `{tweets_u}` _ut WHERE _ut.id = _ht.id)"
        )

    # ── Union-Find for clustering ─────────────────────────────────────
    class _UF:
        def __init__(self):
            self.parent: dict[str, str] = {}

        def find(self, x: str) -> str:
            self.parent.setdefault(x, x)
            while self.parent[x] != x:
                self.parent[x] = self.parent[self.parent[x]]
                x = self.parent[x]
            return x

        def union(self, a: str, b: str):
            ra, rb = self.find(a), self.find(b)
            if ra != rb:
                self.parent[ra] = rb

        def groups(self, min_size: int = 2) -> list[list[str]]:
            clusters: dict[str, list[str]] = defaultdict(list)
            for x in self.parent:
                clusters[self.find(x)].append(x)
            return [sorted(v) for v in clusters.values() if len(v) >= min_size]

    with eng.connect() as conn:

        # ═══ 1. TEMPORAL COORDINATION ════════════════════════════════════
        # Trailing window: only consider tweets from the last 30 days so
        # months-old noise doesn't accumulate and dilute the signal.
        LOOKBACK_DAYS = 30
        try:
            rows = conn.execute(text(
                f"SELECT username, publication_date FROM ({_union_sql('username, publication_date')}) t "
                f"WHERE username IS NOT NULL AND publication_date IS NOT NULL "
                f"AND publication_date >= DATE_SUB(NOW(), INTERVAL {LOOKBACK_DAYS} DAY) "
                f"ORDER BY username, publication_date"
            )).fetchall()

            user_times: dict[str, list] = defaultdict(list)
            for r in rows:
                user_times[r[0].lower().strip()].append(r[1])

            users_with_enough = {u: ts for u, ts in user_times.items() if len(ts) >= 5}
            user_list = sorted(users_with_enough.keys())

            WINDOW_MINUTES = 30
            MIN_COOCCURRENCES = 5
            MIN_SYNC_RATIO = 0.25

            uf_temporal = _UF()
            pair_evidence: dict[tuple[str, str], dict] = {}

            for i in range(len(user_list)):
                ts_i = users_with_enough[user_list[i]]
                for j in range(i + 1, min(i + 200, len(user_list))):
                    ts_j = users_with_enough[user_list[j]]
                    cooccurrences = 0
                    sample_times = []
                    pi, pj = 0, 0
                    while pi < len(ts_i) and pj < len(ts_j):
                        diff = abs((ts_i[pi] - ts_j[pj]).total_seconds())
                        if diff <= WINDOW_MINUTES * 60:
                            cooccurrences += 1
                            if len(sample_times) < 5:
                                sample_times.append(str(ts_i[pi]))
                            pi += 1
                            pj += 1
                        elif ts_i[pi] < ts_j[pj]:
                            pi += 1
                        else:
                            pj += 1

                    min_posts = min(len(ts_i), len(ts_j))
                    sync_ratio = cooccurrences / min_posts if min_posts > 0 else 0
                    if cooccurrences >= MIN_COOCCURRENCES and sync_ratio >= MIN_SYNC_RATIO:
                        u_a, u_b = user_list[i], user_list[j]
                        uf_temporal.union(u_a, u_b)
                        pair_evidence[(u_a, u_b)] = {
                            "cooccurrences": cooccurrences,
                            "sync_ratio": round(sync_ratio, 3),
                            "sample_times": sample_times,
                        }

            for group_members in uf_temporal.groups(min_size=2):
                pairs_in_group = {k: v for k, v in pair_evidence.items()
                                  if k[0] in group_members and k[1] in group_members}
                avg_sync = sum(p["sync_ratio"] for p in pairs_in_group.values()) / max(len(pairs_in_group), 1)
                total_co = sum(p["cooccurrences"] for p in pairs_in_group.values())
                score = min(100, avg_sync * 100 + min(len(group_members) * 5, 30))

                all_groups.append({
                    "group_type": "temporal",
                    "members": group_members,
                    "member_count": len(group_members),
                    "evidence": {
                        "avg_sync_ratio": round(avg_sync, 3),
                        "total_cooccurrences": total_co,
                        "window_minutes": WINDOW_MINUTES,
                        "pairs": [
                            {"users": list(k), "cooccurrences": v["cooccurrences"],
                             "sync_ratio": v["sync_ratio"], "sample_times": v["sample_times"][:3]}
                            for k, v in list(pairs_in_group.items())[:10]
                        ],
                    },
                    "coordination_score": round(score, 1),
                    "severity": _coord_severity(score),
                    "description": (
                        f"{len(group_members)} users posted within {WINDOW_MINUTES}-min windows "
                        f"{total_co} times (avg sync ratio {avg_sync:.0%})"
                    ),
                    "sample_tweet_ids": [],
                })
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # ═══ 2. AMPLIFICATION RINGS ══════════════════════════════════════
        try:
            edge_rows = conn.execute(text(
                f"SELECT source_user, target_user, edge_type, weight "
                f"FROM `{net_tbl}` WHERE weight >= 3"
            )).fetchall()

            outgoing: dict[str, dict[str, list]] = defaultdict(lambda: defaultdict(list))
            for r in edge_rows:
                src, tgt = r[0].lower().strip(), r[1].lower().strip()
                outgoing[src][tgt].append({"type": r[2], "weight": r[3]})

            uf_amp = _UF()
            reciprocal_pairs: dict[tuple[str, str], dict] = {}

            seen = set()
            for src in outgoing:
                for tgt in outgoing[src]:
                    if tgt in outgoing and src in outgoing[tgt]:
                        pair_key = tuple(sorted([src, tgt]))
                        if pair_key in seen:
                            continue
                        seen.add(pair_key)
                        fwd = outgoing[src][tgt]
                        bwd = outgoing[tgt][src]
                        fwd_w = sum(e["weight"] for e in fwd)
                        bwd_w = sum(e["weight"] for e in bwd)
                        uf_amp.union(src, tgt)
                        reciprocal_pairs[pair_key] = {
                            "forward_weight": fwd_w,
                            "backward_weight": bwd_w,
                            "total_weight": fwd_w + bwd_w,
                            "edge_types": list({e["type"] for e in fwd + bwd}),
                        }

            for group_members in uf_amp.groups(min_size=3):
                member_set = set(group_members)
                pairs_in = {k: v for k, v in reciprocal_pairs.items()
                            if k[0] in member_set and k[1] in member_set}
                n = len(group_members)
                possible_edges = n * (n - 1) / 2
                density = len(pairs_in) / possible_edges if possible_edges > 0 else 0
                total_w = sum(p["total_weight"] for p in pairs_in.values())
                score = min(100, density * 60 + min(n * 5, 25) + min(total_w / 10, 15))

                all_groups.append({
                    "group_type": "amplification",
                    "members": group_members,
                    "member_count": n,
                    "evidence": {
                        "density": round(density, 3),
                        "reciprocal_pairs": len(pairs_in),
                        "total_weight": total_w,
                        "pairs": [
                            {"users": list(k), **v}
                            for k, v in sorted(pairs_in.items(), key=lambda x: -x[1]["total_weight"])[:10]
                        ],
                    },
                    "coordination_score": round(score, 1),
                    "severity": _coord_severity(score),
                    "description": (
                        f"{n} users in mutual amplification ring "
                        f"({len(pairs_in)} reciprocal pairs, density {density:.0%}, "
                        f"total weight {total_w})"
                    ),
                    "sample_tweet_ids": [],
                })
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)


    # ── Persist to DB ─────────────────────────────────────────────────
    all_groups.sort(key=lambda g: -g["coordination_score"])

    with eng.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE `{coord_tbl}`"))
        for g in all_groups:
            conn.execute(text(
                f"INSERT INTO `{coord_tbl}` "
                f"(group_type, members, member_count, evidence, coordination_score, "
                f"severity, description, sample_tweet_ids) "
                f"VALUES (:group_type, :members, :member_count, :evidence, "
                f":coordination_score, :severity, :description, :sample_tweet_ids)"
            ), {
                "group_type": g["group_type"],
                "members": _json.dumps(g["members"]),
                "member_count": g["member_count"],
                "evidence": _json.dumps(g["evidence"]),
                "coordination_score": g["coordination_score"],
                "severity": g["severity"],
                "description": g["description"],
                "sample_tweet_ids": _json.dumps(g.get("sample_tweet_ids", [])),
            })

    by_type: dict[str, dict] = {}
    for gtype in ("temporal", "amplification"):
        typed = [g for g in all_groups if g["group_type"] == gtype]
        members_set: set[str] = set()
        for g in typed:
            members_set.update(g["members"])
        by_type[gtype] = {"count": len(typed), "members": len(members_set)}

    all_members: set[str] = set()
    for g in all_groups:
        all_members.update(g["members"])

    return {
        "status": "ok",
        "total_groups": len(all_groups),
        "total_members": len(all_members),
        "by_type": by_type,
    }


@app.get("/api/suspicious/coordination")
def get_coordination_groups():
    """Return pre-computed coordination groups."""
    import json as _json
    eng = _get_engine()
    suffix = _get_suffix()
    coord_tbl = f"coordination_groups_{suffix}"

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM `{coord_tbl}` LIMIT 1"))
        except Exception:
            logger.warning("Endpoint failed", exc_info=True)
            return {
                "groups": [], "total_groups": 0, "total_members": 0,
                "by_type": {t: {"count": 0, "members": 0} for t in ("temporal", "amplification")},
                "last_computed_at": None,
            }

        rows = conn.execute(text(
            f"SELECT id, group_type, members, member_count, evidence, "
            f"coordination_score, severity, description, sample_tweet_ids, computed_at "
            f"FROM `{coord_tbl}` ORDER BY coordination_score DESC"
        )).fetchall()

        last_computed = conn.execute(text(
            f"SELECT MAX(computed_at) FROM `{coord_tbl}`"
        )).scalar()

    groups = []
    all_members: set[str] = set()
    by_type: dict[str, dict[str, int]] = {t: {"count": 0, "members": 0} for t in ("temporal", "amplification")}

    for r in rows:
        members = _json.loads(r[2]) if isinstance(r[2], str) else (r[2] or [])
        evidence = _json.loads(r[4]) if isinstance(r[4], str) else (r[4] or {})
        sample_ids = _json.loads(r[8]) if isinstance(r[8], str) else (r[8] or [])
        gtype = r[1]

        all_members.update(members)
        if gtype in by_type:
            by_type[gtype]["count"] += 1
            by_type[gtype]["members"] = len(
                set(m for g2 in rows if (
                    (_json.loads(g2[2]) if isinstance(g2[2], str) else (g2[2] or [])) and g2[1] == gtype
                ) for m in (_json.loads(g2[2]) if isinstance(g2[2], str) else (g2[2] or [])))
            ) if by_type[gtype]["count"] == 1 else by_type[gtype]["members"]

        groups.append({
            "id": r[0],
            "group_type": gtype,
            "members": members,
            "member_count": r[3],
            "evidence": evidence,
            "coordination_score": r[5],
            "severity": r[6],
            "description": r[7],
            "sample_tweet_ids": sample_ids,
            "computed_at": r[9].isoformat() if r[9] else None,
        })

    # Recompute by_type members correctly
    for gtype in by_type:
        typed_members: set[str] = set()
        for g in groups:
            if g["group_type"] == gtype:
                typed_members.update(g["members"])
        by_type[gtype]["members"] = len(typed_members)

    return {
        "groups": groups,
        "total_groups": len(groups),
        "total_members": len(all_members),
        "by_type": by_type,
        "last_computed_at": last_computed.isoformat() if last_computed else None,
    }


# ═══════════════════════════════════════════════════════════════════════════
# SENTIMENT ANALYSIS
# ═══════════════════════════════════════════════════════════════════════════

@app.post("/api/sentiment/compute")
def sentiment_compute(
    batch_size: int = Query(500, ge=50, le=5000),
    force_rescore: bool = Query(False),
):
    """Score tweets with pysentimiento (sentiment + emotion + hate speech). Translates non-English via googletrans."""
    try:
        from src.nlp.sentiment import SentimentAnalyzer

        eng = _get_engine()
        suffix = _get_suffix()

        sent_tbl = f"tweet_sentiment_{suffix}"
        tweets_tbl = f"tweets_users_posts_{suffix}"
        hashtags_tbl = f"tweets_hashtags_posts_{suffix}"

        _ensure_sentiment_table(eng, sent_tbl)

        analyzer = SentimentAnalyzer()
        total_scored = 0
        total_translated = 0

        for tbl_name in [tweets_tbl, hashtags_tbl]:
            try:
                if force_rescore:
                    where_clause = (
                        f"SELECT t.id, t.text FROM `{tbl_name}` t "
                        f"WHERE t.text IS NOT NULL "
                        f"LIMIT :limit"
                    )
                else:
                    where_clause = (
                        f"SELECT t.id, t.text FROM `{tbl_name}` t "
                        f"LEFT JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                        f"WHERE s.tweet_id IS NULL AND t.text IS NOT NULL "
                        f"LIMIT :limit"
                    )

                with eng.connect() as conn:
                    rows = conn.execute(text(where_clause), {"limit": batch_size}).fetchall()

                if not rows:
                    continue

                tweet_ids = [r[0] for r in rows]
                texts = [r[1] or "" for r in rows]
                scores = analyzer.analyze_batch(texts)

                upsert_rows = []
                for tid, score in zip(tweet_ids, scores):
                    row = _score_to_upsert_row(tid, score)
                    upsert_rows.append(row)
                    if score.get("translated_text"):
                        total_translated += 1

                if upsert_rows:
                    _bulk_upsert_sentiment(eng, sent_tbl, upsert_rows)
                    total_scored += len(upsert_rows)
            except Exception:
                logger.warning("Sentiment scoring batch failed", exc_info=True)

        _reflect_tables()
        return {"status": "ok", "scored": total_scored, "translated": total_translated}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)[:500])


def _score_to_upsert_row(tweet_id: int, score: dict) -> dict:
    """Convert analyzer result to a DB upsert row."""
    return {
        "tweet_id": tweet_id,
        "compound_score": score.get("compound", 0.0),
        "positive": score.get("positive", 0.0),
        "negative": score.get("negative", 0.0),
        "neutral": score.get("neutral", 0.0),
        "label": score.get("label", "neutral"),
        "model_used": score.get("model_used", "pysentimiento"),
        "translated_text": score.get("translated_text"),
        "source_lang": score.get("source_lang"),
        "joy": score.get("joy", 0.0),
        "sadness": score.get("sadness", 0.0),
        "anger": score.get("anger", 0.0),
        "surprise": score.get("surprise", 0.0),
        "disgust": score.get("disgust", 0.0),
        "fear": score.get("fear", 0.0),
        "others_emotion": score.get("others_emotion", 0.0),
        "dominant_emotion": score.get("dominant_emotion", "others"),
        "hateful": score.get("hateful", 0.0),
        "targeted": score.get("targeted", 0.0),
        "aggressive": score.get("aggressive", 0.0),
        "is_hateful": score.get("is_hateful", 0),
    }


def _ensure_sentiment_table(eng, sent_tbl: str):
    """Create the sentiment table with all columns if it doesn't exist, and add new columns to existing tables."""
    with eng.begin() as conn:
        conn.execute(text(
            f"CREATE TABLE IF NOT EXISTS `{sent_tbl}` ("
            f"  tweet_id BIGINT PRIMARY KEY,"
            f"  compound_score FLOAT,"
            f"  positive FLOAT,"
            f"  negative FLOAT,"
            f"  neutral FLOAT,"
            f"  label VARCHAR(16),"
            f"  model_used VARCHAR(64),"
            f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
            f"  translated_text TEXT NULL,"
            f"  source_lang VARCHAR(8) NULL,"
            f"  joy FLOAT NULL,"
            f"  sadness FLOAT NULL,"
            f"  anger FLOAT NULL,"
            f"  surprise FLOAT NULL,"
            f"  disgust FLOAT NULL,"
            f"  fear FLOAT NULL,"
            f"  others_emotion FLOAT NULL,"
            f"  dominant_emotion VARCHAR(16) NULL,"
            f"  hateful FLOAT NULL,"
            f"  targeted FLOAT NULL,"
            f"  aggressive FLOAT NULL,"
            f"  is_hateful TINYINT(1) NULL"
            f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
        ))
    new_cols = [
        ("translated_text", "TEXT NULL"),
        ("source_lang", "VARCHAR(8) NULL"),
        ("joy", "FLOAT NULL"),
        ("sadness", "FLOAT NULL"),
        ("anger", "FLOAT NULL"),
        ("surprise", "FLOAT NULL"),
        ("disgust", "FLOAT NULL"),
        ("fear", "FLOAT NULL"),
        ("others_emotion", "FLOAT NULL"),
        ("dominant_emotion", "VARCHAR(16) NULL"),
        ("hateful", "FLOAT NULL"),
        ("targeted", "FLOAT NULL"),
        ("aggressive", "FLOAT NULL"),
        ("is_hateful", "TINYINT(1) NULL"),
        # Paper reproducibility — see migration 005.
        ("taxonomy_version", "VARCHAR(16) NULL"),
    ]
    for col_name, col_def in new_cols:
        try:
            with eng.begin() as conn:
                exists = conn.execute(text(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = :col"
                ), {"tbl": sent_tbl, "col": col_name}).scalar()
                if not exists:
                    conn.execute(text(f"ALTER TABLE `{sent_tbl}` ADD COLUMN {col_name} {col_def}"))
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
    try:
        with eng.begin() as conn:
            conn.execute(text(f"ALTER TABLE `{sent_tbl}` MODIFY COLUMN model_used VARCHAR(64) NULL"))
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)


def _bulk_upsert_sentiment(eng, table_name: str, rows: list[dict]):
    """Bulk INSERT ... ON DUPLICATE KEY UPDATE for sentiment rows with all columns."""
    if not rows:
        return
    from datetime import datetime as _dt, timezone as _tz
    now = _dt.now(_tz.utc).strftime("%Y-%m-%d %H:%M:%S")

    # Stamp the active taxonomy version on every new row so figures can slice
    # by version. See paper/methodology/taxonomy-versioning.md.
    from api.db import get_taxonomy_version as _get_taxonomy_version
    tax_version = _get_taxonomy_version()
    for _r in rows:
        _r.setdefault("taxonomy_version", tax_version)

    all_cols = [
        "tweet_id", "compound_score", "positive", "negative", "neutral",
        "label", "model_used", "computed_at",
        "translated_text", "source_lang",
        "joy", "sadness", "anger", "surprise", "disgust", "fear", "others_emotion",
        "dominant_emotion", "hateful", "targeted", "aggressive", "is_hateful",
        "taxonomy_version",
    ]

    def _sql_val(v):
        if v is None:
            return "NULL"
        if isinstance(v, (int, float)):
            return str(v)
        s = str(v).replace("\\", "\\\\").replace("'", "\\'")
        return f"'{s}'"

    values_parts = []
    for r in rows:
        vals = []
        for c in all_cols:
            if c == "computed_at":
                vals.append(f"'{now}'")
            else:
                vals.append(_sql_val(r.get(c)))
        values_parts.append(f"({','.join(vals)})")

    values_sql = ",".join(values_parts)
    update_cols = [c for c in all_cols if c != "tweet_id"]
    update_parts = ",".join(f"{c}=VALUES({c})" for c in update_cols)

    sql = (
        f"INSERT INTO `{table_name}` ({','.join(all_cols)}) "
        f"VALUES {values_sql} "
        f"ON DUPLICATE KEY UPDATE {update_parts}"
    )
    with eng.begin() as conn:
        conn.execute(text(sql))


@app.get("/api/analytics/sentiment")
def analytics_sentiment(
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    domain: Optional[str] = None,
    taxonomy_level: Optional[str] = None,
    source: Optional[str] = None,
    granularity: Optional[str] = "daily",
):
    """Aggregated sentiment data for the dashboard."""
    _check_sql_param(username, "username")
    _check_sql_param(hashtag, "hashtag")
    eng = _get_engine()
    suffix = _get_suffix()
    gran = granularity if granularity in VALID_GRANULARITIES else "daily"

    sent_tbl = f"tweet_sentiment_{suffix}"
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"

    dt_from = _parse_date_param(date_from)
    dt_to = _parse_date_param(date_to)
    ht_filter = f" AND target = '{hashtag}'" if hashtag else ""
    ht_filter_json = f" AND JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{hashtag}\"'))" if hashtag else ""

    domain_json, domain_target = _domain_to_filters(domain, taxonomy_level)
    if domain_json:
        ht_filter_json += domain_json
        ht_filter += domain_target

    include_users = source != "hashtags"
    include_hashtags = source != "users"

    dedup_ht_sent = f" AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut WHERE _ut.id = `{hashtags_tbl}`.id)"

    def _sent_union(cols: str) -> str:
        """Build a UNION ALL subquery from both tweet tables, deduplicated and filtered by source."""
        parts = []
        if include_users:
            parts.append(f"SELECT {cols} FROM `{tweets_tbl}` WHERE {date_where}{user_filter}{ht_filter_json}")
        if include_hashtags:
            parts.append(f"SELECT {cols} FROM `{hashtags_tbl}` WHERE {_date_clause('publication_date', dt_from, dt_to)}{user_filter}{ht_filter}{dedup_ht_sent}")
        return " UNION ALL ".join(parts) if parts else f"SELECT {cols} FROM `{tweets_tbl}` WHERE 1=0"

    skip_clause = " AND s.label != 'skipped'"

    result: dict[str, Any] = {
        "daily_sentiment": [],
        "user_sentiment": [],
        "distribution": [],
        "by_source": [],
        "top_negative": [],
        "top_positive": [],
        "total_scored": 0,
        "skipped_non_english": 0,
        "translated_count": 0,
        "label_counts": {"positive": 0, "neutral": 0, "negative": 0},
        "suspicious_patterns": [],
        "emotion_distribution": [],
        "daily_emotions": [],
        "hate_speech_stats": {"total_hateful": 0, "total_targeted": 0, "total_aggressive": 0},
        "top_hateful": [],
        "top_angry": [],
        "user_emotions": [],
        "daily_hate": [],
    }

    try:
        with eng.connect() as conn:
            conn.execute(text(f"SELECT 1 FROM `{sent_tbl}` LIMIT 1"))
    except Exception:
        return result

    date_where = _date_clause("publication_date", dt_from, dt_to)
    user_filter = f" AND username = '{username}'" if username else ""

    sent_bucket = _date_bucket("t.publication_date", gran)

    with eng.connect() as conn:
        # Daily average sentiment (union both tweet tables)
        try:
            rows = conn.execute(text(
                f"SELECT {sent_bucket} as day, "
                f"  AVG(s.compound_score) as avg_compound, "
                f"  COUNT(*) as cnt "
                f"FROM ({_sent_union('id, username, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE 1=1{skip_clause} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            result["daily_sentiment"] = [
                {"date": r[0].isoformat() if r[0] else None, "avg_compound": round(float(r[1]), 4), "count": r[2]}
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Per-user sentiment with label breakdown
        try:
            rows = conn.execute(text(
                f"SELECT t.username, "
                f"  AVG(s.compound_score) as avg_compound, "
                f"  STDDEV(s.compound_score) as std_compound, "
                f"  COUNT(*) as cnt, "
                f"  SUM(CASE WHEN s.label='positive' THEN 1 ELSE 0 END) as pos, "
                f"  SUM(CASE WHEN s.label='negative' THEN 1 ELSE 0 END) as neg, "
                f"  SUM(CASE WHEN s.label='neutral' THEN 1 ELSE 0 END) as neu "
                f"FROM ({_sent_union('id, username, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE t.username IS NOT NULL{skip_clause} "
                f"GROUP BY t.username ORDER BY cnt DESC LIMIT 30"
            )).fetchall()
            result["user_sentiment"] = [
                {
                    "username": r[0],
                    "avg_compound": round(float(r[1]), 4) if r[1] is not None else 0,
                    "std": round(float(r[2]), 4) if r[2] is not None else 0,
                    "count": r[3],
                    "positive": r[4] or 0,
                    "negative": r[5] or 0,
                    "neutral": r[6] or 0,
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Distribution histogram (10 buckets from -1 to 1)
        try:
            rows = conn.execute(text(
                f"SELECT "
                f"  CASE "
                f"    WHEN s.compound_score < -0.8 THEN '-1.0 to -0.8' "
                f"    WHEN s.compound_score < -0.6 THEN '-0.8 to -0.6' "
                f"    WHEN s.compound_score < -0.4 THEN '-0.6 to -0.4' "
                f"    WHEN s.compound_score < -0.2 THEN '-0.4 to -0.2' "
                f"    WHEN s.compound_score < 0.0  THEN '-0.2 to 0.0' "
                f"    WHEN s.compound_score < 0.2  THEN '0.0 to 0.2' "
                f"    WHEN s.compound_score < 0.4  THEN '0.2 to 0.4' "
                f"    WHEN s.compound_score < 0.6  THEN '0.4 to 0.6' "
                f"    WHEN s.compound_score < 0.8  THEN '0.6 to 0.8' "
                f"    ELSE '0.8 to 1.0' "
                f"  END as bucket, "
                f"  COUNT(*) as cnt "
                f"FROM ({_sent_union('id, publication_date, username')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE 1=1{skip_clause} "
                f"GROUP BY bucket ORDER BY bucket"
            )).fetchall()
            result["distribution"] = [{"bucket": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Sentiment by source (user vs hashtag, deduplicated)
        try:
            source_pairs = []
            if include_users:
                source_pairs.append(("user", tweets_tbl, ht_filter_json, ""))
            if include_hashtags:
                source_pairs.append(("hashtag", hashtags_tbl, ht_filter, dedup_ht_sent))
            for source_label, source_tbl, src_combined_filter, dedup_clause in source_pairs:
                src_where = _date_clause("t.publication_date", dt_from, dt_to)
                src_user = f" AND t.username = '{username}'" if username else ""
                row = conn.execute(text(
                    f"SELECT AVG(s.compound_score) as avg_c, COUNT(*) as cnt "
                    f"FROM `{source_tbl}` t "
                    f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                    f"WHERE {src_where}{src_user}{src_combined_filter}{dedup_clause}{skip_clause}"
                )).first()
                if row and row[1] and row[1] > 0:
                    result["by_source"].append({
                        "source": source_label,
                        "avg_compound": round(float(row[0]), 4) if row[0] is not None else 0,
                        "count": row[1],
                    })
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Total scored count + label breakdown
        try:
            rows = conn.execute(text(
                f"SELECT s.label, COUNT(*) as cnt "
                f"FROM ({_sent_union('id')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"GROUP BY s.label"
            )).fetchall()
            total = 0
            skipped = 0
            for r in rows:
                label = r[0] or "neutral"
                count = r[1]
                if label == "skipped":
                    skipped += count
                    continue
                total += count
                if label in result["label_counts"]:
                    result["label_counts"][label] = count
            result["total_scored"] = total
            result["skipped_non_english"] = skipped
        except Exception:
            try:
                cnt = conn.execute(text(f"SELECT COUNT(*) FROM `{sent_tbl}`")).scalar() or 0
                result["total_scored"] = cnt
            except Exception:
                pass

        # Suspicious patterns: users with very low sentiment variance
        try:
            rows = conn.execute(text(
                f"SELECT t.username, "
                f"  AVG(s.compound_score) as avg_c, "
                f"  STDDEV(s.compound_score) as std_c, "
                f"  COUNT(*) as cnt "
                f"FROM ({_sent_union('id, username, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE t.username IS NOT NULL{skip_clause} "
                f"GROUP BY t.username "
                f"HAVING std_c < 0.05 AND cnt >= 5 "
                f"ORDER BY cnt DESC LIMIT 20"
            )).fetchall()
            result["suspicious_patterns"] = [
                {
                    "username": r[0],
                    "avg_compound": round(float(r[1]), 4) if r[1] is not None else 0,
                    "std": round(float(r[2]), 4) if r[2] is not None else 0,
                    "count": r[3],
                    "reason": "Very low sentiment variance across {} tweets (std={:.3f})".format(r[3], float(r[2] or 0)),
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Top negative and positive tweets
        for direction, order, key in [("top_negative", "ASC", "top_negative"), ("top_positive", "DESC", "top_positive")]:
            try:
                rows = conn.execute(text(
                    f"SELECT t.id, t.text, t.username, s.compound_score, t.publication_date, t.url "
                    f"FROM (SELECT DISTINCT u.id, u.text, u.username, u.publication_date, u.url "
                    f"      FROM ({_sent_union('id, text, username, publication_date, url')}) u) t "
                    f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                    f"WHERE 1=1{skip_clause} "
                    f"ORDER BY s.compound_score {order} LIMIT 5"
                )).fetchall()
                result[key] = [
                    {
                        "id": str(r[0]) if isinstance(r[0], int) and r[0] > _JS_MAX_SAFE_INT else r[0],
                        "text": r[1],
                        "username": r[2],
                        "compound": round(float(r[3]), 4) if r[3] is not None else 0,
                        "date": r[4].isoformat() if r[4] else None,
                        "url": r[5],
                    }
                    for r in rows
                ]
            except Exception:
                pass

        # Translated tweet count
        try:
            cnt = conn.execute(text(
                f"SELECT COUNT(*) FROM ({_sent_union('id')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.translated_text IS NOT NULL"
            )).scalar() or 0
            result["translated_count"] = cnt
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Emotion distribution (aggregate)
        try:
            row = conn.execute(text(
                f"SELECT "
                f"  AVG(s.joy) as joy, AVG(s.sadness) as sadness, AVG(s.anger) as anger, "
                f"  AVG(s.surprise) as surprise, AVG(s.disgust) as disgust, "
                f"  AVG(s.fear) as fear, AVG(s.others_emotion) as others_emotion, "
                f"  COUNT(*) as cnt "
                f"FROM ({_sent_union('id')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.dominant_emotion IS NOT NULL{skip_clause}"
            )).first()
            if row and row[7] > 0:
                result["emotion_distribution"] = [
                    {"emotion": "joy", "avg": round(float(row[0] or 0), 4)},
                    {"emotion": "sadness", "avg": round(float(row[1] or 0), 4)},
                    {"emotion": "anger", "avg": round(float(row[2] or 0), 4)},
                    {"emotion": "surprise", "avg": round(float(row[3] or 0), 4)},
                    {"emotion": "disgust", "avg": round(float(row[4] or 0), 4)},
                    {"emotion": "fear", "avg": round(float(row[5] or 0), 4)},
                    {"emotion": "others", "avg": round(float(row[6] or 0), 4)},
                ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Emotion counts by dominant_emotion
        try:
            rows = conn.execute(text(
                f"SELECT s.dominant_emotion, COUNT(*) as cnt "
                f"FROM ({_sent_union('id')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.dominant_emotion IS NOT NULL{skip_clause} "
                f"GROUP BY s.dominant_emotion ORDER BY cnt DESC"
            )).fetchall()
            result["emotion_counts"] = [{"emotion": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Daily emotions trend
        try:
            rows = conn.execute(text(
                f"SELECT {sent_bucket} as day, "
                f"  AVG(s.joy) as joy, AVG(s.sadness) as sadness, AVG(s.anger) as anger, "
                f"  AVG(s.surprise) as surprise, AVG(s.fear) as fear, "
                f"  COUNT(*) as cnt "
                f"FROM ({_sent_union('id, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.dominant_emotion IS NOT NULL{skip_clause} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            result["daily_emotions"] = [
                {
                    "date": r[0].isoformat() if r[0] else None,
                    "joy": round(float(r[1] or 0), 4),
                    "sadness": round(float(r[2] or 0), 4),
                    "anger": round(float(r[3] or 0), 4),
                    "surprise": round(float(r[4] or 0), 4),
                    "fear": round(float(r[5] or 0), 4),
                    "count": r[6],
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Hate speech stats
        try:
            row = conn.execute(text(
                f"SELECT "
                f"  SUM(CASE WHEN s.hateful > 0.5 THEN 1 ELSE 0 END) as hateful, "
                f"  SUM(CASE WHEN s.targeted > 0.5 THEN 1 ELSE 0 END) as targeted, "
                f"  SUM(CASE WHEN s.aggressive > 0.5 THEN 1 ELSE 0 END) as aggressive "
                f"FROM ({_sent_union('id')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.hateful IS NOT NULL{skip_clause}"
            )).first()
            if row:
                result["hate_speech_stats"] = {
                    "total_hateful": int(row[0] or 0),
                    "total_targeted": int(row[1] or 0),
                    "total_aggressive": int(row[2] or 0),
                }
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Daily hate speech trend
        try:
            rows = conn.execute(text(
                f"SELECT {sent_bucket} as day, "
                f"  SUM(CASE WHEN s.hateful > 0.5 THEN 1 ELSE 0 END) as hateful, "
                f"  SUM(CASE WHEN s.targeted > 0.5 THEN 1 ELSE 0 END) as targeted, "
                f"  SUM(CASE WHEN s.aggressive > 0.5 THEN 1 ELSE 0 END) as aggressive "
                f"FROM ({_sent_union('id, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.hateful IS NOT NULL{skip_clause} "
                f"GROUP BY day ORDER BY day"
            )).fetchall()
            result["daily_hate"] = [
                {
                    "date": r[0].isoformat() if r[0] else None,
                    "hateful": int(r[1] or 0),
                    "targeted": int(r[2] or 0),
                    "aggressive": int(r[3] or 0),
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Top hateful tweets
        try:
            rows = conn.execute(text(
                f"SELECT t.id, t.text, t.username, s.hateful, s.targeted, s.aggressive, "
                f"  t.publication_date, t.url "
                f"FROM (SELECT DISTINCT u.id, u.text, u.username, u.publication_date, u.url "
                f"      FROM ({_sent_union('id, text, username, publication_date, url')}) u) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.hateful IS NOT NULL AND s.hateful > 0.3{skip_clause} "
                f"ORDER BY s.hateful DESC LIMIT 10"
            )).fetchall()
            result["top_hateful"] = [
                {
                    "id": str(r[0]) if isinstance(r[0], int) and r[0] > _JS_MAX_SAFE_INT else r[0],
                    "text": r[1],
                    "username": r[2],
                    "hateful": round(float(r[3] or 0), 4),
                    "targeted": round(float(r[4] or 0), 4),
                    "aggressive": round(float(r[5] or 0), 4),
                    "date": r[6].isoformat() if r[6] else None,
                    "url": r[7],
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Top angry tweets
        try:
            rows = conn.execute(text(
                f"SELECT t.id, t.text, t.username, s.anger, s.dominant_emotion, "
                f"  t.publication_date, t.url "
                f"FROM (SELECT DISTINCT u.id, u.text, u.username, u.publication_date, u.url "
                f"      FROM ({_sent_union('id, text, username, publication_date, url')}) u) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.anger IS NOT NULL{skip_clause} "
                f"ORDER BY s.anger DESC LIMIT 10"
            )).fetchall()
            result["top_angry"] = [
                {
                    "id": str(r[0]) if isinstance(r[0], int) and r[0] > _JS_MAX_SAFE_INT else r[0],
                    "text": r[1],
                    "username": r[2],
                    "anger": round(float(r[3] or 0), 4),
                    "dominant_emotion": r[4],
                    "date": r[5].isoformat() if r[5] else None,
                    "url": r[6],
                }
                for r in rows
            ]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

        # Per-user dominant emotion profile
        try:
            rows = conn.execute(text(
                f"SELECT t.username, s.dominant_emotion, COUNT(*) as cnt "
                f"FROM ({_sent_union('id, username, publication_date')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE t.username IS NOT NULL AND s.dominant_emotion IS NOT NULL{skip_clause} "
                f"GROUP BY t.username, s.dominant_emotion "
                f"ORDER BY t.username, cnt DESC"
            )).fetchall()
            user_map: dict[str, dict] = {}
            for r in rows:
                u = r[0]
                if u not in user_map:
                    user_map[u] = {"username": u, "emotions": {}}
                user_map[u]["emotions"][r[1]] = r[2]
            result["user_emotions"] = list(user_map.values())[:30]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)

    return result


# ═══════════════════════════════════════════════════════════════════════════
# DATA EXPORT
# ═══════════════════════════════════════════════════════════════════════════

def _export_table(
    table_name: str,
    filters: dict[str, Any] | None = None,
    order_col: str | None = None,
    search_col: str | None = None,
    search_text: str | None = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    date_col: str = "publication_date",
    extra_where=None,
) -> list[dict]:
    tbl = _table(table_name)
    eng = _get_engine()
    stmt = select(tbl)
    if filters:
        for col, val in filters.items():
            if val is not None and hasattr(tbl.c, col):
                stmt = stmt.where(tbl.c[col] == val)
    if search_text and search_col and hasattr(tbl.c, search_col):
        stmt = stmt.where(tbl.c[search_col].like(f"%{search_text}%"))
    if extra_where is not None:
        stmt = stmt.where(extra_where)
    if date_col and hasattr(tbl.c, date_col):
        dt_from = _parse_date_param(date_from)
        if dt_from is not None:
            stmt = stmt.where(tbl.c[date_col] >= dt_from)
        dt_to = _parse_date_param(date_to)
        if dt_to is not None:
            end = dt_to.replace(hour=23, minute=59, second=59, microsecond=999999)
            stmt = stmt.where(tbl.c[date_col] <= end)
    if order_col and hasattr(tbl.c, order_col):
        stmt = stmt.order_by(tbl.c[order_col].desc())
    stmt = stmt.limit(10000)
    with eng.connect() as conn:
        rows = conn.execute(stmt).mappings().all()
    data = []
    for row in rows:
        d = {}
        for k, v in row.items():
            d[k] = v.isoformat() if isinstance(v, datetime) else v
        data.append(d)
    return data


def _to_csv_response(data: list[dict], filename: str):
    if not data:
        return StreamingResponse(iter(["No data"]), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename={filename}"})
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=data[0].keys())
    writer.writeheader()
    writer.writerows(data)
    output.seek(0)
    return StreamingResponse(iter([output.getvalue()]), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.get("/api/export/tweets")
def export_tweets(
    table: str = Query("tweets_users_posts"),
    username: Optional[str] = None,
    hashtag: Optional[str] = None,
    tweet_id: Optional[str] = None,
    search: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    format: str = Query("csv"),
):
    if table != "all" and table not in ALLOWED_TWEET_TABLES:
        raise HTTPException(status_code=400, detail="Invalid table")
    suffix = _get_suffix()

    if table == "all":
        u_tbl = f"tweets_users_posts_{suffix}"
        h_tbl = f"tweets_hashtags_posts_{suffix}"
        where_parts: list[str] = []
        params: dict[str, Any] = {}
        if username:
            where_parts.append("username = :username")
            params["username"] = username
        if tweet_id:
            where_parts.append("id = :tweet_id")
            params["tweet_id"] = tweet_id
        if search:
            where_parts.append("text LIKE :search")
            params["search"] = f"%{search}%"
        if date_from:
            dt = _parse_date_param(date_from)
            if dt:
                where_parts.append("publication_date >= :dt_from")
                params["dt_from"] = dt
        if date_to:
            dt = _parse_date_param(date_to)
            if dt:
                params["dt_to"] = dt.replace(hour=23, minute=59, second=59)
                where_parts.append("publication_date <= :dt_to")
        ht_clause_u = ""
        ht_clause_h = ""
        if hashtag:
            tag = hashtag if hashtag.startswith("#") else f"#{hashtag}"
            ht_clause_u = " AND JSON_CONTAINS(LOWER(hashtags), LOWER(:ht_tag))"
            ht_clause_h = " AND JSON_CONTAINS(LOWER(hashtags), LOWER(:ht_tag))"
            params["ht_tag"] = f'"{tag}"'
        where_sql = (" AND ".join(where_parts)) if where_parts else "1=1"
        combined = (
            f"SELECT *, 'user' as _source FROM `{u_tbl}` WHERE {where_sql}{ht_clause_u} "
            f"UNION ALL "
            f"SELECT *, 'hashtag' as _source FROM `{h_tbl}` WHERE {where_sql}{ht_clause_h}"
        )
        deduped = (
            f"SELECT t.* FROM ({combined}) t "
            f"INNER JOIN ("
            f"  SELECT id, MIN(_source) as _src FROM ({combined}) t2 GROUP BY id"
            f") keep ON t.id = keep.id AND t._source = keep._src"
        )
        data_sql = f"SELECT * FROM ({deduped}) d ORDER BY publication_date DESC LIMIT 10000"
        eng = _get_engine()
        with eng.connect() as conn:
            rows = conn.execute(text(data_sql), params).mappings().all()
        data = []
        for row in rows:
            d = {}
            for k, v in row.items():
                if k == "_source":
                    continue
                d[k] = v.isoformat() if isinstance(v, datetime) else v
            data.append(d)
    else:
        table_name = f"{table}_{suffix}"
        filters: dict[str, Any] = {}
        if username:
            filters["username"] = username
        if tweet_id:
            filters["id"] = tweet_id
        extra_where = None
        if hashtag:
            tag = hashtag if hashtag.startswith("#") else f"#{hashtag}"
            extra_where = text("JSON_CONTAINS(LOWER(hashtags), LOWER(:tag))").bindparams(tag=f'"{tag}"')
        data = _export_table(
            table_name,
            filters=filters,
            order_col="publication_date",
            search_col="text",
            search_text=search,
            date_from=date_from,
            date_to=date_to,
            extra_where=extra_where,
        )
    if format == "json":
        return {"data": data, "count": len(data)}
    return _to_csv_response(data, f"{table}.csv")


@app.get("/api/export/profiles")
def export_profiles(
    username: Optional[str] = None,
    domain: Optional[str] = None,
    label: Optional[str] = None,
    latest_only: bool = Query(False),
    format: str = Query("csv"),
):
    suffix = _get_suffix()
    tbl = f"user_profiles_{suffix}"
    eng = _get_engine()

    if latest_only or domain or label:
        where_clauses: list[str] = []
        params: dict[str, Any] = {}
        if username:
            where_clauses.append("username = :username")
            params["username"] = username
        if label:
            labels_tbl = f"user_labels_{suffix}"
            where_clauses.append(
                f"username IN (SELECT username FROM `{labels_tbl}` WHERE label = :label)"
            )
            params["label"] = label
        if domain:
            domain_users = _get_domain_usernames(domain)
            if not domain_users:
                if format == "json":
                    return {"data": [], "count": 0}
                return _to_csv_response([], "profiles.csv")
            placeholders = ", ".join(f":du{i}" for i in range(len(domain_users)))
            where_clauses.append(f"username IN ({placeholders})")
            for i, u in enumerate(domain_users):
                params[f"du{i}"] = u
        user_filter = (" WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

        if latest_only:
            sql = (
                f"SELECT p.*, sub.snapshot_count FROM `{tbl}` p "
                f"INNER JOIN ("
                f"  SELECT username, MAX(id) AS max_id, COUNT(*) AS snapshot_count "
                f"  FROM `{tbl}`{user_filter} GROUP BY username"
                f") sub ON p.id = sub.max_id "
                f"ORDER BY p.followers DESC, p.username ASC "
                f"LIMIT 10000"
            )
        else:
            sql = (
                f"SELECT * FROM `{tbl}`{user_filter} "
                f"ORDER BY created_at DESC LIMIT 10000"
            )
        with eng.connect() as conn:
            rows = conn.execute(text(sql), params).mappings().all()
        data = []
        for row in rows:
            d = {}
            for k, v in row.items():
                d[k] = v.isoformat() if isinstance(v, datetime) else v
            data.append(d)
    else:
        filters: dict[str, Any] = {"username": username} if username else {}
        data = _export_table(tbl, filters=filters, order_col="created_at")

    if format == "json":
        return {"data": data, "count": len(data)}
    return _to_csv_response(data, "profiles.csv")


@app.get("/api/export/changes")
def export_changes(
    username: Optional[str] = None,
    change_type: Optional[str] = None,
    target: Optional[str] = None,
    significance: Optional[str] = None,
    source: Optional[str] = Query(None, description="Filter by source: 'users' or 'hashtags'"),
    hide_truncation: bool = Query(False),
    hide_false_positives: bool = Query(True),
    hide_url_artifacts: bool = Query(True),
    hide_translations: bool = Query(True),
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    format: str = Query("csv"),
):
    suffix = _get_suffix()
    table_name = f"post_changes_{suffix}"
    tbl = _table(table_name)
    eng = _get_engine()

    stmt = select(tbl)
    if username:
        stmt = stmt.where(tbl.c.username == username)
    if change_type:
        stmt = stmt.where(tbl.c.change_type == change_type)
    if target:
        stmt = stmt.where(tbl.c.target == target)
    if significance and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(tbl.c.change_significance == significance)
    if hide_truncation and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(
            (tbl.c.change_significance != "truncation_artifact") | (tbl.c.change_significance.is_(None))
        )
    if hide_false_positives and hasattr(tbl.c, "change_significance"):
        stmt = stmt.where(
            (tbl.c.change_significance != "false_positive") | (tbl.c.change_significance.is_(None))
        )
    if hide_url_artifacts and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(
            (tbl.c.change_category != "url_artifact") | (tbl.c.change_category.is_(None))
        )
    if hide_translations and hasattr(tbl.c, "change_category"):
        stmt = stmt.where(
            (tbl.c.change_category != "translation_artifact") | (tbl.c.change_category.is_(None))
        )
    if source and hasattr(tbl.c, "source"):
        if source == "users":
            stmt = stmt.where(tbl.c.source.in_(["user", "user+hashtag"]))
        elif source == "hashtags":
            stmt = stmt.where(tbl.c.source.in_(["hashtag", "user+hashtag"]))
    if date_from:
        try:
            dt = datetime.fromisoformat(date_from)
            stmt = stmt.where(tbl.c.detected_at >= dt)
        except ValueError:
            pass
    if date_to:
        try:
            dt = datetime.fromisoformat(date_to)
            stmt = stmt.where(tbl.c.detected_at <= dt)
        except ValueError:
            pass

    stmt = stmt.order_by(tbl.c.detected_at.desc()).limit(50000)

    hide_cats: set[str] = set()
    if hide_url_artifacts:
        hide_cats.add("url_artifact")
    if hide_translations:
        hide_cats.add("translation_artifact")

    with eng.connect() as conn:
        rows = conn.execute(stmt).mappings().all()

    COLUMNS = [
        "id", "tweet_id", "username", "target", "source", "change_type",
        "before_edit", "after_edit", "tweet_url", "detected_at",
        "edit_distance", "edit_distance_normalized", "change_significance",
        "notes", "diff_text", "explanation",
    ]
    export_rows: list[dict[str, Any]] = []
    for r in rows:
        if r.get("change_category") is None and str(r.get("change_type", "")).lower() == "edited" and hide_cats:
            cat = _classify_change_category(r.get("previous_text"), r.get("current_text"))
            if cat in hide_cats:
                continue

        tweet_url = ""
        tid = r["tweet_id"]
        uname = r["username"]
        if tid and uname:
            tweet_url = f"https://x.com/{uname}/status/{str(tid)}"

        export_rows.append({
            "id": r["id"],
            "tweet_id": str(r["tweet_id"]) if r["tweet_id"] is not None else "",
            "username": r["username"] or "",
            "target": r["target"] or "",
            "source": r["source"] or "",
            "change_type": r["change_type"] or "",
            "before_edit": r["previous_text"] or "",
            "after_edit": r["current_text"] or "",
            "tweet_url": tweet_url,
            "detected_at": r["detected_at"].isoformat() if r["detected_at"] else "",
            "edit_distance": r["edit_distance"] if r.get("edit_distance") is not None else "",
            "edit_distance_normalized": round(float(r["edit_distance_normalized"]), 4) if r.get("edit_distance_normalized") is not None else "",
            "change_significance": r.get("change_significance") or "",
            "notes": r.get("notes") or "",
            "diff_text": r.get("diff_text") or "",
            "explanation": r.get("explanation") or "",
        })

    if format == "json":
        return {"data": export_rows, "count": len(export_rows)}

    if format == "xlsx":
        try:
            from openpyxl import Workbook
            from openpyxl.styles import Font, Alignment, PatternFill
        except ImportError:
            raise HTTPException(status_code=500, detail="openpyxl not installed")

        wb = Workbook()
        ws = wb.active
        ws.title = "Post Changes"
        header_font = Font(bold=True)
        header_fill = PatternFill(start_color="D9E1F2", end_color="D9E1F2", fill_type="solid")
        for col_idx, col_name in enumerate(COLUMNS, 1):
            cell = ws.cell(row=1, column=col_idx, value=col_name)
            cell.font = header_font
            cell.fill = header_fill
        for row_idx, row_data in enumerate(export_rows, 2):
            for col_idx, col_name in enumerate(COLUMNS, 1):
                cell = ws.cell(row=row_idx, column=col_idx, value=row_data.get(col_name, ""))
                if col_name in ("before_edit", "after_edit", "diff_text"):
                    cell.alignment = Alignment(wrap_text=True)
        for col_idx, col_name in enumerate(COLUMNS, 1):
            if col_name in ("before_edit", "after_edit", "diff_text"):
                ws.column_dimensions[ws.cell(row=1, column=col_idx).column_letter].width = 50
            elif col_name in ("tweet_url", "explanation"):
                ws.column_dimensions[ws.cell(row=1, column=col_idx).column_letter].width = 40
            elif col_name == "notes":
                ws.column_dimensions[ws.cell(row=1, column=col_idx).column_letter].width = 30
            else:
                ws.column_dimensions[ws.cell(row=1, column=col_idx).column_letter].width = 16
        ws.auto_filter.ref = ws.dimensions
        buf = io.BytesIO()
        wb.save(buf)
        buf.seek(0)
        return StreamingResponse(
            buf,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": "attachment; filename=post_changes.xlsx"},
        )

    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(export_rows)
    output.seek(0)
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=post_changes.csv"},
    )


# ---------------------------------------------------------------------------
# User Labels
# ---------------------------------------------------------------------------

# Two overlapping layers, both stored in `user_labels_<suffix>.label`:
#   Identity labels — *what* the account is (dashboard-oriented, UI badges).
#   Research labels — bot-likelihood class used for the paper's labeling
#     protocol. See paper/methodology/labeling-protocol.md.
# They never overlap by name, so we can keep one column and filter by set.
_IDENTITY_LABELS = {
    "politician", "influencer", "athlete", "tech_leader",
    "celebrity", "journalist", "organization", "chameleon",
}
_RESEARCH_LABELS = {"bot", "suspect", "cyborg", "news", "normal", "unknown"}
_ARCHETYPE_LABELS = {
    "bot_like", "lurker", "amplifier", "troll", "spammer",
    "news_org", "activist", "dormant",
}
BUILTIN_LABELS = _IDENTITY_LABELS | _RESEARCH_LABELS | _ARCHETYPE_LABELS


def _get_all_valid_labels() -> set[str]:
    """Return builtin labels + any custom categories from the DB."""
    labels = set(BUILTIN_LABELS)
    try:
        suffix = _get_suffix()
        cats_tbl = f"label_categories_{suffix}"
        eng = _get_engine()
        with eng.connect() as conn:
            rows = conn.execute(text(f"SELECT value FROM `{cats_tbl}`")).fetchall()
        labels.update(r[0] for r in rows)
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)
    return labels

_AUTO_ASSIGN_MAP: dict[str, str] = {
    # Israeli Politicians
    "netanyahu": "politician", "yairlapid": "politician", "gantzbe": "politician",
    "itamarbengvir": "politician", "bezalelsm": "politician", "AvigdorLiberman": "politician",
    "gidonsaar": "politician", "Ahmad_tibi": "politician", "ariyederi": "politician",
    "mnsurabbas": "politician", "regev_miri": "politician", "YoavGallant": "politician",
    "NirBarkat": "politician", "elicoh1": "politician", "AviDichter": "politician",
    "dudiamsalem": "politician", "TallyGotliv": "politician",
    "AmichaiChikli": "politician", "YoavKisch": "politician", "Katz_israel": "politician",
    "MayGolan": "politician", "shlomo_karhi": "politician", "ofir_katz": "politician",
    "HanochMilwidsky": "politician", "dandill": "politician", "EliDallal": "politician",
    "KElharrar": "politician", "cohen_meirav": "politician", "Ram_Ben_Barak": "politician",
    "YoavSegalovitz": "politician", "Elazar_stern": "politician", "VladimirBeliak": "politician",
    "MattiSarfatti": "politician", "YoraiLahav": "politician", "Shellytalmeron": "politician",
    "RonKatz1": "politician", "MosheTurpaz": "politician", "NaorShiri": "politician",
    "GadiEizenkot": "politician", "pnina_tamano_sh": "politician", "MatanKahana": "politician",
    "HilitTropper": "politician", "OritFarkashH": "politician", "MichaelBiton4": "politician",
    "AlonSchuster": "politician", "ZeevElkin": "politician", "SharrenHaskel": "politician",
    "michelbuskila": "politician", "yitzik_kroizer": "politician", "Almog_Cohen08": "politician",
    "limor_son_har": "politician", "ZvikaFogel": "politician", "rothmar": "politician",
    "oritstrock": "politician", "OfirSofer": "politician", "MichalWoldiger": "politician",
    "OhadTal": "politician", "sukotsvi": "politician", "MosheArbel_": "politician",
    "UrielBusso": "politician", "YinonAzoulay": "politician", "oded_forer": "politician",
    "HamadAmar1": "politician", "yulia_malinov": "politician", "evgenysova": "politician",
    "SharonNir_": "politician", "YitzikGoldknopf": "politician", "MosheGafni": "politician",
    "Urimakellev": "politician", "NaamaLazimi": "politician", "GiladKariv": "politician",
    "EfratRayten": "politician", "WaleedTaha1": "politician", "AyOdeh": "politician",
    "OferCass": "politician", "aida_touma": "politician", "tsegalovitz": "politician",
    "simon_dav": "politician", "MKJidanZoabi": "politician", "MK_Ety_Atia": "politician",
    "SassonGuetta": "politician", "OsherShkalim": "politician", "keti_shitrit": "politician",
    # World Leaders
    "realDonaldTrump": "politician", "POTUS": "politician", "JoeBiden": "politician",
    "VP": "politician", "BarackObama": "politician", "IsraeliPM": "politician",
    "ZelenskyyUa": "politician",
    # Athletes / Sports
    "Cristiano": "athlete", "KingJames": "athlete", "KMbappe": "athlete",
    "FIFAWorldCup": "organization", "NBA": "organization", "ChampionsLeague": "organization",
    "StephenCurry30": "athlete",
    # Tech Leaders
    "elonmusk": "tech_leader", "BillGates": "tech_leader", "tim_cook": "tech_leader",
    "sama": "tech_leader", "JeffBezos": "tech_leader",
    # Celebrities
    "taylorswift13": "celebrity", "rihanna": "celebrity", "Drake": "celebrity",
    "justinbieber": "celebrity", "KimKardashian": "celebrity", "katyperry": "celebrity",
    # Finance / Influencers
    "mcuban": "influencer", "APompliano": "influencer", "VitalikButerin": "influencer",
    "CathieDWood": "influencer", "jimcramer": "influencer",
    # Journalists
    "BoazBismuth": "journalist", "GalitDistel": "journalist",
}


@app.get("/api/user-labels")
def get_user_labels():
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    try:
        with eng.connect() as conn:
            rows = conn.execute(text(f"SELECT username, label FROM `{tbl}`")).fetchall()
        return {"labels": {r[0]: r[1] for r in rows}}
    except Exception:
        logger.warning("Endpoint failed", exc_info=True)
        return {"labels": {}}


class UserLabelBody(BaseModel):
    label: str


class BulkLabelsBody(BaseModel):
    labels: dict[str, str]


@app.put("/api/user-labels")
def save_user_labels_bulk(body: BulkLabelsBody):
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    valid = _get_all_valid_labels()
    invalid = {v for v in body.labels.values() if v not in valid}
    if invalid:
        raise HTTPException(status_code=400, detail=f"Invalid labels: {invalid}. Valid: {valid}")
    with eng.begin() as conn:
        for username, label in body.labels.items():
            conn.execute(text(
                f"INSERT INTO `{tbl}` (username, label) VALUES (:u, :l) "
                f"ON DUPLICATE KEY UPDATE label = :l"
            ), {"u": username, "l": label})
    return {"status": "saved", "count": len(body.labels)}


@app.put("/api/user-labels/{username}")
def set_user_label(username: str, body: UserLabelBody):
    valid = _get_all_valid_labels()
    if body.label not in valid:
        raise HTTPException(status_code=400, detail=f"Invalid label '{body.label}'. Valid: {valid}")
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    with eng.begin() as conn:
        conn.execute(text(
            f"INSERT INTO `{tbl}` (username, label) VALUES (:u, :l) "
            f"ON DUPLICATE KEY UPDATE label = :l"
        ), {"u": username, "l": body.label})
    return {"status": "saved", "username": username, "label": body.label}


@app.delete("/api/user-labels/{username}")
def delete_user_label(username: str):
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    with eng.begin() as conn:
        result = conn.execute(text(f"DELETE FROM `{tbl}` WHERE username = :u"), {"u": username})
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail=f"No label found for '{username}'")
    return {"status": "deleted", "username": username}


@app.get("/api/export/labels")
def export_user_labels():
    """CSV export of consensus labels (user_labels_<suffix>)."""
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    try:
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT username, label, updated_at FROM `{tbl}` ORDER BY username"
            )).mappings().all()
        data = []
        for r in rows:
            d = dict(r)
            if isinstance(d.get("updated_at"), datetime):
                d["updated_at"] = d["updated_at"].isoformat()
            data.append(d)
    except Exception:
        logger.warning("export_user_labels failed", exc_info=True)
        data = []
    return _to_csv_response(data, filename="user_labels.csv")


_METHODOLOGY_DIR = Path(__file__).resolve().parents[1] / "paper" / "methodology"


@app.get("/api/methodology")
def list_methodology():
    """List methodology documents with titles and slugs.

    Slugs map 1:1 to filenames under ``paper/methodology/`` (without the
    ``.md`` suffix). Titles are read from the first ``# Heading`` line.
    """
    docs: list[dict[str, str]] = []
    if not _METHODOLOGY_DIR.exists():
        return {"documents": docs}
    for p in sorted(_METHODOLOGY_DIR.glob("*.md")):
        slug = p.stem
        title = slug.replace("-", " ").title()
        try:
            with p.open("r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line.startswith("# "):
                        title = line.lstrip("# ").strip()
                        break
        except Exception:
            pass
        docs.append({"slug": slug, "title": title})
    return {"documents": docs}


@app.get("/api/methodology/{slug}")
def get_methodology(slug: str):
    """Serve the raw markdown for a methodology document."""
    from fastapi.responses import PlainTextResponse
    # Guard against path traversal; only allow A-Z a-z 0-9 _ - .
    import re
    if not re.fullmatch(r"[A-Za-z0-9._-]+", slug or ""):
        return PlainTextResponse("not found", status_code=404)
    p = _METHODOLOGY_DIR / f"{slug}.md"
    if not p.exists() or not p.is_file():
        return PlainTextResponse("not found", status_code=404)
    try:
        return PlainTextResponse(
            p.read_text(encoding="utf-8"),
            media_type="text/markdown; charset=utf-8",
        )
    except Exception:
        return PlainTextResponse("read failed", status_code=500)


@app.get("/api/export/paper-bundle")
def export_paper_bundle():
    """Download a zip of everything under ``paper/outputs/``.

    Bundles every figure (PDF + PNG), table (TeX / CSV / JSON), and
    provenance manifest that ships with the paper so reviewers can
    inspect reproducibility artefacts in one click. Streamed from memory
    because the total payload is small (≤ a few MB).
    """
    import io
    import zipfile
    from fastapi.responses import StreamingResponse

    outputs_dir = Path(__file__).resolve().parents[1] / "paper" / "outputs"
    buf = io.BytesIO()
    files_seen = 0
    with zipfile.ZipFile(buf, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        if outputs_dir.exists():
            for f in sorted(outputs_dir.rglob("*")):
                if not f.is_file():
                    continue
                # Skip the macOS dot-underscore sidecars if any.
                if f.name.startswith("._"):
                    continue
                arcname = f.relative_to(outputs_dir.parent).as_posix()
                zf.write(f, arcname=arcname)
                files_seen += 1
        # Always include a small README so an empty bundle is still
        # self-explanatory.
        readme = (
            "# Paper bundle\n\n"
            f"Generated by /api/export/paper-bundle.\n"
            f"Files included: {files_seen}.\n"
            "\n"
            "Each figure/table ships alongside a `*.provenance.json` manifest\n"
            "that records git commit, data suffix, row counts, and timestamp.\n"
            "See paper/methodology/ for full reproducibility notes.\n"
        )
        zf.writestr("paper/BUNDLE_README.md", readme)

    buf.seek(0)
    from datetime import timezone as _tz
    ts = datetime.now(tz=_tz.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"paper-bundle-{ts}.zip"
    return StreamingResponse(
        buf,
        media_type="application/zip",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@app.post("/api/user-labels/auto-assign")
def auto_assign_labels():
    suffix = _get_suffix()
    tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    assigned = 0
    with eng.begin() as conn:
        existing = {r[0] for r in conn.execute(text(f"SELECT username FROM `{tbl}`")).fetchall()}
        for username, label in _AUTO_ASSIGN_MAP.items():
            if username not in existing:
                conn.execute(text(
                    f"INSERT INTO `{tbl}` (username, label) VALUES (:u, :l)"
                ), {"u": username, "l": label})
                assigned += 1
    return {"status": "done", "assigned": assigned, "skipped": len(_AUTO_ASSIGN_MAP) - assigned}


@app.post("/api/user-labels/auto-assign-from-bot-score")
def auto_assign_labels_from_bot_score(overwrite: bool = False):
    """Auto-assign research labels based on composite bot score tiers.

    Mapping:
      critical (score >= 75) → bot
      high     (score >= 50) → suspect
      moderate (score >= 25) → cyborg
      low      (score <  25) → normal

    By default only labels users that currently have no label. Pass
    ``overwrite=true`` to reassign all users regardless of existing labels.
    """
    from api.services.suspicious_signals import bot_score_and_tier

    suffix = _get_suffix()
    eng = _get_engine()
    tbl_labels = f"user_labels_{suffix}"

    # Build bot scores for every user from the suspicious endpoint logic
    # by reusing the existing /api/suspicious computation result.
    # We call the underlying function directly to avoid HTTP round-trip.
    try:
        suspicious_data = get_suspicious_activity()
    except Exception:
        logger.warning("auto_assign_from_bot_score: could not compute suspicious data", exc_info=True)
        return {"status": "error", "detail": "Failed to compute bot scores"}

    user_summary = suspicious_data.get("user_summary", [])

    tier_to_label = {
        "critical": "bot",
        "high": "suspect",
        "moderate": "cyborg",
        "low": "normal",
    }

    assigned = 0
    skipped = 0

    with eng.begin() as conn:
        existing: set[str] = set()
        if not overwrite:
            existing = {r[0] for r in conn.execute(text(f"SELECT username FROM `{tbl_labels}`")).fetchall()}

        for user in user_summary:
            uname = user.get("username")
            tier = user.get("risk_tier", "low")
            if not uname:
                continue
            label = tier_to_label.get(tier, "normal")
            if not overwrite and uname in existing:
                skipped += 1
                continue
            conn.execute(text(
                f"INSERT INTO `{tbl_labels}` (username, label) VALUES (:u, :l) "
                f"ON DUPLICATE KEY UPDATE label = :l, updated_at = CURRENT_TIMESTAMP"
            ), {"u": uname, "l": label})
            assigned += 1

    return {
        "status": "done",
        "assigned": assigned,
        "skipped": skipped,
        "mapping": tier_to_label,
    }


# ---------------------------------------------------------------------------
# Label Categories (custom user-defined label types)
# ---------------------------------------------------------------------------

BUILTIN_LABEL_DEFS = [
    # Identity labels (what the account is).
    {"value": "politician", "display_name": "Politician", "color": "blue", "builtin": True, "layer": "identity"},
    {"value": "influencer", "display_name": "Influencer", "color": "purple", "builtin": True, "layer": "identity"},
    {"value": "athlete", "display_name": "Athlete", "color": "green", "builtin": True, "layer": "identity"},
    {"value": "tech_leader", "display_name": "Tech Leader", "color": "cyan", "builtin": True, "layer": "identity"},
    {"value": "celebrity", "display_name": "Celebrity", "color": "pink", "builtin": True, "layer": "identity"},
    {"value": "journalist", "display_name": "Journalist", "color": "amber", "builtin": True, "layer": "identity"},
    {"value": "organization", "display_name": "Organization", "color": "orange", "builtin": True, "layer": "identity"},
    {"value": "chameleon", "display_name": "Chameleon", "color": "red", "builtin": True, "layer": "identity"},
    # Research labels (bot-likelihood class). See paper/methodology/labeling-protocol.md.
    {"value": "bot", "display_name": "Bot", "color": "rose", "builtin": True, "layer": "research"},
    {"value": "suspect", "display_name": "Suspect", "color": "orange", "builtin": True, "layer": "research"},
    {"value": "cyborg", "display_name": "Cyborg", "color": "amber", "builtin": True, "layer": "research"},
    {"value": "news", "display_name": "News", "color": "sky", "builtin": True, "layer": "research"},
    {"value": "normal", "display_name": "Normal", "color": "emerald", "builtin": True, "layer": "research"},
    {"value": "unknown", "display_name": "Unknown", "color": "zinc", "builtin": True, "layer": "research"},
    # Behavioral archetypes (assigned by clustering notebook).
    {"value": "bot_like", "display_name": "Bot-Like", "color": "rose", "builtin": True, "layer": "archetype"},
    {"value": "lurker", "display_name": "Lurker", "color": "slate", "builtin": True, "layer": "archetype"},
    {"value": "amplifier", "display_name": "Amplifier", "color": "violet", "builtin": True, "layer": "archetype"},
    {"value": "troll", "display_name": "Troll", "color": "red", "builtin": True, "layer": "archetype"},
    {"value": "spammer", "display_name": "Spammer", "color": "yellow", "builtin": True, "layer": "archetype"},
    {"value": "news_org", "display_name": "News Org", "color": "sky", "builtin": True, "layer": "archetype"},
    {"value": "activist", "display_name": "Activist", "color": "lime", "builtin": True, "layer": "archetype"},
    {"value": "dormant", "display_name": "Dormant", "color": "stone", "builtin": True, "layer": "archetype"},
]


@app.get("/api/label-categories")
def get_label_categories():
    """Return all label categories (builtin + custom)."""
    suffix = _get_suffix()
    cats_tbl = f"label_categories_{suffix}"
    eng = _get_engine()
    custom = []
    try:
        with eng.connect() as conn:
            rows = conn.execute(text(
                f"SELECT value, display_name, color FROM `{cats_tbl}` ORDER BY created_at"
            )).fetchall()
        builtin_vals = {d["value"] for d in BUILTIN_LABEL_DEFS}
        custom = [
            {"value": r[0], "display_name": r[1], "color": r[2], "builtin": False}
            for r in rows if r[0] not in builtin_vals
        ]
    except Exception:
        logger.warning("Non-critical section failed", exc_info=True)
    return {"categories": BUILTIN_LABEL_DEFS + custom}


class LabelCategoryBody(BaseModel):
    value: str
    display_name: str
    color: str = "zinc"


@app.post("/api/label-categories")
def create_label_category(body: LabelCategoryBody):
    """Create a new custom label category."""
    val = body.value.strip().lower().replace(" ", "_")
    if not val:
        raise HTTPException(status_code=400, detail="Value cannot be empty")
    if val in BUILTIN_LABELS:
        raise HTTPException(status_code=400, detail=f"'{val}' is a built-in label and cannot be overridden")
    suffix = _get_suffix()
    cats_tbl = f"label_categories_{suffix}"
    eng = _get_engine()
    try:
        with eng.begin() as conn:
            conn.execute(text(
                f"INSERT INTO `{cats_tbl}` (value, display_name, color) VALUES (:v, :d, :c)"
            ), {"v": val, "d": body.display_name.strip(), "c": body.color.strip()})
    except Exception as e:
        if "Duplicate" in str(e):
            raise HTTPException(status_code=409, detail=f"Category '{val}' already exists")
        raise HTTPException(status_code=500, detail=str(e)[:300])
    return {"status": "created", "value": val, "display_name": body.display_name.strip(), "color": body.color.strip()}


@app.delete("/api/label-categories/{value}")
def delete_label_category(value: str):
    """Delete a custom label category. Also removes all user labels with that category."""
    if value in BUILTIN_LABELS:
        raise HTTPException(status_code=400, detail=f"Cannot delete built-in label '{value}'")
    suffix = _get_suffix()
    cats_tbl = f"label_categories_{suffix}"
    labels_tbl = f"user_labels_{suffix}"
    eng = _get_engine()
    with eng.begin() as conn:
        result = conn.execute(text(f"DELETE FROM `{cats_tbl}` WHERE value = :v"), {"v": value})
        if result.rowcount == 0:
            raise HTTPException(status_code=404, detail=f"Category '{value}' not found")
        removed = conn.execute(text(f"DELETE FROM `{labels_tbl}` WHERE label = :v"), {"v": value})
    return {"status": "deleted", "value": value, "users_cleared": removed.rowcount}


# ---------------------------------------------------------------------------
# Chameleon Detection
# ---------------------------------------------------------------------------

import re as _re

_NON_LATIN_RE = _re.compile(r"[\u0590-\u05FF\u0600-\u06FF\uFB50-\uFDFF\uFE70-\uFEFF]")


def _is_translation_flip(text_a: str, text_b: str) -> bool:
    """Return True when one text is non-Latin and the other is pure Latin.

    This detects X's auto-translate: the scraper sometimes captures the
    translated (English) version of a Hebrew/Arabic bio instead of the
    original.  Comparing the original against its translation would appear
    as a dramatic identity change, so we treat it as unchanged.
    """
    a, b = text_a.strip(), text_b.strip()
    if not a or not b:
        return False
    a_has_non_latin = bool(_NON_LATIN_RE.search(a))
    b_has_non_latin = bool(_NON_LATIN_RE.search(b))
    return a_has_non_latin != b_has_non_latin


@app.post("/api/chameleons/compute")
def compute_chameleons():
    """Iterate profile snapshots and detect identity shifts (chameleon events).

    Uses name-fingerprinting to skip contaminated snapshots: if a snapshot's
    full_name matches another monitored user's canonical (most common) name,
    that snapshot is treated as scraper data contamination and excluded.
    """
    from collections import Counter as _Counter
    from src.nlp.identity_classifier import (
        analyze_transition,
        compute_chameleon_score,
        compute_similarity,
        severity_tier,
        translate_bio,
    )

    eng = _get_engine()
    suffix = _get_suffix()
    profiles_tbl = f"user_profiles_{suffix}"
    chameleon_tbl = f"chameleon_events_{suffix}"

    _table(chameleon_tbl)

    with eng.connect() as conn:
        usernames = [r[0] for r in conn.execute(text(
            f"SELECT username, COUNT(*) AS cnt FROM `{profiles_tbl}` "
            f"GROUP BY username HAVING cnt >= 2"
        )).fetchall()]

    # ------------------------------------------------------------------
    # Step 1: Build canonical name for each user (most-common full_name)
    # ------------------------------------------------------------------
    canonical_names: dict[str, str] = {}
    with eng.connect() as conn:
        for uname in usernames:
            rows = conn.execute(text(
                f"SELECT full_name FROM `{profiles_tbl}` "
                f"WHERE username = :u AND full_name IS NOT NULL AND full_name != ''"
            ), {"u": uname}).fetchall()
            names = [r[0].strip() for r in rows if r[0] and r[0].strip()]
            if names:
                canonical_names[uname] = _Counter(names).most_common(1)[0][0]

    # Reverse lookup: lowered canonical name -> username
    name_to_user: dict[str, str] = {}
    for un, cn in canonical_names.items():
        name_to_user[cn.lower()] = un

    # ------------------------------------------------------------------
    # Step 1b: Detect contaminated profile-image URLs
    # If a profile_image_url appears on >3 distinct users, the scraper
    # captured the logged-in user's avatar instead of the target's.
    # ------------------------------------------------------------------
    contaminated_images: set[str] = set()
    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT profile_image_url "
            f"FROM `{profiles_tbl}` "
            f"WHERE profile_image_url IS NOT NULL AND profile_image_url != '' "
            f"GROUP BY profile_image_url "
            f"HAVING COUNT(DISTINCT username) > 3"
        )).fetchall()
        for r in rows:
            contaminated_images.add(r[0].strip())
    print(f"[Chameleon] found {len(contaminated_images)} contaminated image URLs")

    # ------------------------------------------------------------------
    # Step 2: Incremental processing — only compare snapshot pairs whose
    # newer snapshot is newer than the last processed one for that user.
    # Uses INSERT IGNORE on the existing UNIQUE KEY (snapshot_old_id,
    # snapshot_new_id) so re-runs are idempotent without a table wipe.
    # ------------------------------------------------------------------
    # Load the high-water mark per user (max snapshot_new_id already stored).
    last_processed: dict[str, int] = {}
    with eng.connect() as conn:
        rows_hw = conn.execute(text(
            f"SELECT username, MAX(snapshot_new_id) FROM `{chameleon_tbl}` GROUP BY username"
        )).fetchall()
        for r in rows_hw:
            last_processed[r[0]] = int(r[1])

    events_found = 0
    high_severity = 0
    users_with_events: set[str] = set()
    skipped_snapshots = 0
    users_all_contaminated = 0
    pairs_skipped_already_processed = 0
    bio_translation_cache: dict[str, str] = {}

    for username in usernames:
        with eng.connect() as conn:
            snapshots = conn.execute(text(
                f"SELECT id, username, full_name, bio, location, website, "
                f"profile_image_url, banner_url, created_at "
                f"FROM `{profiles_tbl}` WHERE username = :u ORDER BY created_at ASC"
            ), {"u": username}).fetchall()

        # Filter out contaminated snapshots (name belongs to another user)
        clean_snapshots = []
        for snap in snapshots:
            snap_name = (snap[2] or "").strip().lower()
            if snap_name and snap_name in name_to_user and name_to_user[snap_name] != username:
                skipped_snapshots += 1
                continue
            clean_snapshots.append(snap)

        # Filter out empty-bio scraper glitches: if ANY snapshot for this
        # user has a bio, drop all snapshots where bio is empty.  Empty bios
        # are caused by incomplete page loads (the UserDescription element
        # not being in the DOM yet) and are indistinguishable from "user
        # truly has no bio" without external verification.
        bios = [(s[3] or "").strip() for s in clean_snapshots]
        has_bio_count = sum(1 for b in bios if b)
        if has_bio_count >= 1:
            before_len = len(clean_snapshots)
            clean_snapshots = [s for s in clean_snapshots if (s[3] or "").strip()]
            skipped_snapshots += before_len - len(clean_snapshots)

        if len(clean_snapshots) < 2:
            if len(snapshots) >= 2 and len(clean_snapshots) < 2:
                users_all_contaminated += 1
            continue

        hw = last_processed.get(username, 0)
        for i in range(len(clean_snapshots) - 1):
            old_snap = clean_snapshots[i]
            new_snap = clean_snapshots[i + 1]

            if int(new_snap[0]) <= hw:
                pairs_skipped_already_processed += 1
                continue

            old_bio = old_snap[3] or ""
            new_bio = new_snap[3] or ""

            # Translate non-English bios to English for comparison.
            # Originals are kept for display in the DB.
            old_bio_en = translate_bio(old_bio, bio_translation_cache)
            new_bio_en = translate_bio(new_bio, bio_translation_cache)

            bio_actually_changed = old_bio_en.strip() != new_bio_en.strip()

            # Skip empty↔non-empty bio transitions entirely — these are
            # scraping artifacts (incomplete page load), not identity changes.
            if bio_actually_changed and (not old_bio.strip() or not new_bio.strip()):
                bio_actually_changed = False

            # Guard against X's auto-translate artifact: if one original
            # bio was non-Latin and the other was Latin, the scraper
            # captured a translated copy.  Even after our own translation
            # the two English versions may differ in wording (Google vs X
            # translator).  Use embedding similarity to decide whether the
            # meaning really changed.  Threshold is deliberately low (0.5)
            # because the two translator outputs can diverge considerably
            # for the same source text.
            if bio_actually_changed and old_bio.strip() and new_bio.strip():
                old_has_nl = bool(_NON_LATIN_RE.search(old_bio))
                new_has_nl = bool(_NON_LATIN_RE.search(new_bio))
                if old_has_nl != new_has_nl:
                    sim = compute_similarity(old_bio_en, new_bio_en)
                    if sim >= 0.5:
                        bio_actually_changed = False

            old_name = old_snap[2] or ""
            new_name = new_snap[2] or ""
            name_changed = old_name.strip() != new_name.strip()

            old_location = (old_snap[4] or "").strip()
            new_location = (new_snap[4] or "").strip()
            # Only flag location change when both sides are non-empty
            location_changed = (
                old_location != new_location
                and bool(old_location) and bool(new_location)
            )

            old_website = (old_snap[5] or "").strip()
            new_website = (new_snap[5] or "").strip()
            # Only flag website change when both sides are non-empty
            website_changed = (
                old_website != new_website
                and bool(old_website) and bool(new_website)
            )

            old_image_url = (old_snap[6] or "").strip()
            new_image_url = (new_snap[6] or "").strip()
            # Neutralise contaminated images (logged-in user's avatar)
            if old_image_url in contaminated_images:
                old_image_url = ""
            if new_image_url in contaminated_images:
                new_image_url = ""
            # Only flag image change when both sides are non-empty
            image_changed = (
                old_image_url != new_image_url
                and bool(old_image_url) and bool(new_image_url)
            )

            old_banner_url = (old_snap[7] or "").strip()
            new_banner_url = (new_snap[7] or "").strip()
            # Only flag banner change when both sides are non-empty
            banner_changed = (
                old_banner_url != new_banner_url
                and bool(old_banner_url) and bool(new_banner_url)
            )

            any_change = bio_actually_changed or name_changed or location_changed or website_changed or image_changed or banner_changed
            if not any_change:
                continue

            has_identity_signal = bio_actually_changed or name_changed
            if not has_identity_signal:
                continue

            if bio_actually_changed and old_bio_en.strip() and new_bio_en.strip():
                transition = analyze_transition(old_bio_en, new_bio_en)
                bio_sim = transition["similarity"]
                bio_dist = transition["distance"]
                old_role = transition["old_role"]
                new_role = transition["new_role"]
                role_changed = transition["role_changed"]
            else:
                bio_sim = 1.0 if not bio_actually_changed else 0.0
                bio_dist = 0.0 if not bio_actually_changed else 1.0
                from src.nlp.identity_classifier import classify_role
                old_role = classify_role(old_bio_en)[0] if old_bio_en.strip() else "unclassified"
                new_role = classify_role(new_bio_en)[0] if new_bio_en.strip() else "unclassified"
                role_changed = old_role != new_role

            score = compute_chameleon_score(
                bio_distance=bio_dist,
                role_changed=role_changed,
                name_changed=name_changed,
                location_changed=location_changed,
                website_changed=website_changed,
                image_changed=image_changed,
                banner_changed=banner_changed,
            )

            if score <= 0:
                continue

            sev = severity_tier(score)

            old_date = old_snap[8]
            new_date = new_snap[8]

            with eng.begin() as conn:
                conn.execute(text(
                    f"INSERT IGNORE INTO `{chameleon_tbl}` "
                    f"(username, snapshot_old_id, snapshot_new_id, old_bio, new_bio, "
                    f"old_role, new_role, bio_similarity, bio_distance, role_changed, "
                    f"name_changed, old_name, new_name, "
                    f"location_changed, old_location, new_location, "
                    f"website_changed, old_website, new_website, "
                    f"image_changed, old_image_url, new_image_url, "
                    f"banner_changed, old_banner_url, new_banner_url, "
                    f"chameleon_score, severity, "
                    f"snapshot_old_date, snapshot_new_date) VALUES "
                    f"(:u, :oid, :nid, :old_bio, :new_bio, :old_role, :new_role, "
                    f":bio_sim, :bio_dist, :role_changed, :name_changed, :old_name, :new_name, "
                    f":loc, :old_loc, :new_loc, "
                    f":web, :old_web, :new_web, "
                    f":img, :old_img, :new_img, "
                    f":ban, :old_ban, :new_ban, "
                    f":score, :sev, :od, :nd)"
                ), {
                    "u": username, "oid": int(old_snap[0]), "nid": int(new_snap[0]),
                    "old_bio": old_bio[:5000] if old_bio else None,
                    "new_bio": new_bio[:5000] if new_bio else None,
                    "old_role": old_role, "new_role": new_role,
                    "bio_sim": bio_sim, "bio_dist": bio_dist,
                    "role_changed": 1 if role_changed else 0,
                    "name_changed": 1 if name_changed else 0,
                    "old_name": old_name[:255] if old_name else None,
                    "new_name": new_name[:255] if new_name else None,
                    "loc": 1 if location_changed else 0,
                    "old_loc": old_location[:255] if old_location else None,
                    "new_loc": new_location[:255] if new_location else None,
                    "web": 1 if website_changed else 0,
                    "old_web": old_website[:500] if old_website else None,
                    "new_web": new_website[:500] if new_website else None,
                    "img": 1 if image_changed else 0,
                    "old_img": old_image_url[:2000] if old_image_url else None,
                    "new_img": new_image_url[:2000] if new_image_url else None,
                    "ban": 1 if banner_changed else 0,
                    "old_ban": old_banner_url[:2000] if old_banner_url else None,
                    "new_ban": new_banner_url[:2000] if new_banner_url else None,
                    "score": score, "sev": sev,
                    "od": old_date, "nd": new_date,
                })

            events_found += 1
            if sev in ("critical", "high"):
                high_severity += 1
            users_with_events.add(username)

    return {
        "status": "ok",
        "users_analyzed": len(usernames),
        "events_found": events_found,
        "users_with_events": len(users_with_events),
        "high_severity": high_severity,
        "skipped_contaminated_snapshots": skipped_snapshots,
        "users_all_contaminated": users_all_contaminated,
        "pairs_skipped_already_processed": pairs_skipped_already_processed,
    }


@app.get("/api/chameleons")
def get_chameleons(
    username: Optional[str] = None,
    min_score: Optional[float] = None,
    severity: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    role_changed_only: bool = False,
    bio_distance_min: Optional[float] = None,
    bio_distance_max: Optional[float] = None,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
):
    """Return paginated chameleon events with filters."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"

    _table(tbl)

    where_parts = []
    params: dict[str, Any] = {}

    if username:
        where_parts.append("username = :username")
        params["username"] = username
    if min_score is not None:
        where_parts.append("chameleon_score >= :min_score")
        params["min_score"] = min_score
    if severity:
        where_parts.append("severity = :severity")
        params["severity"] = severity
    if date_from:
        where_parts.append("snapshot_new_date >= :date_from")
        params["date_from"] = date_from
    if date_to:
        where_parts.append("snapshot_new_date <= :date_to")
        params["date_to"] = date_to + " 23:59:59"
    if role_changed_only:
        where_parts.append("role_changed = 1")
    if bio_distance_min is not None:
        where_parts.append("bio_distance >= :bio_distance_min")
        params["bio_distance_min"] = bio_distance_min
    if bio_distance_max is not None:
        where_parts.append("bio_distance < :bio_distance_max")
        params["bio_distance_max"] = bio_distance_max

    where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""

    with eng.connect() as conn:
        total = conn.execute(text(
            f"SELECT COUNT(*) FROM `{tbl}`{where_sql}"
        ), params).scalar() or 0

        rows = conn.execute(text(
            f"SELECT * FROM `{tbl}`{where_sql} "
            f"ORDER BY chameleon_score DESC "
            f"LIMIT :limit OFFSET :offset"
        ), {**params, "limit": per_page, "offset": (page - 1) * per_page}).fetchall()

        cols = conn.execute(text(f"SELECT * FROM `{tbl}` LIMIT 0")).keys()

    _strip_cols = {"likely_contamination"}
    data = []
    for row in rows:
        d = {}
        for i, col in enumerate(cols):
            if col not in _strip_cols:
                d[col] = _safe_value(row[i])
        data.append(d)

    return {"data": data, "total": total, "page": page, "per_page": per_page}


@app.get("/api/chameleons/summary")
def get_chameleons_summary():
    """Aggregated stats for the chameleons dashboard header."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"

    _table(tbl)

    with eng.connect() as conn:
        total_events = conn.execute(text(f"SELECT COUNT(*) FROM `{tbl}`")).scalar() or 0
        total_users = conn.execute(text(f"SELECT COUNT(DISTINCT username) FROM `{tbl}`")).scalar() or 0
        avg_distance = conn.execute(text(f"SELECT AVG(bio_distance) FROM `{tbl}`")).scalar() or 0

        severity_rows = conn.execute(text(
            f"SELECT severity, COUNT(*) AS cnt FROM `{tbl}` GROUP BY severity"
        )).fetchall()
        severity_counts = {r[0]: r[1] for r in severity_rows}

        transition_rows = conn.execute(text(
            f"SELECT old_role, new_role, COUNT(*) AS cnt FROM `{tbl}` "
            f"WHERE role_changed = 1 AND old_role != 'unclassified' AND new_role != 'unclassified' "
            f"GROUP BY old_role, new_role ORDER BY cnt DESC LIMIT 10"
        )).fetchall()
        top_transitions = [
            {"from": r[0], "to": r[1], "count": r[2]}
            for r in transition_rows
        ]

        all_transition_rows = conn.execute(text(
            f"SELECT old_role, new_role, COUNT(*) AS cnt FROM `{tbl}` "
            f"WHERE role_changed = 1 "
            f"GROUP BY old_role, new_role ORDER BY cnt DESC LIMIT 20"
        )).fetchall()
        all_transitions = [
            {"from": r[0], "to": r[1], "count": r[2]}
            for r in all_transition_rows
        ]

        top_users_rows = conn.execute(text(
            f"SELECT username, MAX(chameleon_score) AS max_score, COUNT(*) AS event_count "
            f"FROM `{tbl}` GROUP BY username ORDER BY max_score DESC LIMIT 20"
        )).fetchall()
        top_users = [
            {"username": r[0], "max_score": round(float(r[1]), 2), "event_count": r[2]}
            for r in top_users_rows
        ]

    return {
        "total_events": total_events,
        "total_users": total_users,
        "avg_distance": round(float(avg_distance), 4) if avg_distance else 0,
        "severity_counts": {
            "critical": severity_counts.get("critical", 0),
            "high": severity_counts.get("high", 0),
            "moderate": severity_counts.get("moderate", 0),
            "low": severity_counts.get("low", 0),
        },
        "top_transitions": top_transitions,
        "all_transitions": all_transitions,
        "top_users": top_users,
    }



@app.get("/api/chameleons/user/{username}")
def get_chameleon_user_timeline(username: str):
    """Full chameleon timeline for a single user."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"

    _table(tbl)

    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT * FROM `{tbl}` WHERE username = :u ORDER BY snapshot_new_date ASC"
        ), {"u": username}).fetchall()
        cols = conn.execute(text(f"SELECT * FROM `{tbl}` LIMIT 0")).keys()

    _strip_cols = {"likely_contamination"}
    events = []
    for row in rows:
        d = {}
        for i, col in enumerate(cols):
            if col not in _strip_cols:
                d[col] = _safe_value(row[i])
        events.append(d)

    return {"username": username, "events": events, "total": len(events)}


@app.get("/api/chameleons/histogram")
def get_chameleons_histogram():
    """Return bio distance distribution buckets for the histogram chart."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"

    _table(tbl)

    buckets = [
        (0.0, 0.1), (0.1, 0.2), (0.2, 0.3), (0.3, 0.4), (0.4, 0.5),
        (0.5, 0.6), (0.6, 0.7), (0.7, 0.8), (0.8, 0.9), (0.9, 1.01),
    ]

    with eng.connect() as conn:
        all_distances = conn.execute(text(
            f"SELECT bio_distance FROM `{tbl}` WHERE bio_distance IS NOT NULL"
        )).fetchall()

    result = []
    for low, high in buckets:
        label = f"{low:.1f}-{min(high, 1.0):.1f}"
        count = sum(1 for (d,) in all_distances if low <= d < high)
        result.append({"bucket": label, "count": count, "low": low, "high": min(high, 1.0)})

    return {"buckets": result}


@app.get("/api/chameleons/timeline")
def get_chameleons_timeline():
    """Return all events for the scatter timeline chart."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"

    _table(tbl)

    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT username, chameleon_score, bio_distance, severity, "
            f"snapshot_new_date, old_role, new_role, old_bio, new_bio "
            f"FROM `{tbl}` ORDER BY snapshot_new_date ASC"
        )).fetchall()

    data = []
    for r in rows:
        data.append({
            "username": r[0],
            "score": round(float(r[1]), 2) if r[1] else 0,
            "bio_distance": round(float(r[2]), 4) if r[2] else 0,
            "severity": r[3],
            "date": r[4].isoformat() if r[4] else None,
            "old_role": r[5],
            "new_role": r[6],
            "old_bio_excerpt": (r[7] or "")[:100],
            "new_bio_excerpt": (r[8] or "")[:100],
        })

    return {"events": data}


@app.get("/api/chameleons/leaderboard")
def get_chameleons_leaderboard(
    min_score: Optional[float] = None,
    severity: Optional[str] = None,
    username: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    role_changed_only: bool = False,
    bio_distance_min: Optional[float] = None,
    bio_distance_max: Optional[float] = None,
    page: int = Query(1, ge=1),
    per_page: int = Query(50, ge=1, le=500),
):
    """Per-user aggregated chameleon leaderboard."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"
    _table(tbl)

    where_parts: list[str] = []
    params: dict[str, Any] = {}
    if min_score is not None:
        where_parts.append("chameleon_score >= :min_score")
        params["min_score"] = min_score
    if severity:
        where_parts.append("severity = :severity")
        params["severity"] = severity
    if username:
        where_parts.append("username LIKE :username")
        params["username"] = f"%{username}%"
    if date_from:
        where_parts.append("snapshot_new_date >= :date_from")
        params["date_from"] = date_from
    if date_to:
        where_parts.append("snapshot_new_date <= :date_to")
        params["date_to"] = date_to + " 23:59:59"
    if role_changed_only:
        where_parts.append("role_changed = 1")
    if bio_distance_min is not None:
        where_parts.append("bio_distance >= :bio_distance_min")
        params["bio_distance_min"] = bio_distance_min
    if bio_distance_max is not None:
        where_parts.append("bio_distance < :bio_distance_max")
        params["bio_distance_max"] = bio_distance_max
    where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""

    with eng.connect() as conn:
        total = conn.execute(text(
            f"SELECT COUNT(DISTINCT username) FROM `{tbl}`{where_sql}"
        ), params).scalar() or 0

        sev_rank = ("MAX(CASE severity "
                    "WHEN 'critical' THEN 4 WHEN 'high' THEN 3 "
                    "WHEN 'moderate' THEN 2 WHEN 'low' THEN 1 ELSE 0 END)")
        rows = conn.execute(text(
            f"SELECT username, MAX(chameleon_score) AS max_score, "
            f"COUNT(*) AS event_count, "
            f"{sev_rank} AS worst_sev_rank, "
            f"GROUP_CONCAT(DISTINCT new_role ORDER BY new_role) AS roles_seen, "
            f"MAX(snapshot_new_date) AS last_event_date "
            f"FROM `{tbl}`{where_sql} "
            f"GROUP BY username "
            f"ORDER BY max_score DESC "
            f"LIMIT :limit OFFSET :offset"
        ), {**params, "limit": per_page, "offset": (page - 1) * per_page}).fetchall()

    sev_map = {4: "critical", 3: "high", 2: "moderate", 1: "low", 0: "low"}
    data = []
    for r in rows:
        data.append({
            "username": r[0],
            "max_score": round(float(r[1]), 2) if r[1] else 0,
            "event_count": r[2],
            "worst_severity": sev_map.get(r[3], "low"),
            "roles_seen": r[4].split(",") if r[4] else [],
            "last_event_date": r[5].isoformat() if r[5] else None,
        })

    return {"data": data, "total": total, "page": page, "per_page": per_page}


@app.get("/api/export/chameleons")
def export_chameleons(
    format: str = Query("csv"),
    username: Optional[str] = None,
    severity: Optional[str] = None,
    min_score: Optional[float] = None,
    role_changed_only: bool = False,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    """Export chameleon events as CSV or JSON."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"chameleon_events_{suffix}"
    _table(tbl)

    where_parts: list[str] = []
    params: dict[str, Any] = {}
    if username:
        where_parts.append("username = :username")
        params["username"] = username
    if min_score is not None:
        where_parts.append("chameleon_score >= :min_score")
        params["min_score"] = min_score
    if severity:
        where_parts.append("severity = :severity")
        params["severity"] = severity
    if date_from:
        where_parts.append("snapshot_new_date >= :date_from")
        params["date_from"] = date_from
    if date_to:
        where_parts.append("snapshot_new_date <= :date_to")
        params["date_to"] = date_to + " 23:59:59"
    if role_changed_only:
        where_parts.append("role_changed = 1")

    where_sql = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""

    with eng.connect() as conn:
        rows = conn.execute(text(
            f"SELECT * FROM `{tbl}`{where_sql} ORDER BY chameleon_score DESC LIMIT 10000"
        ), params).fetchall()
        cols = conn.execute(text(f"SELECT * FROM `{tbl}` LIMIT 0")).keys()

    _strip_cols = {"likely_contamination"}
    data = []
    for row in rows:
        d = {}
        for i, col in enumerate(cols):
            if col not in _strip_cols:
                v = row[i]
                d[col] = v.isoformat() if isinstance(v, datetime) else v
        data.append(d)

    filename = f"chameleon_events_{suffix}"
    if format == "json":
        return JSONResponse(content=data, headers={"Content-Disposition": f"attachment; filename={filename}.json"})
    return _to_csv_response(data, f"{filename}.csv")


@app.get("/api/chameleons/stability")
def get_chameleons_stability():
    """Return monitored-vs-flagged context and change-rate distributions."""
    eng = _get_engine()
    suffix = _get_suffix()
    features_tbl = f"user_features_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"
    chameleon_tbl = f"chameleon_events_{suffix}"

    with eng.connect() as conn:
        total_monitored = conn.execute(text(
            f"SELECT COUNT(DISTINCT username) FROM `{profiles_tbl}`"
        )).scalar() or 0

        flagged_users = conn.execute(text(
            f"SELECT COUNT(DISTINCT username) FROM `{chameleon_tbl}`"
        )).scalar() or 0

        flagged_usernames = [r[0] for r in conn.execute(text(
            f"SELECT DISTINCT username FROM `{chameleon_tbl}`"
        )).fetchall()]

        bio_changers = 0
        name_changers = 0
        stable_users = 0
        bio_rates_all: list[float] = []
        bio_rates_flagged: list[float] = []

        buckets = {"stable": 0, "minor": 0, "active": 0}

        features_exist = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name = :tbl"
        ), {"tbl": features_tbl}).scalar() or 0

        change_freq_data: list[dict] = []

        if features_exist:
            bio_counts = conn.execute(text(
                f"SELECT username, CAST(value AS DECIMAL(20,6)) AS v "
                f"FROM `{features_tbl}` WHERE feature_name = 'bio_change_count'"
            )).fetchall()
            for uname, val in bio_counts:
                v = float(val or 0)
                if v > 0:
                    bio_changers += 1
                if v == 0:
                    buckets["stable"] += 1
                elif v <= 2:
                    buckets["minor"] += 1
                else:
                    buckets["active"] += 1

            name_changers = conn.execute(text(
                f"SELECT COUNT(*) FROM `{features_tbl}` "
                f"WHERE feature_name = 'name_change_count' AND CAST(value AS DECIMAL(20,6)) > 0"
            )).scalar() or 0

            stable_users = total_monitored - bio_changers

            bio_rate_rows = conn.execute(text(
                f"SELECT username, CAST(value AS DECIMAL(20,6)) AS v "
                f"FROM `{features_tbl}` WHERE feature_name = 'bio_changes_rate'"
            )).fetchall()
            for uname, val in bio_rate_rows:
                rate = float(val or 0)
                bio_rates_all.append(rate)
                if uname in flagged_usernames:
                    bio_rates_flagged.append(rate)

            change_freq_rows = conn.execute(text(
                f"SELECT f1.username, "
                f"  CAST(f1.value AS DECIMAL(20,6)) AS bio_changes, "
                f"  CAST(f2.value AS DECIMAL(20,6)) AS bio_rate "
                f"FROM `{features_tbl}` f1 "
                f"JOIN `{features_tbl}` f2 ON f1.username = f2.username "
                f"WHERE f1.feature_name = 'bio_change_count' "
                f"  AND f2.feature_name = 'bio_changes_rate' "
                f"  AND CAST(f1.value AS DECIMAL(20,6)) > 0 "
                f"ORDER BY bio_rate DESC"
            )).fetchall()
            for uname, changes, rate in change_freq_rows:
                change_freq_data.append({
                    "username": uname,
                    "bio_changes": int(float(changes or 0)),
                    "bio_rate": round(float(rate or 0), 4),
                    "is_flagged": uname in flagged_usernames,
                })

        last_detected = conn.execute(text(
            f"SELECT MAX(detected_at) FROM `{chameleon_tbl}`"
        )).scalar()

    avg_rate_all = round(sum(bio_rates_all) / len(bio_rates_all), 4) if bio_rates_all else 0
    avg_rate_flagged = round(sum(bio_rates_flagged) / len(bio_rates_flagged), 4) if bio_rates_flagged else 0

    return {
        "total_monitored": total_monitored,
        "flagged_users": flagged_users,
        "bio_changers": bio_changers,
        "name_changers": name_changers,
        "stable_users": stable_users,
        "avg_rate_all": avg_rate_all,
        "avg_rate_flagged": avg_rate_flagged,
        "buckets": buckets,
        "change_freq": change_freq_data,
        "last_detected_at": last_detected.isoformat() if last_detected else None,
    }


@app.get("/api/chameleons/user/{username}/context")
def get_chameleon_user_context(username: str):
    """Return profile context (features, avatar) for a chameleon user."""
    eng = _get_engine()
    suffix = _get_suffix()
    features_tbl = f"user_features_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"

    context: dict[str, Any] = {"username": username}

    wanted = [
        "followers_count", "bio_change_count", "bio_changes_rate",
        "account_age_days", "name_change_count", "domain_count",
    ]

    with eng.connect() as conn:
        features_exist = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name = :tbl"
        ), {"tbl": features_tbl}).scalar() or 0

        features: dict[str, float] = {}
        if features_exist:
            rows = conn.execute(text(
                f"SELECT feature_name, CAST(value AS DECIMAL(20,6)) "
                f"FROM `{features_tbl}` "
                f"WHERE username = :u AND feature_name IN :names"
            ), {"u": username, "names": tuple(wanted)}).fetchall()
            for fname, fval in rows:
                features[fname] = float(fval) if fval is not None else 0.0

        # observation_days / total_profile_snapshots are no longer stored as
        # ML features (data-collection artifacts). Derive them directly from
        # the profile snapshots so the chameleon UI keeps rendering them.
        snap_stats = conn.execute(text(
            f"SELECT COUNT(*), MIN(created_at), MAX(created_at) "
            f"FROM `{profiles_tbl}` WHERE username = :u"
        ), {"u": username}).fetchone()
        if snap_stats and snap_stats[0]:
            features["total_profile_snapshots"] = float(snap_stats[0])
            if snap_stats[1] and snap_stats[2]:
                obs_days = (snap_stats[2] - snap_stats[1]).total_seconds() / 86400.0
                features["observation_days"] = round(max(obs_days, 0.0), 2)

        context["features"] = features

        latest_profile = conn.execute(text(
            f"SELECT profile_image_url, full_name, followers, following, total_posts "
            f"FROM `{profiles_tbl}` "
            f"WHERE username = :u ORDER BY created_at DESC LIMIT 1"
        ), {"u": username}).fetchone()

        if latest_profile:
            context["avatar_url"] = latest_profile[0]
            context["full_name"] = latest_profile[1]
            context["followers"] = latest_profile[2]
            context["following"] = latest_profile[3]
            context["total_posts"] = latest_profile[4]
        else:
            context["avatar_url"] = None
            context["full_name"] = None
            context["followers"] = None
            context["following"] = None
            context["total_posts"] = None

    return context


# ---------------------------------------------------------------------------
# Run
# ═══════════════════════════════════════════════════════════════════════════
# NETWORK GRAPH  -->  Moved to api/routers/network.py
# ═══════════════════════════════════════════════════════════════════════════


# Network endpoints moved to api/routers/network.py
# Kept as dead code marker -- remove after verifying router works.
def _REMOVED_compute_network():
    """Scan all tweets to build mention, reply, and retweet edges."""
    import re as _re
    import json as _json
    from collections import defaultdict

    eng = _get_engine()
    suffix = _get_suffix()
    tbl = _ensure_network_table(eng, suffix)
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"

    edges: dict[tuple[str, str, str], list] = defaultdict(list)

    def _add(src: str, tgt: str, etype: str, tweet_id):
        src, tgt = src.lower().strip(), tgt.lower().strip()
        if src and tgt and src != tgt:
            key = (src, tgt, etype)
            if len(edges[key]) < 5:
                edges[key].append(int(tweet_id) if tweet_id else None)
            else:
                edges[key].append(None)

    mention_re = _re.compile(r"@(\w{1,15})")

    with eng.connect() as conn:
        for table_name in [u_tbl, h_tbl]:
            try:
                rows = conn.execute(text(
                    f"SELECT id, username, text, comments_json, is_reply, in_reply_to, is_retweet, retweeted_by FROM {table_name}"
                )).fetchall()
            except Exception:
                rows = conn.execute(text(
                    f"SELECT id, username, text, comments_json, 0 as is_reply, NULL as in_reply_to, 0 as is_retweet, NULL as retweeted_by FROM {table_name}"
                )).fetchall()

            for row in rows:
                tid, author, txt, cjson, is_reply, reply_to, is_rt, rt_by = row
                if not author:
                    continue
                author_lc = author.lower().strip()

                if txt:
                    for m in mention_re.finditer(txt):
                        mentioned = m.group(1)
                        _add(author_lc, mentioned, "mention", tid)

                if is_reply and reply_to:
                    _add(author_lc, reply_to, "reply", tid)

                if is_rt and rt_by:
                    _add(rt_by.lower().strip(), author_lc, "retweet", tid)

                if cjson:
                    try:
                        comments = _json.loads(cjson) if isinstance(cjson, str) else cjson
                    except Exception:
                        comments = None
                    if comments and isinstance(comments, list):
                        for c in comments:
                            c_author = (c.get("author") or "").strip()
                            if c_author:
                                _add(c_author.lower(), author_lc, "reply", tid)

    with eng.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {tbl}"))

        if edges:
            insert_rows = []
            for (src, tgt, etype), samples in edges.items():
                real_samples = [s for s in samples if s is not None][:5]
                insert_rows.append({
                    "source_user": src,
                    "target_user": tgt,
                    "edge_type": etype,
                    "weight": len(samples),
                    "sample_tweet_ids": _json.dumps(real_samples),
                })
            batch_size = 500
            for i in range(0, len(insert_rows), batch_size):
                batch = insert_rows[i:i + batch_size]
                conn.execute(
                    text(f"""
                        INSERT INTO {tbl} (source_user, target_user, edge_type, weight, sample_tweet_ids)
                        VALUES (:source_user, :target_user, :edge_type, :weight, :sample_tweet_ids)
                    """),
                    batch,
                )

    return {
        "status": "ok",
        "total_edges": len(edges),
        "by_type": {
            "mention": sum(1 for k in edges if k[2] == "mention"),
            "reply": sum(1 for k in edges if k[2] == "reply"),
            "retweet": sum(1 for k in edges if k[2] == "retweet"),
        },
    }


def _REMOVED_get_network_graph(
    edge_type: Optional[str] = Query(None, description="mention, reply, retweet, or None for all"),
    min_weight: int = Query(1, ge=1),
    limit: int = Query(300, ge=10, le=2000),
):
    """Return nodes and edges for the network visualization."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"network_edges_{suffix}"
    prof_tbl = f"user_profiles_{suffix}"

    where = ["weight >= :min_weight"]
    params: dict = {"min_weight": min_weight}
    if edge_type and edge_type in ("mention", "reply", "retweet"):
        where.append("edge_type = :edge_type")
        params["edge_type"] = edge_type

    where_sql = " AND ".join(where)

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Endpoint failed", exc_info=True)
            return {"nodes": [], "edges": [], "stats": {}}

        edge_rows = conn.execute(text(f"""
            SELECT source_user, target_user, edge_type, weight, sample_tweet_ids
            FROM {tbl}
            WHERE {where_sql}
            ORDER BY weight DESC
            LIMIT :lim
        """), {**params, "lim": limit}).fetchall()

        user_set: set[str] = set()
        edges_out = []
        for r in edge_rows:
            src, tgt, etype, w, samples = r
            user_set.add(src)
            user_set.add(tgt)
            edges_out.append({
                "source": src, "target": tgt,
                "type": etype, "weight": w,
            })

        try:
            cfg_rows = conn.execute(text(f"SELECT DISTINCT username FROM {f'tweets_users_posts_{suffix}'}")).fetchall()
            monitored = {r[0].lower() for r in cfg_rows if r[0]}
        except Exception:
            monitored = set()

        tweet_counts: dict[str, int] = {}
        for table_name in [f"tweets_users_posts_{suffix}", f"tweets_hashtags_posts_{suffix}"]:
            try:
                rows = conn.execute(text(f"""
                    SELECT LOWER(username) as u, COUNT(*) as c
                    FROM {table_name}
                    WHERE LOWER(username) IN :users
                    GROUP BY LOWER(username)
                """), {"users": tuple(user_set) if user_set else ("__none__",)}).fetchall()
                for r in rows:
                    tweet_counts[r[0]] = tweet_counts.get(r[0], 0) + r[1]
            except Exception:
                pass

        profile_info: dict[str, dict] = {}
        if user_set:
            try:
                prows = conn.execute(text(f"""
                    SELECT LOWER(username) as u, profile_image_url, followers
                    FROM {prof_tbl}
                    WHERE LOWER(username) IN :users
                    ORDER BY created_at DESC
                """), {"users": tuple(user_set)}).fetchall()
                for r in prows:
                    if r[0] not in profile_info:
                        profile_info[r[0]] = {"profile_image_url": r[1], "followers": r[2]}
            except Exception:
                pass

        node_degree: dict[str, int] = {}
        for e in edges_out:
            node_degree[e["source"]] = node_degree.get(e["source"], 0) + e["weight"]
            node_degree[e["target"]] = node_degree.get(e["target"], 0) + e["weight"]

        nodes_out = []
        for u in user_set:
            pi = profile_info.get(u, {})
            nodes_out.append({
                "id": u,
                "label": u,
                "tweet_count": tweet_counts.get(u, 0),
                "degree": node_degree.get(u, 0),
                "is_monitored": u in monitored,
                "profile_image_url": pi.get("profile_image_url"),
                "followers": pi.get("followers"),
            })

    return {"nodes": nodes_out, "edges": edges_out}


def _REMOVED_get_network_stats():
    """Return network-level statistics."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"network_edges_{suffix}"

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Endpoint failed", exc_info=True)
            return {"total_nodes": 0, "total_edges": 0, "top_mentioned": [], "top_mentioners": [], "strongest_edges": [], "type_counts": {}, "last_computed_at": None}

        total_edges = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar() or 0
        type_counts_rows = conn.execute(text(f"SELECT edge_type, COUNT(*), SUM(weight) FROM {tbl} GROUP BY edge_type")).fetchall()
        type_counts = {r[0]: {"edges": r[1], "total_weight": r[2]} for r in type_counts_rows}

        top_mentioned = conn.execute(text(f"""
            SELECT target_user, SUM(weight) as w FROM {tbl}
            GROUP BY target_user ORDER BY w DESC LIMIT 15
        """)).fetchall()

        top_mentioners = conn.execute(text(f"""
            SELECT source_user, SUM(weight) as w FROM {tbl}
            GROUP BY source_user ORDER BY w DESC LIMIT 15
        """)).fetchall()

        strongest = conn.execute(text(f"""
            SELECT source_user, target_user, edge_type, weight FROM {tbl}
            ORDER BY weight DESC LIMIT 15
        """)).fetchall()

        all_users = set()
        for r in conn.execute(text(f"SELECT DISTINCT source_user FROM {tbl}")).fetchall():
            all_users.add(r[0])
        for r in conn.execute(text(f"SELECT DISTINCT target_user FROM {tbl}")).fetchall():
            all_users.add(r[0])

        last_computed = conn.execute(text(f"SELECT MAX(computed_at) FROM {tbl}")).scalar()

    return {
        "total_nodes": len(all_users),
        "total_edges": total_edges,
        "type_counts": type_counts,
        "top_mentioned": [{"username": r[0], "weight": r[1]} for r in top_mentioned],
        "top_mentioners": [{"username": r[0], "weight": r[1]} for r in top_mentioners],
        "strongest_edges": [{"source": r[0], "target": r[1], "type": r[2], "weight": r[3]} for r in strongest],
        "last_computed_at": last_computed.isoformat() if last_computed else None,
    }


def _REMOVED_get_network_user(username: str):
    """Return ego network for a single user."""
    eng = _get_engine()
    suffix = _get_suffix()
    tbl = f"network_edges_{suffix}"
    u = username.lower().strip()

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Endpoint failed", exc_info=True)
            return {"username": u, "edges": [], "top_connections": []}

        edges = conn.execute(text(f"""
            SELECT source_user, target_user, edge_type, weight, sample_tweet_ids
            FROM {tbl}
            WHERE source_user = :u OR target_user = :u
            ORDER BY weight DESC
        """), {"u": u}).fetchall()

        connections: dict[str, int] = {}
        edges_out = []
        for r in edges:
            edges_out.append({
                "source": r[0], "target": r[1],
                "type": r[2], "weight": r[3],
            })
            other = r[1] if r[0] == u else r[0]
            connections[other] = connections.get(other, 0) + r[3]

        top_conns = sorted(connections.items(), key=lambda x: -x[1])[:20]

    return {
        "username": u,
        "total_edges": len(edges_out),
        "edges": edges_out,
        "top_connections": [{"username": c[0], "weight": c[1]} for c in top_conns],
    }


# ═══════════════════════════════════════════════════════════════════════════
#                          USER PROFILE SUMMARY
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/user/{username}/summary")
def get_user_summary(username: str):
    """Aggregated 360-degree dossier for a single user."""
    _check_sql_param(username, "username")
    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"
    changes_tbl = f"post_changes_{suffix}"
    sent_tbl = f"tweet_sentiment_{suffix}"
    labels_tbl = f"user_labels_{suffix}"
    features_tbl = f"user_features_{suffix}"
    comment_sent_tbl = f"comment_sentiment_{suffix}"

    u = username.strip().lstrip("@")
    result: dict[str, Any] = {"username": u}

    def _union_tweets_user(cols: str) -> str:
        """Per-user deduped union; thin wrapper around the shared helper."""
        return _union_tweets_user_helper(suffix, cols)

    with eng.connect() as conn:
        params = {"u": u}

        # ── Latest profile snapshot ──
        try:
            row = conn.execute(text(
                f"SELECT p.* FROM `{profiles_tbl}` p "
                f"INNER JOIN (SELECT MAX(id) AS max_id FROM `{profiles_tbl}` WHERE username = :u) sub "
                f"ON p.id = sub.max_id"
            ), params).mappings().first()
            if row:
                result["profile"] = {
                    k: _safe_value(row[k]) for k in row.keys()
                    if k not in ("id", "created_at")
                }
            else:
                result["profile"] = None
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["profile"] = None

        # ── Profile snapshot count ──
        try:
            cnt = conn.execute(text(
                f"SELECT COUNT(*) FROM `{profiles_tbl}` WHERE username = :u"
            ), params).scalar() or 0
            result["profile_snapshot_count"] = cnt
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["profile_snapshot_count"] = 0

        # ── Tweet stats ──
        try:
            row = conn.execute(text(
                f"SELECT COUNT(*) as cnt, MIN(publication_date) as first_tweet, "
                f"MAX(publication_date) as last_tweet "
                f"FROM ({_union_tweets_user('id, publication_date')}) t"
            ), params).first()
            result["tweet_count"] = row[0] if row else 0
            result["first_tweet"] = str(row[1]) if row and row[1] else None
            result["last_tweet"] = str(row[2]) if row and row[2] else None
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["tweet_count"] = 0
            result["first_tweet"] = None
            result["last_tweet"] = None

        # ── Active days & avg tweets/day ──
        try:
            active = conn.execute(text(
                f"SELECT COUNT(DISTINCT DATE(publication_date)) "
                f"FROM ({_union_tweets_user('publication_date')}) t "
                f"WHERE publication_date IS NOT NULL"
            ), params).scalar() or 0
            result["active_days"] = active
            result["avg_tweets_per_day"] = round(result["tweet_count"] / max(active, 1), 2)
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["active_days"] = 0
            result["avg_tweets_per_day"] = 0

        # ── Top hashtags ──
        # Dedup: a tweet can appear in both tables. Count tags from the user
        # table first; for the hashtag table, only include rows whose tweet
        # id is NOT already in the user table (NOT EXISTS).
        try:
            rows = conn.execute(text(
                f"SELECT tag, COUNT(*) as cnt FROM ("
                f"  SELECT JSON_UNQUOTE(jt.tag) AS tag "
                f"  FROM `{tweets_tbl}` t, JSON_TABLE(t.hashtags, '$[*]' COLUMNS(tag VARCHAR(255) PATH '$')) jt "
                f"  WHERE t.username = :u AND t.hashtags IS NOT NULL AND JSON_LENGTH(t.hashtags) > 0 "
                f"  UNION ALL "
                f"  SELECT LOWER(_ht.target) AS tag FROM `{hashtags_tbl}` _ht "
                f"  WHERE _ht.username = :u AND _ht.target IS NOT NULL "
                f"  AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut "
                f"                  WHERE _ut.id = _ht.id AND _ut.username = :u)"
                f") tags GROUP BY tag ORDER BY cnt DESC LIMIT 10"
            ), params).fetchall()
            result["top_hashtags"] = [{"tag": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["top_hashtags"] = []

        # ── Sentiment summary ──
        try:
            row = conn.execute(text(
                f"SELECT AVG(s.compound_score) as avg_compound, "
                f"SUM(CASE WHEN s.label='positive' THEN 1 ELSE 0 END) as pos, "
                f"SUM(CASE WHEN s.label='neutral' THEN 1 ELSE 0 END) as neu, "
                f"SUM(CASE WHEN s.label='negative' THEN 1 ELSE 0 END) as neg, "
                f"COUNT(*) as total "
                f"FROM ({_union_tweets_user('id')}) t "
                f"INNER JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.label != 'skipped'"
            ), params).first()
            if row and row[4]:
                result["sentiment"] = {
                    "avg_compound": round(float(row[0] or 0), 4),
                    "positive": int(row[1] or 0),
                    "neutral": int(row[2] or 0),
                    "negative": int(row[3] or 0),
                    "total_scored": int(row[4] or 0),
                }
            else:
                result["sentiment"] = None
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["sentiment"] = None

        # ── Dominant emotion breakdown ──
        try:
            rows = conn.execute(text(
                f"SELECT s.dominant_emotion, COUNT(*) as cnt "
                f"FROM ({_union_tweets_user('id')}) t "
                f"INNER JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.label != 'skipped' AND s.dominant_emotion IS NOT NULL "
                f"GROUP BY s.dominant_emotion ORDER BY cnt DESC"
            ), params).fetchall()
            result["emotions"] = [{"emotion": r[0], "count": r[1]} for r in rows]
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["emotions"] = []

        # ── Hate speech stats ──
        try:
            row = conn.execute(text(
                f"SELECT SUM(CASE WHEN s.is_hateful = 1 THEN 1 ELSE 0 END), "
                f"SUM(CASE WHEN s.aggressive > 0.5 THEN 1 ELSE 0 END) "
                f"FROM ({_union_tweets_user('id')}) t "
                f"INNER JOIN `{sent_tbl}` s ON t.id = s.tweet_id"
            ), params).first()
            result["hate_stats"] = {
                "hateful": int(row[0] or 0) if row else 0,
                "aggressive": int(row[1] or 0) if row else 0,
            }
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["hate_stats"] = {"hateful": 0, "aggressive": 0}

        # ── Edit/deletion counts ──
        try:
            row = conn.execute(text(
                f"SELECT COUNT(*) as total, "
                f"SUM(CASE WHEN change_type='edit' THEN 1 ELSE 0 END), "
                f"SUM(CASE WHEN change_type='deletion' THEN 1 ELSE 0 END) "
                f"FROM `{changes_tbl}` WHERE username = :u "
                f"AND (change_category IS NULL OR change_category NOT IN ('url_artifact','translation_artifact','capture_artifact'))"
            ), params).first()
            result["changes"] = {
                "total": int(row[0] or 0) if row else 0,
                "edits": int(row[1] or 0) if row else 0,
                "deletions": int(row[2] or 0) if row else 0,
            }
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["changes"] = {"total": 0, "edits": 0, "deletions": 0}

        # ── User label ──
        try:
            lbl = conn.execute(text(
                f"SELECT label FROM `{labels_tbl}` WHERE username = :u"
            ), params).scalar()
            result["label"] = lbl
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["label"] = None

        # ── Bot score (reuse signal weights) ──
        try:
            susp = conn.execute(text(
                f"SELECT feature_name FROM `{features_tbl}` "
                f"WHERE username = :u AND feature_name LIKE 'signal_%%'"
            ), params).fetchall()
            triggered = [r[0].replace("signal_", "") for r in susp if r[0]]
            if not triggered:
                triggered_from_features = []
                feat_rows = conn.execute(text(
                    f"SELECT feature_name, value FROM `{features_tbl}` WHERE username = :u"
                ), params).fetchall()
                feat_map = {r[0]: r[1] for r in feat_rows}
                result["features"] = feat_map
                triggered = triggered_from_features
            else:
                result["features"] = {}
            bot_score, risk_tier = _bot_score_and_tier(triggered)
            result["bot_score"] = bot_score
            result["risk_tier"] = risk_tier
            result["triggered_signals"] = triggered
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["bot_score"] = 0
            result["risk_tier"] = "low"
            result["triggered_signals"] = []
            result["features"] = {}

        # ── Domain classification ──
        try:
            taxonomy = {}
            if CONFIG_PATH.exists():
                with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                    cfg = yaml.safe_load(f) or {}
                taxonomy = cfg.get("hashtag_taxonomy", {})

            domain_tags: dict[str, list[str]] = {}
            for domain, levels in taxonomy.items():
                tags = set()
                if isinstance(levels, dict):
                    for _lvl, items in levels.items():
                        if isinstance(items, list):
                            tags.update(h.lower().lstrip("#") for h in items)
                domain_tags[domain] = list(tags)

            user_domains: list[str] = []
            for domain, tags in domain_tags.items():
                if not tags:
                    continue
                tag_list = ",".join(f"'{t}'" for t in tags)
                # Count distinct tweet ids across the deduped union so a
                # tweet that appears in both tables (timeline + hashtag
                # search) is not double-counted toward the >=5 threshold.
                try:
                    cnt = conn.execute(text(
                        f"SELECT COUNT(DISTINCT t.id) FROM ("
                        f"  SELECT id FROM `{tweets_tbl}` "
                        f"  WHERE username = :u AND hashtags IS NOT NULL "
                        f"  AND JSON_LENGTH(hashtags) > 0 "
                        f"  AND EXISTS (SELECT 1 FROM JSON_TABLE(LOWER(hashtags), '$[*]' COLUMNS(h VARCHAR(255) PATH '$')) jt "
                        f"    WHERE jt.h IN ({tag_list})) "
                        f"  UNION "
                        f"  SELECT _ht.id FROM `{hashtags_tbl}` _ht "
                        f"  WHERE _ht.username = :u AND LOWER(_ht.target) IN ({tag_list}) "
                        f"  AND NOT EXISTS (SELECT 1 FROM `{tweets_tbl}` _ut "
                        f"                  WHERE _ut.id = _ht.id AND _ut.username = :u)"
                        f") t"
                    ), params).scalar() or 0
                    if cnt >= 5:
                        user_domains.append(domain)
                except Exception:
                    pass
            result["domains"] = user_domains
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["domains"] = []

        # ── Comment stats (comments on this user's posts) ──
        # Read comments from the deduped union so tweets that exist only
        # in the hashtag table still contribute their comments_json.
        try:
            row = conn.execute(text(
                f"SELECT COUNT(*), COUNT(DISTINCT jt.author) "
                f"FROM ({_union_tweets_user('id, comments_json')}) t, "
                f"JSON_TABLE(t.comments_json, '$[*]' COLUMNS("
                f"  author VARCHAR(255) PATH '$.author'"
                f")) jt "
                f"WHERE t.comments_json IS NOT NULL AND JSON_LENGTH(t.comments_json) > 0"
            ), params).first()
            result["comment_stats"] = {
                "total_comments": int(row[0] or 0) if row else 0,
                "unique_commenters": int(row[1] or 0) if row else 0,
            }
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["comment_stats"] = {"total_comments": 0, "unique_commenters": 0}

        # ── Engagement averages ──
        try:
            row = conn.execute(text(
                f"SELECT AVG(likes), AVG(retweets), AVG(views), AVG(replies) "
                f"FROM ({_union_tweets_user('likes, retweets, views, replies')}) t"
            ), params).first()
            result["avg_engagement"] = {
                "likes": round(float(row[0] or 0), 1) if row else 0,
                "retweets": round(float(row[1] or 0), 1) if row else 0,
                "views": round(float(row[2] or 0), 1) if row else 0,
                "replies": round(float(row[3] or 0), 1) if row else 0,
            }
        except Exception:
            logger.warning("Non-critical section failed", exc_info=True)
            result["avg_engagement"] = {"likes": 0, "retweets": 0, "views": 0, "replies": 0}

    return result


# ═══════════════════════════════════════════════════════════════════════════
#                    PER-USER BOT SIGNALS
# ═══════════════════════════════════════════════════════════════════════════

@app.get("/api/user/{username}/bot-signals")
def get_user_bot_signals(username: str):
    """Compute bot-detection signals for a single user (fast alternative to GET /api/suspicious)."""
    _check_sql_param(username, "username")
    eng = _get_engine()
    suffix = _get_suffix()
    tweets_tbl = f"tweets_users_posts_{suffix}"
    hashtags_tbl = f"tweets_hashtags_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"
    changes_tbl = f"post_changes_{suffix}"
    sent_tbl = f"tweet_sentiment_{suffix}"

    u = username
    params = {"u": u}
    triggered: list[str] = []
    signals: dict[str, Any] = {}

    def _union_user(cols: str) -> str:
        """Per-user deduped union; thin wrapper around the shared helper."""
        return _union_tweets_user_helper(suffix, cols)

    with eng.connect() as conn:
        # 1. Low Sentiment Variance
        try:
            row = conn.execute(text(
                f"SELECT AVG(s.compound_score), STDDEV(s.compound_score), COUNT(*) "
                f"FROM ({_union_user('id, username')}) t "
                f"JOIN `{sent_tbl}` s ON t.id = s.tweet_id "
                f"WHERE s.label != 'skipped'"
            ), params).first()
            if row and row[2] and row[2] >= 5:
                std_c = float(row[1] or 0)
                signals["low_sentiment_variance"] = {"std": round(std_c, 4), "count": row[2], "triggered": std_c < 0.05}
                if std_c < 0.05:
                    triggered.append("low_sentiment_variance")
        except Exception:
            logger.debug("Bot signal failed: sentiment variance", exc_info=True)

        # 2. Posting Bursts
        try:
            row = conn.execute(text(
                f"SELECT MAX(day_cnt), AVG(day_cnt), COUNT(*) FROM ("
                f"  SELECT DATE(publication_date) as d, COUNT(*) as day_cnt "
                f"  FROM ({_union_user('publication_date')}) t GROUP BY DATE(publication_date)"
                f") daily"
            ), params).first()
            if row and row[0]:
                peak = int(row[0])
                avg = float(row[1] or 0)
                is_burst = peak > 20 or (peak > 5 * avg and peak >= 10)
                signals["posting_bursts"] = {"peak": peak, "avg": round(avg, 1), "triggered": is_burst}
                if is_burst:
                    triggered.append("posting_bursts")
        except Exception:
            logger.debug("Bot signal failed: posting bursts", exc_info=True)

        # 3. Suspicious Follower Ratio
        try:
            row = conn.execute(text(
                f"SELECT COALESCE(followers, 0), following FROM `{profiles_tbl}` "
                f"WHERE username = :u ORDER BY id DESC LIMIT 1"
            ), params).first()
            if row and row[1] and row[1] > 10:
                foll = float(row[0] or 0)
                fing = float(row[1])
                ratio = fing / max(foll, 1)
                bad = foll == 0 or fing > 5 * max(foll, 1)
                signals["suspicious_follower_ratio"] = {"followers": int(foll), "following": int(fing), "ratio": round(ratio, 1), "triggered": bad}
                if bad:
                    triggered.append("suspicious_follower_ratio")
        except Exception:
            logger.debug("Bot signal failed: follower ratio", exc_info=True)

        # 4. High Edit / Delete Rate
        try:
            total_tweets = conn.execute(text(
                f"SELECT COUNT(*) FROM ({_union_user('id')}) t"
            ), params).scalar() or 0
            total_changes = conn.execute(text(
                f"SELECT COUNT(*) FROM `{changes_tbl}` WHERE username = :u"
            ), params).scalar() or 0
            if total_tweets > 0:
                rate = total_changes / total_tweets
                bad = rate > 0.3 and total_changes >= 3
                signals["high_edit_delete_rate"] = {"tweets": total_tweets, "changes": total_changes, "rate": round(rate, 2), "triggered": bad}
                if bad:
                    triggered.append("high_edit_delete_rate")
        except Exception:
            logger.debug("Bot signal failed: edit/delete rate", exc_info=True)

        # 5. Night Owl Posting
        try:
            row = conn.execute(text(
                f"SELECT "
                f"  SUM(CASE WHEN HOUR(publication_date) BETWEEN 1 AND 5 THEN 1 ELSE 0 END) as night, "
                f"  COUNT(*) as total "
                f"FROM ({_union_user('publication_date')}) t"
            ), params).first()
            if row and row[1] and row[1] >= 10:
                night_pct = float(row[0] or 0) / row[1]
                bad = night_pct > 0.3
                signals["night_owl_posting"] = {"night_tweets": int(row[0] or 0), "total": row[1], "pct": round(night_pct, 2), "triggered": bad}
                if bad:
                    triggered.append("night_owl_posting")
        except Exception:
            logger.debug("Bot signal failed: night posting", exc_info=True)

        # 6. Username Changes
        try:
            row = conn.execute(text(
                f"SELECT COALESCE(username_changes_count, 0) FROM `{profiles_tbl}` "
                f"WHERE username = :u ORDER BY id DESC LIMIT 1"
            ), params).first()
            if row:
                changes = int(row[0])
                bad = changes >= 3
                signals["frequent_username_changes"] = {"count": changes, "triggered": bad}
                if bad:
                    triggered.append("frequent_username_changes")
        except Exception:
            logger.debug("Bot signal failed: username changes", exc_info=True)

    score, tier = _bot_score_and_tier(triggered)
    return {
        "username": username,
        "bot_score": score,
        "risk_tier": tier,
        "triggered_signals": triggered,
        "signals": signals,
    }


# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
