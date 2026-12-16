"""Health check router.

One of the few endpoints safe to extract out of api/main.py immediately —
no shared globals beyond the DB helpers in api.db and the scraper-process
reference held in api.main.

Exposes:
    GET /api/health  — aggregate status of Chrome, MySQL, scraper, config,
                       plus scraper-freshness fields sourced from
                       scraper_metrics_<suffix> (see src/scraper/metrics.py).
"""

from __future__ import annotations

import logging
import socket
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import yaml
from fastapi import APIRouter
from sqlalchemy import text

from api.db import get_engine, get_suffix

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"

# Freshness thresholds (hours). Status transitions:
#   last_successful_cycle_at within _FRESHNESS_OK_HOURS            -> ok
#   within _FRESHNESS_WARN_HOURS                                   -> warn
#   older than _FRESHNESS_WARN_HOURS (or never)                    -> fail
_FRESHNESS_OK_HOURS = 1
_FRESHNESS_WARN_HOURS = 6
_IDENTITY_QUEUE_MAX_LATENCY_SECONDS = 3600


def _check_chrome() -> dict[str, str]:
    try:
        s = socket.create_connection(("127.0.0.1", 9222), timeout=2)
        s.close()
    except OSError:
        return {"status": "error", "detail": "Chrome not reachable on port 9222"}
    return {"status": "ok", "detail": "Remote debugging active on port 9222"}


def _check_mysql() -> dict[str, str]:
    try:
        eng = get_engine()
        with eng.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as e:  # noqa: BLE001 — we want to report any connection error
        return {"status": "error", "detail": str(e)[:200]}
    return {"status": "ok", "detail": "Connected"}


def _check_scraper() -> dict[str, str]:
    # Imported lazily so this router stays decoupled from the scraper process
    # lifecycle that still lives in api/main.py.
    from api import main as _main

    running, pid = _main._scraper_process_status()
    if running:
        detail = f"Running (PID {pid})" if pid is not None else "Running externally"
        return {"status": "ok", "detail": detail}

    return {"status": "stopped", "detail": "Not running"}


def _check_identity_worker() -> dict[str, Any]:
    out: dict[str, Any] = {
        "status": "stopped",
        "detail": "Not running",
        "max_acceptable_queue_latency_seconds": _IDENTITY_QUEUE_MAX_LATENCY_SECONDS,
    }
    try:
        from x_user_id_live_resolver.db import health

        engine = get_engine()
        suffix = get_suffix()
        with engine.connect() as conn:
            lock_owner = conn.execute(
                text("SELECT IS_USED_LOCK(:name)"),
                {"name": f"x_id_worker_{suffix}"},
            ).scalar()
        running = lock_owner is not None
        out["status"] = "ok" if running else "stopped"
        out["detail"] = (
            f"Running (database connection {lock_owner})" if running else "Not running"
        )
        out.update(health(engine, suffix))
        oldest = max(
            int(out.get("oldest_pending_lookup_age_seconds") or 0),
            int(out.get("oldest_pending_insert_age_seconds") or 0),
        )
        if running and oldest > _IDENTITY_QUEUE_MAX_LATENCY_SECONDS:
            out["status"] = "warning"
            out["detail"] += f"; queue latency {oldest}s exceeds limit"
    except Exception as exc:
        out["status"] = "error"
        out["detail"] += f"; queue unavailable: {type(exc).__name__}: {exc}"[:200]
    return out


def _check_config() -> dict[str, str]:
    if not CONFIG_PATH.exists():
        return {"status": "error", "detail": "config.yaml not found"}
    with open(CONFIG_PATH, encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}
    users = cfg.get("users", [])
    if any("example" in str(u).lower() for u in users):
        return {"status": "warning", "detail": "Placeholder values detected"}
    return {"status": "ok", "detail": f"{len(users)} users configured"}


def _check_profile_coverage() -> dict[str, Any]:
    try:
        from src.scraper.profile_schedule import coverage

        return coverage(get_engine(), get_suffix())
    except Exception as exc:
        return {
            "status": "unknown",
            "detail": f"profile schedule unavailable: {type(exc).__name__}: {exc}"[:200],
        }


def _check_post_check_coverage() -> dict[str, Any]:
    try:
        from src.scraper.post_check_schedule import coverage

        return coverage(get_engine(), get_suffix())
    except Exception as exc:
        return {
            "status": "unknown",
            "detail": f"post-check schedule unavailable: {type(exc).__name__}: {exc}"[:200],
        }


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.isoformat()


def _hours_since(dt: datetime | None, now: datetime) -> float | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(0.0, (now - dt).total_seconds() / 3600.0)


def _check_freshness() -> dict[str, Any]:
    """Read scraper freshness from scraper_metrics_<suffix> and the data tables.

    Returns a rich dict with raw timestamps, derived hours-since fields,
    and a status (ok | warn | fail | unknown). Missing tables degrade
    silently to unknown rather than raising.
    """
    suffix = get_suffix()
    metrics_tbl = f"scraper_metrics_{suffix}"
    users_tbl = f"tweets_users_posts_{suffix}"
    profiles_tbl = f"user_profiles_{suffix}"

    now = datetime.now(timezone.utc)
    out: dict[str, Any] = {
        "status": "unknown",
        "last_successful_cycle_at": None,
        "last_tweet_scraped_at": None,
        "last_profile_scraped_at": None,
        "consecutive_driver_failures": None,
        "cycles_last_24h": None,
        "successful_cycles_last_24h": None,
        "hours_since_last_successful_cycle": None,
        "detail": None,
    }

    try:
        eng = get_engine()
    except Exception as exc:
        out["detail"] = f"engine unavailable: {exc}"[:200]
        return out

    def _table_exists(conn, table_name: str) -> bool:
        row = conn.execute(
            text(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = :tn"
            ),
            {"tn": table_name},
        ).first()
        return row is not None

    try:
        with eng.connect() as conn:
            if not _table_exists(conn, metrics_tbl):
                out["detail"] = f"{metrics_tbl} not yet created (scraper has not run)"
                return out

            # Most recent productive cycle (fetched at least one
            # tweet or profile).  Per-target failures (rate-limits,
            # adaptive demotions) are expected and do not disqualify.
            last_ok = conn.execute(
                text(
                    f"SELECT finished_at FROM `{metrics_tbl}` "
                    f"WHERE tweets_fetched > 0 OR profiles_fetched > 0 "
                    f"ORDER BY finished_at DESC LIMIT 1"
                )
            ).scalar()

            # 24h cycle counts.
            cutoff = now - timedelta(hours=24)
            total_24h = conn.execute(
                text(
                    f"SELECT COUNT(*) FROM `{metrics_tbl}` "
                    f"WHERE started_at >= :cutoff"
                ),
                {"cutoff": cutoff},
            ).scalar() or 0
            ok_24h = conn.execute(
                text(
                    f"SELECT COUNT(*) FROM `{metrics_tbl}` "
                    f"WHERE started_at >= :cutoff "
                    f"AND (tweets_fetched > 0 OR profiles_fetched > 0)"
                ),
                {"cutoff": cutoff},
            ).scalar() or 0

            # Consecutive driver failures: walk backwards until we hit a
            # cycle without a driver_restart. Capped to last 50 cycles so
            # the query stays cheap even on a busy table.
            recent = conn.execute(
                text(
                    f"SELECT driver_restarts FROM `{metrics_tbl}` "
                    f"ORDER BY finished_at DESC LIMIT 50"
                )
            ).scalars().all()
            consec_failures = 0
            for dr in recent:
                if (dr or 0) > 0:
                    consec_failures += 1
                else:
                    break

            last_tweet_at = None
            if _table_exists(conn, users_tbl):
                last_tweet_at = conn.execute(
                    text(f"SELECT MAX(publication_date) FROM `{users_tbl}`")
                ).scalar()

            last_profile_at = None
            if _table_exists(conn, profiles_tbl):
                # `created_at` is the insertion timestamp — MySQLWriter writes
                # one row per profile snapshot, so MAX(created_at) is the
                # freshness we care about.
                last_profile_at = conn.execute(
                    text(f"SELECT MAX(created_at) FROM `{profiles_tbl}`")
                ).scalar()

        out["last_successful_cycle_at"] = _iso(last_ok)
        out["last_tweet_scraped_at"] = _iso(last_tweet_at)
        out["last_profile_scraped_at"] = _iso(last_profile_at)
        out["consecutive_driver_failures"] = int(consec_failures)
        out["cycles_last_24h"] = int(total_24h)
        out["successful_cycles_last_24h"] = int(ok_24h)

        hours = _hours_since(last_ok, now)
        out["hours_since_last_successful_cycle"] = (
            round(hours, 2) if hours is not None else None
        )

        if hours is None:
            out["status"] = "fail"
            out["detail"] = "no successful cycle recorded"
        elif hours <= _FRESHNESS_OK_HOURS:
            out["status"] = "ok"
            out["detail"] = f"last success {hours:.1f}h ago"
        elif hours <= _FRESHNESS_WARN_HOURS:
            out["status"] = "warn"
            out["detail"] = f"last success {hours:.1f}h ago (warn >{_FRESHNESS_OK_HOURS}h)"
        else:
            out["status"] = "fail"
            out["detail"] = f"last success {hours:.1f}h ago (fail >{_FRESHNESS_WARN_HOURS}h)"
    except Exception as exc:
        logger.debug("freshness check failed", exc_info=True)
        out["detail"] = f"query failed: {type(exc).__name__}: {exc}"[:200]

    return out


# Downstream analysis-pipeline freshness SLAs (hours):
#   (label, table_stub, timestamp_col, warn_hours, fail_hours, hard)
# Each table's timestamp advances when its job runs. ``hard`` pipelines emit
# "fail" past fail_hours (degrading overall API status); the rest cap at "warn"
# because their tables advance only when a change is *detected* (legitimately
# rare), so prolonged staleness is informational, not necessarily a fault.
_PIPELINE_SLAS: list[tuple[str, str, str, float, float, bool]] = [
    ("profiles",            "user_profiles",       "created_at",  48, 168, False),
    ("post_changes",        "post_changes",        "detected_at", 72, 240, False),
    ("chameleon_events",    "chameleon_events",    "detected_at", 26,  72, False),
    ("network_edges",       "network_edges",       "computed_at", 12,  24, True),
    ("coordination_groups", "coordination_groups", "computed_at", 12,  24, True),
]
_STATUS_RANK = {"ok": 0, "unknown": 0, "warn": 1, "fail": 2}


def _check_pipelines() -> dict[str, Any]:
    """Freshness of the downstream analysis pipelines (bio/chameleon, post
    edits+deletions, collaboration network, coordination groups).

    Surfaces stalled jobs that the scraper-cycle freshness check misses — the
    issue this was added to catch: these tables silently went weeks stale while
    tweet scraping looked healthy.
    """
    suffix = get_suffix()
    now = datetime.now(timezone.utc)
    out: dict[str, Any] = {"status": "unknown", "pipelines": {}, "detail": None}

    try:
        eng = get_engine()
    except Exception as exc:
        out["detail"] = f"engine unavailable: {exc}"[:200]
        return out

    try:
        with eng.connect() as conn:
            for label, stub, ts_col, warn_h, fail_h, hard in _PIPELINE_SLAS:
                tbl = f"{stub}_{suffix}"
                entry: dict[str, Any] = {
                    "last_at": None, "hours_since": None, "status": "unknown",
                    "sla_warn_h": warn_h, "sla_fail_h": fail_h, "detail": None,
                }
                exists = conn.execute(
                    text(
                        "SELECT 1 FROM information_schema.tables WHERE "
                        "table_schema = DATABASE() AND table_name = :t"
                    ),
                    {"t": tbl},
                ).first()
                if not exists:
                    entry["detail"] = "table missing"
                    out["pipelines"][label] = entry
                    continue

                last_at = conn.execute(text(f"SELECT MAX(`{ts_col}`) FROM `{tbl}`")).scalar()
                hours = _hours_since(last_at, now)
                entry["last_at"] = _iso(last_at)
                entry["hours_since"] = round(hours, 2) if hours is not None else None
                if hours is None:
                    entry["status"] = "unknown"
                    entry["detail"] = "no rows yet"
                elif hours <= warn_h:
                    entry["status"] = "ok"
                elif hours <= fail_h:
                    entry["status"] = "warn"
                    entry["detail"] = f"{hours:.1f}h stale (warn >{warn_h}h)"
                else:
                    entry["status"] = "fail" if hard else "warn"
                    entry["detail"] = f"{hours:.1f}h stale (>{fail_h}h)"
                out["pipelines"][label] = entry

        worst = "ok"
        for entry in out["pipelines"].values():
            if _STATUS_RANK.get(entry["status"], 0) > _STATUS_RANK[worst]:
                worst = entry["status"]
        out["status"] = worst
        out["detail"] = ", ".join(
            f"{k}={v['status']}" for k, v in out["pipelines"].items()
        )
    except Exception as exc:
        logger.debug("pipeline freshness check failed", exc_info=True)
        out["detail"] = f"query failed: {type(exc).__name__}: {exc}"[:200]

    return out


@router.get("/api/health")
def health_check() -> dict:
    checks = {
        "chrome": _check_chrome(),
        "mysql": _check_mysql(),
        "scraper": _check_scraper(),
        "identity_worker": _check_identity_worker(),
        "config": _check_config(),
        "profile_coverage": _check_profile_coverage(),
        "post_check_coverage": _check_post_check_coverage(),
        "freshness": _check_freshness(),
        "pipelines": _check_pipelines(),
    }
    # Overall status combines all component statuses. The freshness check
    # is informational (warn does not degrade the overall status to error)
    # but "fail" (no successful cycle in ~6h) does mark the API as degraded.
    statuses = [c["status"] for c in checks.values()]
    if any(s in ("error", "fail") for s in statuses):
        overall = "degraded"
    elif any(s in ("warning", "warn", "stopped") for s in statuses):
        overall = "warn"
    else:
        overall = "ok"
    return {"status": overall, "checks": checks}
