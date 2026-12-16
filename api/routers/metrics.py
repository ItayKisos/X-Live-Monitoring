"""Scraper-reliability metrics router.

Exposes rolling aggregations of ``scraper_metrics_<suffix>`` (written by
``src/scraper/metrics.py`` on every monitor cycle) so dashboards and paper
reviewers can see cycle throughput, failure rate, and freshness without
querying the database directly.

Endpoints:
    GET /api/metrics/scraper   — rolling 24h + 1h summary + last 20 cycles

If the metrics table does not exist yet (scraper has never run), the
endpoint returns an empty but well-formed payload. Callers should treat
``cycles_last_24h == 0`` as "no data yet" rather than a failure.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter
from sqlalchemy import text

from api.db import get_engine, get_suffix

logger = logging.getLogger(__name__)

router = APIRouter(tags=["metrics"])


def _table_exists(conn, table_name: str) -> bool:
    row = conn.execute(
        text(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name = :tn"
        ),
        {"tn": table_name},
    ).first()
    return row is not None


def _window_summary(conn, table: str, cutoff: datetime) -> dict[str, Any]:
    """Return aggregate stats for all cycles started >= cutoff."""
    # rows_* columns were added later; select with COALESCE on dynamic
    # existence by using table_schema lookup keeps the endpoint
    # compatible with older deployments. Simpler approach: try the full
    # query and fall back to the legacy one on failure.
    try:
        row = conn.execute(
            text(
                f"SELECT "
                f"  COUNT(*) AS cycles, "
                f"  SUM(CASE WHEN tweets_fetched > 0 OR profiles_fetched > 0 THEN 1 ELSE 0 END) AS ok_cycles, "
                f"  COALESCE(SUM(tweets_fetched), 0) AS tweets, "
                f"  COALESCE(SUM(profiles_fetched), 0) AS profiles, "
                f"  COALESCE(SUM(changes_detected), 0) AS changes, "
                f"  COALESCE(SUM(failures), 0) AS failures, "
                f"  COALESCE(SUM(driver_restarts), 0) AS driver_restarts, "
                f"  COALESCE(SUM(rows_inserted), 0) AS rows_inserted, "
                f"  COALESCE(SUM(rows_updated), 0) AS rows_updated, "
                f"  COALESCE(SUM(rows_rejected), 0) AS rows_rejected, "
                f"  COALESCE(AVG(duration_s), 0.0) AS avg_duration_s, "
                f"  COALESCE(MAX(duration_s), 0.0) AS max_duration_s "
                f"FROM `{table}` WHERE started_at >= :cutoff"
            ),
            {"cutoff": cutoff},
        ).mappings().first()
    except Exception:
        row = conn.execute(
            text(
                f"SELECT "
                f"  COUNT(*) AS cycles, "
                f"  SUM(CASE WHEN tweets_fetched > 0 OR profiles_fetched > 0 THEN 1 ELSE 0 END) AS ok_cycles, "
                f"  COALESCE(SUM(tweets_fetched), 0) AS tweets, "
                f"  COALESCE(SUM(profiles_fetched), 0) AS profiles, "
                f"  COALESCE(SUM(changes_detected), 0) AS changes, "
                f"  COALESCE(SUM(failures), 0) AS failures, "
                f"  COALESCE(SUM(driver_restarts), 0) AS driver_restarts, "
                f"  COALESCE(AVG(duration_s), 0.0) AS avg_duration_s, "
                f"  COALESCE(MAX(duration_s), 0.0) AS max_duration_s "
                f"FROM `{table}` WHERE started_at >= :cutoff"
            ),
            {"cutoff": cutoff},
        ).mappings().first()

    if not row:
        return {
            "cycles": 0,
            "ok_cycles": 0,
            "success_rate": None,
            "tweets_fetched": 0,
            "profiles_fetched": 0,
            "changes_detected": 0,
            "failures": 0,
            "driver_restarts": 0,
            "rows_inserted": 0,
            "rows_updated": 0,
            "rows_rejected": 0,
            "reject_rate": None,
            "avg_duration_s": 0.0,
            "max_duration_s": 0.0,
        }

    cycles = int(row["cycles"] or 0)
    ok = int(row["ok_cycles"] or 0)
    inserted = int(row.get("rows_inserted") or 0) if "rows_inserted" in row.keys() else 0
    updated = int(row.get("rows_updated") or 0) if "rows_updated" in row.keys() else 0
    rejected = int(row.get("rows_rejected") or 0) if "rows_rejected" in row.keys() else 0
    total_rows = inserted + updated + rejected
    return {
        "cycles": cycles,
        "ok_cycles": ok,
        "success_rate": round(ok / cycles, 4) if cycles else None,
        "tweets_fetched": int(row["tweets"] or 0),
        "profiles_fetched": int(row["profiles"] or 0),
        "changes_detected": int(row["changes"] or 0),
        "failures": int(row["failures"] or 0),
        "driver_restarts": int(row["driver_restarts"] or 0),
        "rows_inserted": inserted,
        "rows_updated": updated,
        "rows_rejected": rejected,
        "reject_rate": round(rejected / total_rows, 4) if total_rows else None,
        "avg_duration_s": round(float(row["avg_duration_s"] or 0.0), 3),
        "max_duration_s": round(float(row["max_duration_s"] or 0.0), 3),
    }


def _recent_cycles(conn, table: str, limit: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        text(
            f"SELECT started_at, finished_at, duration_s, tweets_fetched, "
            f"  profiles_fetched, changes_detected, failures, driver_restarts, "
            f"  notes "
            f"FROM `{table}` ORDER BY started_at DESC LIMIT :lim"
        ),
        {"lim": limit},
    ).mappings().all()

    def _iso(dt: datetime | None) -> str | None:
        if dt is None:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.isoformat()

    return [
        {
            "started_at": _iso(r["started_at"]),
            "finished_at": _iso(r["finished_at"]),
            "duration_s": round(float(r["duration_s"] or 0.0), 3),
            "tweets_fetched": int(r["tweets_fetched"] or 0),
            "profiles_fetched": int(r["profiles_fetched"] or 0),
            "changes_detected": int(r["changes_detected"] or 0),
            "failures": int(r["failures"] or 0),
            "driver_restarts": int(r["driver_restarts"] or 0),
            "notes": r["notes"],
        }
        for r in rows
    ]


@router.get("/api/metrics/scraper")
def scraper_metrics(recent_limit: int = 20) -> dict[str, Any]:
    """Return rolling scraper-health metrics.

    Parameters
    ----------
    recent_limit : int
        How many recent cycles to include verbatim (default 20, max 100).
    """
    recent_limit = max(1, min(int(recent_limit or 20), 100))
    suffix = get_suffix()
    tbl = f"scraper_metrics_{suffix}"
    now = datetime.now(timezone.utc)

    payload: dict[str, Any] = {
        "suffix": suffix,
        "table": tbl,
        "as_of": now.isoformat(),
        "table_exists": False,
        "window_24h": None,
        "window_1h": None,
        "recent": [],
    }

    try:
        eng = get_engine()
        with eng.connect() as conn:
            if not _table_exists(conn, tbl):
                return payload
            payload["table_exists"] = True
            payload["window_24h"] = _window_summary(conn, tbl, now - timedelta(hours=24))
            payload["window_1h"] = _window_summary(conn, tbl, now - timedelta(hours=1))
            payload["recent"] = _recent_cycles(conn, tbl, recent_limit)
    except Exception as exc:
        logger.warning("scraper metrics query failed: %s", exc, exc_info=True)
        payload["error"] = f"{type(exc).__name__}: {exc}"[:200]

    return payload
