"""Scraper-health metrics.

Each monitor cycle emits one row to `scraper_metrics_<suffix>` capturing
duration, tweets fetched, profiles refreshed, failures, and driver-restart
events. This lets the dashboard plot scraper reliability over time and is
useful for the paper's reliability section.

Fallback: if the metrics table can't be created (e.g. DB unavailable), we
log a warning and no-op. The scraper keeps running; nobody should ever hit
an exception from metrics code.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

logger = logging.getLogger("xmonitor.scraper.metrics")


@dataclass
class CycleMetrics:
    """In-memory accumulator for one monitor-cycle."""

    worker: str = "all"
    started_at: datetime = field(default_factory=lambda: datetime.now(tz=timezone.utc))
    finished_at: datetime | None = None
    tweets_fetched: int = 0
    profiles_fetched: int = 0
    changes_detected: int = 0
    failures: int = 0
    driver_restarts: int = 0
    # Count of each ScrapeOutcome string seen during the cycle. Kept as a
    # plain dict so callers can increment without importing ScrapeOutcome
    # into this module (avoid a circular dep with src/scraper/models.py).
    outcome_counts: dict[str, int] = field(default_factory=dict)
    # Row-level batch statistics captured from the MySQL writer. These
    # are the "data-quality" side of reliability: how many rows actually
    # landed, how many were rejected by Pydantic validation.
    rows_inserted: int = 0
    rows_updated: int = 0
    rows_rejected: int = 0
    identity_queued: int = 0
    identity_queue_failures: int = 0
    notes: str = ""

    def record_batch(self, inserted: int = 0, updated: int = 0, rejected: int = 0) -> None:
        self.rows_inserted += max(0, inserted)
        self.rows_updated += max(0, updated)
        self.rows_rejected += max(0, rejected)

    def record_tweets(self, n: int) -> None:
        self.tweets_fetched += max(0, n)

    def record_profiles(self, n: int) -> None:
        self.profiles_fetched += max(0, n)

    def record_identity_queue(self, successes: int = 0, failures: int = 0) -> None:
        self.identity_queued += max(0, successes)
        self.identity_queue_failures += max(0, failures)

    def record_changes(self, n: int) -> None:
        self.changes_detected += max(0, n)

    def record_failure(self, reason: str | None = None) -> None:
        self.failures += 1
        if reason:
            self.notes = (self.notes + " | " if self.notes else "") + reason[:200]

    def record_driver_restart(self) -> None:
        self.driver_restarts += 1

    def record_outcome(self, outcome: Any) -> None:
        """Increment the counter for ``outcome``.

        ``outcome`` may be a :class:`ScrapeOutcome` member or a plain
        string. ``SUCCESS`` / ``NO_NEW_CONTENT`` do **not** count as
        failures. Anything else is also appended to ``notes`` once per
        cycle so operators can see the first offending subject.
        """
        key = getattr(outcome, "value", None) or str(outcome)
        if not key:
            return
        self.outcome_counts[key] = self.outcome_counts.get(key, 0) + 1

    def to_row(self) -> dict[str, Any]:
        finished = self.finished_at or datetime.now(tz=timezone.utc)
        # Merge outcome_counts into notes for the plain-text fallback so
        # operators reading the table directly can see the distribution.
        extra = ""
        if self.outcome_counts:
            tail = " ".join(f"{k}={v}" for k, v in sorted(self.outcome_counts.items()))
            extra = (" | outcomes: " + tail) if self.notes else ("outcomes: " + tail)
        full_notes = (self.notes + extra)[:1000] or None
        return {
            "worker": self.worker,
            "started_at": self.started_at,
            "finished_at": finished,
            "duration_s": max(0.0, (finished - self.started_at).total_seconds()),
            "tweets_fetched": self.tweets_fetched,
            "profiles_fetched": self.profiles_fetched,
            "changes_detected": self.changes_detected,
            "failures": self.failures,
            "driver_restarts": self.driver_restarts,
            "rows_inserted": self.rows_inserted,
            "rows_updated": self.rows_updated,
            "rows_rejected": self.rows_rejected,
            "identity_queued": self.identity_queued,
            "identity_queue_failures": self.identity_queue_failures,
            "notes": full_notes,
        }


def _table_name(suffix: str) -> str:
    return f"scraper_metrics_{suffix}"


def ensure_table(engine, suffix: str) -> None:
    try:
        tbl = _table_name(suffix)
        with engine.begin() as conn:
            conn.execute(text(
                f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
                f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                f"  worker VARCHAR(32) NOT NULL DEFAULT 'all',"
                f"  started_at DATETIME NOT NULL,"
                f"  finished_at DATETIME NOT NULL,"
                f"  duration_s DOUBLE NOT NULL,"
                f"  tweets_fetched INT NOT NULL DEFAULT 0,"
                f"  profiles_fetched INT NOT NULL DEFAULT 0,"
                f"  changes_detected INT NOT NULL DEFAULT 0,"
                f"  failures INT NOT NULL DEFAULT 0,"
                f"  driver_restarts INT NOT NULL DEFAULT 0,"
                f"  rows_inserted INT NOT NULL DEFAULT 0,"
                f"  rows_updated INT NOT NULL DEFAULT 0,"
                f"  rows_rejected INT NOT NULL DEFAULT 0,"
                f"  identity_queued INT NOT NULL DEFAULT 0,"
                f"  identity_queue_failures INT NOT NULL DEFAULT 0,"
                f"  notes TEXT,"
                f"  INDEX idx_started (started_at),"
                f"  INDEX idx_worker_started (worker, started_at)"
                f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ))
            # Idempotent migration for older installations where the
            # table was created before the row-count columns existed.
            for col, ddl in (
                ("worker", "VARCHAR(32) NOT NULL DEFAULT 'all'"),
                ("rows_inserted", "INT NOT NULL DEFAULT 0"),
                ("rows_updated", "INT NOT NULL DEFAULT 0"),
                ("rows_rejected", "INT NOT NULL DEFAULT 0"),
                ("identity_queued", "INT NOT NULL DEFAULT 0"),
                ("identity_queue_failures", "INT NOT NULL DEFAULT 0"),
            ):
                try:
                    conn.execute(text(
                        f"ALTER TABLE `{tbl}` ADD COLUMN `{col}` {ddl}"
                    ))
                except Exception:
                    # Column likely exists already; this path is
                    # intentionally quiet.
                    pass
            try:
                conn.execute(text(
                    f"ALTER TABLE `{tbl}` ADD INDEX idx_worker_started (`worker`, `started_at`)"
                ))
            except Exception:
                pass
    except Exception:
        logger.warning("Could not create scraper_metrics table; metrics disabled", exc_info=True)


def write_cycle(engine, suffix: str, metrics: CycleMetrics) -> None:
    try:
        row = metrics.to_row()
        tbl = _table_name(suffix)
        with engine.begin() as conn:
            conn.execute(
                text(
                    f"INSERT INTO `{tbl}` "
                    f"(worker, started_at, finished_at, duration_s, tweets_fetched, "
                    f" profiles_fetched, changes_detected, failures, "
                    f" driver_restarts, rows_inserted, rows_updated, "
                    f" rows_rejected, identity_queued, identity_queue_failures, notes) "
                    f"VALUES (:worker, :started_at, :finished_at, :duration_s, "
                    f":tweets_fetched, :profiles_fetched, :changes_detected, "
                    f":failures, :driver_restarts, :rows_inserted, "
                    f":rows_updated, :rows_rejected, :identity_queued, "
                    f":identity_queue_failures, :notes)"
                ),
                row,
            )
    except Exception:
        logger.warning("Failed to write scraper metrics row", exc_info=True)


@contextmanager
def track_cycle(engine=None, suffix: str = "live"):
    """Context manager wrapping a monitor cycle.

    Usage:
        with track_cycle(engine, suffix) as m:
            m.record_tweets(fetched)
            ...
    """
    metrics = CycleMetrics()
    try:
        yield metrics
    except Exception as exc:
        metrics.record_failure(f"{type(exc).__name__}: {exc}")
        raise
    finally:
        metrics.finished_at = datetime.now(tz=timezone.utc)
        if engine is not None:
            write_cycle(engine, suffix, metrics)
