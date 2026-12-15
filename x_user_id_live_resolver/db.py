"""Durable MySQL queue for live X user-ID resolution."""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Iterable

if TYPE_CHECKING:
    from sqlalchemy.engine import Connection, Engine

from .handles import normalize_handle

_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_]+$")
SOURCES = {"user_post", "hashtag_post", "profile"}


def table_names(suffix: str = "live") -> tuple[str, str]:
    suffix = suffix or "live"
    if not _SUFFIX_RE.fullmatch(suffix):
        raise ValueError("table suffix must contain only letters, digits, or underscores")
    return f"identity_ingest_queue_{suffix}", f"identity_observations_{suffix}"


def upgrade_schema(conn: "Connection", suffix: str = "live") -> None:
    """Create or upgrade the queue tables using idempotent MySQL DDL."""

    queue, observations = table_names(suffix)
    conn.execute(_sql(f"""
        CREATE TABLE IF NOT EXISTS `{queue}` (
          `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
          `source` VARCHAR(32) NOT NULL,
          `username` VARCHAR(15) NOT NULL,
          `payload_json` JSON NOT NULL,
          `collected_at` DATETIME NOT NULL,
          `status` VARCHAR(20) NOT NULL DEFAULT 'pending_lookup',
          `lookup_attempts` INT NOT NULL DEFAULT 0,
          `insert_attempts` INT NOT NULL DEFAULT 0,
          `lookup_started_at` DATETIME NULL,
          `next_lookup_at` DATETIME NULL,
          `insert_started_at` DATETIME NULL,
          `x_user_id` VARCHAR(32) NULL,
          `x_user_id_status` VARCHAR(16) NULL,
          `x_resolved_username` VARCHAR(15) NULL,
          `x_user_id_checked_at` DATETIME NULL,
          `lookup_error` TEXT NULL,
          `insert_error` TEXT NULL,
          `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
          `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
          `finished_at` DATETIME NULL,
          INDEX `idx_identity_queue_status_created` (`status`, `created_at`),
          INDEX `idx_identity_queue_lookup_due` (`status`, `next_lookup_at`, `created_at`),
          INDEX `idx_identity_queue_username_created` (`username`, `created_at`),
          INDEX `idx_identity_queue_user_id` (`x_user_id`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
    """))
    conn.execute(_sql(f"""
        CREATE TABLE IF NOT EXISTS `{observations}` (
          `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
          `queue_id` BIGINT NOT NULL,
          `requested_username` VARCHAR(15) NOT NULL,
          `current_username` VARCHAR(15) NULL,
          `x_user_id` VARCHAR(32) NULL,
          `status` VARCHAR(16) NOT NULL,
          `source` VARCHAR(32) NOT NULL,
          `collected_at` DATETIME NOT NULL,
          `checked_at` DATETIME NOT NULL,
          `error` TEXT NULL,
          INDEX `idx_identity_obs_queue` (`queue_id`),
          INDEX `idx_identity_obs_requested_checked` (`requested_username`, `checked_at`),
          INDEX `idx_identity_obs_user_id_checked` (`x_user_id`, `checked_at`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
    """))

    # Upgrade the original observation-only resolver tables when present.
    for name, ddl in (
        ("collected_at", "DATETIME NULL"),
        ("lookup_attempts", "INT NOT NULL DEFAULT 0"),
        ("insert_attempts", "INT NOT NULL DEFAULT 0"),
        ("lookup_started_at", "DATETIME NULL"),
        ("next_lookup_at", "DATETIME NULL"),
        ("insert_started_at", "DATETIME NULL"),
        ("x_user_id", "VARCHAR(32) NULL"),
        ("x_user_id_status", "VARCHAR(16) NULL"),
        ("x_resolved_username", "VARCHAR(15) NULL"),
        ("x_user_id_checked_at", "DATETIME NULL"),
        ("lookup_error", "TEXT NULL"),
        ("insert_error", "TEXT NULL"),
        ("updated_at", "DATETIME NULL"),
    ):
        _ensure_column(conn, queue, name, ddl)
    for name, ddl in (
        ("collected_at", "DATETIME NULL"),
        ("checked_at", "DATETIME NULL"),
    ):
        _ensure_column(conn, observations, name, ddl)

    conn.execute(_sql(
        f"UPDATE `{queue}` SET collected_at=COALESCE(collected_at, created_at), "
        "updated_at=COALESCE(updated_at, created_at)"
    ))
    conn.execute(_sql(
        f"UPDATE `{queue}` SET status=CASE status "
        "WHEN 'pending' THEN 'pending_lookup' "
        "WHEN 'running' THEN 'pending_lookup' "
        "WHEN 'failed' THEN 'lookup_failed' "
        "ELSE status END"
    ))
    conn.execute(_sql(
        f"UPDATE `{queue}` SET status='pending_lookup', "
        "next_lookup_at=COALESCE(next_lookup_at, UTC_TIMESTAMP()), finished_at=NULL "
        "WHERE status='lookup_failed'"
    ))
    if _column_exists(conn, queue, "resolved_payload_json"):
        # Match legacy rows before importing their attempts. Bypassed rows already have lookup_attempts.
        conn.execute(_sql(
            f"UPDATE `{queue}` SET "
            "x_user_id=NULLIF(JSON_UNQUOTE(JSON_EXTRACT(resolved_payload_json, '$.x_user_id')), 'null'), "
            "x_user_id_status=JSON_UNQUOTE(JSON_EXTRACT(resolved_payload_json, '$.x_user_id_status')), "
            "x_resolved_username=NULLIF(JSON_UNQUOTE(JSON_EXTRACT(resolved_payload_json, '$.current_username')), 'null'), "
            "x_user_id_checked_at=COALESCE(finished_at, updated_at, created_at), "
            "status='pending_insert', finished_at=NULL "
            "WHERE status='done' AND x_user_id_status IS NULL AND lookup_attempts=0 "
            "AND resolved_payload_json IS NOT NULL "
            "AND JSON_UNQUOTE(JSON_EXTRACT(resolved_payload_json, '$.x_user_id_status')) "
            "IN ('resolved', 'not_found')"
        ))
        conn.execute(_sql(
            f"UPDATE `{queue}` SET status='lookup_failed', "
            "lookup_error=COALESCE(lookup_error, 'Legacy done row has no terminal lookup payload') "
            "WHERE status='done' AND x_user_id_status IS NULL AND lookup_attempts=0"
        ))
    if _column_exists(conn, queue, "attempts"):
        conn.execute(_sql(
            f"UPDATE `{queue}` SET lookup_attempts=GREATEST(lookup_attempts, attempts), "
            "lookup_started_at=COALESCE(lookup_started_at, started_at), "
            "lookup_error=COALESCE(lookup_error, last_error)"
        ))
    if _column_exists(conn, observations, "observed_at"):
        conn.execute(_sql(
            f"UPDATE `{observations}` SET collected_at=COALESCE(collected_at, observed_at), "
            "checked_at=COALESCE(checked_at, resolved_at)"
        ))
    _ensure_index(conn, queue, "idx_identity_queue_status_created", "`status`, `created_at`")
    _ensure_index(
        conn,
        queue,
        "idx_identity_queue_lookup_due",
        "`status`, `next_lookup_at`, `created_at`",
    )
    _ensure_index(conn, queue, "idx_identity_queue_username_created", "`username`, `created_at`")
    _ensure_index(conn, queue, "idx_identity_queue_user_id", "`x_user_id`")
    _ensure_index(conn, observations, "idx_identity_obs_queue", "`queue_id`")
    _ensure_index(
        conn,
        observations,
        "idx_identity_obs_requested_checked",
        "`requested_username`, `checked_at`",
    )
    _ensure_index(
        conn,
        observations,
        "idx_identity_obs_user_id_checked",
        "`x_user_id`, `checked_at`",
    )


def ensure_tables(engine: "Engine", suffix: str = "live") -> None:
    with engine.begin() as conn:
        upgrade_schema(conn, suffix)


def enqueue_many(
    engine: "Engine",
    jobs: Iterable[dict[str, Any]],
    *,
    suffix: str = "live",
) -> list[int]:
    """Insert one queue row per collected record in a single transaction."""

    queue, _ = table_names(suffix)
    prepared = []
    for job in jobs:
        source = str(job.get("source") or "")
        if source not in SOURCES:
            raise ValueError(f"unsupported identity source: {source!r}")
        prepared.append({
            "source": source,
            "username": normalize_handle(str(job.get("username") or "")),
            "payload": json.dumps(job.get("payload") or {}, ensure_ascii=False, default=str),
            "collected_at": _as_datetime(job.get("collected_at")),
        })
    if not prepared:
        return []

    ids: list[int] = []
    with engine.begin() as conn:
        for row in prepared:
            result = conn.execute(
                _sql(
                    f"INSERT INTO `{queue}` "
                    "(`source`, `username`, `payload_json`, `collected_at`) "
                    "VALUES (:source, :username, :payload, :collected_at)"
                ),
                row,
            )
            ids.append(int(result.lastrowid))
    return ids


def claim_next_lookup(
    engine: "Engine", suffix: str = "live", include_deferred: bool = False
) -> dict[str, Any] | None:
    due = "next_lookup_at IS NULL OR next_lookup_at <= UTC_TIMESTAMP()"
    if include_deferred:
        due += " OR insert_error IS NULL"
    return _claim(
        engine,
        suffix,
        pending="pending_lookup",
        running="lookup_running",
        attempts="lookup_attempts",
        started="lookup_started_at",
        due=due,
    )


def claim_next_insert(engine: "Engine", suffix: str = "live") -> dict[str, Any] | None:
    return _claim(
        engine,
        suffix,
        pending="pending_insert",
        running="insert_running",
        attempts="insert_attempts",
        started="insert_started_at",
    )


def complete_resolved(
    engine: "Engine", job: dict[str, Any], result: Any, suffix: str = "live"
) -> None:
    user_id = str(result.user_id)
    if not user_id.isdigit():
        raise ValueError("resolved X user ID must contain only digits")
    _complete_lookup(
        engine,
        job,
        suffix,
        status="resolved",
        current_username=normalize_handle(result.current_handle),
        x_user_id=user_id,
        error=None,
    )


def complete_not_found(
    engine: "Engine", job: dict[str, Any], error: str, suffix: str = "live"
) -> None:
    _complete_lookup(
        engine,
        job,
        suffix,
        status="not_found",
        current_username=None,
        x_user_id=None,
        error=error,
    )


def fail_lookup(
    engine: "Engine",
    job: dict[str, Any],
    error: str,
    *,
    suffix: str = "live",
) -> None:
    queue, _ = table_names(suffix)
    retry_at = datetime.now(timezone.utc).replace(tzinfo=None) + lookup_retry_delay(
        int(job["lookup_attempts"])
    )
    with engine.begin() as conn:
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_lookup', lookup_error=:error, "
                "lookup_started_at=NULL, next_lookup_at=:retry_at, finished_at=NULL "
                "WHERE id=:id AND status='lookup_running'"
            ),
            {
                "id": job["id"],
                "retry_at": retry_at,
                "error": error[:2000],
            },
        )


def lookup_retry_delay(failure_number: int) -> timedelta:
    if failure_number <= 1:
        return timedelta(minutes=15)
    if failure_number == 2:
        return timedelta(hours=1)
    return timedelta(hours=24)


def fail_insert(
    engine: "Engine", job: dict[str, Any], error: str, suffix: str = "live"
) -> None:
    queue, _ = table_names(suffix)
    with engine.begin() as conn:
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_insert', insert_error=:error, "
                "insert_started_at=NULL WHERE id=:id AND status='insert_running'"
            ),
            {"id": job["id"], "error": error[:2000]},
        )


def complete_insert(engine: "Engine", job_id: int, suffix: str = "live") -> None:
    queue, _ = table_names(suffix)
    with engine.begin() as conn:
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='done', insert_error=NULL, "
                "finished_at=CURRENT_TIMESTAMP WHERE id=:id AND status='insert_running'"
            ),
            {"id": job_id},
        )


def complete_bypass(engine: "Engine", job_id: int, suffix: str = "live") -> None:
    """Finish a queued insert without claiming that identity was resolved."""

    queue, _ = table_names(suffix)
    with engine.begin() as conn:
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='done', lookup_error=NULL, insert_error=NULL, "
                "lookup_started_at=NULL, next_lookup_at=NULL, finished_at=CURRENT_TIMESTAMP "
                "WHERE id=:id AND status='lookup_running'"
            ),
            {"id": job_id},
        )


def fail_bypass(
    engine: "Engine", job_id: int, error: str, suffix: str = "live"
) -> None:
    queue, _ = table_names(suffix)
    retry_at = datetime.now(timezone.utc).replace(tzinfo=None) + lookup_retry_delay(1)
    with engine.begin() as conn:
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_lookup', insert_error=:error, "
                "lookup_started_at=NULL, next_lookup_at=:retry_at "
                "WHERE id=:id AND status='lookup_running'"
            ),
            {"id": job_id, "retry_at": retry_at, "error": error[:2000]},
        )


def final_payload(job: dict[str, Any]) -> dict[str, Any]:
    payload = dict(job["payload_json"])
    payload.update({
        "x_user_id": job.get("x_user_id"),
        "x_user_id_status": job.get("x_user_id_status"),
        "x_resolved_username": job.get("x_resolved_username"),
        "x_user_id_checked_at": job.get("x_user_id_checked_at"),
        "identity_queue_id": job["id"],
    })
    return payload


def recover_stale(
    engine: "Engine", suffix: str = "live", *, older_than_seconds: int = 900
) -> int:
    queue, _ = table_names(suffix)
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=older_than_seconds)
    with engine.begin() as conn:
        lookup = conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_lookup', lookup_started_at=NULL "
                "WHERE status='lookup_running' AND lookup_started_at < :cutoff"
            ),
            {"cutoff": cutoff},
        )
        insert = conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_insert', insert_started_at=NULL "
                "WHERE status='insert_running' AND insert_started_at < :cutoff"
            ),
            {"cutoff": cutoff},
        )
    return int(lookup.rowcount or 0) + int(insert.rowcount or 0)


def done_queue_ids(
    engine: "Engine", queue_ids: Iterable[int], suffix: str = "live"
) -> set[int]:
    queue, _ = table_names(suffix)
    ids = sorted({int(value) for value in queue_ids})
    if not ids:
        return set()
    placeholders = ", ".join(f":id_{i}" for i in range(len(ids)))
    params = {f"id_{i}": value for i, value in enumerate(ids)}
    with engine.connect() as conn:
        rows = conn.execute(
            _sql(f"SELECT id FROM `{queue}` WHERE status='done' AND id IN ({placeholders})"),
            params,
        ).scalars().all()
    return {int(value) for value in rows}


def health(engine: "Engine", suffix: str = "live") -> dict[str, Any]:
    queue, _ = table_names(suffix)
    with engine.connect() as conn:
        row = conn.execute(_sql(f"""
            SELECT
              COALESCE(SUM(status IN ('pending_lookup', 'lookup_running')), 0) AS pending_lookup,
              COALESCE(SUM(status='pending_lookup' AND next_lookup_at > UTC_TIMESTAMP()), 0)
                AS deferred_lookup,
              MIN(CASE WHEN status='lookup_running' OR (status='pending_lookup' AND
                (next_lookup_at IS NULL OR next_lookup_at <= UTC_TIMESTAMP()))
                THEN collected_at END)
                AS oldest_pending_lookup_at,
              TIMESTAMPDIFF(SECOND,
                MIN(CASE WHEN status='lookup_running' OR (status='pending_lookup' AND
                  (next_lookup_at IS NULL OR next_lookup_at <= UTC_TIMESTAMP()))
                  THEN collected_at END),
                UTC_TIMESTAMP()) AS oldest_pending_lookup_age_seconds,
              COALESCE(SUM(status IN ('pending_insert', 'insert_running')), 0) AS pending_insert,
              MIN(CASE WHEN status IN ('pending_insert', 'insert_running') THEN collected_at END)
                AS oldest_pending_insert_at,
              TIMESTAMPDIFF(SECOND,
                MIN(CASE WHEN status IN ('pending_insert', 'insert_running') THEN collected_at END),
                UTC_TIMESTAMP()) AS oldest_pending_insert_age_seconds,
              COALESCE(SUM(status='lookup_failed'), 0) AS lookup_failures,
              COALESCE(SUM(insert_error IS NOT NULL), 0) AS insertion_failures,
              COALESCE(SUM(x_user_id_status='resolved'), 0) AS resolved,
              COALESCE(SUM(x_user_id_status='not_found'), 0) AS not_found,
              MAX(CASE WHEN status='done' THEN finished_at END) AS last_completed_at,
              AVG(TIMESTAMPDIFF(SECOND, collected_at, x_user_id_checked_at))
                AS average_lookup_latency_seconds,
              MAX(TIMESTAMPDIFF(SECOND, collected_at, x_user_id_checked_at))
                AS maximum_lookup_latency_seconds
            FROM `{queue}`
        """)).mappings().one()
    return dict(row)


def _claim(
    engine: "Engine",
    suffix: str,
    *,
    pending: str,
    running: str,
    attempts: str,
    started: str,
    due: str | None = None,
) -> dict[str, Any] | None:
    queue, _ = table_names(suffix)
    due_clause = f" AND ({due})" if due else ""
    with engine.begin() as conn:
        row = conn.execute(
            _sql(
                f"SELECT * FROM `{queue}` WHERE status=:pending{due_clause} "
                "ORDER BY (source='profile') DESC, collected_at, id LIMIT 1 FOR UPDATE SKIP LOCKED"
            ),
            {"pending": pending},
        ).mappings().first()
        if row is None:
            return None
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status=:running, `{attempts}`=`{attempts}`+1, "
                f"`{started}`=CURRENT_TIMESTAMP WHERE id=:id AND status=:pending"
            ),
            {"id": row["id"], "pending": pending, "running": running},
        )
    job = dict(row)
    job["status"] = running
    job[attempts] = int(job.get(attempts) or 0) + 1
    job["payload_json"] = _json(job["payload_json"])
    return job


def _complete_lookup(
    engine: "Engine",
    job: dict[str, Any],
    suffix: str,
    *,
    status: str,
    current_username: str | None,
    x_user_id: str | None,
    error: str | None,
) -> None:
    if (status == "resolved") != (x_user_id is not None):
        raise ValueError("resolved requires an ID and not_found requires a null ID")
    queue, observations = table_names(suffix)
    checked_at = datetime.now(timezone.utc).replace(tzinfo=None)
    params = {
        "id": job["id"],
        "username": job["username"],
        "current_username": current_username,
        "x_user_id": x_user_id,
        "status": status,
        "source": job["source"],
        "collected_at": job["collected_at"],
        "checked_at": checked_at,
        "error": error[:2000] if error else None,
    }
    with engine.begin() as conn:
        current = conn.execute(
            _sql(f"SELECT status FROM `{queue}` WHERE id=:id FOR UPDATE"),
            {"id": job["id"]},
        ).scalar()
        if current != "lookup_running":
            raise RuntimeError(f"queue job {job['id']} is {current!r}, expected 'lookup_running'")
        conn.execute(
            _sql(
                f"INSERT INTO `{observations}` "
                "(queue_id, requested_username, current_username, x_user_id, status, source, "
                "collected_at, checked_at, error) VALUES "
                "(:id, :username, :current_username, :x_user_id, :status, :source, "
                ":collected_at, :checked_at, :error)"
            ),
            params,
        )
        conn.execute(
            _sql(
                f"UPDATE `{queue}` SET status='pending_insert', x_user_id=:x_user_id, "
                "x_user_id_status=:status, x_resolved_username=:current_username, "
                "x_user_id_checked_at=:checked_at, lookup_error=:error, lookup_started_at=NULL, "
                "next_lookup_at=NULL WHERE id=:id AND status='lookup_running'"
            ),
            params,
        )


def _ensure_column(conn: "Connection", table: str, column: str, ddl: str) -> None:
    if not _column_exists(conn, table, column):
        conn.execute(_sql(f"ALTER TABLE `{table}` ADD COLUMN `{column}` {ddl}"))


def _column_exists(conn: "Connection", table: str, column: str) -> bool:
    return conn.execute(
        _sql(
            "SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() "
            "AND table_name=:table AND column_name=:column"
        ),
        {"table": table, "column": column},
    ).first() is not None


def _ensure_index(conn: "Connection", table: str, index: str, columns: str) -> None:
    exists = conn.execute(
        _sql(
            "SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() "
            "AND table_name=:table AND index_name=:index"
        ),
        {"table": table, "index": index},
    ).first()
    if not exists:
        conn.execute(_sql(f"CREATE INDEX `{index}` ON `{table}` ({columns})"))


def _as_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).replace(tzinfo=None) if value.tzinfo else value
    if value:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc).replace(tzinfo=None) if parsed.tzinfo else parsed
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _json(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8")
    return json.loads(value or "{}")


def _sql(statement: str):
    from sqlalchemy import text

    return text(statement)
