"""Persistent daily scheduling for profile snapshots."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Iterable, Sequence

from sqlalchemy import text

from x_user_id_live_resolver.handles import InvalidHandleError, normalize_handle


_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_]+$")
DAILY_INTERVAL = timedelta(hours=24)
COVERAGE_WINDOW = timedelta(hours=20)
PENDING_TIMEOUT = timedelta(hours=1)


def table_name(suffix: str = "live") -> str:
    suffix = suffix or "live"
    if not _SUFFIX_RE.fullmatch(suffix):
        raise ValueError("table suffix must contain only letters, digits, or underscores")
    return f"user_monitor_schedule_{suffix}"


def daily_discovery_sql(suffix: str) -> str:
    return f"""
        SELECT LOWER(TRIM(username)) AS username, DATE(publication_date) AS post_day
        FROM `tweets_hashtags_posts_{suffix}`
        WHERE username IS NOT NULL AND TRIM(username) != ''
        GROUP BY LOWER(TRIM(username)), DATE(publication_date)
        HAVING COUNT(*) >= :min_daily_posts
    """


def create_table_sql(suffix: str = "live") -> str:
    table = table_name(suffix)
    return f"""
        CREATE TABLE IF NOT EXISTS `{table}` (
          `id` BIGINT AUTO_INCREMENT PRIMARY KEY,
          `username` VARCHAR(15) NOT NULL,
          `x_user_id` VARCHAR(32) NULL,
          `eligible` TINYINT(1) NOT NULL DEFAULT 1,
          `status` VARCHAR(16) NOT NULL DEFAULT 'pending',
          `scheduled_for_at` DATETIME NULL,
          `next_attempt_at` DATETIME NULL,
          `last_attempt_at` DATETIME NULL,
          `last_profile_success_at` DATETIME NULL,
          `last_post_success_at` DATETIME NULL,
          `last_profile_outcome` VARCHAR(32) NULL,
          `last_post_outcome` VARCHAR(32) NULL,
          `last_profile_error` TEXT NULL,
          `last_post_error` TEXT NULL,
          `consecutive_failures` INT NOT NULL DEFAULT 0,
          `last_error` TEXT NULL,
          `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
          `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
          UNIQUE KEY `uq_user_monitor_username` (`username`),
          UNIQUE KEY `uq_user_monitor_x_user_id` (`x_user_id`),
          INDEX `idx_user_monitor_due` (`eligible`, `next_attempt_at`),
          INDEX `idx_user_monitor_profile_success` (`last_profile_success_at`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
    """


def ensure_table(engine, suffix: str = "live") -> None:
    with engine.begin() as conn:
        conn.execute(text(create_table_sql(suffix)))
        ensure_scheduled_for_column(conn, suffix)
        ensure_outcome_columns(conn, suffix)


def ensure_scheduled_for_column(conn, suffix: str = "live") -> None:
    table = table_name(suffix)
    exists = conn.execute(text(
        "SELECT 1 FROM information_schema.columns "
        "WHERE table_schema=DATABASE() AND table_name=:table "
        "AND column_name='scheduled_for_at'"
    ), {"table": table}).first()
    if not exists:
        conn.execute(text(
            f"ALTER TABLE `{table}` ADD COLUMN `scheduled_for_at` DATETIME NULL "
            "AFTER `status`"
        ))


def ensure_outcome_columns(conn, suffix: str = "live") -> None:
    table = table_name(suffix)
    rows = conn.execute(text(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=DATABASE() AND table_name=:table "
        "AND column_name IN ("
        "'last_profile_outcome', 'last_post_outcome', "
        "'last_profile_error', 'last_post_error')"
    ), {"table": table}).fetchall()
    existing = {str(row[0]) for row in rows}
    if "last_profile_outcome" not in existing:
        conn.execute(text(
            f"ALTER TABLE `{table}` ADD COLUMN `last_profile_outcome` "
            "VARCHAR(32) NULL AFTER `last_post_success_at`"
        ))
    if "last_post_outcome" not in existing:
        conn.execute(text(
            f"ALTER TABLE `{table}` ADD COLUMN `last_post_outcome` "
            "VARCHAR(32) NULL AFTER `last_profile_outcome`"
        ))
    if "last_profile_error" not in existing:
        conn.execute(text(
            f"ALTER TABLE `{table}` ADD COLUMN `last_profile_error` "
            "TEXT NULL AFTER `last_post_outcome`"
        ))
    if "last_post_error" not in existing:
        conn.execute(text(
            f"ALTER TABLE `{table}` ADD COLUMN `last_post_error` "
            "TEXT NULL AFTER `last_profile_error`"
        ))


def normalize_targets(values: Iterable[str], logger=None) -> list[str]:
    targets: dict[str, str] = {}
    for value in values:
        try:
            username = normalize_handle(str(value))
        except InvalidHandleError:
            if logger:
                logger.warning("Ignoring invalid profile target %r", value)
            continue
        targets.setdefault(username.lower(), username)
    return list(targets.values())


def batch_size(
    eligible: int,
    monitor_interval_seconds: int,
    elapsed_seconds: float | None = None,
) -> int:
    if eligible <= 0:
        return 0
    configured_interval = max(30, monitor_interval_seconds)
    observed_interval = max(
        30,
        configured_interval if elapsed_seconds is None else elapsed_seconds,
    )
    # ponytail: cap catch-up at two cycles; use a dedicated worker if throughput needs more.
    effective_interval = min(observed_interval, configured_interval * 2)
    cycles = max(1, int(COVERAGE_WINDOW.total_seconds() / effective_interval))
    return min(eligible, max(1, (eligible + cycles - 1) // cycles))


def sync_targets(engine, suffix: str, usernames: Sequence[str]) -> int:
    """Make the configured/discovered target union the current eligible cohort."""

    table = table_name(suffix)
    observations = f"identity_observations_{suffix or 'live'}"
    identity_by_handle: dict[str, tuple[str, str]] = {}
    with engine.connect() as conn:
        try:
            rows = conn.execute(text(f"""
                SELECT o.requested_username, o.current_username, o.x_user_id
                FROM `{observations}` o
                INNER JOIN (
                  SELECT LOWER(requested_username) AS requested_key, MAX(id) AS max_id
                  FROM `{observations}`
                  WHERE status='resolved' AND x_user_id IS NOT NULL
                  GROUP BY LOWER(requested_username)
                ) latest ON o.id=latest.max_id
            """)).fetchall()
        except Exception:
            rows = []
    for requested, current, x_user_id in rows:
        try:
            requested_handle = normalize_handle(str(requested))
            current_handle = normalize_handle(str(current or requested))
        except InvalidHandleError:
            continue
        resolved = (current_handle, str(x_user_id))
        identity_by_handle[requested_handle.lower()] = resolved
        identity_by_handle[current_handle.lower()] = resolved

    records_by_identity: dict[str, dict[str, str | None]] = {}
    for username in normalize_targets(usernames):
        resolved = identity_by_handle.get(username.lower())
        current, x_user_id = resolved if resolved else (username, None)
        key = f"id:{x_user_id}" if x_user_id else f"name:{current.lower()}"
        records_by_identity[key] = {"username": current, "x_user_id": x_user_id}
    records = list(records_by_identity.values())

    with engine.begin() as conn:
        conn.execute(text(f"UPDATE `{table}` SET eligible=0 WHERE eligible=1"))
        if records:
            conn.execute(text(f"""
                INSERT INTO `{table}` (username, x_user_id, eligible, status)
                VALUES (:username, :x_user_id, 1, 'pending')
                ON DUPLICATE KEY UPDATE
                  username=VALUES(username),
                  x_user_id=COALESCE(VALUES(x_user_id), x_user_id),
                  status=IF(status='inactive', 'pending', status),
                  eligible=1
            """), records)
        conn.execute(text(f"UPDATE `{table}` SET status='inactive' WHERE eligible=0"))
    return len(records)


def eligible_count(engine, suffix: str) -> int:
    with engine.connect() as conn:
        return int(conn.execute(text(
            f"SELECT COUNT(*) FROM `{table_name(suffix)}` WHERE eligible=1"
        )).scalar() or 0)


def claim_due(engine, suffix: str, limit: int, now: datetime | None = None) -> list[str]:
    """Lease oldest-due accounts without counting them as browser attempts."""

    if limit <= 0:
        return []
    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.begin() as conn:
        rows = conn.execute(text(f"""
            SELECT id, username
            FROM `{table}`
            WHERE eligible=1 AND (next_attempt_at IS NULL OR next_attempt_at <= :now)
            ORDER BY COALESCE(last_profile_success_at, last_attempt_at, created_at), id
            LIMIT :limit
            FOR UPDATE SKIP LOCKED
        """), {
            "now": now,
            "limit": int(limit),
        }).mappings().all()
        if rows:
            params = {f"id_{index}": int(row["id"]) for index, row in enumerate(rows)}
            ids = ", ".join(f":id_{index}" for index in range(len(rows)))
            conn.execute(text(f"""
                UPDATE `{table}`
                SET scheduled_for_at=COALESCE(scheduled_for_at, next_attempt_at, :now),
                    status='running', next_attempt_at=:retry_at
                WHERE id IN ({ids})
            """), {**params, "now": now, "retry_at": now + PENDING_TIMEOUT})
    return [str(row["username"]) for row in rows]


def start_attempt(
    engine,
    suffix: str,
    username: str,
    now: datetime | None = None,
) -> None:
    """Record an attempt immediately before navigating to the account page."""

    try:
        username = normalize_handle(username)
    except InvalidHandleError:
        return
    with engine.begin() as conn:
        conn.execute(text(f"""
            UPDATE `{table_name(suffix)}`
            SET last_attempt_at=:now
            WHERE eligible=1 AND status='running' AND LOWER(username)=:username
        """), {
            "now": _naive_utc(now),
            "username": username.lower(),
        })


def retry_delay(failure_number: int) -> timedelta:
    if failure_number <= 1:
        return timedelta(minutes=15)
    if failure_number == 2:
        return timedelta(hours=1)
    return DAILY_INTERVAL


def unavailable_delay(failure_number: int) -> timedelta:
    if failure_number <= 1:
        return DAILY_INTERVAL
    if failure_number <= 3:
        return timedelta(days=7)
    return timedelta(days=30)


def complete_attempt(
    engine,
    suffix: str,
    username: str,
    *,
    profile_outcome: str,
    post_outcome: str,
    profile_ok: bool,
    post_ok: bool,
    now: datetime | None = None,
) -> None:
    """Persist component outcomes and advance the shared account schedule."""

    try:
        username = normalize_handle(username)
    except InvalidHandleError:
        return
    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.begin() as conn:
        row = conn.execute(text(f"""
            SELECT id, scheduled_for_at, consecutive_failures
            FROM `{table}`
            WHERE eligible=1 AND LOWER(username)=:username
            LIMIT 1
            FOR UPDATE
        """), {"username": username.lower()}).mappings().first()
        if not row:
            return

        params = {
            "id": int(row["id"]),
            "profile_outcome": str(profile_outcome)[:32],
            "post_outcome": str(post_outcome)[:32],
            "profile_error": None if profile_ok else str(profile_outcome)[:2000],
            "post_error": None if post_ok else str(post_outcome)[:2000],
            "post_success": now if post_ok and post_outcome != "disabled" else None,
        }
        page_failure = next(
            (
                outcome for outcome in (profile_outcome, post_outcome)
                if outcome in {
                    "rate_limited", "driver_crash", "network_error", "login_required",
                }
            ),
            None,
        )
        unavailable = (
            not profile_ok
            and profile_outcome == "no_new_content"
            and post_outcome == "not_attempted"
        )

        if page_failure or unavailable:
            failures = int(row["consecutive_failures"] or 0) + 1
            deferred = unavailable or page_failure == "login_required" or failures >= 3
            params.update({
                "status": "inaccessible" if unavailable else "deferred" if deferred else "retry",
                "failures": failures,
                "next_attempt": (
                    now + unavailable_delay(failures)
                    if unavailable else
                    next_daily_slot(row["scheduled_for_at"] or now, now)
                    if deferred else now + retry_delay(failures)
                ),
                "clear_slot": deferred,
                "error": "account_unavailable" if unavailable else page_failure,
            })
            conn.execute(text(f"""
                UPDATE `{table}`
                SET status=:status, consecutive_failures=:failures,
                    next_attempt_at=:next_attempt,
                    scheduled_for_at=CASE WHEN :clear_slot THEN NULL ELSE scheduled_for_at END,
                    last_error=:error,
                    last_profile_outcome=:profile_outcome,
                    last_post_outcome=:post_outcome,
                    last_profile_error=:profile_error,
                    last_post_error=:post_error,
                    last_post_success_at=COALESCE(:post_success, last_post_success_at)
                WHERE id=:id
            """), params)
            return

        params.update({
            "status": "active" if profile_ok and post_ok else "partial",
            "next_attempt": next_daily_slot(row["scheduled_for_at"] or now, now),
        })
        conn.execute(text(f"""
            UPDATE `{table}`
            SET status=:status, next_attempt_at=:next_attempt,
                scheduled_for_at=NULL, consecutive_failures=0, last_error=NULL,
                last_profile_outcome=:profile_outcome,
                last_post_outcome=:post_outcome,
                last_profile_error=:profile_error,
                last_post_error=:post_error,
                last_post_success_at=COALESCE(:post_success, last_post_success_at)
            WHERE id=:id
        """), params)


def mark_profile_success(
    engine,
    suffix: str,
    username: str,
    *,
    x_user_id: str | None = None,
    now: datetime | None = None,
) -> None:
    try:
        username = normalize_handle(username)
    except InvalidHandleError:
        return
    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.begin() as conn:
        row = conn.execute(text(f"""
            SELECT id
            FROM `{table}`
            WHERE eligible=1 AND (
              LOWER(username)=:username
              OR (:x_user_id IS NOT NULL AND x_user_id=:x_user_id)
            )
            ORDER BY (x_user_id=:x_user_id) DESC
            LIMIT 1
            FOR UPDATE
        """), {
            "username": username.lower(),
            "x_user_id": str(x_user_id) if x_user_id else None,
        }).mappings().first()
        if not row:
            return
        conn.execute(text(f"""
            UPDATE `{table}`
            SET x_user_id=COALESCE(:x_user_id, x_user_id),
                last_profile_success_at=:now, last_profile_outcome='success'
            WHERE id=:id
        """), {
            "id": int(row["id"]),
            "x_user_id": str(x_user_id) if x_user_id else None,
            "now": now,
        })


def next_daily_slot(scheduled_for: datetime, completed_at: datetime) -> datetime:
    """Return the first fixed-cadence daily slot after completion."""

    scheduled_for = _naive_utc(scheduled_for)
    completed_at = _naive_utc(completed_at)
    elapsed_days = max(0, int((completed_at - scheduled_for) // DAILY_INTERVAL))
    next_slot = scheduled_for + DAILY_INTERVAL * (elapsed_days + 1)
    return next_slot if next_slot > completed_at else next_slot + DAILY_INTERVAL


def coverage(engine, suffix: str, now: datetime | None = None) -> dict:
    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.connect() as conn:
        row = conn.execute(text(f"""
            SELECT
              COUNT(*) AS eligible,
              COALESCE(SUM(last_attempt_at >= :cutoff_24h), 0) AS attempted_24h,
              COALESCE(SUM(last_profile_success_at >= :cutoff_24h), 0) AS successful_24h,
              COALESCE(SUM(last_post_success_at >= :cutoff_24h), 0) AS post_successful_24h,
              COALESCE(SUM(last_profile_success_at IS NOT NULL
                AND last_profile_success_at < :cutoff_24h), 0) AS overdue,
              COALESCE(SUM(last_attempt_at IS NULL), 0) AS never_attempted,
              COALESCE(SUM(status='inaccessible'), 0) AS inaccessible,
              COALESCE(SUM(next_attempt_at IS NULL OR next_attempt_at <= :now), 0) AS backlog,
              COALESCE(SUM(last_attempt_at >= :cutoff_1h), 0) AS attempted_1h,
              COALESCE(SUM(last_profile_success_at >= :cutoff_1h), 0) AS successful_1h,
              MIN(last_profile_success_at) AS oldest_profile_success_at
            FROM `{table}` WHERE eligible=1
        """), {
            "now": now,
            "cutoff_24h": now - DAILY_INTERVAL,
            "cutoff_1h": now - timedelta(hours=1),
        }).mappings().one()
    oldest_success = row["oldest_profile_success_at"]
    data = {
        key: int(row[key] or 0)
        for key in row.keys()
        if key != "oldest_profile_success_at"
    }
    eligible = data["eligible"]
    actual_rate = float(data["successful_1h"])
    required_rate = round(eligible / COVERAGE_WINDOW.total_seconds() * 3600, 2)
    eta = (
        0.0 if not data["backlog"]
        else round(data["backlog"] / actual_rate, 2) if actual_rate
        else None
    )
    estimated_pass_hours = (
        0.0 if not eligible else round(eligible / actual_rate, 2) if actual_rate else None
    )
    oldest_success = _naive_utc(oldest_success) if oldest_success else None
    oldest_age = (
        round((now - oldest_success).total_seconds() / 3600, 2)
        if oldest_success else None
    )
    making_progress = not data["backlog"] or actual_rate > 0
    return {
        "status": "ok" if making_progress else "warning",
        **data,
        "required_rate": required_rate,
        "actual_rate": actual_rate,
        "completion_eta": eta,
        "estimated_pass_hours": estimated_pass_hours,
        "oldest_profile_success_at": oldest_success.isoformat() if oldest_success else None,
        "oldest_profile_age_hours": oldest_age,
        "throughput_meets_sla": making_progress,
        "detail": (
            f"{int(actual_rate)} profile successes in the last hour; "
            f"{data['backlog']} due; "
            f"completion ETA {eta}h" if eta is not None else
            f"{int(actual_rate)} profile successes in the last hour; "
            f"{data['backlog']} due; completion ETA unavailable"
        ),
    }


def _naive_utc(value: datetime | None) -> datetime:
    value = value or datetime.now(timezone.utc)
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value
