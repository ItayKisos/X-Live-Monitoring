"""Persistent scheduling for post edit and deletion checks."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from typing import Iterable, Mapping

from sqlalchemy import text

from src.scraper.models import ScrapeOutcome
from src.scraper.profile_schedule import retry_delay, unavailable_delay


_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_]+$")
LEASE_TIMEOUT = timedelta(hours=1)
EDIT_WINDOW = timedelta(hours=1)
RECHECK_DELAY = timedelta(minutes=1)


def table_name(suffix: str = "live") -> str:
    suffix = suffix or "live"
    if not _SUFFIX_RE.fullmatch(suffix):
        raise ValueError("table suffix must contain only letters, digits, or underscores")
    return f"post_check_schedule_{suffix}"


def create_table_sql(suffix: str = "live") -> str:
    table = table_name(suffix)
    return f"""
        CREATE TABLE IF NOT EXISTS `{table}` (
          `tweet_id` BIGINT PRIMARY KEY,
          `url` VARCHAR(500) NOT NULL,
          `has_user_source` TINYINT(1) NOT NULL DEFAULT 0,
          `has_hashtag_source` TINYINT(1) NOT NULL DEFAULT 0,
          `status` VARCHAR(16) NOT NULL DEFAULT 'pending',
          `first_seen_at` DATETIME NOT NULL,
          `next_check_at` DATETIME NULL,
          `last_attempt_at` DATETIME NULL,
          `last_success_at` DATETIME NULL,
          `consecutive_failures` INT NOT NULL DEFAULT 0,
          `last_error` TEXT NULL,
          `created_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
          `updated_at` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
          INDEX `idx_post_check_due` (`status`, `next_check_at`),
          INDEX `idx_post_check_success` (`last_success_at`)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
    """


def ensure_table(engine, suffix: str = "live") -> None:
    with engine.begin() as conn:
        conn.execute(text(create_table_sql(suffix)))


def register(
    conn,
    suffix: str,
    posts: Iterable[Mapping[str, object]],
    source: str,
    *,
    now: datetime | None = None,
    first_days: int = 1,
    early_days: int = 7,
    late_days: int = 30,
) -> int:
    """Register posts and reopen retired rows with a future check."""

    if source not in {"user", "hashtag"}:
        raise ValueError(f"unsupported post source: {source!r}")

    now = _naive_utc(now)
    records = []
    for post in posts:
        tweet_id = post.get("tweet_id", post.get("id"))
        url = post.get("url")
        if tweet_id is None or not url:
            raise ValueError("post schedule rows require tweet_id/id and url")
        first_seen_at = _naive_utc(post.get("first_seen_at") or now)
        first_check_at = next_check_at(
            first_seen_at, now=now,
            first_days=first_days, early_days=early_days, late_days=late_days,
        )
        if first_check_at is None:
            continue
        records.append({
            "tweet_id": int(str(tweet_id)),
            "url": str(url),
            "has_user_source": int(source == "user"),
            "has_hashtag_source": int(source == "hashtag"),
            "first_seen_at": first_seen_at,
            "next_check_at": first_check_at,
        })

    if not records:
        return 0

    table = table_name(suffix)
    conn.execute(text(f"""
        INSERT INTO `{table}` (
          tweet_id, url, has_user_source, has_hashtag_source,
          first_seen_at, next_check_at
        ) VALUES (
          :tweet_id, :url, :has_user_source, :has_hashtag_source,
          :first_seen_at, :next_check_at
        )
        ON DUPLICATE KEY UPDATE
          url=CASE
            WHEN VALUES(has_user_source)=1 OR has_user_source=0 THEN VALUES(url)
            ELSE url
          END,
          has_user_source=GREATEST(has_user_source, VALUES(has_user_source)),
          has_hashtag_source=GREATEST(has_hashtag_source, VALUES(has_hashtag_source)),
          first_seen_at=IF(status='inactive', VALUES(first_seen_at), first_seen_at),
          next_check_at=IF(status='inactive', VALUES(next_check_at), next_check_at),
          status=IF(status='inactive', 'pending', status)
    """), records)
    return len(records)


def backfill_existing_posts(
    conn,
    suffix: str,
    *,
    first_check_days: int = 1,
    early_days: int = 7,
    late_days: int = 30,
    now: datetime | None = None,
) -> int:
    """Schedule future checks for existing posts within the monitoring window."""

    table_name(suffix)
    now = _naive_utc(now)
    cutoff = now - timedelta(days=max(first_check_days, early_days, late_days), hours=1)
    total = 0
    for source, source_table in (
        ("user", f"tweets_users_posts_{suffix}"),
        ("hashtag", f"tweets_hashtags_posts_{suffix}"),
    ):
        rows = conn.execute(text(f"""
            SELECT id, url, publication_date, created_at
            FROM `{source_table}`
            WHERE id IS NOT NULL AND url IS NOT NULL AND url <> ''
              AND COALESCE(publication_date, created_at) >= :cutoff
        """), {"cutoff": cutoff}).mappings().all()
        posts = []
        for row in rows:
            first_seen = _safe_utc(
                row.get("publication_date") or row.get("created_at"), now,
            )
            posts.append({
                "tweet_id": row["id"],
                "url": row["url"],
                "first_seen_at": first_seen,
            })
        total += register(
            conn, suffix, posts, source, now=now,
            first_days=first_check_days, early_days=early_days, late_days=late_days,
        )
    return total


def import_legacy_state(
    conn,
    suffix: str,
    state: Mapping[str, object],
    *,
    now: datetime | None = None,
    first_days: int = 1,
    early_days: int = 7,
    late_days: int = 30,
) -> tuple[int, int]:
    """Import ``post_checks.json`` state, returning (imported, skipped)."""

    now = _naive_utc(now)
    records = []
    skipped = 0
    for key, value in state.items():
        if not isinstance(value, Mapping):
            skipped += 1
            continue
        try:
            tweet_id = int(str(value.get("tweet_id") or key))
        except (TypeError, ValueError):
            skipped += 1
            continue
        url = value.get("url")
        if tweet_id <= 0 or not url:
            skipped += 1
            continue

        raw_sources = value.get("sources")
        sources = set(raw_sources) if isinstance(raw_sources, list) else set()
        if value.get("allow_comments"):
            sources.add("user")
        first_seen = _safe_utc(value.get("first_seen"), now)
        last_checked = _safe_utc(value.get("last_checked"), None)
        deleted = bool(value.get("deleted"))
        scheduled_at = None if deleted else next_check_at(
            first_seen,
            last_checked,
            now=now,
            first_days=first_days,
            early_days=early_days,
            late_days=late_days,
        )
        records.append({
            "tweet_id": tweet_id,
            "url": str(url),
            "has_user_source": int("user" in sources),
            "has_hashtag_source": int("hashtag" in sources),
            "status": (
                "deleted" if deleted else
                "inactive" if scheduled_at is None else
                "active" if last_checked else "pending"
            ),
            "first_seen_at": first_seen,
            "next_check_at": scheduled_at,
            "last_checked": last_checked,
        })

    if records:
        conn.execute(text(f"""
            INSERT INTO `{table_name(suffix)}` (
              tweet_id, url, has_user_source, has_hashtag_source, status,
              first_seen_at, next_check_at, last_attempt_at, last_success_at
            ) VALUES (
              :tweet_id, :url, :has_user_source, :has_hashtag_source, :status,
              :first_seen_at, :next_check_at, :last_checked, :last_checked
            )
            ON DUPLICATE KEY UPDATE
              url=VALUES(url),
              has_user_source=GREATEST(has_user_source, VALUES(has_user_source)),
              has_hashtag_source=GREATEST(has_hashtag_source, VALUES(has_hashtag_source)),
              status=VALUES(status),
              first_seen_at=LEAST(first_seen_at, VALUES(first_seen_at)),
              next_check_at=VALUES(next_check_at),
              last_attempt_at=VALUES(last_attempt_at),
              last_success_at=VALUES(last_success_at),
              consecutive_failures=0,
              last_error=NULL
        """), records)
    return len(records), skipped


def next_check_at(
    first_seen: datetime,
    last_checked: datetime | None = None,
    *,
    now: datetime | None = None,
    first_days: int = 1,
    early_days: int = 7,
    late_days: int = 30,
) -> datetime | None:
    """Check frequently through the edit window, then at configured post ages."""

    now = _naive_utc(now)
    first_seen = _naive_utc(first_seen)
    last_checked = _naive_utc(last_checked) if last_checked else None
    window_end = first_seen + EDIT_WINDOW
    if now <= window_end and (last_checked is None or last_checked < window_end):
        if last_checked is None:
            return now
        return min(max(now, last_checked + RECHECK_DELAY), window_end)
    for days in sorted({first_days, early_days, late_days}):
        checkpoint = first_seen + timedelta(days=days)
        if (
            checkpoint > window_end
            and checkpoint >= now
            and (last_checked is None or checkpoint > last_checked)
        ):
            return checkpoint
    return None


def claim_due(engine, suffix: str, now: datetime | None = None) -> dict | None:
    """Lease the single oldest-due post and persist the attempt before navigation."""

    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.begin() as conn:
        row = conn.execute(text(f"""
            SELECT tweet_id, url, has_user_source, has_hashtag_source,
                   first_seen_at, last_success_at, consecutive_failures
            FROM `{table}`
            WHERE status IN ('pending', 'active', 'retry', 'running')
              AND next_check_at <= :now
            ORDER BY next_check_at, tweet_id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        """), {"now": now}).mappings().first()
        if not row:
            return None
        conn.execute(text(f"""
            UPDATE `{table}`
            SET status='running', last_attempt_at=:now, next_check_at=:lease_until
            WHERE tweet_id=:tweet_id
        """), {
            "tweet_id": int(row["tweet_id"]),
            "now": now,
            "lease_until": now + LEASE_TIMEOUT,
        })
    return dict(row)


def complete(
    engine,
    suffix: str,
    tweet_id: int | str,
    *,
    next_check_at: datetime | None,
    deleted: bool = False,
    now: datetime | None = None,
) -> bool:
    """Complete a leased check and schedule its next successful visit."""

    now = _naive_utc(now)
    with engine.begin() as conn:
        result = conn.execute(text(f"""
            UPDATE `{table_name(suffix)}`
            SET status=:status, next_check_at=:next_check_at,
                last_success_at=:now, consecutive_failures=0, last_error=NULL
            WHERE tweet_id=:tweet_id AND status='running'
        """), {
            "tweet_id": int(str(tweet_id)),
            "status": "deleted" if deleted else "active" if next_check_at else "inactive",
            "next_check_at": _naive_utc(next_check_at) if not deleted and next_check_at else None,
            "now": now,
        })
    return bool(result.rowcount)


def fail(
    engine,
    suffix: str,
    tweet_id: int | str,
    error: str,
    now: datetime | None = None,
) -> bool:
    """Requeue a leased check with the existing bounded scraper backoff."""

    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.begin() as conn:
        row = conn.execute(text(f"""
            SELECT consecutive_failures
            FROM `{table}`
            WHERE tweet_id=:tweet_id AND status='running'
            FOR UPDATE
        """), {"tweet_id": int(str(tweet_id))}).mappings().first()
        if not row:
            return False
        failures = int(row["consecutive_failures"] or 0) + 1
        result = conn.execute(text(f"""
            UPDATE `{table}`
            SET status='retry', next_check_at=:next_check_at,
                consecutive_failures=:failures, last_error=:error
            WHERE tweet_id=:tweet_id AND status='running'
        """), {
            "tweet_id": int(str(tweet_id)),
            "next_check_at": now + (
                unavailable_delay(failures) if error == ScrapeOutcome.POST_UNAVAILABLE.value
                else retry_delay(failures)
            ),
            "failures": failures,
            "error": str(error),
        })
    return bool(result.rowcount)


def coverage(engine, suffix: str, now: datetime | None = None) -> dict:
    """Return the minimal queue health needed by the worker dashboard."""

    now = _naive_utc(now)
    table = table_name(suffix)
    with engine.connect() as conn:
        row = conn.execute(text(f"""
            SELECT
              COUNT(*) AS total,
              COALESCE(SUM(last_success_at IS NOT NULL), 0) AS checked,
              COALESCE(SUM(status = 'retry'), 0) AS retrying,
              COALESCE(SUM(status = 'retry' AND last_error = :unavailable), 0) AS unavailable,
              COALESCE(SUM(status NOT IN ('deleted', 'inactive')
                AND next_check_at <= :now), 0) AS backlog,
              COALESCE(SUM(status NOT IN ('deleted', 'inactive')
                AND next_check_at <= :overdue_cutoff), 0) AS overdue,
              MIN(CASE WHEN status NOT IN ('deleted', 'inactive')
                AND next_check_at <= :now THEN next_check_at END) AS oldest_due_at,
              COALESCE(SUM(last_success_at >= :hour_cutoff), 0) AS successful_last_hour,
              MAX(last_success_at) AS last_success_at
            FROM `{table}`
        """), {
            "now": now,
            "unavailable": ScrapeOutcome.POST_UNAVAILABLE.value,
            "overdue_cutoff": now - LEASE_TIMEOUT,
            "hour_cutoff": now - timedelta(hours=1),
        }).mappings().one()

    oldest_due_at = row["oldest_due_at"]
    oldest_due_age = None
    if oldest_due_at is not None:
        oldest_due_age = max(0, int((now - _naive_utc(oldest_due_at)).total_seconds()))
    overdue = int(row["overdue"] or 0)
    backlog = int(row["backlog"] or 0)
    successful_last_hour = int(row["successful_last_hour"] or 0)
    return {
        "status": "warning" if overdue else "ok",
        "total": int(row["total"] or 0),
        "checked": int(row["checked"] or 0),
        "retrying": int(row["retrying"] or 0),
        "unavailable": int(row["unavailable"] or 0),
        "backlog": backlog,
        "overdue": overdue,
        "oldest_due_age_seconds": oldest_due_age,
        "successful_last_hour": successful_last_hour,
        "last_success_at": row["last_success_at"],
        "detail": (
            f"{backlog} due, {overdue} overdue; "
            f"{successful_last_hour} successful checks in the last hour"
        ),
    }


def _naive_utc(value) -> datetime:
    if value is None:
        value = datetime.now(timezone.utc)
    elif not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def _safe_utc(value, fallback: datetime | None) -> datetime | None:
    if value in (None, ""):
        return fallback
    try:
        return _naive_utc(value)
    except (TypeError, ValueError):
        return fallback
