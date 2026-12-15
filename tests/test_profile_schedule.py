import logging
from datetime import datetime, timedelta, timezone

from sqlalchemy import Column, MetaData, String, Table

from src.db.mysql_writer import BatchStats, MySQLWriter
from src.scraper import profile_schedule


class _Result:
    def __init__(self, rows):
        self.rows = rows

    def mappings(self):
        return self

    def all(self):
        return self.rows

    def first(self):
        return self.rows[0] if self.rows else None

    def one(self):
        return self.rows[0]

    def fetchall(self):
        return self.rows


class _Connection:
    def __init__(
        self, *, claimed_rows=None, identity_rows=None, success_row=None,
        coverage_row=None,
    ):
        self.calls = []
        self.claimed_rows = list(claimed_rows or [{"id": 7, "username": "oldest"}])
        self.identity_rows = list(identity_rows or [])
        self.success_row = success_row
        self.coverage_row = coverage_row

    def execute(self, statement, params=None):
        sql = str(statement)
        self.calls.append((sql, params or {}))
        if "SELECT o.requested_username" in sql:
            return _Result(self.identity_rows)
        if "SELECT id, username" in sql:
            return _Result(self.claimed_rows[: int(params["limit"])])
        if "SELECT id, scheduled_for_at" in sql:
            return _Result([self.success_row] if self.success_row else [])
        if "SELECT id" in sql and "LOWER(username)" in sql:
            return _Result([self.success_row] if self.success_row else [])
        if "COUNT(*) AS eligible" in sql:
            return _Result([self.coverage_row])
        if "status='running'" in sql and "next_attempt_at=:retry_at" in sql:
            claimed_ids = {value for key, value in params.items() if key.startswith("id_")}
            self.claimed_rows = [row for row in self.claimed_rows if row["id"] not in claimed_ids]
        return _Result([])


class _Engine:
    def __init__(self, connection=None):
        self.connection = connection or _Connection()

    def _context(self):
        connection = self.connection

        class _Context:
            def __enter__(self):
                return connection

            def __exit__(self, *_args):
                return False

        return _Context()

    def begin(self):
        return self._context()

    def connect(self):
        return self._context()


def test_daily_profile_schedule_is_bounded_and_persists_claim_before_navigation():
    schema = profile_schedule.create_table_sql("live")
    assert "last_profile_error" in schema
    assert "last_post_error" in schema
    assert profile_schedule.normalize_targets(["@User", "user", "("]) == ["User"]
    assert profile_schedule.batch_size(6_779, 180) == 17
    assert profile_schedule.batch_size(6_779, 180, elapsed_seconds=300) == 29
    assert profile_schedule.batch_size(6_779, 180, elapsed_seconds=900) == 34
    assert profile_schedule.retry_delay(1) == timedelta(minutes=15)
    assert profile_schedule.retry_delay(2) == timedelta(hours=1)
    assert profile_schedule.retry_delay(3) == timedelta(hours=24)

    engine = _Engine()
    now = datetime(2026, 8, 24, 12, tzinfo=timezone.utc)
    assert profile_schedule.claim_due(engine, "live", 17, now=now) == ["oldest"]

    select_sql, select_params = engine.connection.calls[0]
    update_sql, update_params = engine.connection.calls[1]
    assert "ORDER BY COALESCE(last_profile_success_at, last_attempt_at, created_at), id" in select_sql
    assert "last_attempt_at IS NULL" not in select_sql
    assert "daily_cutoff" not in select_params
    assert "FOR UPDATE SKIP LOCKED" in select_sql
    assert select_params["limit"] == 17
    assert "last_attempt_at=:now" not in update_sql
    assert "scheduled_for_at=COALESCE" in update_sql
    assert update_params["id_0"] == 7
    assert update_params["retry_at"] - update_params["now"] == timedelta(hours=1)

    profile_schedule.start_attempt(engine, "live", "oldest", now=now)
    start_sql, start_params = engine.connection.calls[-1]
    assert "last_attempt_at=:now" in start_sql
    assert start_params["username"] == "oldest"


def test_restart_continues_from_persisted_claims():
    database = _Connection(claimed_rows=[
        {"id": 1, "username": "oldest"},
        {"id": 2, "username": "next_oldest"},
    ])
    now = datetime(2026, 8, 24, 12, tzinfo=timezone.utc)

    assert profile_schedule.claim_due(_Engine(database), "live", 1, now) == ["oldest"]
    assert profile_schedule.claim_due(_Engine(database), "live", 1, now) == ["next_oldest"]


def test_target_sync_handles_add_remove_and_stable_id_fallback():
    database = _Connection(identity_rows=[("old_handle", "current_handle", "12345")])
    engine = _Engine(database)

    assert profile_schedule.sync_targets(engine, "live", ["@old_handle", "fallback"]) == 2
    first_upsert, first_insert = next(
        (sql, params) for sql, params in database.calls
        if "INSERT INTO `user_monitor_schedule_live`" in sql
    )
    assert first_insert == [
        {"username": "current_handle", "x_user_id": "12345"},
        {"username": "fallback", "x_user_id": None},
    ]
    assert "status=IF(status='inactive', 'pending', status)" in first_upsert
    assert "last_attempt_at" not in first_upsert

    database.calls.clear()
    assert profile_schedule.sync_targets(engine, "live", ["fallback", "added"]) == 2
    second_insert = next(
        params for sql, params in database.calls
        if "INSERT INTO `user_monitor_schedule_live`" in sql
    )
    assert second_insert == [
        {"username": "fallback", "x_user_id": None},
        {"username": "added", "x_user_id": None},
    ]
    assert any("status='inactive' WHERE eligible=0" in sql for sql, _params in database.calls)


def test_completed_monitor_attempt_keeps_the_original_daily_slot():
    scheduled = datetime(2026, 8, 24, 10, tzinfo=timezone.utc)
    completed = datetime(2026, 8, 24, 15, tzinfo=timezone.utc)
    database = _Connection(success_row={
        "id": 7,
        "scheduled_for_at": scheduled.replace(tzinfo=None),
        "consecutive_failures": 0,
    })

    profile_schedule.complete_attempt(
        _Engine(database),
        "live",
        "old_handle",
        profile_outcome="success",
        post_outcome="no_new_content",
        profile_ok=True,
        post_ok=True,
        now=completed,
    )

    update_sql, update_params = database.calls[-1]
    assert "scheduled_for_at=NULL" in update_sql
    assert "consecutive_failures=0" in update_sql
    assert update_params["id"] == 7
    assert update_params["profile_outcome"] == "success"
    assert update_params["post_outcome"] == "no_new_content"
    assert update_params["profile_error"] is None
    assert update_params["post_error"] is None
    assert update_params["next_attempt"] == datetime(2026, 8, 25, 10)
    assert profile_schedule.next_daily_slot(
        scheduled, datetime(2026, 8, 27, 15, tzinfo=timezone.utc)
    ) == datetime(2026, 8, 28, 10)


def test_profile_and_post_failures_are_recorded_independently():
    now = datetime(2026, 8, 24, 15, tzinfo=timezone.utc)
    database = _Connection(success_row={
        "id": 7,
        "scheduled_for_at": now.replace(tzinfo=None),
        "consecutive_failures": 0,
    })
    engine = _Engine(database)

    profile_schedule.complete_attempt(
        engine,
        "live",
        "user",
        profile_outcome="success",
        post_outcome="rate_limited",
        profile_ok=True,
        post_ok=False,
        now=now,
    )

    update_sql, update_params = database.calls[-1]
    assert "last_profile_outcome=:profile_outcome" in update_sql
    assert "last_post_outcome=:post_outcome" in update_sql
    assert update_params["status"] == "retry"
    assert update_params["next_attempt"] == datetime(2026, 8, 24, 15, 15)
    assert update_params["post_success"] is None
    assert update_params["profile_error"] is None
    assert update_params["post_error"] == "rate_limited"

    database.calls.clear()
    profile_schedule.complete_attempt(
        engine,
        "live",
        "user",
        profile_outcome="dom_changed",
        post_outcome="success",
        profile_ok=False,
        post_ok=True,
        now=now,
    )
    partial_sql, partial_params = database.calls[-1]
    assert "scheduled_for_at=NULL" in partial_sql
    assert partial_params["status"] == "partial"
    assert partial_params["next_attempt"] == datetime(2026, 8, 25, 15)
    assert partial_params["post_success"] == datetime(2026, 8, 24, 15)
    assert partial_params["profile_error"] == "dom_changed"
    assert partial_params["post_error"] is None

    database.calls.clear()
    database.success_row = {"id": 7}
    profile_schedule.mark_profile_success(
        engine, "live", "user", x_user_id="12345", now=now,
    )
    worker_update, _params = database.calls[-1]
    assert "last_profile_success_at=:now" in worker_update
    assert "status='active'" not in worker_update
    assert "next_attempt_at" not in worker_update


def test_page_failures_are_bounded_and_unavailable_accounts_back_off():
    now = datetime(2026, 8, 24, 15, tzinfo=timezone.utc)
    database = _Connection(success_row={
        "id": 7,
        "scheduled_for_at": now.replace(tzinfo=None),
        "consecutive_failures": 2,
    })
    engine = _Engine(database)

    profile_schedule.complete_attempt(
        engine,
        "live",
        "user",
        profile_outcome="success",
        post_outcome="rate_limited",
        profile_ok=True,
        post_ok=False,
        now=now,
    )

    _sql, params = database.calls[-1]
    assert params["status"] == "deferred"
    assert params["clear_slot"] is True
    assert params["next_attempt"] == datetime(2026, 8, 25, 15)

    for prior_failures, delay in ((0, 1), (1, 7), (2, 7), (3, 30)):
        database.calls.clear()
        database.success_row["consecutive_failures"] = prior_failures
        profile_schedule.complete_attempt(
            engine,
            "live",
            "user",
            profile_outcome="no_new_content",
            post_outcome="not_attempted",
            profile_ok=False,
            post_ok=False,
            now=now,
        )

        _sql, params = database.calls[-1]
        assert params["status"] == "inaccessible"
        assert params["error"] == "account_unavailable"
        assert params["next_attempt"] == now.replace(tzinfo=None) + timedelta(days=delay)


def test_profile_coverage_reports_progress_and_staleness():
    now = datetime(2026, 8, 24, 15, tzinfo=timezone.utc)
    engine = _Engine(_Connection(coverage_row={
        "eligible": 1_000,
        "attempted_24h": 200,
        "successful_24h": 180,
        "post_successful_24h": 150,
        "overdue": 0,
        "never_attempted": 800,
        "inaccessible": 0,
        "backlog": 800,
        "attempted_1h": 40,
        "successful_1h": 20,
        "oldest_profile_success_at": datetime(2026, 8, 22, 15),
    }))

    result = profile_schedule.coverage(engine, "live", now)

    assert result["status"] == "ok"
    assert result["actual_rate"] == 20
    assert result["completion_eta"] == 40
    assert result["estimated_pass_hours"] == 50
    assert result["oldest_profile_success_at"] == "2026-08-22T15:00:00"
    assert result["oldest_profile_age_hours"] == 48
    assert result["post_successful_24h"] == 150
    assert result["throughput_meets_sla"] is True
    assert "24-hour SLA" not in result["detail"]

    engine.connection.coverage_row["successful_1h"] = 0
    stalled = profile_schedule.coverage(engine, "live", now)
    assert stalled["status"] == "warning"
    assert stalled["completion_eta"] is None
    assert stalled["throughput_meets_sla"] is False

    engine.connection.coverage_row.update({
        "successful_24h": 1_000,
        "post_successful_24h": 1_000,
        "never_attempted": 0,
        "backlog": 0,
        "attempted_1h": 0,
        "successful_1h": 0,
    })
    caught_up = profile_schedule.coverage(engine, "live", now)
    assert caught_up["completion_eta"] == 0
    assert caught_up["throughput_meets_sla"] is True


def test_daily_profile_snapshots_are_not_deduplicated():
    writer = MySQLWriter.__new__(MySQLWriter)
    writer.engine = _Engine()
    writer.logger = logging.getLogger("test")
    writer.stats = BatchStats()
    writer.user_profiles_table = Table(
        "profiles",
        MetaData(),
        Column("username", String(15)),
        Column("identity_queue_id", String(32)),
    )
    writer._prepare_profile_row = lambda row: {
        "username": row["username"],
        "identity_queue_id": None,
    }

    writer.insert_user_profiles([{"username": "same_profile"}])
    writer.insert_user_profiles([{"username": "same_profile"}])

    inserts = [sql for sql, _params in writer.engine.connection.calls if sql.startswith("INSERT INTO")]
    assert len(inserts) == 2
