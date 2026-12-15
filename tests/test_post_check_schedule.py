import importlib
import json
import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from sqlalchemy import BigInteger, Column, DateTime, MetaData, String, Table

from api import migrations
from src.config.config import ScraperConfig
from src.db.mysql_writer import BatchStats, MySQLWriter
from src.scraper import post_check_schedule
from src.scraper.models import ScrapeOutcome
from src.scraper.post_change_worker import run_due_checks


class _Result:
    def __init__(self, rows=None, rowcount=1):
        self.rows = list(rows or [])
        self.rowcount = rowcount

    def mappings(self):
        return self

    def first(self):
        return self.rows[0] if self.rows else None

    def one(self):
        return self.rows[0]

    def all(self):
        return self.rows

    def scalars(self):
        return _Result([
            next(iter(row.values())) if isinstance(row, dict) else row
            for row in self.rows
        ])


class _Connection:
    def __init__(self):
        self.calls = []
        self.claimed = {
            "tweet_id": 123,
            "url": "https://x.com/user/status/123",
            "has_user_source": 1,
            "has_hashtag_source": 0,
            "first_seen_at": datetime(2026, 10, 8, 9),
            "last_success_at": None,
            "consecutive_failures": 0,
        }
        self.coverage = {
            "total": 2,
            "checked": 1,
            "retrying": 1,
            "unavailable": 1,
            "backlog": 1,
            "overdue": 1,
            "oldest_due_at": datetime(2026, 10, 8, 10),
            "successful_last_hour": 1,
            "last_success_at": datetime(2026, 10, 8, 11, 30),
        }
        self.user_posts = []
        self.hashtag_posts = []

    def execute(self, statement, params=None):
        sql = str(statement)
        self.calls.append((sql, params or {}))
        if "SELECT tweet_id, url" in sql:
            return _Result([self.claimed] if self.claimed else [])
        if "SELECT consecutive_failures" in sql:
            return _Result([{"consecutive_failures": 0}])
        if "COUNT(*) AS total" in sql:
            return _Result([self.coverage])
        if "FROM `tweets_users_posts_live`" in sql:
            return _Result(self.user_posts)
        if "FROM `tweets_hashtags_posts_live`" in sql:
            return _Result(self.hashtag_posts)
        return _Result()


class _Engine:
    def __init__(self):
        self.connection = _Connection()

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


class _MigrationDatabase:
    def __init__(self):
        self.versions = set()
        self.schedule = {}
        self.user_posts = []
        self.hashtag_posts = []


class _MigrationConnection:
    def __init__(self, database):
        self.database = database

    def execute(self, statement, params=None):
        sql = " ".join(str(statement).split())
        if sql.startswith("SELECT version FROM"):
            return _Result(sorted(self.database.versions))
        if sql.startswith("INSERT INTO `schema_versions_"):
            self.database.versions.add(params["v"])
            return _Result()
        if "FROM `tweets_users_posts_live`" in sql:
            return _Result(self.database.user_posts)
        if "FROM `tweets_hashtags_posts_live`" in sql:
            return _Result(self.database.hashtag_posts)
        if "INSERT INTO `post_check_schedule_live`" in sql:
            for record in params:
                incoming = dict(record)
                tweet_id = incoming["tweet_id"]
                existing = self.database.schedule.get(tweet_id)
                if existing is None:
                    self.database.schedule[tweet_id] = {
                        **incoming,
                        "status": incoming.get("status", "pending"),
                        "last_attempt_at": incoming.get("last_checked"),
                        "last_success_at": incoming.get("last_checked"),
                        "consecutive_failures": 0,
                        "last_error": None,
                    }
                elif "status" in incoming:
                    existing.update({
                        **incoming,
                        "first_seen_at": min(existing["first_seen_at"], incoming["first_seen_at"]),
                        "last_attempt_at": incoming["last_checked"],
                        "last_success_at": incoming["last_checked"],
                        "consecutive_failures": 0,
                        "last_error": None,
                    })
                else:
                    if existing["status"] == "inactive":
                        existing["status"] = "pending"
                        existing["first_seen_at"] = incoming["first_seen_at"]
                        existing["next_check_at"] = incoming["next_check_at"]
                    if incoming["has_user_source"] or not existing["has_user_source"]:
                        existing["url"] = incoming["url"]
                    existing["has_user_source"] = max(
                        existing["has_user_source"], incoming["has_user_source"]
                    )
                    existing["has_hashtag_source"] = max(
                        existing["has_hashtag_source"], incoming["has_hashtag_source"]
                    )
            return _Result(rowcount=len(params))
        return _Result()


class _MigrationEngine:
    def __init__(self, database):
        self.database = database

    def begin(self):
        connection = _MigrationConnection(self.database)

        class _Context:
            def __enter__(self):
                return connection

            def __exit__(self, *_args):
                return False

        return _Context()


def test_post_check_schedule_lifecycle():
    schema = post_check_schedule.create_table_sql("live")
    assert "`tweet_id` BIGINT PRIMARY KEY" in schema
    assert "`has_user_source`" in schema
    assert "`has_hashtag_source`" in schema
    assert "INDEX `idx_post_check_due`" in schema

    engine = _Engine()
    now = datetime(2026, 10, 8, 12, tzinfo=timezone.utc)
    next_check = now + timedelta(minutes=1)
    assert post_check_schedule.register(
        engine.connection,
        "live",
        [{
            "id": "123",
            "url": "https://x.com/user/status/123",
            "first_seen_at": now,
        }],
        "user",
        now=now,
    ) == 1
    register_sql, register_params = engine.connection.calls[-1]
    assert "ON DUPLICATE KEY UPDATE" in register_sql
    assert "next_check_at=VALUES" not in register_sql
    assert register_params[0]["tweet_id"] == 123
    assert register_params[0]["has_user_source"] == 1
    assert register_params[0]["next_check_at"] == now.replace(tzinfo=None)

    claimed = post_check_schedule.claim_due(engine, "live", now)
    assert claimed["tweet_id"] == 123
    claim_sql, claim_params = engine.connection.calls[-1]
    assert "last_attempt_at=:now" in claim_sql
    assert claim_params["lease_until"] - claim_params["now"] == timedelta(hours=1)

    assert post_check_schedule.complete(
        engine, "live", 123, next_check_at=next_check, now=now,
    )
    complete_sql, complete_params = engine.connection.calls[-1]
    assert "consecutive_failures=0" in complete_sql
    assert complete_params["status"] == "active"

    assert post_check_schedule.complete(
        engine, "live", 123, next_check_at=None, now=now,
    )
    assert engine.connection.calls[-1][1]["status"] == "inactive"
    assert engine.connection.calls[-1][1]["next_check_at"] is None

    assert post_check_schedule.fail(engine, "live", 123, "rate_limited", now)
    fail_sql, fail_params = engine.connection.calls[-1]
    assert "status='retry'" in fail_sql
    assert fail_params["next_check_at"] == datetime(2026, 10, 8, 12, 15)

    assert post_check_schedule.fail(engine, "live", 123, "post_unavailable", now)
    assert engine.connection.calls[-1][1]["next_check_at"] == datetime(2026, 10, 9, 12)

    health = post_check_schedule.coverage(engine, "live", now)
    assert health["status"] == "warning"
    assert health["backlog"] == 1
    assert health["oldest_due_age_seconds"] == 7200
    assert health["checked"] == health["retrying"] == health["unavailable"] == 1


def test_post_check_schedule_rejects_invalid_boundaries():
    engine = _Engine()
    try:
        post_check_schedule.table_name("bad-suffix")
    except ValueError:
        pass
    else:
        raise AssertionError("unsafe suffix was accepted")

    try:
        post_check_schedule.register(engine.connection, "live", [{"id": 1}], "other")
    except ValueError:
        pass
    else:
        raise AssertionError("unknown source was accepted")


def test_tweet_writes_register_new_posts_and_future_followups_in_the_same_transaction():
    engine = _Engine()
    writer = MySQLWriter.__new__(MySQLWriter)
    writer.engine = engine
    writer.logger = logging.getLogger("test")
    writer.stats = BatchStats()
    writer.table_suffix = "live"
    writer.change_check_first_days = 2
    writer.change_check_early_days = 7
    writer.change_check_late_days = 30
    metadata = MetaData()
    writer.tweets_users_posts_table = Table(
        "tweets_users_posts_live",
        metadata,
        Column("id", BigInteger, primary_key=True),
        Column("url", String(500)),
        Column("publication_date", DateTime),
        Column("created_at", DateTime),
    )
    writer.tweets_hashtags_posts_table = Table(
        "tweets_hashtags_posts_live",
        metadata,
        Column("id", BigInteger, primary_key=True),
        Column("url", String(500)),
        Column("publication_date", DateTime),
        Column("created_at", DateTime),
    )
    writer._prepare_tweet_row = lambda row: {
        "id": row["id"],
        "url": row["url"],
        "publication_date": writer._normalize_ts(row.get("publication_date")),
    }

    collected_at = datetime.now(timezone.utc)
    published_at = collected_at - timedelta(minutes=30)
    post = {
        "id": 123,
        "url": "https://x.com/user/status/123",
        "publication_date": published_at.isoformat(),
        "collected_at": collected_at.isoformat(),
    }
    old_post = {
        "id": 456,
        "url": "https://x.com/user/status/456",
        "publication_date": (collected_at - timedelta(hours=2)).isoformat(),
        "collected_at": collected_at.isoformat(),
    }
    writer.upsert_user_posts([post, old_post])
    writer.upsert_hashtag_posts([post, old_post])

    registrations = [
        params
        for sql, params in engine.connection.calls
        if "INSERT INTO `post_check_schedule_live`" in sql
    ]
    assert len(registrations) == 2
    assert len(registrations[0]) == len(registrations[1]) == 2
    assert registrations[0][0]["has_user_source"] == 1
    assert registrations[1][0]["has_hashtag_source"] == 1
    assert registrations[0][0]["first_seen_at"] == published_at.replace(tzinfo=None)
    assert registrations[0][0]["next_check_at"] >= collected_at.replace(tzinfo=None)
    for records in registrations:
        assert records[1]["next_check_at"] == collected_at.replace(tzinfo=None) + timedelta(days=2, hours=-2)


def test_existing_posts_and_legacy_state_are_prepared():
    engine = _Engine()
    now = datetime(2026, 10, 8, 12, tzinfo=timezone.utc)
    engine.connection.user_posts = [{
        "id": 123,
        "url": "https://x.com/user/status/123",
        "created_at": datetime(2026, 10, 8, 11, 30),
    }]
    engine.connection.hashtag_posts = [{
        "id": 456,
        "url": "https://x.com/tag/status/456",
        "created_at": datetime(2026, 10, 8, 9),
    }]

    assert post_check_schedule.backfill_existing_posts(
        engine.connection,
        "live",
        first_check_days=2,
        now=now,
    ) == 2
    registrations = [
        params
        for sql, params in engine.connection.calls
        if "INSERT INTO `post_check_schedule_live`" in sql
    ]
    assert registrations[0][0]["next_check_at"] == datetime(2026, 10, 8, 12)
    assert registrations[1][0]["next_check_at"] == datetime(2026, 10, 10, 9)

    imported, skipped = post_check_schedule.import_legacy_state(
        engine.connection,
        "live",
        {
            "123": {
                "tweet_id": "123",
                "url": "https://x.com/user/status/123",
                "sources": ["user", "hashtag"],
                "first_seen": "2026-10-01T09:00:00+00:00",
                "last_checked": "2026-10-02T09:00:00+00:00",
                "deleted": False,
            },
            "456": {
                "url": "https://x.com/tag/status/456",
                "sources": ["hashtag"],
                "first_seen": "2026-10-01T09:00:00+00:00",
                "last_checked": "2026-10-03T09:00:00+00:00",
                "deleted": True,
            },
            "bad": {"url": "https://x.com/user/status/bad"},
        },
        now=now,
        first_days=1,
        early_days=2,
        late_days=30,
    )
    assert (imported, skipped) == (2, 1)
    import_sql, records = engine.connection.calls[-1]
    assert "ON DUPLICATE KEY UPDATE" in import_sql
    assert records[0]["status"] == "active"
    assert records[0]["has_user_source"] == 1
    assert records[0]["has_hashtag_source"] == 1
    assert records[0]["next_check_at"] == datetime(2026, 10, 31, 9)
    assert records[1]["status"] == "deleted"
    assert records[1]["next_check_at"] is None


def test_migration_deduplicates_sources_and_preserves_progress_after_restart(
    tmp_path, monkeypatch,
):
    migration = importlib.import_module("api.migrations.013_backfill_post_check_schedule")
    (tmp_path / "post_checks.json").write_text(json.dumps({
        "456": {
            "tweet_id": "456",
            "url": "https://x.com/legacy/status/456",
            "sources": ["hashtag"],
            "first_seen": "2026-10-01T09:00:00+00:00",
            "last_checked": "2026-10-03T09:00:00+00:00",
            "deleted": True,
        },
    }), encoding="utf-8")
    monkeypatch.setattr(migration, "load_config", lambda: SimpleNamespace(
        output_dir=tmp_path,
        change_check_first_days=1,
        change_check_early_days=7,
        change_check_late_days=30,
    ))
    monkeypatch.setattr(migrations, "_discover_migrations", lambda: [("013", migration)])

    database = _MigrationDatabase()
    recent = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=30)
    database.user_posts = [{
        "id": 123,
        "url": "https://x.com/user/status/123",
        "created_at": recent,
    }]
    database.hashtag_posts = [{
        "id": 123,
        "url": "https://x.com/hashtag/status/123",
        "created_at": recent,
    }]

    assert migrations.run_pending_migrations(_MigrationEngine(database), "live") == ["013"]
    assert set(database.schedule) == {123, 456}
    assert database.schedule[123]["url"] == "https://x.com/user/status/123"
    assert database.schedule[123]["has_user_source"] == 1
    assert database.schedule[123]["has_hashtag_source"] == 1
    assert database.schedule[456]["status"] == "deleted"

    progress = {
        "status": "retry",
        "next_check_at": datetime(2026, 10, 12, 9),
        "last_attempt_at": datetime(2026, 10, 11, 9),
        "last_success_at": datetime(2026, 10, 10, 9),
        "consecutive_failures": 2,
        "last_error": "network_error",
    }
    database.schedule[123].update(progress)

    assert migrations.run_pending_migrations(_MigrationEngine(database), "live") == []
    assert set(database.schedule) == {123, 456}
    assert {key: database.schedule[123][key] for key in progress} == progress


def test_migration_restores_followups_without_reopening_deletions_or_resetting_retries(monkeypatch):
    migration = importlib.import_module("api.migrations.015_restore_post_followups")
    monkeypatch.setattr(migration, "load_config", lambda: SimpleNamespace(
        change_check_first_days=1,
        change_check_early_days=7,
        change_check_late_days=30,
    ))
    monkeypatch.setattr(migrations, "_discover_migrations", lambda: [("015", migration)])
    database = _MigrationDatabase()
    published = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=2)
    database.hashtag_posts = [
        {"id": post_id, "url": f"https://x.com/user/status/{post_id}", "publication_date": published}
        for post_id in range(1, 5)
    ]
    for post_id, status in enumerate(("inactive", "deleted", "retry"), start=1):
        database.schedule[post_id] = {
            "status": status,
            "next_check_at": None,
            "has_user_source": 0,
            "has_hashtag_source": 1,
        }

    assert migrations.run_pending_migrations(_MigrationEngine(database), "live") == ["015"]
    assert database.schedule[1]["status"] == database.schedule[4]["status"] == "pending"
    assert database.schedule[1]["next_check_at"] == database.schedule[4]["next_check_at"] == published + timedelta(days=7)
    assert database.schedule[2]["status"] == "deleted"
    assert database.schedule[3]["status"] == "retry"


def test_post_check_cadence_switches_from_first_hour_to_deletion_followups():
    first_seen = datetime(2026, 10, 8, 12)
    now = datetime(2026, 10, 8, 12, 10)
    assert post_check_schedule.next_check_at(
        first_seen,
        now=now,
        first_days=3,
    ) == now

    last_checked = datetime(2026, 10, 8, 12, 10)
    assert post_check_schedule.next_check_at(
        first_seen,
        last_checked,
        now=now,
        first_days=1,
        early_days=7,
    ) == datetime(2026, 10, 8, 12, 11)
    assert post_check_schedule.next_check_at(
        first_seen,
        datetime(2026, 10, 8, 12, 59, 30),
        now=datetime(2026, 10, 8, 12, 59, 30),
        late_days=30,
    ) == datetime(2026, 10, 8, 13)
    last_checked = datetime(2026, 10, 8, 13)
    for age in (1, 7, 30):
        followup = first_seen + timedelta(days=age)
        assert post_check_schedule.next_check_at(first_seen, last_checked, now=last_checked) == followup
        last_checked = followup
    assert post_check_schedule.next_check_at(first_seen, last_checked, now=last_checked) is None


def test_worker_records_deletions_on_older_posts_without_loading_comments(monkeypatch):
    published = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=7, minutes=1)
    claims = [{
        "tweet_id": post_id,
        "url": f"https://x.com/user/status/{post_id}",
        "has_user_source": 1,
        "first_seen_at": published,
    } for post_id in (1, 2)]
    monkeypatch.setattr(post_check_schedule, "claim_due", lambda *_args: claims.pop(0))
    complete = Mock()
    monkeypatch.setattr(post_check_schedule, "complete", complete)
    scraper = Mock(last_outcome=ScrapeOutcome.SUCCESS)
    scraper.scrape_tweet_page.side_effect = [{"deleted": False, "text": "Live"}, {"deleted": True}]
    writer = Mock()
    writer.fetch_tweet_metadata.return_value = {"username": "user", "text": "Previous text"}

    assert run_due_checks(scraper, writer, 2, 100, logging.getLogger("test"), ScraperConfig()) == 2

    assert [call.kwargs["max_comments"] for call in scraper.scrape_tweet_page.call_args_list] == [0, 0]
    writer.update_user_post_comments.assert_not_called()
    writer.update_tweet_text.assert_not_called()
    assert writer.insert_post_changes.call_args.args[0][0]["change_type"] == "deleted"
    assert complete.call_args_list[0].kwargs["next_check_at"] == published + timedelta(days=30)
    assert complete.call_args_list[1].kwargs["deleted"]


def test_worker_records_deletion_when_a_post_disappears_during_edit_confirmation(monkeypatch):
    published = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=10)
    claim = {
        "tweet_id": 1,
        "url": "https://x.com/user/status/1",
        "has_user_source": 1,
        "first_seen_at": published,
    }
    monkeypatch.setattr(post_check_schedule, "claim_due", lambda *_args: claim)
    complete = Mock()
    monkeypatch.setattr(post_check_schedule, "complete", complete)
    scraper = Mock(last_outcome=ScrapeOutcome.SUCCESS)
    scraper.scrape_tweet_page.side_effect = [
        {"deleted": False, "text": "The council reviewed the budget and voted to fund the transit project with a new levy."},
        {"deleted": True},
    ]
    writer = Mock()
    writer.fetch_tweet_metadata.return_value = {
        "username": "user",
        "text": "The council reviewed the budget and voted to postpone the transit project until next spring.",
    }

    assert run_due_checks(scraper, writer, 1, 0, logging.getLogger("test"), ScraperConfig()) == 1
    assert writer.insert_post_changes.call_args.args[0][0]["change_type"] == "deleted"
    assert complete.call_args.kwargs["deleted"]
