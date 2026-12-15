from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, text

import main as scraper_main
from src.db.row_models import TweetRow, UserProfileRow
from src.scraper.user_scraper import UserProfileScraper
from worker import run_x_id_worker
from x_user_id_live_resolver import db as identity_db
from x_user_id_live_resolver.sorsa_converter import (
    LookupResult,
    SorsaAccountNotFoundError,
    SorsaIdConverter,
)


class _DbResult:
    def __init__(self, mapping=None, *, lastrowid=0, rowcount=0, scalar=None):
        self.mapping = mapping
        self.lastrowid = lastrowid
        self.rowcount = rowcount
        self._scalar = scalar

    def mappings(self):
        return self

    def first(self):
        return self.mapping

    def scalar(self):
        return self._scalar


class _DbConnection:
    def __init__(self, handler=None):
        self.calls = []
        self.handler = handler

    def execute(self, statement, params=None):
        self.calls.append((statement, params or {}))
        return self.handler(statement, params or {}) if self.handler else _DbResult()


class _DbEngine:
    def __init__(self, handler=None):
        self.connection = _DbConnection(handler)

    def begin(self):
        connection = self.connection

        class Context:
            def __enter__(self):
                return connection

            def __exit__(self, *_args):
                return False

        return Context()


def test_same_username_performs_two_convert_actions():
    class Driver:
        def __init__(self):
            self.urls = []

        def get(self, url):
            self.urls.append(url)

    class Element:
        def __init__(self):
            self.clicks = 0

        def clear(self):
            pass

        def send_keys(self, _value):
            pass

        def click(self):
            self.clicks += 1

    class Wait:
        def __init__(self, field, button):
            self.calls = 0
            self.field = field
            self.button = button

        def until(self, condition):
            self.calls += 1
            remainder = self.calls % 3
            if remainder == 1:
                return self.field
            if remainder == 2:
                return self.button
            return condition(None)

    driver, field, button = Driver(), Element(), Element()
    converter = SorsaIdConverter.__new__(SorsaIdConverter)
    converter.driver = driver
    converter.wait = Wait(field, button)
    result = LookupResult("same_user", "same_user", "1234567890123456789")
    reads = iter([None, result, None, result])
    converter._read_result = lambda _username: next(reads)

    assert converter.lookup("same_user") == result
    assert converter.lookup("same_user") == result
    assert driver.urls == [converter.PAGE_URL, converter.PAGE_URL]
    assert button.clicks == 2


def test_identity_validation_rejects_inconsistent_terminal_state():
    valid = TweetRow.model_validate({
        "id": "123",
        "x_user_id": "9876543210987654321",
        "x_user_id_status": "resolved",
        "x_resolved_username": "current_name",
        "x_user_id_checked_at": "2026-08-16T10:00:00Z",
        "identity_queue_id": 7,
    })
    assert valid.x_user_id == "9876543210987654321"

    with pytest.raises(ValueError):
        TweetRow.model_validate({
            "id": "123",
            "x_user_id_status": "not_found",
            "x_user_id": "9876543210987654321",
            "x_user_id_checked_at": "2026-08-16T10:00:00Z",
            "identity_queue_id": 7,
        })


def test_bypassed_identity_keeps_queue_id_without_fake_result():
    valid = TweetRow.model_validate({"id": "123", "identity_queue_id": 8})

    assert valid.identity_queue_id == 8
    assert valid.x_user_id_status is None


def test_profile_validation_parses_abbreviated_counts():
    profile = UserProfileRow.model_validate({
        "username": "example",
        "followers": "129.2K",
        "following": "1,329",
        "total_posts": "4.3M",
    })

    assert profile.followers == 129_200
    assert profile.following == 1_329
    assert profile.total_posts == 4_300_000


def test_profile_bio_falls_back_to_page_metadata():
    scraper = UserProfileScraper.__new__(UserProfileScraper)
    scraper._safe_text = lambda _xpath: ""
    scraper._safe_attr = lambda _xpath, _attr: "Prime minister https://t.co/example"

    assert scraper._extract_bio() == "Prime minister https://t.co/example"


def test_worker_keeps_insert_failure_out_of_lookup_queue(monkeypatch):
    job = {"id": 5, "source": "user_post", "payload_json": {}}
    calls = []

    monkeypatch.setattr(run_x_id_worker.db, "claim_next_insert", lambda *_: job)
    monkeypatch.setattr(
        run_x_id_worker.db,
        "claim_next_lookup",
        lambda *_: pytest.fail("lookup must not run while an insert is pending"),
    )
    monkeypatch.setattr(run_x_id_worker.db, "final_payload", lambda value: value["payload_json"])
    monkeypatch.setattr(
        run_x_id_worker.db,
        "fail_insert",
        lambda *_args: calls.append("insert_failed"),
    )
    writer = SimpleNamespace(
        finalize_identity_job=lambda *_: (_ for _ in ()).throw(RuntimeError("db down"))
    )

    assert run_x_id_worker.process_one(None, writer, None, "live") == "insert_failed"
    assert calls == ["insert_failed"]


def test_not_found_advances_to_final_insert_without_retry(monkeypatch):
    job = {"id": 8, "source": "profile", "username": "gone", "lookup_attempts": 1}
    calls = []

    monkeypatch.setattr(run_x_id_worker.db, "claim_next_insert", lambda *_: None)
    monkeypatch.setattr(run_x_id_worker.db, "claim_next_lookup", lambda *_: job)
    monkeypatch.setattr(
        run_x_id_worker.db,
        "complete_not_found",
        lambda *_args: calls.append("not_found"),
    )
    monkeypatch.setattr(
        run_x_id_worker.db,
        "fail_lookup",
        lambda *_args, **_kwargs: pytest.fail("not_found must not retry"),
    )
    converter = SimpleNamespace(
        lookup=lambda _username: (_ for _ in ()).throw(SorsaAccountNotFoundError("gone"))
    )

    assert run_x_id_worker.process_one(None, None, converter, "live") == "lookup"
    assert calls == ["not_found"]


def test_bypass_inserts_without_calling_converter(monkeypatch):
    job = {
        "id": 12,
        "source": "user_post",
        "username": "author",
        "payload_json": {"id": "123", "username": "author"},
    }
    calls = []

    monkeypatch.setattr(run_x_id_worker.db, "claim_next_insert", lambda *_: None)
    monkeypatch.setattr(run_x_id_worker.db, "claim_next_lookup", lambda *_: job)
    monkeypatch.setattr(
        run_x_id_worker.db,
        "complete_bypass",
        lambda *_args: calls.append("complete"),
    )
    writer = SimpleNamespace(
        finalize_identity_job=lambda source, payload: calls.append((source, payload))
    )

    assert run_x_id_worker.process_one(
        None, writer, None, "live", bypass_identity=True
    ) == "bypass"
    source, payload = calls[0]
    assert source == "user_post"
    assert payload["identity_queue_id"] == 12
    assert payload["x_user_id_status"] is None
    assert calls[1] == "complete"


def test_scraper_queues_and_writes_csv_before_marking_known(monkeypatch, tmp_path):
    known = set()
    events = []
    tweet = SimpleNamespace(
        ID="123",
        content="text",
        author="author",
        fullName="Author",
        url="https://x.com/author/status/123",
        timestamp="2026-08-16T10:00:00Z",
        image_url=None,
        video_url=None,
        video_preview_image_url=None,
        comments=0,
        retweets=0,
        likes=0,
        hashtags=[],
        views=0,
        bookmarks=0,
        is_reply=False,
        in_reply_to=None,
        is_retweet=False,
        retweeted_by=None,
    )

    def queue(*_args):
        assert "123" not in known
        events.append("queue")
        return [11]

    def csv(*_args):
        assert "123" not in known
        events.append("csv")

    monkeypatch.setattr(scraper_main, "_persist_tweets_to_db", queue)
    monkeypatch.setattr(scraper_main, "_append_rows_to_csv", csv)

    rows = scraper_main._append_new_tweets(
        [tweet],
        target_label="author",
        source="user",
        csv_path=tmp_path / "tweets.csv",
        known_ids=known,
        start_time=datetime(2026, 8, 16, tzinfo=timezone.utc),
        allow_posts=True,
        db_writer=object(),
    )

    assert rows
    assert events == ["queue", "csv"]
    assert known == {"123"}


def test_tweets_wait_in_queue_until_identity_lookup(monkeypatch):
    events = []

    class Writer:
        engine = object()
        table_suffix = "live"

    def enqueue(_engine, jobs, *, suffix):
        events.append(("queue", list(jobs), suffix))
        return [7]

    monkeypatch.setattr(identity_db, "enqueue_many", enqueue)
    payload = {"id": "123", "username": "author", "text": "hello"}
    row = tuple(payload.get(column) for column in scraper_main.TWEET_COLUMNS)

    assert scraper_main._persist_tweets_to_db(Writer(), [row], "hashtag", None) == [7]
    assert [event[0] for event in events] == ["queue"]
    assert events[0][1][0]["payload"]["id"] == "123"


def test_worker_uses_short_lookup_timeout(monkeypatch):
    monkeypatch.setattr(run_x_id_worker.sys, "argv", ["worker"])

    args = run_x_id_worker._parse_args()

    assert args.timeout == 8.0


def test_sorsa_failure_defers_only_the_current_queue_record():
    engine = _DbEngine()
    before = datetime.now(timezone.utc).replace(tzinfo=None)
    identity_db.fail_lookup(
        engine,
        {"id": 9, "username": "SameUser", "lookup_attempts": 1},
        "temporary Sorsa failure",
    )

    statement, params = engine.connection.calls[0]
    sql = str(statement)
    assert "lookup_failed" not in sql
    assert "LOWER(username)" not in sql
    assert "WHERE id=:id AND status='lookup_running'" in sql
    assert timedelta(minutes=14) < params["retry_at"] - before < timedelta(minutes=16)


def test_successful_lookup_enriches_only_its_queue_record():
    def handle(statement, _params):
        if str(statement).lstrip().startswith("SELECT"):
            return _DbResult(scalar="lookup_running")
        return _DbResult()

    engine = _DbEngine(handle)
    identity_db.complete_resolved(
        engine,
        {
            "id": 9,
            "username": "SameUser",
            "source": "hashtag_post",
            "collected_at": datetime(2026, 10, 27, 10),
        },
        LookupResult("SameUser", "CurrentName", "9876543210987654321"),
    )

    sql = str(engine.connection.calls[-1][0])
    assert "LOWER(username)" not in sql
    assert "WHERE id=:id AND status='lookup_running'" in sql
    assert "status='pending_insert'" in sql


def test_lookup_claim_skips_jobs_until_retry_is_due():
    engine = _DbEngine()

    assert identity_db.claim_next_lookup(engine) is None
    sql = str(engine.connection.calls[0][0])
    assert "next_lookup_at" in sql
    assert "UTC_TIMESTAMP()" in sql


@pytest.fixture
def identity_queue_engine(monkeypatch):
    engine = create_engine("sqlite://")

    def sqlite_sql(sql):
        return text(sql.removesuffix(" FOR UPDATE SKIP LOCKED").replace("UTC_TIMESTAMP()", "CURRENT_TIMESTAMP"))

    monkeypatch.setattr(identity_db, "_sql", sqlite_sql)
    with engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE identity_ingest_queue_live (
                id INTEGER PRIMARY KEY, source TEXT, username TEXT, status TEXT,
                payload_json TEXT DEFAULT '{}', collected_at TEXT DEFAULT CURRENT_TIMESTAMP,
                lookup_attempts INTEGER DEFAULT 0, lookup_started_at TEXT, next_lookup_at TEXT,
                lookup_error TEXT, insert_error TEXT, x_user_id TEXT, x_user_id_status TEXT,
                x_resolved_username TEXT, x_user_id_checked_at TEXT, finished_at TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT,
                attempts INTEGER DEFAULT 0, started_at TEXT, last_error TEXT, resolved_payload_json TEXT
            )
        """))
    yield engine
    engine.dispose()


def test_bypass_defers_failed_writes_but_claims_deferred_lookups(identity_queue_engine):
    engine = identity_queue_engine
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO identity_ingest_queue_live (id, source, status, next_lookup_at)
            VALUES (1, 'profile', 'pending_lookup', NULL),
                   (2, 'user_post', 'pending_lookup', '2099-01-01')
        """))
    attempts = []

    def finalize(_source, payload):
        attempts.append(payload["identity_queue_id"])
        if attempts == [1]:
            raise RuntimeError("failed profile insert")

    writer = SimpleNamespace(finalize_identity_job=finalize)
    assert run_x_id_worker.process_one(engine, writer, None, "live", bypass_identity=True) == "insert_failed"
    assert identity_db.claim_next_lookup(engine) is None
    assert run_x_id_worker.process_one(engine, writer, None, "live", bypass_identity=True) == "bypass"
    assert attempts == [1, 2]

    with engine.begin() as conn:
        conn.execute(text("UPDATE identity_ingest_queue_live SET next_lookup_at=CURRENT_TIMESTAMP WHERE id=1"))
    assert run_x_id_worker.process_one(engine, writer, None, "live", bypass_identity=True) == "bypass"
    assert identity_db.done_queue_ids(engine, [1, 2]) == {1, 2}
    with engine.connect() as conn:
        assert conn.execute(text("SELECT insert_error FROM identity_ingest_queue_live WHERE id=1")).scalar_one() is None


def test_legacy_startup_keeps_completed_bypass_rows(identity_queue_engine, monkeypatch):
    engine = identity_queue_engine
    monkeypatch.setattr(identity_db, "_ensure_column", lambda *_: None)
    monkeypatch.setattr(identity_db, "_ensure_index", lambda *_: None)
    monkeypatch.setattr(
        identity_db, "_column_exists", lambda _conn, _table, name: name in {"attempts", "resolved_payload_json"}
    )
    with engine.begin() as conn:
        sqlite = conn.connection.driver_connection
        sqlite.create_function("JSON_UNQUOTE", 1, lambda value: value)
        sqlite.create_function("GREATEST", 2, max)
        conn.execute(text("""
            INSERT INTO identity_ingest_queue_live (id, status, lookup_attempts, attempts, resolved_payload_json)
            VALUES (1, 'lookup_running', 1, 0, NULL),
                   (2, 'done', 0, 1, NULL),
                   (3, 'done', 0, 1, '{"x_user_id_status":"not_found"}')
        """))
    identity_db.complete_bypass(engine, 1)

    with engine.begin() as conn:
        upgrade = _DbConnection(lambda sql, params: conn.execute(sql, params) if str(sql).startswith("UPDATE") else None)
        identity_db.upgrade_schema(upgrade)
        identity_db.upgrade_schema(upgrade)
        states = conn.execute(text("SELECT id, status FROM identity_ingest_queue_live ORDER BY id")).all()
    assert states == [(1, "done"), (2, "pending_lookup"), (3, "pending_insert")]


def test_scraper_recovers_author_from_url_and_skips_unusable_handle(monkeypatch, tmp_path):
    def tweet(tweet_id, url):
        return SimpleNamespace(
            ID=tweet_id,
            content="text",
            author="(",
            fullName="Author",
            url=url,
            timestamp="2026-08-16T10:00:00Z",
            image_url=None,
            video_url=None,
            video_preview_image_url=None,
            comments=0,
            retweets=0,
            likes=0,
            hashtags=[],
            views=0,
            bookmarks=0,
            is_reply=False,
            in_reply_to=None,
            is_retweet=False,
            retweeted_by=None,
        )

    persisted = []
    monkeypatch.setattr(
        scraper_main,
        "_persist_tweets_to_db",
        lambda _writer, rows, _source, _logger: persisted.extend(rows) or [11] * len(rows),
    )
    monkeypatch.setattr(scraper_main, "_append_rows_to_csv", lambda *_args: None)
    known = set()

    rows = scraper_main._append_new_tweets(
        [
            tweet("123", "not-a-status-url"),
            tweet("124", "https://x.com/valid_author/status/124"),
        ],
        target_label="test",
        source="hashtag",
        csv_path=tmp_path / "tweets.csv",
        known_ids=known,
        start_time=datetime(2026, 8, 16, tzinfo=timezone.utc),
        allow_posts=True,
        db_writer=object(),
    )

    assert rows == persisted
    assert [row[2] for row in rows] == ["valid_author"]
    assert known == {"124"}


def test_profile_batch_is_bounded_and_rotates(monkeypatch):
    users = [f"user{i}" for i in range(120)]
    monkeypatch.setattr(scraper_main, "_profile_fallback_cursor", 0)

    first = scraper_main._select_profile_batch(users, ["USER0", "("], 180)
    assert first == users[:1]

    second = scraper_main._select_profile_batch(users, [], 180)
    assert second == users[1:2]
