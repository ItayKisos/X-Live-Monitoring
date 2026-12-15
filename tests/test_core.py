"""Unit tests for core utility functions."""

import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import main as scraper_main
from main import (
    _advance_rotation_cursor,
    _normalize_count,
    _parse_ts,
    _reconcile_user_timeline_deletions,
    _rotating_batch,
    _filter_user_timeline,
    _run_post_checks,
    _scrape_user_monitor_batch,
    _update_hashtag_timeout_streak,
    _worker_chrome_settings,
    _worker_lockfiles,
    _worker_pidfile,
    _worker_runtime_settings,
    _worker_runs,
    PIDFILE,
)
from src.scraper.models import ScrapeOutcome, Tweet
from src.scraper.tweet_scraper import SearchScrapper
from src.config.config import ScraperConfig, load_config, _validated_int
from src.scraper.metrics import CycleMetrics


@pytest.mark.parametrize(
    ("worker", "expected"),
    [
        ("all", (True, True, True)),
        ("hashtags", (True, False, False)),
        ("users", (False, True, False)),
        ("post-changes", (False, False, True)),
    ],
)
def test_worker_phase_selection(worker, expected):
    phases = ("hashtags", "users", "post-changes")
    assert tuple(_worker_runs(worker, phase) for phase in phases) == expected


def test_worker_phase_selection_rejects_unknown_worker():
    with pytest.raises(ValueError, match="Unknown worker"):
        _worker_runs("unknown", "users")


def test_worker_runtime_files_are_separate():
    assert _worker_pidfile("all") == PIDFILE
    assert _worker_pidfile("hashtags").name == "hashtags_worker.pid"
    assert _worker_pidfile("users").name == "users_worker.pid"
    assert _worker_pidfile("post-changes").name == "post_changes_worker.pid"

    legacy_locks = set(_worker_lockfiles("all"))
    for worker in ("hashtags", "users", "post-changes"):
        guard, pidfile = _worker_lockfiles(worker)
        assert guard in legacy_locks
        assert pidfile not in legacy_locks


def test_worker_chrome_sessions_are_isolated():
    assert _worker_chrome_settings("all", "127.0.0.1:9300")[0] == "127.0.0.1:9300"

    dedicated = {
        worker: _worker_chrome_settings(worker, "127.0.0.1:9300")
        for worker in ("hashtags", "users", "post-changes")
    }
    assert {address for address, _profile in dedicated.values()} == {
        "127.0.0.1:9222",
        "127.0.0.1:9223",
        "127.0.0.1:9224",
    }
    assert len({profile for _address, profile in dedicated.values()}) == 3


def test_worker_runtime_settings_use_specific_values_and_legacy_fallback():
    config = ScraperConfig(
        monitor_interval_seconds=75,
        hashtags_worker_enabled=False,
        users_worker_interval_seconds=120,
        post_changes_worker_interval_seconds=10,
    )

    assert _worker_runtime_settings(config, "all") == (True, 75)
    assert _worker_runtime_settings(config, "hashtags") == (False, 75)
    assert _worker_runtime_settings(config, "users") == (True, 120)
    assert _worker_runtime_settings(config, "post-changes") == (False, 30)


def test_cycle_metrics_include_worker_name():
    assert CycleMetrics(worker="users").to_row()["worker"] == "users"


def test_cli_passes_selected_worker(monkeypatch):
    called = {}
    config = object()
    monkeypatch.setattr(sys, "argv", ["main.py", "--worker", "hashtags"])
    monkeypatch.setattr(scraper_main, "load_config", lambda _path: config)
    monkeypatch.setattr(scraper_main, "_apply_overrides", lambda loaded, _args: loaded)
    monkeypatch.setattr(
        scraper_main,
        "run_monitor",
        lambda loaded, **kwargs: called.update(config=loaded, **kwargs),
    )

    scraper_main.cli()

    assert called["config"] is config
    assert called["worker"] == "hashtags"


def test_cli_interval_override_targets_selected_worker(monkeypatch):
    monkeypatch.setattr(
        sys,
        "argv",
        ["main.py", "--worker", "users", "--monitor-interval", "45"],
    )
    args = scraper_main._parse_args()
    config = scraper_main._apply_overrides(ScraperConfig(), args)

    assert config.users_worker_interval_seconds == 45
    assert config.monitor_interval_seconds == 60


def test_post_change_worker_aborts_before_chrome_when_migration_fails(
    monkeypatch,
    tmp_path,
):
    from api import migrations
    from src.config.config import DatabaseConfig

    writer = type("Writer", (), {"engine": object(), "table_suffix": "live"})()
    released = []
    migrated = []

    def fail_migration(engine, suffix):
        migrated.append((engine, suffix))
        raise RuntimeError("migration failed")

    monkeypatch.setattr(scraper_main, "_acquire_lockfiles", lambda *_args: True)
    monkeypatch.setattr(scraper_main, "_release_lockfiles", lambda *_args: released.append(True))
    monkeypatch.setattr(scraper_main, "_init_db_writer", lambda *_args: writer)
    monkeypatch.setattr(migrations, "run_pending_migrations", fail_migration)
    monkeypatch.setattr(
        scraper_main,
        "_ensure_chrome_running",
        lambda *_args: pytest.fail("Chrome started before migrations completed"),
    )

    scraper_main.run_monitor(
        ScraperConfig(
            output_dir=tmp_path,
            post_changes_worker_enabled=True,
            db=DatabaseConfig(enabled=True, url="mysql://unused"),
        ),
        logger=logging.getLogger("test.post-change-migration"),
        worker="post-changes",
    )

    assert migrated == [(writer.engine, "live")]
    assert released == [True]


class TestNormalizeCount:
    def test_none(self):
        assert _normalize_count(None) is None

    def test_integer(self):
        assert _normalize_count(42) == 42

    def test_float(self):
        assert _normalize_count(3.7) == 3

    def test_plain_string(self):
        assert _normalize_count("500") == 500

    def test_comma_string(self):
        assert _normalize_count("10,000") == 10000

    def test_k_suffix(self):
        assert _normalize_count("1.2K") == 1200

    def test_m_suffix(self):
        assert _normalize_count("2.5M") == 2500000

    def test_empty_string(self):
        assert _normalize_count("") is None

    def test_non_numeric_string(self):
        result = _normalize_count("abc")
        assert result == "abc"


class TestParseTs:
    def test_iso_z(self):
        result = _parse_ts("2024-01-15T12:30:00Z")
        assert result is not None
        assert result.year == 2024
        assert result.month == 1
        assert result.day == 15

    def test_iso_offset(self):
        result = _parse_ts("2024-06-01T08:00:00+00:00")
        assert result is not None
        assert result.year == 2024

    def test_none(self):
        assert _parse_ts(None) is None

    def test_empty(self):
        assert _parse_ts("") is None

    def test_invalid(self):
        assert _parse_ts("not a date") is None


@pytest.mark.parametrize(
    ("failure", "stops_batch"),
    [
        (ScrapeOutcome.RATE_LIMITED, True),
        (ScrapeOutcome.LOGIN_REQUIRED, True),
        (ScrapeOutcome.NETWORK_ERROR, False),
        (ScrapeOutcome.DOM_CHANGED, False),
        (ScrapeOutcome.POST_UNAVAILABLE, False),
    ],
)
def test_post_check_claims_stop_only_for_session_wide_failures(
    monkeypatch,
    failure,
    stops_batch,
):
    class Scraper:
        def __init__(self):
            self.outcomes = iter((ScrapeOutcome.SUCCESS, failure, ScrapeOutcome.SUCCESS))
            self.last_outcome = ScrapeOutcome.UNKNOWN
            self.calls = 0

        def scrape_tweet_page(self, _url, max_comments=0):
            self.calls += 1
            self.last_outcome = next(self.outcomes)
            return {"deleted": False, "text": "same", "comments": []}

    class Writer:
        engine = object()
        table_suffix = "live"

        def fetch_tweet_metadata(self, _tweet_id, _sources):
            return {"text": "same", "username": "a", "target": "topic"}

    claims = [
        {
            "tweet_id": tweet_id,
            "url": f"https://x.com/a/status/{tweet_id}",
            "has_user_source": 0,
            "has_hashtag_source": 1,
            "first_seen_at": datetime(2026, 9, 1),
        }
        for tweet_id in (1, 2, 3)
    ]
    completed = []
    failed = []
    monkeypatch.setattr(
        "src.scraper.post_change_worker.post_check_schedule.claim_due",
        lambda *_args: claims.pop(0) if claims else None,
    )
    monkeypatch.setattr(
        "src.scraper.post_change_worker.post_check_schedule.complete",
        lambda *_args, **kwargs: completed.append((_args[2], kwargs)),
    )
    monkeypatch.setattr(
        "src.scraper.post_change_worker.post_check_schedule.fail",
        lambda *_args, **_kwargs: failed.append((_args[2], _args[3])),
    )
    scraper = Scraper()
    count = _run_post_checks(
        scraper,
        Writer(),
        max_per_cycle=3,
        max_comments=0,
        logger=logging.getLogger("test"),
        config=ScraperConfig(),
    )

    assert count == (1 if stops_batch else 2)
    assert scraper.calls == (2 if stops_batch else 3)
    assert [item[0] for item in completed] == (["1"] if stops_batch else ["1", "3"])
    assert failed == [("2", failure.value)]


def test_user_monitor_uses_one_direct_profile_navigation_and_stops_on_throttle(monkeypatch):
    class ProfileScraper:
        last_outcome = ScrapeOutcome.SUCCESS
        calls = []

        def scrape_profile(self, username, *, skip_navigation=False):
            self.calls.append((username, skip_navigation))
            return object()

    class TimelineScraper:
        last_outcome = ScrapeOutcome.RATE_LIMITED
        calls = []

        def scrape_twitter_query(
            self, url, username, max_tweets, stop_date=None, *, skip_navigation=False,
        ):
            self.calls.append((url, username, skip_navigation))
            return set()

    monkeypatch.setattr("main.time.sleep", lambda _seconds: None)
    profiles = ProfileScraper()
    timelines = TimelineScraper()
    started = []

    results, outcome = _scrape_user_monitor_batch(
        profiles,
        timelines,
        ["first", "second"],
        max_tweets=20,
        collect_posts=True,
        tab_pool=None,
        on_navigate=started.append,
    )

    assert len(results) == 1
    assert outcome is ScrapeOutcome.RATE_LIMITED
    assert profiles.calls == [("first", False)]
    assert timelines.calls == [("https://x.com/first", "first", True)]
    assert started == ["first"]
    assert "/search" not in timelines.calls[0][0]


def test_user_monitor_marks_every_predispatched_tab_but_not_later_batches(monkeypatch):
    class ProfileScraper:
        last_outcome = ScrapeOutcome.SUCCESS

        def scrape_profile(self, _username, *, skip_navigation=False):
            return object()

    class TimelineScraper:
        last_outcome = ScrapeOutcome.RATE_LIMITED

        def scrape_twitter_query(self, *_args, **_kwargs):
            return set()

    class TabPool:
        size = 2

        def dispatch(self, urls, before_navigate=None):
            for url in urls:
                if before_navigate:
                    before_navigate(url)
            return [(str(index), url) for index, url in enumerate(urls)]

        def focus(self, _handle):
            pass

        def focus_original(self):
            pass

    monkeypatch.setattr("main.time.sleep", lambda _seconds: None)
    started = []

    results, outcome = _scrape_user_monitor_batch(
        ProfileScraper(),
        TimelineScraper(),
        ["first", "second", "third"],
        max_tweets=20,
        collect_posts=True,
        tab_pool=TabPool(),
        on_navigate=started.append,
    )

    assert len(results) == 1
    assert outcome is ScrapeOutcome.RATE_LIMITED
    assert started == ["first", "second"]


def test_user_timeline_still_runs_when_profile_fields_fail(monkeypatch):
    class ProfileScraper:
        last_outcome = ScrapeOutcome.DOM_CHANGED

        def scrape_profile(self, _username, *, skip_navigation=False):
            return None

    class TimelineScraper:
        last_outcome = ScrapeOutcome.SUCCESS
        calls = []

        def scrape_twitter_query(
            self, url, username, max_tweets, stop_date=None, *, skip_navigation=False,
        ):
            self.calls.append((url, username, skip_navigation))
            return {object()}

    monkeypatch.setattr("main.time.sleep", lambda _seconds: None)
    timelines = TimelineScraper()

    results, outcome = _scrape_user_monitor_batch(
        ProfileScraper(),
        timelines,
        ["target"],
        max_tweets=20,
        collect_posts=True,
        tab_pool=None,
    )

    assert len(results[0][2]) == 1
    assert results[0][3:] == ("dom_changed", "success")
    assert timelines.calls == [("https://x.com/target", "target", True)]
    assert outcome is ScrapeOutcome.DOM_CHANGED


def test_user_timeline_is_skipped_when_profile_page_is_unavailable(monkeypatch):
    class ProfileScraper:
        last_outcome = ScrapeOutcome.NO_NEW_CONTENT

        def scrape_profile(self, _username, *, skip_navigation=False):
            return None

    class TimelineScraper:
        calls = []

        def scrape_twitter_query(self, *_args, **_kwargs):
            self.calls.append(True)
            return set()

    monkeypatch.setattr("main.time.sleep", lambda _seconds: None)
    timelines = TimelineScraper()

    results, _outcome = _scrape_user_monitor_batch(
        ProfileScraper(),
        timelines,
        ["missing"],
        max_tweets=20,
        collect_posts=True,
        tab_pool=None,
    )

    assert results[0][3:] == ("no_new_content", "not_attempted")
    assert timelines.calls == []


def test_timeline_parser_can_reuse_the_current_page(monkeypatch):
    class Driver:
        def get(self, _url):
            pytest.fail("current-page parsing must not navigate")

        def find_element(self, *_args):
            return type("Column", (), {"text": "This account hasn't posted"})()

    class Wait:
        def __init__(self, *_args):
            pass

        def until(self, _predicate):
            return True

    monkeypatch.setattr("src.scraper.tweet_scraper.WebDriverWait", Wait)
    scraper = SearchScrapper(Driver())

    assert scraper.scrape_twitter_query(
        "https://x.com/target",
        "target",
        max_tweets=20,
        skip_navigation=True,
    ) == set()
    assert scraper.last_outcome is ScrapeOutcome.NO_NEW_CONTENT


def test_user_timeline_keeps_own_posts_and_optional_reposts():
    def tweet(tweet_id, author, *, repost=False, reposted_by=None):
        return Tweet(
            ID=tweet_id,
            author=author,
            fullName=None,
            content="text",
            timestamp="2026-08-25T10:00:00Z",
            retweets=None,
            likes=None,
            hashtag=None,
            views=None,
            comments=None,
            bookmarks=None,
            image_url=None,
            is_retweet=repost,
            retweeted_by=reposted_by,
        )

    own = tweet("1", "target")
    unrelated = tweet("2", "someone_else")
    repost = tweet("3", "original_author", repost=True)

    without_reposts = _filter_user_timeline(
        {own, unrelated, repost}, "target", include_reposts=False,
    )
    with_reposts = _filter_user_timeline(
        {own, unrelated, repost}, "target", include_reposts=True,
    )

    assert {item.ID for item in without_reposts} == {"1"}
    assert {item.ID for item in with_reposts} == {"1", "3"}
    assert next(item for item in with_reposts if item.ID == "3").retweeted_by == "target"


def test_profile_timeline_confirms_missing_posts_before_recording_deletion():
    observed = Tweet(
        ID="1",
        author="target",
        fullName=None,
        content="visible",
        timestamp="2026-10-18T10:00:00Z",
        retweets=None,
        likes=None,
        hashtag=None,
        views=None,
        comments=None,
        bookmarks=None,
        image_url=None,
    )

    class Writer:
        engine = object()
        table_suffix = "live"
        changes = []

        def find_missing_user_posts(self, username, observed_ids, oldest_seen, *, limit):
            assert username == "target"
            assert observed_ids == {"1"}
            assert oldest_seen == datetime(2026, 10, 18, 10, tzinfo=timezone.utc)
            assert limit == 5
            return [
                {"tweet_id": "2", "url": "https://x.com/target/status/2"},
                {"tweet_id": "3", "url": "https://x.com/target/status/3"},
            ]

        def fetch_tweet_metadata(self, tweet_id, _sources):
            return {"text": "old", "username": "target", "target": "target"}

        def insert_post_changes(self, rows):
            self.changes.extend(rows)

    class Scraper:
        last_outcome = ScrapeOutcome.SUCCESS

        def scrape_tweet_page(self, url, max_comments=0):
            assert max_comments == 0
            return {"deleted": url.endswith("/3"), "text": "old", "comments": []}

    writer = Writer()

    assert _reconcile_user_timeline_deletions(
        Scraper(), writer, "target", [observed], logging.getLogger("test"),
    ) == 1
    assert [row["tweet_id"] for row in writer.changes] == [3]


def test_profile_discovery_requires_three_posts_on_the_same_day(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("CREATE TABLE user_features_live (username TEXT)"))
        conn.execute(text(
            "CREATE TABLE tweets_hashtags_posts_live "
            "(username TEXT, publication_date TEXT)"
        ))
        conn.execute(
            text("INSERT INTO user_features_live (username) VALUES ('existing')"),
        )
        conn.execute(text(
            "INSERT INTO tweets_hashtags_posts_live (username, publication_date) "
            "VALUES (:username, :publication_date)"
        ), [
            {"username": "qualifies", "publication_date": f"2026-10-20 0{hour}:00:00"}
            for hour in range(3)
        ] + [
            {"username": "split_days", "publication_date": "2026-10-20 01:00:00"},
            {"username": "split_days", "publication_date": "2026-10-20 02:00:00"},
            {"username": "split_days", "publication_date": "2026-10-21 01:00:00"},
        ])

    monkeypatch.setattr(scraper_main, "_profile_target_cache", [])
    monkeypatch.setattr(scraper_main, "_profile_target_cache_at", 0.0)
    writer = type("Writer", (), {"engine": engine, "table_suffix": "live"})()

    users = scraper_main._get_profile_target_users(writer, logging.getLogger("test"), 3)

    assert set(users) == {"existing", "qualifies"}


class TestLoadConfig:
    def test_load_yaml(self, tmp_path):
        config_file = tmp_path / "config.yaml"
        config_file.write_text(
            "users:\n  - testuser\nhashtags:\n  - python\n"
            "max_tweets_per_query: 10\nhashtag_batch_size: 2\n"
            "hashtags_worker_enabled: false\nusers_worker_interval_seconds: 45\n"
            "x_id_enrichment_enabled: false\n"
            "profile_discovery_min_daily_posts: 5\n"
            "db:\n  enabled: false\n"
        )
        cfg = load_config(config_file)
        assert cfg.users == ["testuser"]
        assert cfg.hashtags == ["python"]
        assert cfg.max_tweets_per_query == 10
        assert cfg.hashtag_batch_size == 2
        assert cfg.hashtags_worker_enabled is False
        assert cfg.hashtags_worker_interval_seconds is None
        assert cfg.users_worker_interval_seconds == 45
        assert cfg.x_id_enrichment_enabled is False
        assert cfg.profile_discovery_min_daily_posts == 5
        assert cfg.post_changes_worker_enabled is False
        assert cfg.db.enabled is False

    @pytest.mark.parametrize(
        ("db_enabled", "worker_setting", "expected"),
        ((True, None, True), (True, False, False), (False, True, False)),
    )
    def test_post_change_worker_requires_db_and_defaults_on(
        self,
        tmp_path,
        db_enabled,
        worker_setting,
        expected,
    ):
        worker_line = (
            "" if worker_setting is None
            else f"post_changes_worker_enabled: {str(worker_setting).lower()}\n"
        )
        config_file = tmp_path / "config.yaml"
        config_file.write_text(
            f"{worker_line}db:\n  enabled: {str(db_enabled).lower()}\n",
            encoding="utf-8",
        )

        assert load_config(config_file).post_changes_worker_enabled is expected

    def test_no_follow_targets_field(self, tmp_path):
        config_file = tmp_path / "config.yaml"
        config_file.write_text("users:\n  - testuser\n")
        cfg = load_config(config_file)
        assert not hasattr(cfg, "follow_targets")

    def test_change_check_defaults(self, tmp_path):
        config_file = tmp_path / "config.yaml"
        config_file.write_text("users:\n  - testuser\n")
        cfg = load_config(config_file)
        assert cfg.change_check_first_days == 1
        assert cfg.change_check_early_days == 7
        assert cfg.change_check_late_days == 30

    def test_change_check_custom(self, tmp_path):
        config_file = tmp_path / "config.yaml"
        config_file.write_text(
            "users:\n  - testuser\n"
            "change_check_first_days: 2\n"
            "change_check_early_days: 14\n"
            "change_check_late_days: 60\n"
        )
        cfg = load_config(config_file)
        assert cfg.change_check_first_days == 2
        assert cfg.change_check_early_days == 14
        assert cfg.change_check_late_days == 60

    def test_load_nonexistent(self, tmp_path, monkeypatch):
        for key in list(os.environ):
            if key.startswith("SCRAPER_"):
                monkeypatch.delenv(key, raising=False)
        cfg = load_config(tmp_path / "nope.yaml")
        assert cfg.users == []

    def test_load_empty(self, tmp_path, monkeypatch):
        for key in list(os.environ):
            if key.startswith("SCRAPER_"):
                monkeypatch.delenv(key, raising=False)
        config_file = tmp_path / "config.yaml"
        config_file.write_text("")
        cfg = load_config(config_file)
        assert cfg.users == []


class TestValidatedInt:
    def test_valid(self):
        assert _validated_int({"key": 42}, "key", 0) == 42

    def test_string(self):
        assert _validated_int({"key": "100"}, "key", 0) == 100

    def test_default(self):
        assert _validated_int({}, "key", 99) == 99

    def test_invalid(self):
        with pytest.raises(ValueError, match="must be a valid"):
            _validated_int({"key": "abc"}, "key", 0)

    def test_negative(self):
        with pytest.raises(ValueError, match="must be.*non-negative"):
            _validated_int({"key": -5}, "key", 0)


def test_hashtag_rotation_handles_dynamic_lists_and_throttling():
    targets = ["a", "b", "c", "d", "e"]
    batch, cursor = _rotating_batch(targets, cursor=4, batch_size=3)
    assert batch == ["e", "a", "b"]

    # A throttle after two attempts resumes at "b", not the failed target "a".
    cursor = _advance_rotation_cursor(cursor, attempted=2, target_count=len(targets))
    assert _rotating_batch(targets, cursor, 3) == (["b", "c", "d"], 1)
    assert _rotating_batch(["new"], cursor, 3) == (["new"], 0)
    assert _rotating_batch([], cursor, 3) == ([], 0)

    streak, throttled = _update_hashtag_timeout_streak(
        ScrapeOutcome.NO_NEW_CONTENT,
        elapsed_seconds=15.0,
        current_streak=2,
    )
    assert (streak, throttled) == (0, False)
    for expected in (1, 2, 3):
        streak, throttled = _update_hashtag_timeout_streak(
            ScrapeOutcome.NO_NEW_CONTENT,
            elapsed_seconds=16.0,
            current_streak=streak,
        )
        assert streak == expected
        assert throttled is (expected == 3)
