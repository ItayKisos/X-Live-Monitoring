from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from api import main
from src.config.config import ScraperConfig


def test_overview_posting_rates(client, monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    monkeypatch.setattr(main, "_get_engine", lambda: engine)
    monkeypatch.setattr(main, "_get_suffix", lambda: "test")
    monkeypatch.setattr(main, "_load_taxonomy", lambda: {"Technology": {"topic": ["topic"], "entity": ["other"]}})
    monkeypatch.setattr(main, "load_config", lambda _path: ScraperConfig(profile_discovery_min_daily_posts=3))

    with engine.begin() as conn:
        for source in ("users", "hashtags"):
            conn.exec_driver_sql(
                f"CREATE TABLE tweets_{source}_posts_test ("
                "id INTEGER PRIMARY KEY, username TEXT COLLATE NOCASE, publication_date TEXT, "
                "target TEXT, hashtags TEXT)"
            )
        conn.exec_driver_sql(
            "INSERT INTO tweets_users_posts_test (id, username, publication_date) VALUES "
            "(1, 'alice', '2026-01-01 00:00:00'), (2, 'alice', '2026-01-03 23:59:59'), "
            "(4, 'outsider', '2026-01-03'), (8, 'alice', NULL), (9, NULL, '2026-01-03')"
        )
        conn.exec_driver_sql(
            "INSERT INTO tweets_hashtags_posts_test (id, username, publication_date, target) VALUES "
            "(1, 'ALICE', '2026-01-01', 'topic'), (3, 'ALICE', '2026-01-03', 'topic'), "
            "(2, 'alice', '2026-01-03', 'topic'), "
            "(5, 'outsider', '2026-01-01', 'other'), (6, 'another', '2026-01-03', 'topic')"
        )
        conn.exec_driver_sql(
            "INSERT INTO tweets_hashtags_posts_test (id, username, publication_date, target) VALUES (?, ?, ?, 'topic')",
            [
                (10 + user_index * 3 + post_index, username, "2025-12-31")
                for user_index, username in enumerate(("Alice", "Bob", "outsider", "another"))
                for post_index in range(3)
            ] + [(22 + i, "Casey", f"2025-12-{29 + i}") for i in range(3)],
        )
        conn.exec_driver_sql("CREATE TABLE user_monitor_schedule_test (username TEXT, eligible INTEGER)")
        conn.exec_driver_sql(
            "INSERT INTO user_monitor_schedule_test VALUES ('Bob', 1), ('Alice', 1), ('Casey', 1), ('outsider', 0)"
        )

    def overview(**params):
        response = client.get("/api/analytics/overview", params=params)
        assert response.status_code == 200
        return response.json()

    interval = {"date_from": "2026-01-01", "date_to": "2026-01-03"}
    expected_users = [
        {"username": "Alice", "avg_posts_per_day": 1.0},
        {"username": "Bob", "avg_posts_per_day": 0.0},
        {"username": "Casey", "avg_posts_per_day": 0.0},
    ]
    for params in (interval, {**interval, "granularity": "monthly", "compare": True}):
        data = overview(**params)
        assert data["users_with_three_post_day"] == 0
        assert data["authors_by_peak_daily_posts"] == {"1": 2, "2": 1}
        assert data["total_post_authors"] == 5
        assert data["avg_posts_per_user_per_day"] == 2 / 3
        assert data["avg_posts_per_tracked_user_per_day"] == 0.5
        assert data["avg_posts_per_day_by_user"] == expected_users
    assert data["total_tweets"] == 7
    assert "avg_posts_per_user_per_day" not in data["previous"]

    all_time = overview()
    assert all_time["users_with_three_post_day"] == 4
    assert all_time["authors_by_peak_daily_posts"] == {"1": 1, "3": 4}
    assert all_time["avg_posts_per_user_per_day"] == 21 / (5 * 6)
    assert all_time["avg_posts_per_tracked_user_per_day"] == 9 / (2 * 6)

    filtered = overview(**interval, username="ALICE", source="hashtags", hashtag="topic")
    assert filtered["total_post_authors"] == 5
    assert filtered["avg_posts_per_user_per_day"] == 1 / 3
    assert filtered["avg_posts_per_tracked_user_per_day"] == 1 / 3
    assert filtered["avg_posts_per_day_by_user"] == [{"username": "Alice", "avg_posts_per_day": 1 / 3}]
    domain_filtered = overview(**interval, source="hashtags", domain="Technology", taxonomy_level="topic")
    assert domain_filtered["avg_posts_per_user_per_day"] == 1 / 3
    assert domain_filtered["avg_posts_per_tracked_user_per_day"] == 1 / 6
    assert overview(**interval, source="users")["avg_posts_per_user_per_day"] == 0.5

    monkeypatch.setattr(main, "load_config", lambda _path: ScraperConfig(profile_discovery_min_daily_posts=2))
    empty = overview(date_from="2026-01-02", date_to="2026-01-02")
    assert empty["profile_discovery_min_daily_posts"] == 2
    assert empty["authors_by_peak_daily_posts"] == {}
    assert (empty["users_with_three_post_day"], empty["total_post_authors"]) == (0, 5)
    assert empty["avg_posts_per_user_per_day"] is None
    assert empty["avg_posts_per_tracked_user_per_day"] == 0.0
    assert [row["avg_posts_per_day"] for row in empty["avg_posts_per_day_by_user"]] == [0.0, 0.0, 0.0]
    assert overview(username="nobody")["avg_posts_per_user_per_day"] is None

    with engine.begin() as conn:
        conn.exec_driver_sql("DROP TABLE user_monitor_schedule_test")
    missing_schedule = overview(**interval)
    assert missing_schedule["profile_discovery_min_daily_posts"] == 2
    assert missing_schedule["avg_posts_per_user_per_day"] == 2 / 3
    assert missing_schedule["avg_posts_per_tracked_user_per_day"] is None
    assert missing_schedule["avg_posts_per_day_by_user"] is None

    with engine.begin() as conn:
        conn.exec_driver_sql(
            "INSERT INTO tweets_users_posts_test (id, username, publication_date) "
            "VALUES (7, 'Alice', '2026-01-03 12:00:00')"
        )
    assert overview(**interval)["users_with_three_post_day"] == 1
    assert overview()["users_with_three_post_day"] == 4
