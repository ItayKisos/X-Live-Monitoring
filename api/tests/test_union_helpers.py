"""Unit tests for the consolidated tweet-table union helpers.

These tests check the SQL fragment shape, not actual query behavior — they
catch regressions where the canonical user-wins dedup rule gets dropped or
inverted (e.g. ``MAX(_src)`` slipping back in).
"""

from __future__ import annotations

import re

from api.helpers.sql import (
    union_tweets,
    union_tweets_user,
    union_tweets_cte,
)


class TestUnionTweets:
    def test_includes_both_tables(self):
        sql = union_tweets("live", "id, username")
        assert "tweets_users_posts_live" in sql
        assert "tweets_hashtags_posts_live" in sql

    def test_uses_not_exists_dedup(self):
        sql = union_tweets("live", "id")
        assert "NOT EXISTS" in sql
        # The dedup must subselect from the user-table so user-wins.
        assert re.search(r"NOT EXISTS\s*\(SELECT 1 FROM `tweets_users_posts_live`", sql)

    def test_column_list_is_passed_through(self):
        sql = union_tweets("live", "id, text, hashtags")
        assert "SELECT id, text, hashtags FROM" in sql

    def test_extra_where_is_applied_to_both_legs(self):
        sql = union_tweets("live", "id", where="AND publication_date IS NOT NULL")
        # Should appear at least twice (once per leg).
        assert sql.count("AND publication_date IS NOT NULL") == 2


class TestUnionTweetsUser:
    def test_binds_username_param(self):
        sql = union_tweets_user("live", "id")
        assert ":u" in sql
        # Both legs filter on the same parameter, plus the NOT EXISTS
        # dedup subselect also scopes by username.
        assert sql.count("username = :u") == 3

    def test_dedup_scoped_to_username(self):
        sql = union_tweets_user("live", "id")
        assert "_ut.username = :u" in sql

    def test_custom_param_name(self):
        sql = union_tweets_user("live", "id", user_param="who")
        assert ":who" in sql
        assert ":u" not in sql or sql.count(":u") < sql.count(":who")


class TestUnionTweetsCTE:
    def test_uses_min_source_for_user_wins(self):
        # Canonical rule: 'hashtag' > 'user' lex, so MIN picks user.
        # Catching MAX() here is the whole point of this test.
        sql = union_tweets_cte("live")
        assert "MIN(_source)" in sql
        assert "MAX(_source)" not in sql

    def test_emits_cte_keyword(self):
        sql = union_tweets_cte("live")
        assert sql.strip().startswith("WITH combined AS")
        assert "deduped" in sql
