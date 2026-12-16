"""001 — Add hot-path indexes for tweets, profiles, changes, sentiment.

These match the most common WHERE / GROUP BY patterns in api/main.py:
  - tweets filtered by (username, publication_date) on the user-timeline table
  - tweets filtered by (target, publication_date) on the hashtag table
  - post_changes filtered by tweet_id
  - user_profiles sorted per-user by id (latest snapshot)
  - tweet_sentiment joined by tweet_id + label

MySQL silently ignores `CREATE INDEX IF NOT EXISTS` (unsupported pre-8.0),
so we look up information_schema first and only issue DDL when missing.
Column-existence is also checked — the live schema was reorganised after
this migration was first drafted, and this migration has to stay a no-op
on columns that never existed so the rest of the chain can run.
"""

from __future__ import annotations

from sqlalchemy import text

# (table_basename, index_name, list of required columns)
_INDEXES: list[tuple[str, str, list[str]]] = [
    ("tweets_users_posts", "idx_user_pubdate", ["username", "publication_date"]),
    ("tweets_users_posts", "idx_pubdate", ["publication_date"]),
    ("tweets_hashtags_posts", "idx_target_pubdate", ["target", "publication_date"]),
    ("tweets_hashtags_posts", "idx_pubdate", ["publication_date"]),
    ("post_changes", "idx_tweet_id", ["tweet_id"]),
    ("user_profiles", "idx_username", ["username"]),
    ("tweet_sentiment", "idx_tweet_label", ["tweet_id", "label"]),
    ("comment_sentiment", "idx_tweet_label", ["tweet_id", "label"]),
    ("network_edges", "idx_source_target", ["source", "target"]),
    ("network_edges", "idx_edge_type_weight", ["edge_type", "weight"]),
]


def upgrade(conn, suffix: str) -> None:
    for base, idx_name, columns in _INDEXES:
        tbl = f"{base}_{suffix}"
        # Skip if the table doesn't exist yet — some tables (e.g. chameleon)
        # are created lazily by api.db's _run_migrations.
        table_exists = conn.execute(
            text(
                "SELECT COUNT(*) FROM information_schema.tables "
                "WHERE table_schema = DATABASE() AND table_name = :tbl"
            ),
            {"tbl": tbl},
        ).scalar()
        if not table_exists:
            continue

        # Column-existence guard: every column in this index must exist on the
        # live table. Drafting this migration against an evolving schema left
        # some stale column names; skipping silently is correct here because
        # the index is only a performance hint.
        missing_cols = False
        for col in columns:
            col_exists = conn.execute(
                text(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    "WHERE table_schema = DATABASE() AND table_name = :tbl "
                    "AND column_name = :col"
                ),
                {"tbl": tbl, "col": col},
            ).scalar()
            if not col_exists:
                missing_cols = True
                break
        if missing_cols:
            continue

        idx_exists = conn.execute(
            text(
                "SELECT COUNT(*) FROM information_schema.statistics "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND index_name = :idx"
            ),
            {"tbl": tbl, "idx": idx_name},
        ).scalar()
        if idx_exists:
            continue

        cols_expr = ", ".join(f"`{c}`" for c in columns)
        conn.execute(text(f"CREATE INDEX `{idx_name}` ON `{tbl}` ({cols_expr})"))
