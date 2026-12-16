"""005 — Persist ``taxonomy_version`` alongside derived data.

The paper's reproducibility story requires that every row produced by
the classifier/scoring pipeline can be linked back to the
``taxonomy_version`` that was live when the row was written. See
``paper/methodology/taxonomy-versioning.md``.

This migration adds a nullable ``taxonomy_version VARCHAR(16)`` column
to the three tables that matter:

* ``user_features_<suffix>`` — per-user feature rows (the plan names this
  table ``scraper_features`` after the pending rename; the live name is
  ``user_features`` so we migrate that).
* ``tweet_sentiment_<suffix>`` — per-tweet sentiment scores.
* ``suspicious_snapshots_<suffix>`` — pre-computed suspicion snapshots
  (created lazily by later code paths).

Null on existing rows is intentional: we do not know which taxonomy
version produced historical data, and back-stamping it would be a lie.
Future writes will stamp the current version.

Idempotent: each column is added only when the table exists *and* the
column does not.
"""

from __future__ import annotations

from sqlalchemy import text


_TABLES = (
    "user_features",
    "tweet_sentiment",
    "suspicious_snapshots",
)


def upgrade(conn, suffix: str) -> None:
    for base in _TABLES:
        tbl = f"{base}_{suffix}"
        table_exists = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.tables "
            "WHERE table_schema = DATABASE() AND table_name = :tbl"
        ), {"tbl": tbl}).scalar()
        if not table_exists:
            continue

        col_exists = conn.execute(text(
            "SELECT COUNT(*) FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = :tbl "
            "AND column_name = 'taxonomy_version'"
        ), {"tbl": tbl}).scalar()
        if col_exists:
            continue

        conn.execute(text(
            f"ALTER TABLE `{tbl}` ADD COLUMN `taxonomy_version` VARCHAR(16) NULL"
        ))
