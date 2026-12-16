"""006 — Raw features table + candidate promotion ledger.

Two new tables for the K-Means labeling pipeline (see plan
``candidate-labeling-clustering`` v2):

* ``user_features_raw_<suffix>`` — EAV mirror of ``user_features_<suffix>``
  storing un-normalized totals/counts (no division by time/posts). Lives
  alongside the rate-normalized table so we can run clustering on either
  representation and compare. The two are written in lockstep by the
  feature extractor (single transaction per username) so they cannot
  desync. Stamped with ``taxonomy_version`` for paper reproducibility.

* ``promoted_candidates_<suffix>`` — ledger of hashtag-discovered authors
  that the team manually promoted into ``config.users``. Lets the
  clustering notebook color-code rows by data-completeness (pending /
  partial / complete) instead of silently skipping users whose scrape
  hasn't accumulated yet.

Idempotent: ``CREATE TABLE IF NOT EXISTS``.
"""

from __future__ import annotations

from sqlalchemy import text


def upgrade(conn, suffix: str) -> None:
    raw_tbl = f"user_features_raw_{suffix}"
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{raw_tbl}` ("
        f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
        f"  username VARCHAR(255) NOT NULL,"
        f"  feature_name VARCHAR(255) NOT NULL,"
        f"  value DOUBLE,"
        f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  taxonomy_version VARCHAR(16) NULL,"
        f"  INDEX idx_{raw_tbl}_username (username),"
        f"  INDEX idx_{raw_tbl}_feature (feature_name)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    ))

    ledger_tbl = f"promoted_candidates_{suffix}"
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{ledger_tbl}` ("
        f"  username VARCHAR(255) NOT NULL PRIMARY KEY,"
        f"  promoted_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  candidate_score_at_promotion DOUBLE,"
        f"  posts_at_promotion INT,"
        f"  source VARCHAR(64) NOT NULL DEFAULT 'hashtag_clustering',"
        f"  status ENUM('pending','partial','complete') "
        f"          NOT NULL DEFAULT 'pending',"
        f"  status_updated_at DATETIME NOT NULL "
        f"          DEFAULT CURRENT_TIMESTAMP "
        f"          ON UPDATE CURRENT_TIMESTAMP,"
        f"  INDEX idx_{ledger_tbl}_status (status)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    ))
