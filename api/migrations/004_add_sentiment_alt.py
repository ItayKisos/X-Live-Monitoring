"""004 — Sibling sentiment table for multi-model agreement.

The primary sentiment output lives in ``tweet_sentiment_<suffix>`` and is
produced by the live scraping loop (pysentimiento + googletrans). For the
paper we need a *second*, independently-scored track so we can publish a
model-agreement table.

To keep that second track from fighting with the primary one (different
release cadences, different review thresholds), we store it separately:

    tweet_sentiment_alt_<suffix>
      tweet_id        BIGINT   PK
      model_used      VARCHAR  e.g. "xlm-r-twitter"
      model_version   VARCHAR  HF model hash or semver
      compound_score  FLOAT    pos_prob - neg_prob (same convention as primary)
      label           VARCHAR  negative | neutral | positive
      scored_at       DATETIME

See ``scripts/rescore_sentiment.py`` for the writer and
``paper/notebooks/sentiment_agreement.py`` for the consumer.

Idempotent: ``CREATE TABLE IF NOT EXISTS`` is a no-op on re-run.
"""

from __future__ import annotations

from sqlalchemy import text


def upgrade(conn, suffix: str) -> None:
    tbl = f"tweet_sentiment_alt_{suffix}"
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
        f"  tweet_id BIGINT PRIMARY KEY,"
        f"  model_used VARCHAR(64) NOT NULL,"
        f"  model_version VARCHAR(64) NOT NULL,"
        f"  compound_score FLOAT,"
        f"  label VARCHAR(16),"
        f"  scored_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  INDEX idx_model (model_used),"
        f"  INDEX idx_label (label)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    ))
