"""003 — Per-reviewer label rounds table.

The consensus-label table ``user_labels_<suffix>`` stores one row per user
and overwrites on each edit. That works fine for the live dashboard but
it can't carry inter-annotator agreement (IAA) data for the paper.

This migration adds a *companion* table — it does **not** migrate or
rewrite any existing labels. Existing rows in ``user_labels_<suffix>``
remain the "final consensus" label.

    user_label_rounds_<suffix>
      id          BIGINT   PK
      username    VARCHAR  the handle being reviewed
      reviewer    VARCHAR  free-text reviewer id (initials, email, etc.)
      label       VARCHAR  same vocabulary as user_labels + research labels
      note        TEXT     free-text justification (optional)
      round       INT      1, 2, 3 — labeling pass number
      assigned_at DATETIME when the review was submitted

The ``UNIQUE (username, reviewer, round)`` key lets one reviewer submit
at most one label per user per round — enforcing the protocol in
``paper/methodology/labeling-protocol.md`` at the DB layer.

Idempotent: ``CREATE TABLE IF NOT EXISTS`` is a no-op on re-run.
"""

from __future__ import annotations

from sqlalchemy import text


def upgrade(conn, suffix: str) -> None:
    tbl = f"user_label_rounds_{suffix}"
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
        f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
        f"  username VARCHAR(255) NOT NULL,"
        f"  reviewer VARCHAR(64) NOT NULL,"
        f"  label VARCHAR(50) NOT NULL,"
        f"  note TEXT,"
        f"  round INT NOT NULL DEFAULT 1,"
        f"  assigned_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  UNIQUE KEY uq_user_reviewer_round (username, reviewer, round),"
        f"  INDEX idx_username (username),"
        f"  INDEX idx_reviewer (reviewer)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    ))
