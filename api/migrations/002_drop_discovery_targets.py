"""002 — Drop the legacy discovery_targets table.

The profile-discovery feature was removed from the scraper, API, and dashboard
(see `AGENTS.md` changelog). We will design a replacement plan later; for now
the table is dead storage. Dropping it keeps the schema dump honest and
prevents confusion if someone stumbles on dormant rows.

`DROP TABLE IF EXISTS` is a no-op when the table was never created (e.g. on a
fresh install that never ran the discovery bootstrap), so this migration is
safe to apply on any deployment.
"""

from __future__ import annotations

from sqlalchemy import text


def upgrade(conn, suffix: str) -> None:
    tbl = f"discovery_targets_{suffix}"
    conn.execute(text(f"DROP TABLE IF EXISTS `{tbl}`"))
