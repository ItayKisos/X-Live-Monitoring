"""014 - defer transient X identity lookup failures instead of dropping them."""

from __future__ import annotations

from x_user_id_live_resolver.db import upgrade_schema


def upgrade(conn, suffix: str) -> None:
    upgrade_schema(conn, suffix)
