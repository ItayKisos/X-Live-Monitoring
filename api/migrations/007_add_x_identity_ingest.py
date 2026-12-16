"""007 - stable X identity queue and final-table columns."""

from __future__ import annotations

from sqlalchemy import text

from x_user_id_live_resolver.db import upgrade_schema


_IDENTITY_COLUMNS = (
    ("x_user_id", "VARCHAR(32) NULL"),
    ("x_user_id_status", "VARCHAR(16) NULL"),
    ("x_resolved_username", "VARCHAR(15) NULL"),
    ("x_user_id_checked_at", "DATETIME NULL"),
    ("identity_queue_id", "BIGINT NULL"),
)


def upgrade(conn, suffix: str) -> None:
    tables = (
        f"tweets_users_posts_{suffix}",
        f"tweets_hashtags_posts_{suffix}",
        f"user_profiles_{suffix}",
    )
    for table in tables:
        if not _table_exists(conn, table):
            continue
        for column, ddl in _IDENTITY_COLUMNS:
            if not _column_exists(conn, table, column):
                conn.execute(text(f"ALTER TABLE `{table}` ADD COLUMN `{column}` {ddl}"))
        for index, column in (
            (f"idx_{table}_x_user_id", "x_user_id"),
            (f"idx_{table}_x_user_id_status", "x_user_id_status"),
            (f"idx_{table}_identity_queue_id", "identity_queue_id"),
        ):
            if not _index_exists(conn, table, index):
                conn.execute(text(f"CREATE INDEX `{index}` ON `{table}` (`{column}`)"))

    profiles = f"user_profiles_{suffix}"
    unique_name = f"uq_{profiles}_identity_queue_id"
    if _table_exists(conn, profiles) and not _index_exists(conn, profiles, unique_name):
        conn.execute(text(
            f"CREATE UNIQUE INDEX `{unique_name}` ON `{profiles}` (`identity_queue_id`)"
        ))

    upgrade_schema(conn, suffix)


def _table_exists(conn, table: str) -> bool:
    return conn.execute(text(
        "SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() "
        "AND table_name=:table"
    ), {"table": table}).first() is not None


def _column_exists(conn, table: str, column: str) -> bool:
    return conn.execute(text(
        "SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() "
        "AND table_name=:table AND column_name=:column"
    ), {"table": table, "column": column}).first() is not None


def _index_exists(conn, table: str, index: str) -> bool:
    return conn.execute(text(
        "SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() "
        "AND table_name=:table AND index_name=:index"
    ), {"table": table, "index": index}).first() is not None
