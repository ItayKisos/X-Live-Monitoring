"""012 - persistent scheduling for post edit and deletion checks."""

from sqlalchemy import text

from src.scraper.post_check_schedule import create_table_sql


def upgrade(conn, suffix: str) -> None:
    conn.execute(text(create_table_sql(suffix)))
