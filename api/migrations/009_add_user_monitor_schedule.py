"""009 - persistent fair scheduling for daily user monitoring."""

from sqlalchemy import text

from src.scraper.profile_schedule import create_table_sql


def upgrade(conn, suffix: str) -> None:
    conn.execute(text(create_table_sql(suffix)))
