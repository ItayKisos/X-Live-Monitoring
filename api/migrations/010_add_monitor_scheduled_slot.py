"""010 - preserve the daily user-monitor cadence across retries and restarts."""

from src.scraper.profile_schedule import ensure_scheduled_for_column


def upgrade(conn, suffix: str) -> None:
    ensure_scheduled_for_column(conn, suffix)
