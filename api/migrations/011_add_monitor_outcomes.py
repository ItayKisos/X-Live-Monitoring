"""011 - record profile and post outcomes for each user-monitor visit."""

from src.scraper.profile_schedule import ensure_outcome_columns


def upgrade(conn, suffix: str) -> None:
    ensure_outcome_columns(conn, suffix)
