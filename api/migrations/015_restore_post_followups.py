"""015 - queue future follow-ups for posts stored under the one-hour schedule."""

from src.config.config import load_config
from src.scraper.post_check_schedule import backfill_existing_posts


def upgrade(conn, suffix: str) -> None:
    config = load_config()
    backfill_existing_posts(
        conn,
        suffix,
        first_check_days=config.change_check_first_days,
        early_days=config.change_check_early_days,
        late_days=config.change_check_late_days,
    )
