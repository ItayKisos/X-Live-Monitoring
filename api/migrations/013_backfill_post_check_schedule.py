"""013 - seed the DB-backed post-check schedule from existing state."""

import json
import logging

from src.config.config import load_config
from src.scraper.post_check_schedule import backfill_existing_posts, import_legacy_state


logger = logging.getLogger("xmonitor.migrations")


def upgrade(conn, suffix: str) -> None:
    config = load_config()
    backfilled = backfill_existing_posts(
        conn,
        suffix,
        first_check_days=config.change_check_first_days,
        early_days=config.change_check_early_days,
        late_days=config.change_check_late_days,
    )

    state_path = config.output_dir / "post_checks.json"
    if not state_path.exists() and state_path.with_suffix(".bak").exists():
        state_path = state_path.with_suffix(".bak")

    imported = skipped = 0
    if state_path.exists():
        with state_path.open("r", encoding="utf-8") as handle:
            state = json.load(handle)
        if not isinstance(state, dict):
            raise ValueError(f"Legacy post-check state must be an object: {state_path}")
        imported, skipped = import_legacy_state(
            conn,
            suffix,
            state,
            first_days=config.change_check_first_days,
            early_days=config.change_check_early_days,
            late_days=config.change_check_late_days,
        )

    logger.info(
        "Post-check schedule migration processed %d DB posts and imported %d legacy entries (%d skipped)",
        backfilled,
        imported,
        skipped,
    )
