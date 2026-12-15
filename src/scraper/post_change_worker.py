"""Process due post edit/deletion checks from the persistent schedule."""

from __future__ import annotations

from datetime import datetime, timezone

from src.config.config import ScraperConfig
from src.scraper import post_check_schedule
from src.scraper.models import ScrapeOutcome
from src.scraper.change_detection import (
    classify_change,
    classify_change_category,
    diff_text,
    is_translation_artifact,
    is_truncation_artifact,
    normalize_for_edit_check,
    word_overlap,
)


_STOP_BATCH_OUTCOMES = {ScrapeOutcome.RATE_LIMITED, ScrapeOutcome.LOGIN_REQUIRED}


def run_due_checks(
    scraper,
    db_writer,
    max_per_cycle: int,
    max_comments: int,
    logger,
    config: ScraperConfig,
    cycle_metrics=None,
) -> int:
    """Claim and process at most ``max_per_cycle`` due posts."""

    completed = 0
    for _ in range(max(0, max_per_cycle)):
        claim = post_check_schedule.claim_due(
            db_writer.engine,
            db_writer.table_suffix,
        )
        if claim is None:
            break

        tweet_id = str(claim["tweet_id"])
        sources = _sources(claim)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        check_content = now <= claim["first_seen_at"] + post_check_schedule.EDIT_WINDOW
        try:
            result = scraper.scrape_tweet_page(
                claim["url"],
                max_comments=max_comments if check_content and "user" in sources else 0,
            )
            outcome = scraper.last_outcome
            if not outcome.is_success:
                post_check_schedule.fail(
                    db_writer.engine,
                    db_writer.table_suffix,
                    tweet_id,
                    outcome.value,
                )
                if outcome in _STOP_BATCH_OUTCOMES:
                    break
                continue

            deleted = _apply_result(
                scraper,
                db_writer,
                claim,
                result,
                sources,
                logger,
                cycle_metrics,
                check_content=check_content,
            )
            if deleted is None:
                outcome = scraper.last_outcome
                post_check_schedule.fail(
                    db_writer.engine,
                    db_writer.table_suffix,
                    tweet_id,
                    outcome.value,
                )
                if outcome in _STOP_BATCH_OUTCOMES:
                    break
                continue

            checked_at = datetime.now(timezone.utc)
            next_at = None if deleted else post_check_schedule.next_check_at(
                claim["first_seen_at"],
                checked_at,
                now=checked_at,
                first_days=config.change_check_first_days,
                early_days=config.change_check_early_days,
                late_days=config.change_check_late_days,
            )
            post_check_schedule.complete(
                db_writer.engine,
                db_writer.table_suffix,
                tweet_id,
                next_check_at=next_at,
                deleted=deleted,
                now=checked_at,
            )
            completed += 1
        except Exception as exc:
            try:
                post_check_schedule.fail(
                    db_writer.engine,
                    db_writer.table_suffix,
                    tweet_id,
                    f"{type(exc).__name__}: {exc}",
                )
            except Exception:
                logger.exception("Could not release post-check claim %s", tweet_id)
            raise
    return completed


def _apply_result(
    scraper,
    db_writer,
    claim: dict,
    result: dict,
    sources: set[str],
    logger,
    cycle_metrics,
    *,
    check_content: bool = True,
) -> bool | None:
    deleted = bool(result.get("deleted"))
    if not deleted and not check_content:
        return False

    tweet_id = str(claim["tweet_id"])
    url = claim["url"]
    source_label = format_sources(sources)
    meta = db_writer.fetch_tweet_metadata(tweet_id, sources)

    url_username = extract_username_from_url(url)
    meta_username = meta.get("username")
    if url_username and meta_username and url_username.lower() != meta_username.lower():
        logger.warning(
            "Tweet %s: URL username @%s != DB username @%s; skipping change check",
            tweet_id,
            url_username,
            meta_username,
        )
        return False

    current_text = result.get("text")
    previous_text = meta.get("text")

    def record_deletion() -> bool:
        db_writer.insert_post_changes([_build_change_row(
            tweet_id=tweet_id,
            username=meta_username,
            target=meta.get("target"),
            source=source_label,
            change_type="deleted",
            previous_text=previous_text,
            current_text=None,
            explanation=f"X displayed a deletion notice during {source_label} scrape",
            verified=True,
        )])
        if cycle_metrics:
            cycle_metrics.record_changes(1)
        return True

    if deleted:
        return record_deletion()

    if current_text is not None and previous_text is None:
        db_writer.update_tweet_text(tweet_id, current_text, sources)
    elif (
        current_text is not None
        and normalize_for_edit_check(previous_text) != normalize_for_edit_check(current_text)
    ):
        if is_truncation_artifact(previous_text, current_text):
            db_writer.update_tweet_text(tweet_id, current_text, sources)
            logger.debug("Truncation artifact for tweet %s; updating baseline", tweet_id)
        elif is_translation_artifact(previous_text, current_text):
            db_writer.update_tweet_text(tweet_id, current_text, sources)
            logger.info("Translation artifact for tweet %s; updating baseline", tweet_id)
        elif word_overlap(previous_text, current_text) < 0.25:
            logger.warning("Rejecting likely scrape error for tweet %s", tweet_id)
        else:
            confirmation = scraper.scrape_tweet_page(url, max_comments=0)
            if not scraper.last_outcome.is_success:
                return None
            if confirmation.get("deleted"):
                return record_deletion()
            confirmed_text = confirmation.get("text")
            if (
                confirmed_text is not None
                and normalize_for_edit_check(confirmed_text)
                == normalize_for_edit_check(current_text)
            ):
                category = classify_change_category(previous_text, current_text)
                if category == "genuine_edit":
                    db_writer.insert_post_changes([_build_change_row(
                        tweet_id=tweet_id,
                        username=meta_username,
                        target=meta.get("target"),
                        source=source_label,
                        change_type="edited",
                        previous_text=previous_text,
                        current_text=current_text,
                        diff_text=diff_text(previous_text, current_text),
                        explanation=f"Detected via {source_label} scrape (confirmed by re-scrape)",
                        verified=True,
                    )])
                    if cycle_metrics:
                        cycle_metrics.record_changes(1)
                db_writer.update_tweet_text(tweet_id, current_text, sources)
            else:
                logger.warning("Re-scrape mismatch for tweet %s; skipping change", tweet_id)

    if "user" in sources:
        comments = result.get("comments") or []
        if comments != (db_writer.fetch_user_post_comments(tweet_id) or []):
            db_writer.update_user_post_comments(tweet_id, comments)
    return False


def _sources(claim: dict) -> set[str]:
    sources = set()
    if claim.get("has_user_source"):
        sources.add("user")
    if claim.get("has_hashtag_source"):
        sources.add("hashtag")
    return sources


def format_sources(sources: set[str]) -> str:
    if sources == {"user"}:
        return "user"
    if sources == {"hashtag"}:
        return "hashtag"
    return "user+hashtag" if sources else "unknown"


def extract_username_from_url(url: str | None) -> str | None:
    try:
        parts = str(url).rstrip("/").split("/")
        status_index = parts.index("status")
        return parts[status_index - 1] if status_index >= 1 else None
    except (ValueError, IndexError):
        return None


def _build_change_row(
    *,
    tweet_id: str,
    username: str | None,
    target: str | None,
    source: str,
    change_type: str,
    previous_text: str | None,
    current_text: str | None,
    diff_text: str | None = None,
    explanation: str | None = None,
    verified: bool = False,
) -> dict:
    edit_distance, normalized_distance, significance = classify_change(
        previous_text,
        current_text,
    )
    category = (
        classify_change_category(previous_text, current_text)
        if change_type == "edited"
        else "genuine_edit"
    )
    return {
        "tweet_id": int(tweet_id),
        "username": username,
        "target": target,
        "source": source,
        "change_type": change_type,
        "previous_text": _truncate(previous_text),
        "current_text": _truncate(current_text),
        "diff_text": _truncate(diff_text),
        "explanation": explanation,
        "edit_distance": edit_distance,
        "edit_distance_normalized": normalized_distance,
        "change_significance": significance,
        "change_category": category,
        "verified": verified,
    }


def _truncate(value: str | None, limit: int = 2000) -> str | None:
    if value is None or len(value) <= limit:
        return value
    return value[: limit - 3] + "..."
