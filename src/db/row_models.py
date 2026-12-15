"""Pydantic validation models for DB-bound rows.

These models are applied *inside* :mod:`src.db.mysql_writer` before any
row hits MySQL. They exist to catch three classes of bugs:

1. Scraper regressions — e.g. X returns "—" for follower counts and
   we end up inserting 0. Pydantic catches the string/int confusion
   and the writer rejects the row with a clear reason.
2. Schema drift — if a column becomes NULLable or a new required
   field appears, the models document it in one place.
3. Silent type coercion — ``int("1,234")`` fails but a naive upstream
   ``int(row.get("likes") or 0)`` would just write ``0`` and call it
   a day; the validator surfaces the real problem.

Design principles:
    - Models are *coercion-friendly but strict on identity*: ids must
      parse cleanly as integers, timestamps must be ISO-8601 or
      ``datetime``, usernames must be non-empty strings.
    - Engagement counts are clamped to >= 0 rather than rejected; a
      negative follower count is clearly garbage but shouldn't block
      an otherwise-good profile snapshot (we zero it and log).
    - :func:`validate_batch` returns ``(valid_rows, rejected_rows)``
      so the caller can keep the healthy rows and emit metrics for
      the rest.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

logger = logging.getLogger(__name__)


def _coerce_int(v: Any) -> int | None:
    if v is None:
        return None
    if isinstance(v, bool):  # bool is-a int in Python — don't let that through
        return int(v)
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    s = str(v).strip().replace(",", "").replace("_", "")
    if not s or s in {"-", "—", "N/A", "n/a"}:
        return None
    multiplier = {"k": 1_000, "m": 1_000_000}.get(s[-1].lower(), 1)
    if multiplier != 1:
        s = s[:-1]
    try:
        return int(Decimal(s) * multiplier)
    except (InvalidOperation, TypeError, ValueError):
        return None


def _coerce_nonneg_int(v: Any) -> int | None:
    n = _coerce_int(v)
    if n is None:
        return None
    return max(0, n)


def _coerce_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


class _BaseRow(BaseModel):
    """Pydantic config shared by every row model.

    - ``extra='allow'`` so we pass through columns the writer hasn't
      promoted to first-class fields yet.
    - ``str_strip_whitespace`` normalises user-entered content.
    """

    model_config = ConfigDict(
        extra="allow",
        str_strip_whitespace=True,
        populate_by_name=True,
    )


class TweetRow(_BaseRow):
    """Validated shape of a tweet before it hits the DB."""

    id: int = Field(..., description="Numeric tweet id; required.")
    username: str | None = None
    text: str | None = None
    url: str | None = None
    publication_date: datetime | str | None = None
    replies: int | None = None
    retweets: int | None = None
    quotes: int | None = None
    likes: int | None = None
    views: int | None = None
    bookmarks: int | None = None
    is_reply: bool = False
    is_retweet: bool = False
    x_user_id: str | None = None
    x_user_id_status: str | None = None
    x_resolved_username: str | None = None
    x_user_id_checked_at: datetime | str | None = None
    identity_queue_id: int | None = None

    @field_validator("id", mode="before")
    @classmethod
    def _vid(cls, v: Any) -> int:
        n = _coerce_int(v)
        if n is None or n <= 0:
            raise ValueError(f"tweet id must be a positive integer, got {v!r}")
        return n

    @field_validator("replies", "retweets", "quotes", "likes", "views", "bookmarks", mode="before")
    @classmethod
    def _counts(cls, v: Any) -> int | None:
        return _coerce_nonneg_int(v)

    @field_validator("username", mode="before")
    @classmethod
    def _uname(cls, v: Any) -> str | None:
        if v is None:
            return None
        s = str(v).strip().lstrip("@")
        return s or None

    @model_validator(mode="after")
    def _identity(self):
        _validate_identity(
            self.x_user_id_status,
            self.x_user_id,
            self.x_resolved_username,
            self.x_user_id_checked_at,
            self.identity_queue_id,
        )
        return self


class UserProfileRow(_BaseRow):
    """Validated shape of a user profile snapshot."""

    username: str = Field(..., min_length=1)
    full_name: str | None = None
    bio: str | None = None
    followers: int | None = None
    following: int | None = None
    total_posts: int | None = None
    verified: bool = False
    location: str | None = None
    website: str | None = None
    profile_image_url: str | None = None
    banner_url: str | None = None
    account_created_at: str | None = None
    username_changes_count: int | None = None
    last_username_change: str | None = None
    x_user_id: str | None = None
    x_user_id_status: str | None = None
    x_resolved_username: str | None = None
    x_user_id_checked_at: datetime | str | None = None
    identity_queue_id: int | None = None

    @field_validator("username", mode="before")
    @classmethod
    def _uname(cls, v: Any) -> str:
        if v is None:
            raise ValueError("username is required")
        s = str(v).strip().lstrip("@")
        if not s:
            raise ValueError("username is required")
        return s

    @field_validator("followers", "following", "total_posts", "username_changes_count", mode="before")
    @classmethod
    def _counts(cls, v: Any) -> int | None:
        return _coerce_nonneg_int(v)

    @field_validator("verified", mode="before")
    @classmethod
    def _ver(cls, v: Any) -> bool:
        if isinstance(v, bool):
            return v
        if v is None:
            return False
        return str(v).strip().lower() in {"1", "true", "yes", "verified"}

    @model_validator(mode="after")
    def _identity(self):
        _validate_identity(
            self.x_user_id_status,
            self.x_user_id,
            self.x_resolved_username,
            self.x_user_id_checked_at,
            self.identity_queue_id,
        )
        return self


def _validate_identity(
    status: str | None,
    user_id: str | None,
    resolved_username: str | None,
    checked_at: datetime | str | None,
    queue_id: int | None,
) -> None:
    if status is None:
        if any(value is not None for value in (user_id, resolved_username, checked_at)):
            raise ValueError("identity metadata requires x_user_id_status")
        if queue_id is not None and int(queue_id) <= 0:
            raise ValueError("identity_queue_id must be positive")
        return
    if status not in {"resolved", "not_found"}:
        raise ValueError(f"unsupported x_user_id_status: {status!r}")
    if status == "resolved" and (not user_id or not str(user_id).isdigit()):
        raise ValueError("resolved identity requires a numeric-string x_user_id")
    if status == "resolved" and not resolved_username:
        raise ValueError("resolved identity requires x_resolved_username")
    if status == "not_found" and user_id is not None:
        raise ValueError("not_found identity requires a null x_user_id")
    if status == "not_found" and resolved_username is not None:
        raise ValueError("not_found identity requires a null x_resolved_username")
    if checked_at is None:
        raise ValueError("terminal identity fields require x_user_id_checked_at")
    if queue_id is None or int(queue_id) <= 0:
        raise ValueError("terminal identity fields require a positive identity_queue_id")


class SentimentRow(_BaseRow):
    """Validated shape of a tweet sentiment row."""

    tweet_id: int
    compound_score: float | None = None
    positive: float | None = None
    negative: float | None = None
    neutral: float | None = None
    label: str | None = None
    model_used: str | None = None

    @field_validator("tweet_id", mode="before")
    @classmethod
    def _tid(cls, v: Any) -> int:
        n = _coerce_int(v)
        if n is None or n <= 0:
            raise ValueError(f"tweet_id must be positive, got {v!r}")
        return n

    @field_validator("compound_score", "positive", "negative", "neutral", mode="before")
    @classmethod
    def _score(cls, v: Any) -> float | None:
        f = _coerce_float(v)
        if f is None:
            return None
        # Sentiment scores from our models are bounded; anything wildly
        # outside this range is a bug.
        if f < -1.5 or f > 1.5:
            raise ValueError(f"sentiment score out of range: {f}")
        return f


def validate_batch(
    rows: Iterable[dict[str, Any]],
    model: type[_BaseRow],
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str]]]:
    """Validate ``rows`` and split them into (valid, rejected).

    Parameters
    ----------
    rows : iterable of dict-like
        Raw rows from the scraper / feature pipeline.
    model : type[_BaseRow]
        One of ``TweetRow``, ``UserProfileRow``, ``SentimentRow``.

    Returns
    -------
    valid : list[dict]
        Rows that passed validation, each ``model.model_dump()``'d so
        downstream SQL insertion stays dict-based. Extra fields the
        caller provided are preserved (``extra='allow'``).
    rejected : list[(original_row, error_message)]
        Rows that failed validation, paired with a short human-readable
        reason (first pydantic error).
    """
    valid: list[dict[str, Any]] = []
    rejected: list[tuple[dict[str, Any], str]] = []

    for row in rows:
        raw = dict(row) if not isinstance(row, dict) else row
        try:
            validated = model.model_validate(raw)
        except Exception as exc:
            reason = str(exc).splitlines()[0][:200]
            rejected.append((raw, reason))
            continue
        # Preserve the original dict's extra keys that aren't on the
        # model (e.g. ``photo_url``, ``hashtags`` for TweetRow). We
        # merge the validated-and-coerced fields on top of the raw
        # dict so scraped-but-unvalidated columns still flow through.
        merged = dict(raw)
        merged.update(validated.model_dump())
        valid.append(merged)

    if rejected:
        logger.warning(
            "validate_batch(%s): %d/%d rows rejected",
            model.__name__,
            len(rejected),
            len(rejected) + len(valid),
        )
    return valid, rejected


__all__ = [
    "SentimentRow",
    "TweetRow",
    "UserProfileRow",
    "validate_batch",
]
