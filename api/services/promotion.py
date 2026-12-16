"""Shared candidate-promotion logic.

Lives outside the CLI script (``scripts/promote_candidates.py``) and
the FastAPI router so both can call into the same code path. That way
the dashboard "Promote" button, the in-notebook preview, and a
power-user terminal session always compute identical results.

Validation gates (in order):
  1. Lexical — username matches X's regex ``^[A-Za-z0-9_]{1,15}$``.
  2. Dedup — not already in ``config.users`` or ``config.profile_users``
     (case-insensitive).
  3. Existence — either has a row in ``user_profiles_<suffix>`` (already
     validated by the scraper) **or** ``HEAD https://x.com/<u>`` returns
     2xx. Rate-limited to 1 req/sec; can be skipped via
     ``skip_x_validation``.

The "apply" path edits ``config/config.yaml`` via ruamel.yaml so
comments and quoting survive the round-trip, then upserts a row into
``promoted_candidates_<suffix>`` with ``status='pending'``.
"""

from __future__ import annotations

import logging
import re
import time
from pathlib import Path
from typing import Any, Iterable
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from sqlalchemy import text

from api.db import CONFIG_PATH, get_engine, get_suffix
from api.routers.candidates import _compute_candidates

logger = logging.getLogger("xmonitor.promotion")

USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")
HEAD_TIMEOUT_SEC = 6.0
HEAD_RATE_LIMIT_SEC = 1.0


def _profile_usernames_in_db() -> set[str]:
    """Lowercased set of usernames with at least one profile snapshot."""
    eng = get_engine()
    suffix = get_suffix()
    p_tbl = f"user_profiles_{suffix}"
    try:
        with eng.connect() as conn:
            rows = conn.execute(
                text(f"SELECT DISTINCT LOWER(username) AS u FROM `{p_tbl}` "
                     f"WHERE username IS NOT NULL")
            ).fetchall()
        return {r[0] for r in rows if r[0]}
    except Exception:
        logger.warning("Failed to read %s", p_tbl, exc_info=True)
        return set()


def _load_monitored_set(*, require_ruamel: bool = False) -> tuple[set[str], Any | None]:
    """Return ``(lowercased_monitored_set, doc_or_none)``.

    The preview path doesn't need to *write* the YAML, so it can fall
    back to ``pyyaml`` when ``ruamel.yaml`` isn't installed (still
    surfaces a useful preview). The apply path passes
    ``require_ruamel=True`` so a missing dep fails loudly instead of
    silently dropping comments on save.
    """
    if require_ruamel:
        try:
            from ruamel.yaml import YAML  # type: ignore
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError(
                "ruamel.yaml is required to write config.yaml without dropping "
                "comments. Install with: pip install ruamel.yaml==0.18.10 "
                "(also added to requirements.txt). Then restart the API."
            ) from exc
        yaml = YAML()
        yaml.preserve_quotes = True
        yaml.width = 4096
        with CONFIG_PATH.open("r", encoding="utf-8") as f:
            doc = yaml.load(f)
        users_iter = (doc.get("users") or []) + (doc.get("profile_users") or [])
        monitored = {
            u.strip().lower() for u in users_iter
            if isinstance(u, str) and u.strip()
        }
        return monitored, doc

    # Read-only fast path: pyyaml is enough.
    try:
        from ruamel.yaml import YAML  # type: ignore
        yaml = YAML()
        yaml.preserve_quotes = True
        yaml.width = 4096
        with CONFIG_PATH.open("r", encoding="utf-8") as f:
            doc = yaml.load(f)
    except ImportError:
        import yaml as _pyyaml
        with CONFIG_PATH.open("r", encoding="utf-8") as f:
            doc = _pyyaml.safe_load(f) or {}

    users_iter = (doc.get("users") or []) + (doc.get("profile_users") or [])
    monitored = {
        u.strip().lower() for u in users_iter
        if isinstance(u, str) and u.strip()
    }
    return monitored, doc


def _head_check(username: str) -> bool:
    """Return True iff ``HEAD https://x.com/<username>`` returns 2xx.

    Best-effort: any network failure or non-2xx is False, never raises.
    """
    url = f"https://x.com/{username}"
    req = Request(url, method="HEAD", headers={"User-Agent": "x-monitor-promote/1.0"})
    try:
        with urlopen(req, timeout=HEAD_TIMEOUT_SEC) as resp:  # noqa: S310 - public URL
            return 200 <= resp.status < 300
    except HTTPError as e:
        return 200 <= e.code < 300
    except (URLError, TimeoutError, OSError):
        return False


def _validate(
    candidate: dict[str, Any],
    monitored: set[str],
    profile_users: set[str],
    skip_x_validation: bool,
    last_head_ts: list[float],
    trust_hashtag_source: bool = False,
) -> tuple[bool, str]:
    """Apply the three validation gates. Returns (ok, source_label)."""
    user = (candidate.get("username") or "").strip()
    if not user:
        return False, "empty"
    if not USERNAME_RE.match(user):
        return False, "bad_format"
    if user.lower() in monitored:
        return False, "already_monitored"

    if user.lower() in profile_users:
        return True, "profile_snapshot"

    # Bulk promotion: trust that usernames from hashtag tweets are valid.
    if trust_hashtag_source:
        return True, "hashtag_trusted"

    if skip_x_validation:
        return False, "no_profile_skip_x"

    elapsed = time.monotonic() - last_head_ts[0] if last_head_ts else HEAD_RATE_LIMIT_SEC
    if elapsed < HEAD_RATE_LIMIT_SEC:
        time.sleep(HEAD_RATE_LIMIT_SEC - elapsed)
    ok = _head_check(user)
    last_head_ts[0] = time.monotonic()
    return (True, "x_head_200") if ok else (False, "x_head_failed")


def preview_promotion(
    *,
    top_n: int = 50,
    min_score: float = 0.6,
    min_posts: int = 5,
    lookback_days: int = 90,
    skip_x_validation: bool = True,
    trust_hashtag_source: bool = False,
) -> dict[str, Any]:
    """Compute and return the would-be promotion list without writing.

    ``skip_x_validation`` defaults to True for the dashboard preview so
    the UI stays responsive — the HEAD probe takes ~1s per candidate.
    Set False from the CLI when you want the extra existence check.

    ``trust_hashtag_source`` skips existence checks entirely — usernames
    are trusted because they came from real scraped tweets. Use this for
    bulk promotion (500+ users).
    """
    result = _compute_candidates(
        lookback_days=lookback_days,
        min_posts=min_posts,
        hashtag=None,
        exclude_monitored=True,
        limit=10_000,
    )
    pool = [c for c in result["candidates"] if (c.get("candidate_score") or 0) >= min_score]
    monitored, _doc = _load_monitored_set(require_ruamel=False)
    profile_users = _profile_usernames_in_db()

    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    last_head_ts = [0.0]
    for c in pool:
        if len(accepted) >= top_n:
            break
        ok, source = _validate(
            c, monitored, profile_users, skip_x_validation, last_head_ts,
            trust_hashtag_source=trust_hashtag_source,
        )
        if ok:
            accepted.append({**c, "_validation_source": source})
        else:
            rejected.append({"username": c.get("username"), "reason": source})

    return {
        "lookback_days": lookback_days,
        "min_score": min_score,
        "min_posts": min_posts,
        "candidate_pool": len(pool),
        "monitored_count": len(monitored),
        "profile_users_count": len(profile_users),
        "accepted": accepted,
        "rejected": rejected[:50],
        "rejected_total": len(rejected),
    }


def _ensure_ledger_table(conn, ledger_tbl: str) -> None:
    """Create the ledger table if it doesn't exist (mirrors migration 006)."""
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{ledger_tbl}` ("
        f"  username VARCHAR(255) NOT NULL PRIMARY KEY,"
        f"  promoted_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
        f"  candidate_score_at_promotion DOUBLE,"
        f"  posts_at_promotion INT,"
        f"  source VARCHAR(64) NOT NULL DEFAULT 'hashtag_clustering',"
        f"  status ENUM('pending','partial','complete') "
        f"          NOT NULL DEFAULT 'pending',"
        f"  status_updated_at DATETIME NOT NULL "
        f"          DEFAULT CURRENT_TIMESTAMP "
        f"          ON UPDATE CURRENT_TIMESTAMP,"
        f"  INDEX idx_{ledger_tbl}_status (status)"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
    ))


def insert_into_ledger(rows: Iterable[dict[str, Any]], *, source: str = "hashtag_clustering") -> int:
    """Upsert promoted candidates into ``promoted_candidates_<suffix>``."""
    eng = get_engine()
    suffix = get_suffix()
    ledger_tbl = f"promoted_candidates_{suffix}"
    n = 0
    with eng.begin() as conn:
        _ensure_ledger_table(conn, ledger_tbl)
        for r in rows:
            conn.execute(
                text(
                    f"INSERT INTO `{ledger_tbl}` "
                    f"(username, candidate_score_at_promotion, posts_at_promotion, source, status) "
                    f"VALUES (:u, :s, :p, :src, 'pending') "
                    f"ON DUPLICATE KEY UPDATE "
                    f"  candidate_score_at_promotion = VALUES(candidate_score_at_promotion),"
                    f"  posts_at_promotion = VALUES(posts_at_promotion),"
                    f"  source = VALUES(source)"
                ),
                {
                    "u": r["username"],
                    "s": float(r.get("candidate_score") or 0),
                    "p": int(r.get("posts") or 0),
                    "src": source,
                },
            )
            n += 1
    return n


def write_users_to_config(doc: Any, new_users: list[str]) -> Path:
    """Append ``new_users`` to both ``doc['users']`` and ``doc['profile_users']``.

    Preserves comments via ruamel.yaml so the hand-picked / discovered
    separator comments survive the round-trip.
    """
    from ruamel.yaml import YAML
    from ruamel.yaml.comments import CommentedSeq

    yaml = YAML()
    yaml.preserve_quotes = True
    yaml.width = 4096

    for key in ("users", "profile_users"):
        lst = doc.get(key)
        if lst is None:
            lst = CommentedSeq()
            doc[key] = lst
        for u in new_users:
            lst.append(u)

    with CONFIG_PATH.open("w", encoding="utf-8") as f:
        yaml.dump(doc, f)
    return CONFIG_PATH


def apply_promotion(
    *,
    top_n: int = 50,
    min_score: float = 0.6,
    min_posts: int = 5,
    lookback_days: int = 90,
    skip_x_validation: bool = True,
    trust_hashtag_source: bool = False,
) -> dict[str, Any]:
    """Run preview, then write config.yaml + ledger.

    Returns the same envelope as :func:`preview_promotion` plus
    ``promoted: int`` and ``config_path: str`` so the dashboard can
    surface them. Reads the YAML doc again here (rather than passing
    through from preview) to avoid stale-state edits between two calls.
    """
    preview = preview_promotion(
        top_n=top_n,
        min_score=min_score,
        min_posts=min_posts,
        lookback_days=lookback_days,
        skip_x_validation=skip_x_validation,
        trust_hashtag_source=trust_hashtag_source,
    )
    accepted = preview["accepted"]
    if not accepted:
        return {**preview, "promoted": 0, "config_path": str(CONFIG_PATH)}

    _monitored, doc = _load_monitored_set(require_ruamel=True)
    new_users = [c["username"] for c in accepted]
    write_users_to_config(doc, new_users)
    insert_into_ledger(accepted)

    return {
        **preview,
        "promoted": len(new_users),
        "config_path": str(CONFIG_PATH),
    }
