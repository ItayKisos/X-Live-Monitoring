"""Candidate-user discovery endpoints.

Surfaces high-signal authors found in our hashtag corpus so the team can
decide which ones to add to ``config.users`` next. **Read-only** — no DB
writes, no scraper invocation. All metrics are recomputed on demand from
``tweets_hashtags_posts_<suffix>`` (with optional ``user_profiles_<suffix>``
enrichment) so results always reflect the latest data.

Three endpoints, all under ``/api/analytics/candidate-users``:

* ``GET /``                  - ranked list of candidates (table view)
* ``GET /per-hashtag``       - top candidates grouped by hashtag
* ``GET /{username}``        - drill-down detail for one candidate
"""

from __future__ import annotations

import logging
import re as _re
import time
from collections import Counter, defaultdict
from typing import Any

import yaml
from fastapi import APIRouter, HTTPException, Query
from sqlalchemy import bindparam, text

from api.db import CONFIG_PATH, get_engine, get_suffix

logger = logging.getLogger("xmonitor.candidates")

router = APIRouter(prefix="/api/analytics/candidate-users", tags=["candidates"])

# ────────────────────────────────────────────────────────────────────────────
# Config helpers
# ────────────────────────────────────────────────────────────────────────────

_MENTION_RE = _re.compile(r"@(\w{1,15})")


def _load_monitored() -> set[str]:
    """Lowercased union of ``users`` + ``profile_users`` from config.yaml.

    These are the accounts we already scrape, so they should never appear
    as "candidates" — they're not candidates anymore, they're targets.
    """
    if not CONFIG_PATH.exists():
        return set()
    try:
        cfg = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8")) or {}
    except Exception:
        logger.warning("Failed to parse config.yaml for monitored set", exc_info=True)
        return set()
    users = cfg.get("users") or []
    profiles = cfg.get("profile_users") or []
    return {u.lower().strip() for u in (list(users) + list(profiles)) if isinstance(u, str) and u.strip()}


# ────────────────────────────────────────────────────────────────────────────
# In-process cache (60s)
# ────────────────────────────────────────────────────────────────────────────
# Sorting/filtering in the UI re-hits the same endpoint repeatedly during
# a supervisor demo; a tiny TTL cache keeps it snappy without complicating
# deployment. Keys are query-param tuples so different filters don't
# collide.

_CACHE_TTL_SEC = 60.0
_cache: dict[tuple, tuple[float, Any]] = {}


def _cache_get(key: tuple) -> Any | None:
    hit = _cache.get(key)
    if hit is None:
        return None
    expires_at, value = hit
    if expires_at < time.time():
        _cache.pop(key, None)
        return None
    return value


def _cache_set(key: tuple, value: Any) -> None:
    _cache[key] = (time.time() + _CACHE_TTL_SEC, value)


# ────────────────────────────────────────────────────────────────────────────
# Core aggregation
# ────────────────────────────────────────────────────────────────────────────


def _percentile_rank(values: list[float]) -> dict[int, float]:
    """Return ``{index: percentile_rank in [0,1]}`` for a list of values.

    Used for the transparent composite ``candidate_score``. Ties share
    the same rank (average rank approach).
    """
    n = len(values)
    if n == 0:
        return {}
    if n == 1:
        return {0: 1.0}
    indexed = sorted(range(n), key=lambda i: values[i])
    ranks: dict[int, float] = {}
    i = 0
    while i < n:
        j = i
        while j + 1 < n and values[indexed[j + 1]] == values[indexed[i]]:
            j += 1
        avg_rank = (i + j) / 2.0
        for k in range(i, j + 1):
            ranks[indexed[k]] = avg_rank / max(n - 1, 1)
        i = j + 1
    return ranks


def _compute_candidates(
    *,
    lookback_days: int,
    min_posts: int,
    hashtag: str | None,
    exclude_monitored: bool,
    limit: int,
) -> dict[str, Any]:
    """Run the full candidate aggregation pipeline.

    Pipeline (single DB connection):
      1. Pull all hashtag-tweet rows in the lookback window (optionally
         filtered to one tag).
      2. Aggregate per-username metrics in Python (count, sums, hashtag
         distribution, first/last seen, active_days).
      3. Apply ``min_posts`` and (optionally) the monitored-exclusion
         filter.
      4. LEFT JOIN latest profile snapshots for any surviving candidates
         in one batched IN-list query.
      5. Probe ``tweets_users_posts`` for monitored-user posts whose text
         mentions any candidate, to compute ``times_mentioned_by_monitored``.
      6. Rank-percentile blend → ``candidate_score``, sort, truncate to
         ``limit``.
    """
    engine = get_engine()
    suffix = get_suffix()
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    u_tbl = f"tweets_users_posts_{suffix}"
    p_tbl = f"user_profiles_{suffix}"

    monitored = _load_monitored()

    # Step 1 — pull candidate rows. We deliberately keep this query
    # simple (no GROUP BY / window funcs) so the heavy lifting stays in
    # Python where dedup and hashtag-list aggregation are easier.
    where_clauses = ["publication_date >= (NOW() - INTERVAL :lookback_days DAY)"]
    params: dict[str, Any] = {"lookback_days": lookback_days}
    if hashtag:
        where_clauses.append("LOWER(target) = :hashtag")
        params["hashtag"] = hashtag.lower().strip()

    sql_rows = text(
        f"SELECT id, username, fullname, target, publication_date, "
        f"       COALESCE(likes,0) AS likes, "
        f"       COALESCE(retweets,0) AS retweets, "
        f"       COALESCE(replies,0) AS replies, "
        f"       COALESCE(quotes,0) AS quotes, "
        f"       COALESCE(views,0) AS views, "
        f"       COALESCE(bookmarks,0) AS bookmarks, "
        f"       COALESCE(is_reply,0) AS is_reply, "
        f"       COALESCE(is_retweet,0) AS is_retweet "
        f"FROM `{h_tbl}` WHERE {' AND '.join(where_clauses)}"
    )

    with engine.connect() as conn:
        try:
            rows = conn.execute(sql_rows, params).mappings().all()
        except Exception:
            logger.exception("Candidate aggregation query failed")
            raise HTTPException(status_code=500, detail="Failed to query hashtag tweets")

        # Step 2 — aggregate per username.
        agg: dict[str, dict[str, Any]] = {}
        seen_ids: dict[str, set[int]] = defaultdict(set)
        active_dates: dict[str, set] = defaultdict(set)
        hashtag_counts: dict[str, Counter] = defaultdict(Counter)
        engagement_samples: dict[str, list[float]] = defaultdict(list)
        fullname_seen: dict[str, str] = {}

        for row in rows:
            user = (row["username"] or "").strip()
            if not user:
                continue
            user_lc = user.lower()
            tid = row["id"]
            if tid in seen_ids[user_lc]:
                # Same tweet appearing under multiple hashtag targets;
                # only count it once per user.
                hashtag_counts[user_lc][(row["target"] or "").lower()] += 1
                continue
            seen_ids[user_lc].add(tid)

            entry = agg.setdefault(
                user_lc,
                {
                    "username": user_lc,
                    "fullname": None,
                    "posts": 0,
                    "original_posts": 0,
                    "replies": 0,
                    "retweets_made": 0,
                    "total_views": 0,
                    "total_likes": 0,
                    "total_retweets": 0,
                    "total_replies": 0,
                    "total_quotes": 0,
                    "total_bookmarks": 0,
                    "first_seen": None,
                    "last_seen": None,
                },
            )
            if not fullname_seen.get(user_lc) and row["fullname"]:
                fullname_seen[user_lc] = row["fullname"]

            entry["posts"] += 1
            is_reply = bool(row["is_reply"])
            is_rt = bool(row["is_retweet"])
            if is_reply:
                entry["replies"] += 1
            if is_rt:
                entry["retweets_made"] += 1
            if not is_reply and not is_rt:
                entry["original_posts"] += 1

            entry["total_likes"] += int(row["likes"])
            entry["total_retweets"] += int(row["retweets"])
            entry["total_replies"] += int(row["replies"])
            entry["total_quotes"] += int(row["quotes"])
            entry["total_views"] += int(row["views"])
            entry["total_bookmarks"] += int(row["bookmarks"])

            pub = row["publication_date"]
            if pub is not None:
                if entry["first_seen"] is None or pub < entry["first_seen"]:
                    entry["first_seen"] = pub
                if entry["last_seen"] is None or pub > entry["last_seen"]:
                    entry["last_seen"] = pub
                active_dates[user_lc].add(pub.date())

            tag = (row["target"] or "").lower()
            if tag:
                hashtag_counts[user_lc][tag] += 1

            views = int(row["views"])
            if views > 0:
                engagement = (
                    int(row["likes"]) + int(row["retweets"]) + int(row["replies"])
                ) / views
                engagement_samples[user_lc].append(engagement)

        # Step 3 — filter.
        candidates: list[dict[str, Any]] = []
        for user_lc, entry in agg.items():
            if entry["posts"] < min_posts:
                continue
            if exclude_monitored and user_lc in monitored:
                continue
            entry["fullname"] = fullname_seen.get(user_lc)
            posts = entry["posts"]
            entry["avg_likes_per_post"] = round(entry["total_likes"] / posts, 2)
            entry["avg_views_per_post"] = round(entry["total_views"] / posts, 2)
            samples = engagement_samples.get(user_lc, [])
            entry["engagement_rate"] = (
                round(sum(samples) / len(samples), 6) if samples else 0.0
            )
            entry["distinct_hashtags"] = len(hashtag_counts[user_lc])
            entry["top_hashtags"] = [
                {"tag": t, "count": c}
                for t, c in hashtag_counts[user_lc].most_common(10)
            ]
            entry["active_days"] = len(active_dates[user_lc])
            entry["posts_per_active_day"] = (
                round(posts / entry["active_days"], 2) if entry["active_days"] else 0.0
            )
            entry["first_seen"] = (
                entry["first_seen"].isoformat() if entry["first_seen"] else None
            )
            entry["last_seen"] = (
                entry["last_seen"].isoformat() if entry["last_seen"] else None
            )
            candidates.append(entry)

        if not candidates:
            return {
                "lookback_days": lookback_days,
                "generated_at": time.time(),
                "total_candidates": 0,
                "monitored_excluded": len(monitored) if exclude_monitored else 0,
                "candidates": [],
            }

        # Step 4 — enrich with the latest profile snapshot per candidate.
        # ``user_profiles`` stores multiple snapshots per user (history),
        # so we MAX(created_at) per username to get the most recent row.
        usernames = [c["username"] for c in candidates]
        profiles_by_user: dict[str, dict[str, Any]] = {}
        try:
            profile_sql = text(
                f"SELECT p.username, p.followers, p.verified, p.total_posts, "
                f"       p.account_created_at "
                f"FROM `{p_tbl}` p "
                f"INNER JOIN ( "
                f"  SELECT username, MAX(created_at) AS mx "
                f"  FROM `{p_tbl}` "
                f"  WHERE LOWER(username) IN :names "
                f"  GROUP BY username "
                f") latest ON latest.username = p.username AND latest.mx = p.created_at"
            ).bindparams(bindparam("names", expanding=True))
            prows = conn.execute(profile_sql, {"names": usernames}).mappings().all()
            for pr in prows:
                profiles_by_user[(pr["username"] or "").lower()] = {
                    "followers": pr["followers"],
                    "verified": bool(pr["verified"]) if pr["verified"] is not None else None,
                    "total_posts": pr["total_posts"],
                    "account_created_at": pr["account_created_at"],
                }
        except Exception:
            logger.warning("Profile enrichment failed (continuing without)", exc_info=True)
            profiles_by_user = {}

        for c in candidates:
            c["profile"] = profiles_by_user.get(c["username"])

        # Step 5 — monitored-mention probe. One query, regex in Python.
        mention_counts: Counter = Counter()
        if monitored:
            try:
                m_sql = text(
                    f"SELECT username, text FROM `{u_tbl}` "
                    f"WHERE publication_date >= (NOW() - INTERVAL :lookback_days DAY) "
                    f"  AND LOWER(username) IN :monitored"
                ).bindparams(bindparam("monitored", expanding=True))
                m_rows = conn.execute(
                    m_sql,
                    {
                        "lookback_days": lookback_days,
                        "monitored": list(monitored),
                    },
                ).mappings().all()
                candidate_set = {c["username"] for c in candidates}
                for mr in m_rows:
                    txt = mr["text"] or ""
                    if "@" not in txt:
                        continue
                    for m in _MENTION_RE.finditer(txt):
                        target = m.group(1).lower()
                        if target in candidate_set:
                            mention_counts[target] += 1
            except Exception:
                logger.warning("Monitored-mention probe failed", exc_info=True)

        for c in candidates:
            c["times_mentioned_by_monitored"] = int(mention_counts.get(c["username"], 0))

    # Step 6 — composite score. Each component is rank-percentile in
    # [0,1]; the score is the geometric-style product (we use mean of
    # percentiles, which is monotonic with the geometric mean for our
    # 0-1 inputs and avoids zero-collapse).
    score_components = (
        "posts",
        "total_views",
        "engagement_rate",
        "distinct_hashtags",
        "times_mentioned_by_monitored",
    )
    component_ranks: dict[str, dict[int, float]] = {}
    for comp in score_components:
        values = [float(c.get(comp) or 0) for c in candidates]
        component_ranks[comp] = _percentile_rank(values)

    for idx, c in enumerate(candidates):
        s = sum(component_ranks[comp].get(idx, 0.0) for comp in score_components)
        c["candidate_score"] = round(s / len(score_components), 4)

    candidates.sort(key=lambda c: c["candidate_score"], reverse=True)

    return {
        "lookback_days": lookback_days,
        "generated_at": time.time(),
        "total_candidates": len(candidates),
        "monitored_excluded": len(monitored) if exclude_monitored else 0,
        "candidates": candidates[:limit],
    }


# ────────────────────────────────────────────────────────────────────────────
# Endpoints
# ────────────────────────────────────────────────────────────────────────────


@router.get("")
def list_candidates(
    lookback_days: int = Query(90, ge=1, le=365),
    min_posts: int = Query(3, ge=1, le=1000),
    limit: int = Query(200, ge=1, le=2000),
    hashtag: str | None = Query(None, description="Optional hashtag filter (case-insensitive)"),
    exclude_monitored: bool = Query(True),
):
    """Ranked list of candidate authors (full table view)."""
    cache_key = ("list", lookback_days, min_posts, limit, hashtag or "", exclude_monitored)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached
    result = _compute_candidates(
        lookback_days=lookback_days,
        min_posts=min_posts,
        hashtag=hashtag,
        exclude_monitored=exclude_monitored,
        limit=limit,
    )
    _cache_set(cache_key, result)
    return result


@router.get("/per-hashtag")
def candidates_per_hashtag(
    lookback_days: int = Query(90, ge=1, le=365),
    min_posts: int = Query(3, ge=1, le=1000),
    top_n: int = Query(10, ge=1, le=50, description="Top candidates per hashtag"),
    exclude_monitored: bool = Query(True),
):
    """Top-N candidates per hashtag, useful for the per-hashtag chart."""
    cache_key = ("per_hashtag", lookback_days, min_posts, top_n, exclude_monitored)
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    full = _compute_candidates(
        lookback_days=lookback_days,
        min_posts=min_posts,
        hashtag=None,
        exclude_monitored=exclude_monitored,
        limit=10000,
    )
    by_tag: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for c in full["candidates"]:
        for th in c["top_hashtags"]:
            by_tag[th["tag"]].append(
                {
                    "username": c["username"],
                    "posts_in_tag": th["count"],
                    "total_posts": c["posts"],
                    "candidate_score": c["candidate_score"],
                    "engagement_rate": c["engagement_rate"],
                    "followers": (c.get("profile") or {}).get("followers"),
                }
            )
    grouped = []
    for tag, items in sorted(by_tag.items(), key=lambda kv: -sum(i["posts_in_tag"] for i in kv[1])):
        items.sort(key=lambda i: i["posts_in_tag"], reverse=True)
        grouped.append(
            {
                "hashtag": tag,
                "total_candidate_posts": sum(i["posts_in_tag"] for i in items),
                "candidates": items[:top_n],
            }
        )
    result = {
        "lookback_days": lookback_days,
        "generated_at": time.time(),
        "hashtags": grouped,
    }
    _cache_set(cache_key, result)
    return result


@router.post("/promote/preview")
def promote_preview(
    top_n: int = Query(50, ge=1, le=5000),
    min_score: float = Query(0.6, ge=0.0, le=1.0),
    min_posts: int = Query(5, ge=1, le=1000),
    lookback_days: int = Query(90, ge=1, le=365),
    skip_x_validation: bool = Query(True, description="Skip the HEAD https://x.com/<u> probe"),
    trust_hashtag_source: bool = Query(False, description="Trust all hashtag-discovered usernames without any existence check"),
):
    """Preview which candidates would be promoted into ``config.users``.

    Read-only — does not write to disk or the database. Mirrors the
    ``--dry-run`` mode of ``scripts/promote_candidates.py``. The
    dashboard's "Promote candidates" button calls this first, then the
    user clicks "Apply" to commit.
    """
    from api.services.promotion import preview_promotion

    try:
        return preview_promotion(
            top_n=top_n,
            min_score=min_score,
            min_posts=min_posts,
            lookback_days=lookback_days,
            skip_x_validation=skip_x_validation,
            trust_hashtag_source=trust_hashtag_source,
        )
    except Exception as exc:
        logger.exception("Promotion preview failed")
        raise HTTPException(status_code=500, detail=f"Preview failed: {exc!s}")


@router.post("/promote/apply")
def promote_apply(
    top_n: int = Query(50, ge=1, le=5000),
    min_score: float = Query(0.6, ge=0.0, le=1.0),
    min_posts: int = Query(5, ge=1, le=1000),
    lookback_days: int = Query(90, ge=1, le=365),
    skip_x_validation: bool = Query(True),
    trust_hashtag_source: bool = Query(False, description="Trust all hashtag-discovered usernames without any existence check"),
):
    """Apply the proposed promotion: edit ``config.yaml`` + insert ledger rows.

    Re-runs ``preview_promotion`` internally to avoid stale-state writes
    between two calls. The user is expected to have already reviewed the
    preview in the UI before clicking "Apply".

    The endpoint does NOT git-commit or git-push — that's still a
    deliberate manual step. The response includes ``config_path`` so the
    dashboard can hint at the next-step ``git diff`` command.
    """
    from api.services.promotion import apply_promotion

    try:
        return apply_promotion(
            top_n=top_n,
            min_score=min_score,
            min_posts=min_posts,
            lookback_days=lookback_days,
            skip_x_validation=skip_x_validation,
            trust_hashtag_source=trust_hashtag_source,
        )
    except Exception as exc:
        logger.exception("Promotion apply failed")
        raise HTTPException(status_code=500, detail=f"Apply failed: {exc!s}")


@router.get("/{username}")
def candidate_detail(
    username: str,
    lookback_days: int = Query(90, ge=1, le=365),
    sample_limit: int = Query(10, ge=1, le=50),
):
    """Full drill-down for one candidate.

    Returns:
      * Full hashtag distribution (every tag they appeared under, with
        post counts and total reach per tag).
      * Their top-engaging tweets in our corpus (sorted by views).
      * Every monitored-user post that mentions them, so the supervisor
        can see the conversational context.
    """
    user_lc = (username or "").lower().strip()
    if not user_lc:
        raise HTTPException(status_code=400, detail="Empty username")

    engine = get_engine()
    suffix = get_suffix()
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    u_tbl = f"tweets_users_posts_{suffix}"
    p_tbl = f"user_profiles_{suffix}"

    with engine.connect() as conn:
        try:
            tag_rows = conn.execute(
                text(
                    f"SELECT LOWER(target) AS tag, COUNT(DISTINCT id) AS posts, "
                    f"       SUM(COALESCE(views,0)) AS views, "
                    f"       SUM(COALESCE(likes,0)) AS likes "
                    f"FROM `{h_tbl}` "
                    f"WHERE LOWER(username) = :u "
                    f"  AND publication_date >= (NOW() - INTERVAL :ld DAY) "
                    f"GROUP BY LOWER(target) "
                    f"ORDER BY posts DESC"
                ),
                {"u": user_lc, "ld": lookback_days},
            ).mappings().all()
        except Exception:
            logger.exception("candidate_detail tag query failed")
            raise HTTPException(status_code=500, detail="Failed to query hashtag distribution")

        try:
            sample_rows = conn.execute(
                text(
                    f"SELECT id, url, text, target, publication_date, "
                    f"       COALESCE(views,0) AS views, COALESCE(likes,0) AS likes, "
                    f"       COALESCE(retweets,0) AS retweets, COALESCE(replies,0) AS replies, "
                    f"       COALESCE(is_retweet,0) AS is_retweet, "
                    f"       COALESCE(is_reply,0) AS is_reply "
                    f"FROM `{h_tbl}` "
                    f"WHERE LOWER(username) = :u "
                    f"  AND publication_date >= (NOW() - INTERVAL :ld DAY) "
                    f"ORDER BY views DESC, likes DESC "
                    f"LIMIT :lim"
                ),
                {"u": user_lc, "ld": lookback_days, "lim": sample_limit},
            ).mappings().all()
        except Exception:
            logger.exception("candidate_detail sample query failed")
            sample_rows = []

        # Mentions of this user from monitored accounts
        monitored = _load_monitored()
        mentions: list[dict[str, Any]] = []
        if monitored:
            try:
                m_sql = text(
                    f"SELECT id, username, url, text, publication_date "
                    f"FROM `{u_tbl}` "
                    f"WHERE publication_date >= (NOW() - INTERVAL :ld DAY) "
                    f"  AND LOWER(username) IN :monitored "
                    f"  AND text LIKE :needle"
                ).bindparams(bindparam("monitored", expanding=True))
                m_rows = conn.execute(
                    m_sql,
                    {
                        "ld": lookback_days,
                        "monitored": list(monitored),
                        "needle": f"%@{user_lc}%",
                    },
                ).mappings().all()
                # Filter to actual mentions (LIKE can match substrings)
                pattern = _re.compile(rf"@{_re.escape(user_lc)}\b", _re.IGNORECASE)
                for mr in m_rows:
                    txt = mr["text"] or ""
                    if pattern.search(txt):
                        mentions.append(
                            {
                                "tweet_id": mr["id"],
                                "by": mr["username"],
                                "url": mr["url"],
                                "text": txt,
                                "publication_date": (
                                    mr["publication_date"].isoformat()
                                    if mr["publication_date"]
                                    else None
                                ),
                            }
                        )
            except Exception:
                logger.warning("mention drill-down failed", exc_info=True)

        # Latest profile snapshot
        profile = None
        try:
            pr = conn.execute(
                text(
                    f"SELECT followers, verified, total_posts, account_created_at, "
                    f"       full_name, bio, location, created_at "
                    f"FROM `{p_tbl}` "
                    f"WHERE LOWER(username) = :u "
                    f"ORDER BY created_at DESC LIMIT 1"
                ),
                {"u": user_lc},
            ).mappings().first()
            if pr:
                profile = {
                    "followers": pr["followers"],
                    "verified": bool(pr["verified"]) if pr["verified"] is not None else None,
                    "total_posts": pr["total_posts"],
                    "account_created_at": pr["account_created_at"],
                    "full_name": pr["full_name"],
                    "bio": pr["bio"],
                    "location": pr["location"],
                    "snapshot_at": (
                        pr["created_at"].isoformat() if pr["created_at"] else None
                    ),
                }
        except Exception:
            logger.warning("profile lookup failed", exc_info=True)

    return {
        "username": user_lc,
        "lookback_days": lookback_days,
        "profile": profile,
        "hashtag_distribution": [
            {
                "tag": r["tag"],
                "posts": int(r["posts"] or 0),
                "views": int(r["views"] or 0),
                "likes": int(r["likes"] or 0),
            }
            for r in tag_rows
        ],
        "sample_tweets": [
            {
                "id": str(r["id"]),
                "url": r["url"],
                "text": r["text"],
                "tag": (r["target"] or "").lower(),
                "publication_date": (
                    r["publication_date"].isoformat() if r["publication_date"] else None
                ),
                "views": int(r["views"] or 0),
                "likes": int(r["likes"] or 0),
                "retweets": int(r["retweets"] or 0),
                "replies": int(r["replies"] or 0),
                "is_retweet": bool(r["is_retweet"]),
                "is_reply": bool(r["is_reply"]),
            }
            for r in sample_rows
        ],
        "mentions_by_monitored": mentions,
    }
