"""Parameterized-SQL builder helpers.

The legacy pattern in api/main.py is:

    user_filter = f" AND username = '{u}'" if u else ""
    sql = text(f"SELECT ... WHERE 1=1 {user_filter}")

That works but is fragile: every call site that forgets to run the input
through `check_sql_param` is a potential SQL injection.  New code should use
the helpers here, which return `(fragment, params)` tuples that compose
cleanly with `sqlalchemy.text(...)` bindings.

Usage:

    from api.helpers.sql import eq, date_range, compose

    frag_u, params_u = eq("username", username)
    frag_d, params_d = date_range("posted_at", dt_from, dt_to)
    where, params = compose(frag_u, frag_d)
    rows = conn.execute(
        text(f"SELECT * FROM `{tbl}` WHERE 1=1 {where}"),
        params,
    ).mappings().all()
"""

from __future__ import annotations

import itertools
from datetime import datetime
from typing import Any, Iterable

_counter = itertools.count()


def _next_key(prefix: str) -> str:
    return f"{prefix}_{next(_counter)}"


def eq(column: str, value: Any) -> tuple[str, dict[str, Any]]:
    if value is None or value == "":
        return "", {}
    key = _next_key("eq")
    return f" AND {column} = :{key}", {key: value}


def in_(column: str, values: Iterable[Any]) -> tuple[str, dict[str, Any]]:
    vals = [v for v in values if v not in (None, "")]
    if not vals:
        return "", {}
    keys = [_next_key("in") for _ in vals]
    placeholders = ", ".join(f":{k}" for k in keys)
    return f" AND {column} IN ({placeholders})", dict(zip(keys, vals))


def like(column: str, pattern: str | None) -> tuple[str, dict[str, Any]]:
    if not pattern:
        return "", {}
    key = _next_key("like")
    return f" AND {column} LIKE :{key}", {key: pattern}


def date_range(
    column: str,
    dt_from: datetime | None,
    dt_to: datetime | None,
) -> tuple[str, dict[str, Any]]:
    parts: list[str] = []
    params: dict[str, Any] = {}
    if dt_from:
        k = _next_key("dfrom")
        parts.append(f"{column} >= :{k}")
        params[k] = dt_from.strftime("%Y-%m-%d")
    if dt_to:
        k = _next_key("dto")
        parts.append(f"{column} <= :{k}")
        params[k] = dt_to.strftime("%Y-%m-%d 23:59:59")
    if not parts:
        return "", {}
    return " AND " + " AND ".join(parts), params


def compose(*fragments: tuple[str, dict[str, Any]]) -> tuple[str, dict[str, Any]]:
    sql_parts: list[str] = []
    params: dict[str, Any] = {}
    for frag, p in fragments:
        if frag:
            sql_parts.append(frag)
            params.update(p)
    return "".join(sql_parts), params


# ---------------------------------------------------------------------------
# Tweet-table union helpers
# ---------------------------------------------------------------------------
#
# The same tweet ID can appear in both `tweets_users_posts_<suffix>` (from a
# user's timeline) and `tweets_hashtags_posts_<suffix>` (from a hashtag
# search).  Plain ``UNION ALL`` therefore inflates counts and breaks any
# downstream aggregate.  These helpers express the canonical dedup pattern
# documented in AGENTS.md, with a single tie-break rule across the project:
# when a tweet exists in both tables, the **user-table** copy wins.

def union_tweets(
    suffix: str,
    cols: str,
    *,
    where: str = "",
    user_extra: str = "",
    hashtag_extra: str = "",
    source: str | None = None,
) -> str:
    """Return a SQL fragment unioning both tweet tables, deduped by tweet id.

    ``cols`` is the column list (must include ``id`` for the dedup to work
    when the caller wraps this in another query).  ``where`` is an optional
    extra WHERE clause applied to **both** legs identically (e.g.
    ``"AND publication_date >= '2024-01-01'"``).  The hashtag-table leg is
    filtered with ``NOT EXISTS`` against the user-table so duplicates are
    silently dropped (user-table row wins). Pass ``user_extra`` and
    ``hashtag_extra`` for per-table filters. The Overview source values
    ``"users"`` and ``"hashtags"`` select just that leg.
    """
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    where_user = f" WHERE 1=1 {where} {user_extra}" if where or user_extra else ""
    where_ht = f" WHERE 1=1 {where} {hashtag_extra}"
    not_exists = (
        f" AND NOT EXISTS "
        f"(SELECT 1 FROM `{u_tbl}` _ut WHERE _ut.id = _ht.id)"
    )
    users = f"SELECT {cols} FROM `{u_tbl}`{where_user}"
    hashtags = f"SELECT {cols} FROM `{h_tbl}` _ht{where_ht}{not_exists}"
    if source == "users":
        return users
    if source == "hashtags":
        return hashtags
    return f"{users} UNION ALL {hashtags}"


def union_tweets_user(
    suffix: str,
    cols: str,
    *,
    user_param: str = "u",
) -> str:
    """Return a SQL fragment unioning both tweet tables for a single user.

    Both legs filter on ``username = :{user_param}`` (default ``:u``); the
    hashtag-table leg is deduped with NOT EXISTS so duplicate rows for the
    same tweet id are silently dropped.  Pass the username via the same key
    in the ``params`` dict you give to ``conn.execute(text(...), params)``.
    """
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    return (
        f"SELECT {cols} FROM `{u_tbl}` WHERE username = :{user_param} "
        f"UNION ALL "
        f"SELECT {cols} FROM `{h_tbl}` _ht WHERE _ht.username = :{user_param} "
        f"AND NOT EXISTS (SELECT 1 FROM `{u_tbl}` _ut "
        f"WHERE _ut.id = _ht.id AND _ut.username = :{user_param})"
    )


def union_tweets_cte(
    suffix: str,
    *,
    where_extra: str = "",
    user_extra: str = "",
    hashtag_extra: str = "",
) -> str:
    """Return a CTE prefix unioning both tweet tables and deduping by id.

    The dedup tie-break uses ``MIN(_source)`` so the **user-table** row wins
    (``'hashtag' > 'user'`` lexicographically).  Use this when a query needs
    full row access (``SELECT *``) instead of a fixed column list.

    ``where_extra`` is applied to both legs.  ``user_extra`` /
    ``hashtag_extra`` apply only to the corresponding leg (e.g. different
    hashtag-filter syntax for the two tables).
    """
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"
    return (
        f"WITH combined AS ("
        f"  SELECT *, 'user' AS _source FROM `{u_tbl}` WHERE 1=1 {where_extra} {user_extra} "
        f"  UNION ALL "
        f"  SELECT *, 'hashtag' AS _source FROM `{h_tbl}` WHERE 1=1 {where_extra} {hashtag_extra}"
        f"), deduped AS ("
        f"  SELECT t.* FROM combined t "
        f"  INNER JOIN ("
        f"    SELECT id, MIN(_source) AS _src FROM combined GROUP BY id"
        f"  ) keep ON t.id = keep.id AND t._source = keep._src"
        f")"
    )
