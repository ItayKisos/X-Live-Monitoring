"""Network graph endpoints: compute edges, retrieve graph, stats, ego network."""

from __future__ import annotations

import json as _json
import logging
import re as _re
from collections import defaultdict
from typing import Optional

from fastapi import APIRouter, Query
from sqlalchemy import text

from api.db import get_engine, get_suffix

logger = logging.getLogger("xmonitor.network")

router = APIRouter(prefix="/api/network", tags=["network"])


def _ensure_network_table(eng, suffix: str):
    with eng.begin() as conn:
        tbl = f"network_edges_{suffix}"
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {tbl} (
                id BIGINT AUTO_INCREMENT PRIMARY KEY,
                source_user VARCHAR(255) NOT NULL,
                target_user VARCHAR(255) NOT NULL,
                edge_type VARCHAR(32) NOT NULL,
                weight INT NOT NULL DEFAULT 1,
                sample_tweet_ids JSON,
                computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                INDEX idx_source (source_user),
                INDEX idx_target (target_user),
                INDEX idx_type (edge_type)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
        """))
    return tbl


@router.post("/compute")
def compute_network():
    """Scan all tweets to build mention, reply, and retweet edges."""
    eng = get_engine()
    suffix = get_suffix()
    tbl = _ensure_network_table(eng, suffix)
    u_tbl = f"tweets_users_posts_{suffix}"
    h_tbl = f"tweets_hashtags_posts_{suffix}"

    edges: dict[tuple[str, str, str], list] = defaultdict(list)

    def _add(src: str, tgt: str, etype: str, tweet_id):
        src, tgt = src.lower().strip(), tgt.lower().strip()
        if src and tgt and src != tgt:
            key = (src, tgt, etype)
            if len(edges[key]) < 5:
                # Tweet IDs are 64-bit; keep them as strings so the JSON
                # we eventually serialize stays portable to the browser.
                edges[key].append(str(tweet_id) if tweet_id is not None else None)
            else:
                edges[key].append(None)

    mention_re = _re.compile(r"@(\w{1,15})")

    # Track tweet IDs already processed from the user-table leg so the
    # hashtag-table leg can dedup against them. Without this, a tweet that
    # appears in both tables contributes its mentions / reply / comment
    # interactions twice and inflates edge weights.
    seen_ids: set = set()

    def _query(table_name: str) -> list:
        try:
            return conn.execute(text(
                f"SELECT id, username, text, comments_json, is_reply, in_reply_to, is_retweet, retweeted_by FROM {table_name}"
            )).fetchall()
        except Exception:
            logger.warning("network compute: optional columns missing on %s; using fallback", table_name, exc_info=True)
            return conn.execute(text(
                f"SELECT id, username, text, comments_json, 0 as is_reply, NULL as in_reply_to, 0 as is_retweet, NULL as retweeted_by FROM {table_name}"
            )).fetchall()

    def _process(rows: list, *, dedup: bool) -> None:
        for row in rows:
            tid, author, txt, cjson, is_reply, reply_to, is_rt, rt_by = row
            if dedup and tid in seen_ids:
                continue
            if tid is not None:
                seen_ids.add(tid)
            if not author:
                continue
            author_lc = author.lower().strip()

            if txt:
                for m in mention_re.finditer(txt):
                    _add(author_lc, m.group(1), "mention", tid)

            if is_reply and reply_to:
                _add(author_lc, reply_to, "reply", tid)

            if is_rt and rt_by:
                _add(rt_by.lower().strip(), author_lc, "retweet", tid)

            if cjson:
                try:
                    comments = _json.loads(cjson) if isinstance(cjson, str) else cjson
                except Exception:
                    comments = None
                if comments and isinstance(comments, list):
                    for c in comments:
                        c_author = (c.get("author") or "").strip()
                        if c_author:
                            _add(c_author.lower(), author_lc, "reply", tid)

    with eng.connect() as conn:
        _process(_query(u_tbl), dedup=False)
        _process(_query(h_tbl), dedup=True)

    with eng.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {tbl}"))

        if edges:
            insert_rows = []
            for (src, tgt, etype), samples in edges.items():
                real_samples = [s for s in samples if s is not None][:5]
                insert_rows.append({
                    "source_user": src, "target_user": tgt,
                    "edge_type": etype, "weight": len(samples),
                    "sample_tweet_ids": _json.dumps(real_samples),
                })
            batch_size = 500
            for i in range(0, len(insert_rows), batch_size):
                batch = insert_rows[i:i + batch_size]
                conn.execute(
                    text(f"INSERT INTO {tbl} (source_user, target_user, edge_type, weight, sample_tweet_ids) "
                         f"VALUES (:source_user, :target_user, :edge_type, :weight, :sample_tweet_ids)"),
                    batch,
                )

    return {
        "status": "ok",
        "total_edges": len(edges),
        "by_type": {
            "mention": sum(1 for k in edges if k[2] == "mention"),
            "reply": sum(1 for k in edges if k[2] == "reply"),
            "retweet": sum(1 for k in edges if k[2] == "retweet"),
        },
    }


@router.get("/graph")
def get_network_graph(
    edge_type: Optional[str] = Query(None, description="mention, reply, retweet, or None for all"),
    min_weight: int = Query(1, ge=1),
    limit: int = Query(300, ge=10, le=2000),
):
    """Return nodes and edges for the network visualization."""
    eng = get_engine()
    suffix = get_suffix()
    tbl = f"network_edges_{suffix}"
    prof_tbl = f"user_profiles_{suffix}"

    where = ["weight >= :min_weight"]
    params: dict = {"min_weight": min_weight}
    if edge_type and edge_type in ("mention", "reply", "retweet"):
        where.append("edge_type = :edge_type")
        params["edge_type"] = edge_type

    where_sql = " AND ".join(where)

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Network table not found", exc_info=True)
            return {"nodes": [], "edges": [], "stats": {}}

        edge_rows = conn.execute(text(
            f"SELECT source_user, target_user, edge_type, weight, sample_tweet_ids "
            f"FROM {tbl} WHERE {where_sql} ORDER BY weight DESC LIMIT :lim"
        ), {**params, "lim": limit}).fetchall()

        user_set: set[str] = set()
        edges_out = []
        for r in edge_rows:
            src, tgt, etype, w, samples = r
            user_set.add(src)
            user_set.add(tgt)
            edges_out.append({"source": src, "target": tgt, "type": etype, "weight": w})

        try:
            cfg_rows = conn.execute(text(f"SELECT DISTINCT username FROM {f'tweets_users_posts_{suffix}'}")).fetchall()
            monitored = {r[0].lower() for r in cfg_rows if r[0]}
        except Exception:
            monitored = set()

        tweet_counts: dict[str, int] = {}
        for table_name in [f"tweets_users_posts_{suffix}", f"tweets_hashtags_posts_{suffix}"]:
            try:
                rows = conn.execute(text(
                    f"SELECT LOWER(username) as u, COUNT(*) as c FROM {table_name} "
                    f"WHERE LOWER(username) IN :users GROUP BY LOWER(username)"
                ), {"users": tuple(user_set) if user_set else ("__none__",)}).fetchall()
                for r in rows:
                    tweet_counts[r[0]] = tweet_counts.get(r[0], 0) + r[1]
            except Exception:
                pass

        profile_info: dict[str, dict] = {}
        if user_set:
            try:
                prows = conn.execute(text(
                    f"SELECT LOWER(username) as u, profile_image_url, followers "
                    f"FROM {prof_tbl} WHERE LOWER(username) IN :users ORDER BY created_at DESC"
                ), {"users": tuple(user_set)}).fetchall()
                for r in prows:
                    if r[0] not in profile_info:
                        profile_info[r[0]] = {"profile_image_url": r[1], "followers": r[2]}
            except Exception:
                pass

        node_degree: dict[str, int] = {}
        for e in edges_out:
            node_degree[e["source"]] = node_degree.get(e["source"], 0) + e["weight"]
            node_degree[e["target"]] = node_degree.get(e["target"], 0) + e["weight"]

        nodes_out = []
        for u in user_set:
            pi = profile_info.get(u, {})
            nodes_out.append({
                "id": u, "label": u,
                "tweet_count": tweet_counts.get(u, 0),
                "degree": node_degree.get(u, 0),
                "is_monitored": u in monitored,
                "profile_image_url": pi.get("profile_image_url"),
                "followers": pi.get("followers"),
            })

    return {"nodes": nodes_out, "edges": edges_out}


@router.get("/stats")
def get_network_stats():
    """Return network-level statistics."""
    eng = get_engine()
    suffix = get_suffix()
    tbl = f"network_edges_{suffix}"

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Network table not found", exc_info=True)
            return {"total_nodes": 0, "total_edges": 0, "top_mentioned": [], "top_mentioners": [],
                    "strongest_edges": [], "type_counts": {}, "last_computed_at": None}

        total_edges = conn.execute(text(f"SELECT COUNT(*) FROM {tbl}")).scalar() or 0
        type_counts_rows = conn.execute(text(
            f"SELECT edge_type, COUNT(*), SUM(weight) FROM {tbl} GROUP BY edge_type"
        )).fetchall()
        type_counts = {r[0]: {"edges": r[1], "total_weight": r[2]} for r in type_counts_rows}

        top_mentioned = conn.execute(text(
            f"SELECT target_user, SUM(weight) as w FROM {tbl} GROUP BY target_user ORDER BY w DESC LIMIT 15"
        )).fetchall()

        top_mentioners = conn.execute(text(
            f"SELECT source_user, SUM(weight) as w FROM {tbl} GROUP BY source_user ORDER BY w DESC LIMIT 15"
        )).fetchall()

        strongest = conn.execute(text(
            f"SELECT source_user, target_user, edge_type, weight FROM {tbl} ORDER BY weight DESC LIMIT 15"
        )).fetchall()

        all_users = set()
        for r in conn.execute(text(f"SELECT DISTINCT source_user FROM {tbl}")).fetchall():
            all_users.add(r[0])
        for r in conn.execute(text(f"SELECT DISTINCT target_user FROM {tbl}")).fetchall():
            all_users.add(r[0])

        last_computed = conn.execute(text(f"SELECT MAX(computed_at) FROM {tbl}")).scalar()

    return {
        "total_nodes": len(all_users),
        "total_edges": total_edges,
        "type_counts": type_counts,
        "top_mentioned": [{"username": r[0], "weight": r[1]} for r in top_mentioned],
        "top_mentioners": [{"username": r[0], "weight": r[1]} for r in top_mentioners],
        "strongest_edges": [{"source": r[0], "target": r[1], "type": r[2], "weight": r[3]} for r in strongest],
        "last_computed_at": last_computed.isoformat() if last_computed else None,
    }


@router.get("/user/{username}")
def get_network_user(username: str):
    """Return ego network for a single user."""
    eng = get_engine()
    suffix = get_suffix()
    tbl = f"network_edges_{suffix}"
    u = username.lower().strip()

    with eng.connect() as conn:
        try:
            conn.execute(text(f"SELECT 1 FROM {tbl} LIMIT 1"))
        except Exception:
            logger.warning("Network table not found", exc_info=True)
            return {"username": u, "edges": [], "top_connections": []}

        edge_rows = conn.execute(text(
            f"SELECT source_user, target_user, edge_type, weight, sample_tweet_ids "
            f"FROM {tbl} WHERE source_user = :u OR target_user = :u ORDER BY weight DESC"
        ), {"u": u}).fetchall()

        connections: dict[str, int] = {}
        edges_out = []
        for r in edge_rows:
            src, tgt, etype, w, samples = r
            edges_out.append({
                "source": src, "target": tgt, "type": etype, "weight": w,
                "sample_tweet_ids": _json.loads(samples) if samples else [],
            })
            other = tgt if src == u else src
            connections[other] = connections.get(other, 0) + w

        top_conns = sorted(connections.items(), key=lambda x: -x[1])[:20]

    return {
        "username": u,
        "total_edges": len(edges_out),
        "edges": edges_out,
        "top_connections": [{"username": c[0], "weight": c[1]} for c in top_conns],
    }
