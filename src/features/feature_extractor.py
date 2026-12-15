"""
Feature extraction from raw scraper tables.
Computes per-user metrics and stores them in the user_features table.
"""

from __future__ import annotations

import json
import logging
import math
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import editdistance
from sqlalchemy import MetaData, Table, func, or_, select, text
from sqlalchemy.engine import Engine

# X mangles URLs in the scraped tweet text: it renders links as truncated,
# multi-line display strings, so a tweet's ``innerText`` looks like
# "https://\nyoutu.be/abc…" or "Telegram:https:\nt.me/x" or a bare
# "google.com/maps". The naive ``https?://\S+`` matched almost nothing (1 of
# 9780 user tweets in the live DB). This pattern tolerates the injected
# whitespace after the scheme AND matches bare ``domain.tld[/path]`` for the
# common TLDs, raising URL detection to ~6% of tweets (the true inline-link
# rate X exposes). See paper/methodology/feature-audit.md (Phase 4).
_URL_RE = re.compile(
    r"(?:https?:\s*/?/?\s*\S+"
    r"|\b(?:[a-z0-9-]+\.)+"
    r"(?:com|org|net|io|me|be|co|online|ly|gg|tv|news|ai|gov|edu|info|xyz|app|dev)\b"
    r"(?:/\S*)?)",
    re.IGNORECASE,
)
_MENTION_RE = re.compile(r"@\w+")
_EMOJI_RE = re.compile(
    "["
    "\U0001F600-\U0001F64F"
    "\U0001F300-\U0001F5FF"
    "\U0001F680-\U0001F6FF"
    "\U0001F1E0-\U0001F1FF"
    "\U00002702-\U000027B0"
    "\U0001F900-\U0001F9FF"
    "\U0001FA00-\U0001FA6F"
    "\U0001FA70-\U0001FAFF"
    "\U00002600-\U000026FF"
    "]+",
    flags=re.UNICODE,
)

try:
    import yaml as _yaml
except ImportError:
    _yaml = None  # type: ignore[assignment]

_CONFIG_PATH = Path(__file__).resolve().parent.parent.parent / "config" / "config.yaml"


# Features routed into ``user_features_raw_<suffix>`` instead of (or in
# addition to, see below) the rate-normalized table.
#
# Two principles drive the split:
#
# * **Counts and totals** (anything ending ``_count`` or starting ``total_``)
#   are inherently un-normalized — they belong in the raw table. We mirror
#   them into the rate table as well because tree-based models downstream
#   benefit from access to both representations.
# * **Whole-account magnitudes** (followers, age, observation window) are
#   raw by nature; they go to the raw table only.
#
# Everything else (rates, ratios, averages, std, entropy, codes) lives
# only in the rate table — there is no meaningful "raw" version of e.g.
# ``avg_word_length`` or ``sentiment_extremity``.
_RAW_ONLY_FEATURES = frozenset({
    "account_age_days",
    "followers_count",
    "following_count",
    "followers_change_total",
    "followers_change_7d",
    "followers_change_30d",
})


def _is_raw_feature(name: str) -> bool:
    """Return True iff ``name`` should be written to the raw features table."""
    if name in _RAW_ONLY_FEATURES:
        return True
    if name.startswith("total_"):
        return True
    if name.endswith("_count"):
        return True
    return False


def _load_taxonomy_version() -> str | None:
    """Return ``taxonomy_version`` from config.yaml, or None if not set.

    Stamped on every row written to ``user_features_raw_<suffix>`` so the
    paper can slice clustering results by taxonomy version. The
    rate-normalized table ``user_features_<suffix>`` is migrated to also
    accept this column (migration 005) but the legacy in-tree writer
    here doesn't populate it yet — preserved for backwards compat.
    """
    if _yaml is None or not _CONFIG_PATH.exists():
        return None
    try:
        cfg = _yaml.safe_load(_CONFIG_PATH.read_text(encoding="utf-8")) or {}
        val = cfg.get("taxonomy_version")
        if val:
            return str(val).strip() or None
    except Exception:
        return None
    return None


def _load_hashtag_domain_map() -> dict[str, tuple[str, str]]:
    """Return lowercase-tag → (domain, level) from the config taxonomy."""
    if _yaml is None or not _CONFIG_PATH.exists():
        return {}
    cfg = _yaml.safe_load(_CONFIG_PATH.read_text(encoding="utf-8")) or {}
    taxonomy = cfg.get("hashtag_taxonomy", {})
    mapping: dict[str, tuple[str, str]] = {}
    for domain, levels in taxonomy.items():
        for level, tags in levels.items():
            for tag in tags:
                mapping[str(tag).lower()] = (domain, level)
    return mapping


def _parse_account_created_at(created_at: Any) -> datetime | None:
    """Parse account join date from ISO strings or 'March 2009' / 'Joined March 2009' style text."""
    if created_at is None:
        return None
    s = str(created_at).strip()
    if not s:
        return None
    if len(s) >= 10 and s[4] == "-":
        try:
            ts = s
            if ts.endswith("Z"):
                ts = ts[:-1] + "+00:00"
            dt = datetime.fromisoformat(ts)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = dt.astimezone(timezone.utc)
            return dt
        except Exception:
            return None

    parts = s.replace(",", " ").split()
    parts = [p for p in parts if p]
    month_names = [
        ("january", 1),
        ("february", 2),
        ("march", 3),
        ("april", 4),
        ("may", 5),
        ("june", 6),
        ("july", 7),
        ("august", 8),
        ("september", 9),
        ("october", 10),
        ("november", 11),
        ("december", 12),
    ]
    month_map: dict[str, int] = {}
    for name, num in month_names:
        month_map[name] = num
        month_map[name[:3]] = num

    for i in range(len(parts) - 1, -1, -1):
        p = parts[i]
        if p.isdigit() and len(p) == 4:
            try:
                y = int(p)
                if 1900 <= y <= 2100 and i > 0:
                    mkey = parts[i - 1].lower()
                    if mkey in month_map:
                        return datetime(y, month_map[mkey], 1, tzinfo=timezone.utc)
            except ValueError:
                continue
    return None


class FeatureExtractor:
    """Computes analytics features from raw scraper tables."""

    def __init__(self, engine: Engine, table_suffix: str = "live", logger: logging.Logger | None = None):
        self.engine = engine
        self.suffix = f"_{table_suffix}" if table_suffix else ""
        self.logger = logger or logging.getLogger(__name__)
        self.metadata = MetaData()
        self.metadata.reflect(bind=engine)
        self._tables = {t.name: t for t in self.metadata.tables.values()}

    def _tbl(self, base: str) -> Table | None:
        name = f"{base}{self.suffix}"
        return self._tables.get(name)

    def compute_all(self) -> dict[str, list[dict[str, Any]]]:
        """Compute all features for all users found in profiles. Returns the pivot dict.

        Writes to both ``user_features_<suffix>`` (rates/ratios + counts)
        and ``user_features_raw_<suffix>`` (counts/totals only). Each
        user's rows in both tables are deleted and re-inserted inside a
        single transaction to guarantee row-level parity — see
        ``_store_features_dual``.
        """
        usernames = self._get_all_usernames()
        known_names = self._build_known_names_map()
        rows: list[dict[str, Any]] = []
        for username in usernames:
            rows.extend(self._compute_for_user(username, known_names=known_names))
        self._store_features_dual(rows)
        self._update_promotion_ledger(rows)
        return self._pivot(rows)

    def get_pivot(self) -> dict[str, list[dict[str, Any]]]:
        """Read existing features from DB and return as pivot."""
        tbl = self._tbl("user_features")
        if tbl is None:
            return {"columns": [], "rows": []}
        with self.engine.connect() as conn:
            result = conn.execute(select(tbl).order_by(tbl.c.username, tbl.c.feature_name)).mappings().all()
        rows = [{"username": r["username"], "feature_name": r["feature_name"], "value": r["value"]} for r in result]
        return self._pivot(rows)

    def get_follower_growth(self, username: str) -> list[dict[str, Any]]:
        """Returns time-series of follower/following counts with deltas."""
        tbl = self._tbl("user_profiles")
        if tbl is None:
            return []
        with self.engine.connect() as conn:
            result = conn.execute(
                select(tbl.c.followers, tbl.c.following, tbl.c.created_at)
                .where(tbl.c.username == username)
                .order_by(tbl.c.created_at.asc())
            ).mappings().all()
        series = []
        prev_followers = None
        prev_following = None
        for r in result:
            followers = r["followers"]
            following = r["following"]
            entry: dict[str, Any] = {
                "date": r["created_at"].isoformat() if r["created_at"] else None,
                "followers": followers,
                "following": following,
                "followers_delta": (followers - prev_followers) if followers is not None and prev_followers is not None else None,
                "following_delta": (following - prev_following) if following is not None and prev_following is not None else None,
            }
            series.append(entry)
            if followers is not None:
                prev_followers = followers
            if following is not None:
                prev_following = following
        return series

    def get_hashtag_overlap(
        self,
        date_from: str | None = None,
        date_to: str | None = None,
        username: str | None = None,
        hashtag: str | None = None,
        domain: str | None = None,
        taxonomy_level: str | None = None,
        source: str | None = None,
    ) -> list[dict[str, Any]]:
        """Returns hashtag co-occurrence: which hashtags are shared by 2+ tracked users."""
        results = []
        include_users = source != "hashtags"
        include_hashtags = source != "users"

        tables_to_query: list[tuple[str, bool]] = []
        if include_users:
            tables_to_query.append(("tweets_users_posts", True))
        if include_hashtags:
            tables_to_query.append(("tweets_hashtags_posts", False))

        domain_tags: list[str] | None = None
        if domain:
            if _yaml and _CONFIG_PATH.exists():
                cfg = _yaml.safe_load(_CONFIG_PATH.read_text(encoding="utf-8")) or {}
                taxonomy = cfg.get("hashtag_taxonomy", {})
                levels = taxonomy.get(domain, {})
                domain_tags = []
                if taxonomy_level and taxonomy_level in levels:
                    domain_tags.extend([str(t).lower() for t in levels[taxonomy_level]])
                else:
                    for tags in levels.values():
                        domain_tags.extend([str(t).lower() for t in tags])

        for base, is_json_table in tables_to_query:
            tbl = self._tbl(base)
            if tbl is None:
                continue

            where_parts = ["hashtags IS NOT NULL"] if is_json_table else ["target IS NOT NULL"]
            if date_from:
                where_parts.append(f"publication_date >= '{date_from}'")
            if date_to:
                where_parts.append(f"publication_date <= '{date_to} 23:59:59'")
            if username:
                where_parts.append(f"username = '{username}'")
            if hashtag:
                if is_json_table:
                    where_parts.append(f"JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{hashtag}\"'))")
                else:
                    where_parts.append(f"target = '{hashtag}'")
            if domain_tags and is_json_table:
                json_parts = [f"JSON_CONTAINS(LOWER(hashtags), LOWER('\"#{t}\"'))" for t in domain_tags]
                where_parts.append(f"({' OR '.join(json_parts)})")
            elif domain_tags and not is_json_table:
                target_list = ", ".join(f"'{t}'" for t in domain_tags)
                where_parts.append(f"LOWER(target) IN ({target_list})")

            where_clause = " AND ".join(where_parts)

            with self.engine.connect() as conn:
                if is_json_table:
                    rows = conn.execute(text(
                        f"SELECT username, hashtags FROM `{tbl.name}` WHERE {where_clause}"
                    )).fetchall()
                    for row in rows:
                        u = row[0]
                        hashtags_raw = row[1]
                        if not u or not hashtags_raw:
                            continue
                        for tag in self._parse_hashtags(hashtags_raw):
                            if tag:
                                results.append({"username": u, "hashtag": tag})
                else:
                    rows = conn.execute(text(
                        f"SELECT username, LOWER(target) as tag FROM `{tbl.name}` WHERE {where_clause}"
                    )).fetchall()
                    for row in rows:
                        u = row[0]
                        tag = row[1]
                        if u and tag:
                            results.append({"username": u, "hashtag": tag.strip().lower()})

        if not results:
            return []

        hashtag_users: dict[str, set[str]] = {}
        for r in results:
            ht = r["hashtag"]
            if ht not in hashtag_users:
                hashtag_users[ht] = set()
            hashtag_users[ht].add(r["username"])

        overlap = []
        for ht, users in sorted(hashtag_users.items(), key=lambda x: -len(x[1])):
            if len(users) >= 2:
                overlap.append({
                    "hashtag": ht,
                    "user_count": len(users),
                    "users": sorted(users),
                })
        return overlap[:50]

    def _parse_hashtags(self, raw: Any) -> list[str]:
        """Normalize hashtag data from DB (list, dict, or JSON string) into clean tag strings."""
        tags: list[Any] = []
        if isinstance(raw, list):
            tags = raw
        elif isinstance(raw, dict):
            tags = list(raw.values())
        elif isinstance(raw, str):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    tags = parsed
                elif isinstance(parsed, dict):
                    tags = list(parsed.values())
            except Exception:
                tags = [raw] if raw.strip() else []
        else:
            return []
        result = []
        for t in tags:
            if t is None:
                continue
            s = str(t).strip().lstrip("#").strip()
            if s:
                result.append(s.lower())
        return result

    def _get_all_usernames(self) -> list[str]:
        tbl = self._tbl("user_profiles")
        if tbl is None:
            return []
        with self.engine.connect() as conn:
            rows = conn.execute(
                select(tbl.c.username).distinct().order_by(tbl.c.username)
            ).fetchall()
        return [r[0] for r in rows if r[0]]

    def _build_known_names_map(self) -> dict[str, str]:
        """Build a map of lowercase full_name -> username from users with a clear dominant name.

        Only users with >= 5 snapshots where one name covers > 50% are included.
        Used for cross-user contamination detection.
        """
        profiles_tbl = self._tbl("user_profiles")
        if profiles_tbl is None:
            return {}

        with self.engine.connect() as conn:
            rows = conn.execute(
                select(profiles_tbl.c.username, profiles_tbl.c.full_name)
            ).fetchall()

        per_user: dict[str, list[str]] = {}
        for username, full_name in rows:
            if not username:
                continue
            per_user.setdefault(username, []).append((full_name or "").strip())

        known: dict[str, str] = {}
        for username, names in per_user.items():
            if len(names) < 5:
                continue
            counts = Counter(n for n in names if n)
            if not counts:
                continue
            dom_name, dom_cnt = counts.most_common(1)[0]
            if dom_cnt / len(names) > 0.5:
                key = dom_name.lower()
                if key not in known:
                    known[key] = username

        return known

    @staticmethod
    def _detect_contaminated_indices(
        snapshots: list,
        username: str = "",
        known_names: dict[str, str] | None = None,
        threshold: int = 2,
    ) -> set[int]:
        """Identify snapshot indices that are likely scraper contamination.

        Detection uses two strategies:
        1. Dominant-value heuristic: a name/bio appearing <= threshold times while
           the dominant value covers > 50% of snapshots.
        2. Cross-user validation: a snapshot's full_name matches another user's
           known canonical name from ``known_names``.
        """
        n = len(snapshots)
        if n == 0:
            return set()

        contaminated: set[int] = set()

        # Strategy 1: dominant-value heuristic (needs >= 3 snapshots)
        if n >= 3:
            name_counts: Counter[str] = Counter()
            bio_counts: Counter[str] = Counter()
            for s in snapshots:
                name_counts[(s[1] or "").strip()] += 1
                bio_counts[(s[0] or "").strip()] += 1

            dominant_name, dom_name_cnt = name_counts.most_common(1)[0] if name_counts else ("", 0)
            dominant_bio, dom_bio_cnt = bio_counts.most_common(1)[0] if bio_counts else ("", 0)

            name_dominated = dominant_name and dom_name_cnt / n > 0.5
            bio_dominated = dominant_bio and dom_bio_cnt / n > 0.5

            for idx, s in enumerate(snapshots):
                name = (s[1] or "").strip()
                bio = (s[0] or "").strip()
                name_rare = name_dominated and name and name != dominant_name and name_counts[name] <= threshold
                bio_rare = bio_dominated and bio and bio != dominant_bio and bio_counts[bio] <= threshold
                if name_rare or bio_rare:
                    contaminated.add(idx)

        # Strategy 2: cross-user name validation
        if known_names and username:
            for idx, s in enumerate(snapshots):
                if idx in contaminated:
                    continue
                name = (s[1] or "").strip()
                if not name:
                    continue
                owner = known_names.get(name.lower())
                if owner and owner != username:
                    contaminated.add(idx)

        return contaminated

    def _compute_profile_edit_features(
        self,
        username: str,
        known_names: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        """Compute edit-distance features on bio and full_name from consecutive profile snapshots."""
        features: list[dict[str, Any]] = []

        def add(name: str, value: Any) -> None:
            if value is not None:
                try:
                    features.append({"username": username, "feature_name": name, "value": float(value)})
                except (ValueError, TypeError):
                    pass

        profiles_tbl = self._tbl("user_profiles")
        if profiles_tbl is None:
            return features

        with self.engine.connect() as conn:
            snapshots = conn.execute(
                select(
                    profiles_tbl.c.bio,
                    profiles_tbl.c.full_name,
                    profiles_tbl.c.created_at,
                    profiles_tbl.c.account_created_at,
                    profiles_tbl.c.username_changes_count,
                )
                .where(profiles_tbl.c.username == username)
                .order_by(profiles_tbl.c.created_at.asc())
            ).fetchall()

        if not snapshots:
            return features

        contaminated_idxs = self._detect_contaminated_indices(
            snapshots, username=username, known_names=known_names,
        )

        clean = [s for i, s in enumerate(snapshots) if i not in contaminated_idxs]
        if not clean:
            add("bio_change_count", 0)
            add("name_change_count", 0)
            add("bio_changes_rate", 0)
            add("name_changes_rate", 0)
            return features

        first_ts = clean[0][2]
        last_ts = clean[-1][2]
        observation_days = 0.0
        if first_ts and last_ts:
            observation_days = max((last_ts - first_ts).total_seconds() / 86400.0, 0.0)

        account_age_days: float | None = None
        for snap in reversed(clean):
            if snap[3]:
                dt = _parse_account_created_at(snap[3])
                if dt:
                    account_age_days = max((datetime.now(timezone.utc) - dt).days, 1)
                    break
        rate_denominator = account_age_days or max(observation_days, 1.0)

        username_changes = None
        for snap in reversed(clean):
            if snap[4] is not None:
                username_changes = int(snap[4])
                break
        add("username_changes_count", username_changes)
        if username_changes is not None:
            add("username_changes_rate", round(username_changes / rate_denominator, 6))

        bio_distances: list[float] = []
        name_distances: list[float] = []
        bio_change_count = 0
        name_change_count = 0

        for i in range(1, len(clean)):
            old_bio = (clean[i - 1][0] or "").strip()
            new_bio = (clean[i][0] or "").strip()
            if old_bio and new_bio and old_bio != new_bio:
                dist = editdistance.eval(old_bio, new_bio)
                norm = dist / max(len(old_bio), len(new_bio))
                bio_distances.append(norm)
                bio_change_count += 1

            old_name = (clean[i - 1][1] or "").strip()
            new_name = (clean[i][1] or "").strip()
            if old_name and new_name and old_name != new_name:
                dist = editdistance.eval(old_name, new_name)
                norm = dist / max(len(old_name), len(new_name))
                name_distances.append(norm)
                name_change_count += 1

        add("bio_change_count", bio_change_count)
        add("name_change_count", name_change_count)

        if bio_distances:
            add("avg_edit_distance_bio", round(sum(bio_distances) / len(bio_distances), 4))
            add("min_edit_distance_bio", round(min(bio_distances), 4))
            add("max_edit_distance_bio", round(max(bio_distances), 4))
        add("bio_changes_rate", round(bio_change_count / rate_denominator, 6))

        if name_distances:
            add("avg_edit_distance_name", round(sum(name_distances) / len(name_distances), 4))
            add("min_edit_distance_name", round(min(name_distances), 4))
            add("max_edit_distance_name", round(max(name_distances), 4))
        add("name_changes_rate", round(name_change_count / rate_denominator, 6))

        return features

    def _get_tweet_union_sql(self, columns: str = "id, text, hashtags, likes, retweets, replies, publication_date") -> str:
        """Build a deduplicated UNION query across both tweet tables for a user.

        A tweet that appears in both ``tweets_users_posts`` and
        ``tweets_hashtags_posts`` would otherwise be counted twice and
        inflate every downstream feature (totals, rates, variance, etc.) —
        which directly biases the bot-detection signals computed from
        these features. The hashtag-table leg therefore filters out rows
        whose ``id`` already appears in the user-table (canonical
        user-wins rule documented in AGENTS.md).
        """
        users_tbl = self._tbl("tweets_users_posts")
        ht_tbl = self._tbl("tweets_hashtags_posts")
        parts: list[str] = []
        if users_tbl is not None:
            parts.append(
                f"SELECT {columns} FROM `{users_tbl.name}` "
                f"WHERE username = :u AND text IS NOT NULL"
            )
        if ht_tbl is not None:
            ht_select = (
                f"SELECT {columns} FROM `{ht_tbl.name}` _ht "
                f"WHERE _ht.username = :u AND _ht.text IS NOT NULL"
            )
            if users_tbl is not None:
                ht_select += (
                    f" AND NOT EXISTS (SELECT 1 FROM `{users_tbl.name}` _ut "
                    f"                 WHERE _ut.id = _ht.id AND _ut.username = :u)"
                )
            parts.append(ht_select)
        return " UNION ALL ".join(parts) if parts else ""

    def _compute_tweet_text_features(self, username: str) -> list[dict[str, Any]]:
        """Compute text-level features aggregated across all user tweets (both tables)."""
        features: list[dict[str, Any]] = []

        def add(name: str, value: Any) -> None:
            if value is not None:
                try:
                    features.append({"username": username, "feature_name": name, "value": float(value)})
                except (ValueError, TypeError):
                    pass

        union_sql = self._get_tweet_union_sql("text, hashtags, likes, retweets, replies, publication_date")
        if not union_sql:
            return features

        with self.engine.connect() as conn:
            rows = conn.execute(text(union_sql), {"u": username}).fetchall()

        if not rows:
            return features

        n = len(rows)
        add("total_scraped_tweets", n)

        lengths: list[int] = []
        word_counts: list[int] = []
        total_chars = 0
        total_words = 0
        excl_count = 0
        quest_count = 0
        url_count = 0
        total_mentions = 0
        total_upper = 0
        total_alpha = 0
        total_likes = 0
        total_retweets = 0
        total_replies = 0
        # Engagement is only captured for a subset of tweets (e.g. ~18% of
        # hashtag-table rows have a likes value). NULL means "not scraped",
        # which is NOT the same as 0. Averaging NULL-as-0 over all ``n`` tweets
        # systematically deflates engagement for hashtag-sourced users. We
        # therefore count engagement only over tweets where at least one
        # engagement metric was actually observed (``engaged_n``). See
        # paper/methodology/feature-audit.md (Phase 5).
        engaged_n = 0
        total_hashtag_count = 0
        dates: list[datetime] = []

        for row in rows:
            txt = str(row[0] or "")
            hashtags_raw = row[1]
            likes_raw = row[2]
            retweets_raw = row[3]
            replies_raw = row[4]
            likes = int(likes_raw or 0)
            retweets = int(retweets_raw or 0)
            replies_val = int(replies_raw or 0)
            if likes_raw is not None or retweets_raw is not None or replies_raw is not None:
                engaged_n += 1
            pub_date = row[5]

            char_count = len(txt)
            lengths.append(char_count)
            total_chars += char_count

            words = txt.split()
            wc = len(words)
            word_counts.append(wc)
            total_words += wc

            if "!" in txt:
                excl_count += 1
            if "?" in txt:
                quest_count += 1
            if _URL_RE.search(txt):
                url_count += 1

            total_mentions += len(_MENTION_RE.findall(txt))

            alpha_chars = sum(1 for c in txt if c.isalpha())
            upper_chars = sum(1 for c in txt if c.isupper())
            total_upper += upper_chars
            total_alpha += alpha_chars

            total_likes += likes
            total_retweets += retweets
            total_replies += replies_val

            if hashtags_raw:
                total_hashtag_count += len(self._parse_hashtags(hashtags_raw))

            if pub_date:
                if isinstance(pub_date, datetime):
                    dates.append(pub_date)

        # Underlying counts behind every text-level ratio. Stored so the
        # raw features table is a complete representation, not a degenerate
        # subset (see _is_raw_feature). Tree-based models downstream also
        # benefit from having both counts and ratios available.
        add("exclamation_count", excl_count)
        add("question_count", quest_count)
        add("url_count", url_count)
        add("mention_count", total_mentions)
        add("hashtag_count", total_hashtag_count)
        add("upper_char_count", total_upper)
        add("alpha_char_count", total_alpha)
        add("total_chars", total_chars)
        add("total_words", total_words)

        add("avg_tweet_length", round(total_chars / n, 2))
        add("avg_word_count", round(total_words / n, 2))
        if total_words > 0:
            add("avg_word_length", round(total_chars / total_words, 2))
        add("exclamation_ratio", round(excl_count / n, 4))
        add("question_ratio", round(quest_count / n, 4))
        add("hashtags_per_tweet", round(total_hashtag_count / n, 4))
        add("mentions_per_tweet", round(total_mentions / n, 4))
        add("url_ratio", round(url_count / n, 4))
        if total_alpha > 0:
            add("uppercase_ratio", round(total_upper / total_alpha, 4))
        # Average engagement over tweets where engagement was observed, not
        # over all scraped tweets (NULL engagement = not captured != 0).
        eng_denom = engaged_n if engaged_n > 0 else n
        add("engaged_tweet_count", engaged_n)
        add("avg_likes", round(total_likes / eng_denom, 2))
        add("avg_retweets", round(total_retweets / eng_denom, 2))
        add("avg_replies", round(total_replies / eng_denom, 2))
        add("engagement_rate", round((total_likes + total_retweets + total_replies) / eng_denom, 2))

        # Posting frequency (tweets/day) is only reliable when we observed a
        # real time span. The old code forced span_days to >= 1.0, so a user
        # whose only scraped tweets fell within a few hours looked hyperactive
        # (e.g. 7 tweets / 0.1d -> capped to 7/day) — a scrape-window artifact,
        # not behavior. ~9% of users with >=2 dated tweets span < 1 day. We now
        # require a genuine span of >= 1 day before emitting the rate; below
        # that the value is dropped (mean-imputed downstream) rather than
        # fabricated. See paper/methodology/feature-audit.md (Phase 6).
        if len(dates) >= 2:
            dates.sort()
            raw_span_days = (dates[-1] - dates[0]).total_seconds() / 86400.0
            if raw_span_days >= 1.0:
                add("posting_frequency", round(n / raw_span_days, 4))

        return features

    def _compute_for_user(
        self,
        username: str,
        known_names: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        features: list[dict[str, Any]] = []

        def add(name: str, value: Any):
            if value is not None:
                try:
                    features.append({"username": username, "feature_name": name, "value": float(value)})
                except (ValueError, TypeError):
                    pass

        features.extend(self._compute_profile_edit_features(username, known_names=known_names))
        features.extend(self._compute_tweet_text_features(username))

        profiles_tbl = self._tbl("user_profiles")
        if profiles_tbl is not None:
            with self.engine.connect() as conn:
                latest = conn.execute(
                    select(profiles_tbl)
                    .where(profiles_tbl.c.username == username)
                    .order_by(profiles_tbl.c.created_at.desc())
                    .limit(1)
                ).mappings().first()

                if latest:
                    add("followers_count", latest.get("followers"))
                    add("following_count", latest.get("following"))
                    # ``total_posts`` is the account's lifetime tweet count from
                    # the profile header. Historically 100% NULL because the
                    # scraper selector was broken (fixed in
                    # UserProfileScraper._extract_posts_count); emitted again
                    # now that new snapshots populate it. ``add`` skips Nones,
                    # so legacy NULL snapshots simply don't produce the feature.
                    # See paper/methodology/feature-audit.md (Phase 1).
                    add("total_posts", latest.get("total_posts"))

                    created_at = latest.get("account_created_at")
                    if created_at:
                        dt = _parse_account_created_at(created_at)
                        if dt:
                            age = (datetime.now(timezone.utc) - dt).days
                            add("account_age_days", age)

                oldest = conn.execute(
                    select(profiles_tbl.c.followers, profiles_tbl.c.following, profiles_tbl.c.created_at)
                    .where(profiles_tbl.c.username == username)
                    .order_by(profiles_tbl.c.created_at.asc())
                    .limit(1)
                ).mappings().first()

                if latest and oldest and latest.get("followers") is not None and oldest.get("followers") is not None:
                    add("followers_change_total", (latest["followers"] or 0) - (oldest["followers"] or 0))

                # Anchor the 7d/30d windows to the LATEST snapshot's timestamp,
                # not NOW(). The scraper visits each profile infrequently, so
                # the most recent snapshot is usually itself several days old;
                # a NOW()-relative window therefore almost always contains only
                # the latest snapshot (or nothing), yielding change == 0 for
                # everyone (followers_change_7d was 0% nonzero in the live DB).
                # Comparing the latest snapshot against the oldest snapshot
                # within N days *before that latest snapshot* measures real
                # recent growth. See paper/methodology/feature-audit.md (Phase 2).
                latest_ts = latest.get("created_at") if latest else None

                rows_7d = conn.execute(text(
                    f"SELECT followers FROM `{profiles_tbl.name}` "
                    f"WHERE username = :u AND followers IS NOT NULL "
                    f"AND created_at >= DATE_SUB(:ref, INTERVAL 7 DAY) "
                    f"AND created_at <= :ref "
                    f"ORDER BY created_at ASC LIMIT 1"
                ), {"u": username, "ref": latest_ts}).first() if latest_ts else None
                if rows_7d and latest and latest.get("followers") is not None and rows_7d[0] is not None:
                    add("followers_change_7d", (latest["followers"] or 0) - (rows_7d[0] or 0))

                rows_30d = conn.execute(text(
                    f"SELECT followers FROM `{profiles_tbl.name}` "
                    f"WHERE username = :u AND followers IS NOT NULL "
                    f"AND created_at >= DATE_SUB(:ref, INTERVAL 30 DAY) "
                    f"AND created_at <= :ref "
                    f"ORDER BY created_at ASC LIMIT 1"
                ), {"u": username, "ref": latest_ts}).first() if latest_ts else None
                if rows_30d and latest and latest.get("followers") is not None and rows_30d[0] is not None:
                    add("followers_change_30d", (latest["followers"] or 0) - (rows_30d[0] or 0))

        changes_tbl = self._tbl("post_changes")
        _ARTIFACT_CATEGORIES = ("url_artifact", "translation_artifact", "capture_artifact")
        # Artifacts can be flagged on the significance axis even when
        # change_category says "genuine_edit" (e.g. truncation_artifact rows
        # mislabeled genuine, false_positive rows). Exclude both axes so edit
        # counts reflect only real edits. See feature-audit.md (Phase 8).
        _ARTIFACT_SIGNIFICANCES = ("truncation_artifact", "false_positive")
        edit_count = 0
        deletion_count = 0
        if changes_tbl is not None:
            has_cc = hasattr(changes_tbl.c, "change_category")
            has_cs = hasattr(changes_tbl.c, "change_significance")
            with self.engine.connect() as conn:
                for ctype in ("edited", "deleted"):
                    q = select(func.count()).select_from(changes_tbl).where(
                        changes_tbl.c.username == username,
                        changes_tbl.c.change_type == ctype,
                    )
                    if has_cc:
                        q = q.where(
                            or_(
                                changes_tbl.c.change_category.is_(None),
                                changes_tbl.c.change_category.notin_(_ARTIFACT_CATEGORIES),
                            )
                        )
                    if has_cs:
                        q = q.where(
                            or_(
                                changes_tbl.c.change_significance.is_(None),
                                changes_tbl.c.change_significance.notin_(_ARTIFACT_SIGNIFICANCES),
                            )
                        )
                    cnt = conn.execute(q).scalar() or 0
                    if ctype == "edited":
                        edit_count = cnt
                        add("total_post_edits", cnt)
                    else:
                        deletion_count = cnt
                        add("total_post_deletions", cnt)

            # Rate denominator: account age in days. ``observation_days`` is
            # never emitted as a feature (it is only a local in
            # _compute_profile_edit_features), so there is no fallback to look
            # up here — the previous observation_days branch was dead code.
            # See paper/methodology/feature-audit.md (Phase 1).
            age_for_rate = None
            for feat in features:
                if feat["feature_name"] == "account_age_days":
                    age_for_rate = feat["value"]
                    break
            if age_for_rate and age_for_rate > 0:
                add("post_edit_rate", round(edit_count / age_for_rate, 6))
                add("post_deletion_rate", round(deletion_count / age_for_rate, 6))

        unique_tags: set[str] = set()
        for base in ("tweets_users_posts", "tweets_hashtags_posts"):
            tbl = self._tbl(base)
            if tbl is not None:
                with self.engine.connect() as conn:
                    rows = conn.execute(
                        select(tbl.c.hashtags).where(
                            tbl.c.username == username,
                            tbl.c.hashtags.isnot(None),
                        )
                    ).fetchall()
                for row in rows:
                    for tag in self._parse_hashtags(row[0]):
                        unique_tags.add(tag)
        if unique_tags:
            add("unique_hashtags_used", len(unique_tags))

        # Sentiment features (from tweet_sentiment joined with both tweet tables)
        sent_tbl = self._tbl("tweet_sentiment")
        id_union = self._get_tweet_union_sql("id, username, publication_date")
        if sent_tbl is not None and id_union:
            try:
                # Exclude 'skipped' rows: these are non-Latin tweets that could
                # not be translated (model_used='non_english'), stored with a
                # compound_score of 0.0. Counting them pollutes total_scored_tweets,
                # pulls avg_sentiment toward 0, and dilutes negative_tweet_ratio /
                # sentiment_extremity (1,354 such rows in the live DB). This
                # mirrors the API's skip_clause. See feature-audit.md (Phase 9).
                with self.engine.connect() as conn:
                    rows = conn.execute(text(
                        f"SELECT s.compound_score, s.label, "
                        f"  s.dominant_emotion, s.joy, s.sadness, s.anger, "
                        f"  s.surprise, s.disgust, s.fear, s.others_emotion, "
                        f"  s.hateful, s.targeted, s.aggressive, s.is_hateful "
                        f"FROM `{sent_tbl.name}` s "
                        f"JOIN ({id_union}) t ON s.tweet_id = t.id "
                        f"WHERE s.label IS NULL OR s.label != 'skipped'"
                    ), {"u": username}).fetchall()
                if rows:
                    compounds = [float(r[0]) for r in rows if r[0] is not None]
                    labels = [r[1] for r in rows]
                    add("total_scored_tweets", len(compounds))
                    if compounds:
                        avg_c = sum(compounds) / len(compounds)
                        add("avg_sentiment", avg_c)
                        if len(compounds) > 1:
                            variance = sum((c - avg_c) ** 2 for c in compounds) / (len(compounds) - 1)
                            add("sentiment_std", math.sqrt(variance))
                        neg_count = sum(1 for lb in labels if lb == "negative")
                        add("negative_tweet_count", neg_count)
                        add("negative_tweet_ratio", neg_count / len(labels))
                        extreme_count = sum(1 for c in compounds if abs(c) > 0.5)
                        add("extreme_sentiment_count", extreme_count)
                        add("sentiment_extremity", extreme_count / len(compounds))

                    # Emotion features
                    emotions = [r[2] for r in rows if r[2] is not None]
                    if emotions:
                        emo_counts = Counter(emotions)

                        total_emo = len(emotions)
                        if total_emo > 0:
                            entropy = 0.0
                            for cnt in emo_counts.values():
                                p = cnt / total_emo
                                if p > 0:
                                    entropy -= p * math.log2(p)
                            add("emotion_diversity", round(entropy, 4))
                            anger_n = emo_counts.get("anger", 0)
                            joy_n = emo_counts.get("joy", 0)
                            sad_n = emo_counts.get("sadness", 0)
                            fear_n = emo_counts.get("fear", 0)
                            add("joy_count", joy_n)
                            add("sadness_count", sad_n)
                            add("anger_ratio", anger_n / total_emo)
                            add("joy_ratio", joy_n / total_emo)
                            add("sadness_ratio", sad_n / total_emo)
                            add("fear_ratio", fear_n / total_emo)

                    # Hate speech features
                    hateful_vals = [float(r[10]) for r in rows if r[10] is not None]
                    is_hateful_vals = [int(r[13]) for r in rows if r[13] is not None]
                    aggressive_vals = [float(r[12]) for r in rows if r[12] is not None]
                    if hateful_vals:
                        add("avg_hateful_score", sum(hateful_vals) / len(hateful_vals))
                    if is_hateful_vals:
                        hateful_n = sum(is_hateful_vals)
                        add("hateful_count", hateful_n)
                        add("hate_speech_ratio", hateful_n / len(is_hateful_vals))
                    if aggressive_vals:
                        add("avg_aggressive_score", sum(aggressive_vals) / len(aggressive_vals))
            except Exception:
                pass

        # Edit distance features (from post_changes table)
        if changes_tbl is not None:
            try:
                with self.engine.connect() as conn:
                    # Exclude artifacts on BOTH axes: change_category
                    # (url/translation/capture) AND change_significance
                    # (truncation_artifact, false_positive). Some artifacts are
                    # only flagged on the significance axis — e.g. 3
                    # truncation_artifact rows carried change_category =
                    # 'genuine_edit' and were leaking into the edit-distance /
                    # typo / significant-edit features, and 55 false_positive
                    # rows likewise passed the category filter. See
                    # paper/methodology/feature-audit.md (Phase 8).
                    ed_rows = conn.execute(text(
                        f"SELECT edit_distance_normalized, change_significance "
                        f"FROM `{changes_tbl.name}` "
                        f"WHERE username = :u AND change_type = 'edited' "
                        f"AND edit_distance_normalized IS NOT NULL "
                        f"AND (change_category IS NULL OR change_category NOT IN "
                        f"('url_artifact','translation_artifact','capture_artifact')) "
                        f"AND (change_significance IS NULL OR change_significance NOT IN "
                        f"('truncation_artifact','false_positive'))"
                    ), {"u": username}).fetchall()
                if ed_rows:
                    norms = [float(r[0]) for r in ed_rows]
                    sigs = [r[1] for r in ed_rows]
                    add("total_scored_edits", len(sigs))
                    add("avg_edit_distance_posts", round(sum(norms) / len(norms), 4))
                    add("min_edit_distance_posts", round(min(norms), 4))
                    add("max_edit_distance_posts", round(max(norms), 4))
                    # ``change_significance`` vocabulary is set by
                    # change_detection._classify_edit_significance:
                    # "minor_edit" / "significant_edit" / "major_rewrite"
                    # (there is NO "typo" value). The old code counted
                    # s == "typo", which never matched, so typo_edit_count /
                    # typo_edit_ratio were 0 for everyone. A "typo" is a small
                    # correction == "minor_edit". See
                    # paper/methodology/feature-audit.md (Phase 8).
                    typo_count = sum(1 for s in sigs if s == "minor_edit")
                    sig_count = sum(1 for s in sigs if s in ("significant_edit", "major_rewrite"))
                    add("typo_edit_count", typo_count)
                    add("significant_edit_count", sig_count)
                    add("typo_edit_ratio", typo_count / len(sigs))
                    add("significant_edit_ratio", sig_count / len(sigs))
            except Exception:
                pass

        # Domain classification features (from hashtag taxonomy, both tweet tables)
        ht_map = _load_hashtag_domain_map()
        has_any_tweet_table = self._tbl("tweets_users_posts") is not None or self._tbl("tweets_hashtags_posts") is not None
        if ht_map and has_any_tweet_table:
            try:
                # Deduplicate across the two tweet tables by tweet id
                # (user-wins, per AGENTS.md). A tweet present in both tables
                # would otherwise have its hashtags counted twice, inflating
                # domain hit counts, the pct denominator, and the diversity
                # entropy — and could flip the domain qualification thresholds.
                # 1,893 such duplicate tweets across 1,170 users existed in the
                # live DB. See paper/methodology/feature-audit.md (Phase 6).
                ht_rows_all: list = []
                seen_ids: set[Any] = set()
                for base in ("tweets_users_posts", "tweets_hashtags_posts"):
                    tbl = self._tbl(base)
                    if tbl is None:
                        continue
                    with self.engine.connect() as conn:
                        fetched = conn.execute(
                            select(tbl.c.id, tbl.c.hashtags).where(
                                tbl.c.username == username,
                                tbl.c.hashtags.isnot(None),
                            )
                        ).fetchall()
                    for rid, htags in fetched:
                        if rid in seen_ids:
                            continue
                        seen_ids.add(rid)
                        ht_rows_all.append((htags,))
                total_tweets_for_domain = len(ht_rows_all)
                domain_count_map: dict[str, int] = {}
                domain_tags_map: dict[str, set[str]] = {}
                for row in ht_rows_all:
                    for tag in self._parse_hashtags(row[0]):
                        if tag in ht_map:
                            domain, _level = ht_map[tag]
                            domain_count_map[domain] = domain_count_map.get(domain, 0) + 1
                            if domain not in domain_tags_map:
                                domain_tags_map[domain] = set()
                            domain_tags_map[domain].add(tag)

                qualified_domains: list[str] = []
                for d in sorted(domain_count_map.keys()):
                    cnt = domain_count_map[d]
                    distinct = len(domain_tags_map.get(d, set()))
                    pct = (cnt / total_tweets_for_domain * 100) if total_tweets_for_domain > 0 else 0
                    if cnt >= 5 or distinct >= 2 or pct >= 20:
                        qualified_domains.append(d)

                add("domain_count", len(qualified_domains))

                if domain_count_map:
                    total_domain_hits = sum(domain_count_map.values())
                    if total_domain_hits > 0:
                        entropy = 0.0
                        for d_count in domain_count_map.values():
                            p = d_count / total_domain_hits
                            if p > 0:
                                entropy -= p * math.log2(p)
                        add("domain_diversity", round(entropy, 4))
            except Exception:
                pass

        return features

    def _store_features_dual(self, rows: list[dict[str, Any]]) -> None:
        """Persist features to both ``user_features`` (rates) and ``user_features_raw``.

        Both tables are written inside a single transaction per username
        (delete + insert) so they cannot drift. The split rule lives in
        :func:`_is_raw_feature`: counts/totals/whole-account magnitudes go
        to the raw table, ratios/averages/std/entropy to the rate table.
        Counts and totals are duplicated into the rate table as well so
        downstream consumers (the existing ``/api/analytics/features``
        endpoint, tree-based models) keep working unchanged.

        The raw table is stamped with the current ``taxonomy_version``
        from config.yaml; the rate table currently is not (preserved for
        backwards compat with the legacy writer in ``src/db/mysql_writer``).
        """
        rate_tbl = self._tbl("user_features")
        raw_tbl = self._tbl("user_features_raw")
        if rate_tbl is None and raw_tbl is None:
            self.logger.warning(
                "Neither user_features nor user_features_raw exist; skipping store"
            )
            return

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        taxonomy_version = _load_taxonomy_version()

        usernames_in_batch = {r["username"] for r in rows}
        with self.engine.begin() as conn:
            if rate_tbl is not None:
                for username in usernames_in_batch:
                    conn.execute(rate_tbl.delete().where(rate_tbl.c.username == username))
            if raw_tbl is not None:
                for username in usernames_in_batch:
                    conn.execute(raw_tbl.delete().where(raw_tbl.c.username == username))

            for row in rows:
                val = float(row["value"]) if row.get("value") is not None else None
                name = row["feature_name"]
                username = row["username"]

                if rate_tbl is not None:
                    conn.execute(rate_tbl.insert().values(
                        username=username,
                        feature_name=name,
                        value=val,
                        computed_at=now,
                    ))

                if raw_tbl is not None and _is_raw_feature(name):
                    raw_values = {
                        "username": username,
                        "feature_name": name,
                        "value": val,
                        "computed_at": now,
                    }
                    if "taxonomy_version" in raw_tbl.c:
                        raw_values["taxonomy_version"] = taxonomy_version
                    conn.execute(raw_tbl.insert().values(**raw_values))

    # Backwards-compatible alias — older code paths and tests still call
    # ``_store_features``. Routing it through the dual writer keeps the
    # two tables in sync regardless of caller.
    def _store_features(self, rows: list[dict[str, Any]]) -> None:
        self._store_features_dual(rows)

    def _update_promotion_ledger(self, rows: list[dict[str, Any]]) -> None:
        """Refresh ``promoted_candidates_<suffix>.status`` from latest features.

        A promoted candidate moves through three statuses based on the
        scraper's progress:
          * ``pending``  — no tweets scraped yet
          * ``partial``  — at least one tweet scraped
          * ``complete`` — >=30 tweets and >=5 profile snapshots
            (enough for the clustering notebook to use them)

        The notebook reads this column to color-code data completeness.
        Failure to update is non-fatal — the ledger table may not exist
        in older deployments.
        """
        ledger_tbl = self._tbl("promoted_candidates")
        if ledger_tbl is None:
            return

        per_user: dict[str, dict[str, float]] = {}
        for r in rows:
            per_user.setdefault(r["username"], {})[r["feature_name"]] = r.get("value")

        # Snapshot counts are derived directly from the profiles table — the
        # ``total_profile_snapshots`` feature is no longer emitted (it is a
        # data-collection artifact excluded from the ML feature set).
        snap_counts: dict[str, int] = {}
        profiles_tbl = self._tbl("user_profiles")

        try:
            with self.engine.begin() as conn:
                tracked = conn.execute(
                    text(f"SELECT username FROM `{ledger_tbl.name}`")
                ).scalars().all()
                tracked_set = {u for u in tracked if u}
                if profiles_tbl is not None and tracked_set:
                    snap_rows = conn.execute(
                        select(profiles_tbl.c.username, func.count())
                        .where(profiles_tbl.c.username.in_(tracked_set))
                        .group_by(profiles_tbl.c.username)
                    ).fetchall()
                    snap_counts = {u: int(c) for u, c in snap_rows if u}
                for username, feats in per_user.items():
                    if username not in tracked_set:
                        continue
                    tweets = float(feats.get("total_scraped_tweets") or 0)
                    snapshots = float(snap_counts.get(username, 0))
                    if tweets >= 30 and snapshots >= 5:
                        new_status = "complete"
                    elif tweets >= 1:
                        new_status = "partial"
                    else:
                        new_status = "pending"
                    conn.execute(
                        text(
                            f"UPDATE `{ledger_tbl.name}` SET status = :s "
                            f"WHERE username = :u AND status != :s"
                        ),
                        {"s": new_status, "u": username},
                    )
        except Exception:
            self.logger.debug("Promotion ledger update failed", exc_info=True)

    def _pivot(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        """Convert EAV rows to a pivot table format."""
        feature_names: set[str] = set()
        user_data: dict[str, dict[str, Any]] = {}
        for r in rows:
            u = r["username"]
            fn = r["feature_name"]
            feature_names.add(fn)
            if u not in user_data:
                user_data[u] = {"username": u}
            user_data[u][fn] = r["value"]

        columns = sorted(feature_names)
        pivot_rows = []
        for username in sorted(user_data):
            row = user_data[username]
            pivot_rows.append(row)

        return {"columns": columns, "rows": pivot_rows}
