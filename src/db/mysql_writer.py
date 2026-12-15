"""
MySQL persistence helper using SQLAlchemy. Tables are suffixed (default: "live") so
multiple scrapers can share one database without collisions.
"""

from __future__ import annotations

import ast
import logging
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    func,
    select,
    text,
    update,
)
from sqlalchemy.dialects.mysql import insert as mysql_insert
from sqlalchemy.engine import Engine

from src.db.row_models import (
    SentimentRow,
    TweetRow,
    UserProfileRow,
    validate_batch,
)
from src.scraper.profile_schedule import ensure_table as ensure_profile_schedule
from src.scraper.profile_schedule import mark_profile_success
from src.scraper.post_check_schedule import EDIT_WINDOW
from src.scraper.post_check_schedule import ensure_table as ensure_post_check_schedule
from src.scraper.post_check_schedule import register as register_post_checks


class BatchStats:
    """Per-call write metrics.

    Instances are attached to :class:`MySQLWriter` and read by the
    scraper loop to emit Prometheus / log metrics.

    Counters are monotonically increasing across a writer's lifetime —
    reset them explicitly with :meth:`reset` if you want per-cycle
    numbers instead of cumulative ones.
    """

    __slots__ = ("inserted", "updated", "rejected", "last_reason")

    def __init__(self) -> None:
        self.inserted: int = 0
        self.updated: int = 0
        self.rejected: int = 0
        self.last_reason: str | None = None

    def record_validation(self, valid_count: int, rejected: list[tuple[dict, str]]) -> None:
        if rejected:
            self.rejected += len(rejected)
            self.last_reason = rejected[-1][1]

    def reset(self) -> None:
        self.inserted = 0
        self.updated = 0
        self.rejected = 0
        self.last_reason = None

    def snapshot(self) -> dict[str, int | str | None]:
        return {
            "rows_inserted": self.inserted,
            "rows_updated": self.updated,
            "rows_rejected": self.rejected,
            "last_reject_reason": self.last_reason,
        }


class MySQLWriter:
    """
    Handles MySQL writes for tweets and user profiles.
    """

    def __init__(
        self,
        url: str,
        table_suffix: str = "live",
        logger: logging.Logger | None = None,
        taxonomy_version: str | None = None,
        change_check_first_days: int = 1,
        change_check_early_days: int = 7,
        change_check_late_days: int = 30,
    ) -> None:
        if not url:
            raise ValueError("A database URL is required when db.enabled is true.")

        self.logger = logger or logging.getLogger(__name__)
        self.table_suffix = (table_suffix or "live").strip()
        # Stamped on every new row in user_features_<suffix>,
        # tweet_sentiment_<suffix>, and comment_sentiment_<suffix>.
        # See paper/methodology/taxonomy-versioning.md.
        self.taxonomy_version = (taxonomy_version or "").strip() or None
        self.change_check_first_days = max(0, int(change_check_first_days))
        self.change_check_early_days = max(0, int(change_check_early_days))
        self.change_check_late_days = max(0, int(change_check_late_days))
        self.stats: BatchStats = BatchStats()
        self.engine: Engine = create_engine(
            url,
            connect_args={"charset": "utf8mb4"},
            pool_pre_ping=True,
            pool_recycle=3600,
            future=True,
        )
        self.metadata = MetaData()
        self._define_tables()
        self.metadata.create_all(self.engine)
        ensure_profile_schedule(self.engine, self.table_suffix)
        ensure_post_check_schedule(self.engine, self.table_suffix)
        self._ensure_schema()

    def upsert_user_posts(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """
        Upserts user posts using the tweet ID as the primary key.
        """

        self._upsert_tweets(self.tweets_users_posts_table, rows, "user")

    def upsert_hashtag_posts(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """
        Upserts hashtag posts using the tweet ID as the primary key.
        """

        self._upsert_tweets(self.tweets_hashtags_posts_table, rows, "hashtag")

    _IDENTITY_COLUMN_DEFS = (
        ("x_user_id", "VARCHAR(32) NULL"),
        ("x_user_id_status", "VARCHAR(16) NULL"),
        ("x_resolved_username", "VARCHAR(15) NULL"),
        ("x_user_id_checked_at", "DATETIME NULL"),
        ("identity_queue_id", "BIGINT NULL"),
    )

    def finalize_identity_job(self, source: str, payload: Mapping[str, Any]) -> None:
        """Write one terminal identity job through the existing table writers."""

        if source == "user_post":
            model = TweetRow
            writer = self.upsert_user_posts
        elif source == "hashtag_post":
            model = TweetRow
            writer = self.upsert_hashtag_posts
        elif source == "profile":
            model = UserProfileRow
            writer = self.insert_user_profiles
        else:
            raise ValueError(f"unsupported identity source: {source!r}")
        valid, rejected = validate_batch([dict(payload)], model)
        if rejected:
            raise ValueError(rejected[0][1])
        writer(valid)
        if source == "profile":
            row = valid[0]
            mark_profile_success(
                self.engine,
                self.table_suffix,
                row.get("monitor_username") or row["username"],
                x_user_id=row.get("x_user_id"),
            )

    def insert_user_profiles(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """
        Inserts user profile snapshots. Identity queue IDs make retries idempotent.
        """

        if not rows:
            return

        valid, rejected = validate_batch((dict(r) for r in rows), UserProfileRow)
        self.stats.record_validation(len(valid), rejected)
        for bad_row, reason in rejected:
            self.logger.warning(
                "Rejecting profile row (reason=%s): username=%s",
                reason,
                bad_row.get("username"),
            )
        if not valid:
            return

        prepared = [self._prepare_profile_row(row) for row in valid]

        tbl = self.user_profiles_table
        queue_ids = [r["identity_queue_id"] for r in prepared if r.get("identity_queue_id")]
        if queue_ids:
            with self.engine.connect() as conn:
                existing = set(conn.execute(
                    select(tbl.c.identity_queue_id).where(tbl.c.identity_queue_id.in_(queue_ids))
                ).scalars().all())
            prepared = [r for r in prepared if r.get("identity_queue_id") not in existing]
        if not prepared:
            return

        with self.engine.begin() as conn:
            conn.execute(self.user_profiles_table.insert().values(prepared))
        self.stats.inserted += len(prepared)

    def _define_tables(self) -> None:
        """
        Defines SQLAlchemy table metadata.
        """

        common_table_kwargs = {
            "mysql_charset": "utf8mb4",
            "mysql_collate": "utf8mb4_unicode_ci",
        }

        suffix = f"_{self.table_suffix}" if self.table_suffix else ""
        self.tweets_users_posts_table = self._tweet_table(f"tweets_users_posts{suffix}", common_table_kwargs)
        self.tweets_hashtags_posts_table = self._tweet_table(
            f"tweets_hashtags_posts{suffix}", common_table_kwargs
        )
        profiles_table_name = f"user_profiles{suffix}"
        changes_table_name = f"post_changes{suffix}"

        self.user_profiles_table = Table(
            profiles_table_name,
            self.metadata,
            Column("id", BigInteger, primary_key=True, autoincrement=True),
            Column("username", String(255), nullable=False),
            Column("full_name", String(255)),
            Column("bio", Text),
            Column("followers", Integer),
            Column("following", Integer),
            Column("location", String(255)),
            Column("website", String(500)),
            Column("verified", Integer),
            Column("profile_image_url", String(500)),
            Column("banner_url", String(500)),
            Column("total_posts", Integer),
            Column("account_created_at", String(255)),
            Column("username_changes_count", Integer),
            Column("last_username_change", String(255)),
            Column("x_user_id", String(32)),
            Column("x_user_id_status", String(16)),
            Column("x_resolved_username", String(15)),
            Column("x_user_id_checked_at", DateTime),
            Column("identity_queue_id", BigInteger),
            Column("created_at", DateTime, server_default=func.now(), nullable=False),
            **common_table_kwargs,
        )

        self.post_changes_table = Table(
            changes_table_name,
            self.metadata,
            Column("id", BigInteger, primary_key=True, autoincrement=True),
            Column("tweet_id", BigInteger, nullable=False),
            Column("username", String(255)),
            Column("target", String(255)),
            Column("source", String(64), nullable=False),
            Column("change_type", String(32), nullable=False),
            Column("previous_text", Text),
            Column("current_text", Text),
            Column("diff_text", Text),
            Column("explanation", Text),
            Column("edit_distance", Integer),
            Column("edit_distance_normalized", Float),
            Column("change_significance", String(32)),
            Column("change_category", String(32)),
            Column("notes", Text),
            Column("verified", Integer, server_default=text("0"), nullable=False),
            Column("link_status", String(32), server_default=text("'unknown'"), nullable=False),
            Column("detected_at", DateTime, server_default=func.now(), nullable=False),
            **common_table_kwargs,
        )

        features_table_name = f"user_features{suffix}"
        self.user_features_table = Table(
            features_table_name,
            self.metadata,
            Column("id", BigInteger, primary_key=True, autoincrement=True),
            Column("username", String(255), nullable=False),
            Column("feature_name", String(255), nullable=False),
            Column("value", Float),
            Column("computed_at", DateTime, server_default=func.now(), nullable=False),
            # Added by migration 005_add_taxonomy_version.py — stamp the current
            # taxonomy at write time so figures can slice by version.
            Column("taxonomy_version", String(16), nullable=True),
            **common_table_kwargs,
        )

        sentiment_table_name = f"tweet_sentiment{suffix}"
        self.tweet_sentiment_table = Table(
            sentiment_table_name,
            self.metadata,
            Column("tweet_id", BigInteger, primary_key=True),
            Column("compound_score", Float),
            Column("positive", Float),
            Column("negative", Float),
            Column("neutral", Float),
            Column("label", String(16)),
            Column("model_used", String(64)),
            Column("computed_at", DateTime, server_default=func.now(), nullable=False),
            Column("translated_text", Text),
            Column("source_lang", String(8)),
            Column("joy", Float),
            Column("sadness", Float),
            Column("anger", Float),
            Column("surprise", Float),
            Column("disgust", Float),
            Column("fear", Float),
            Column("others_emotion", Float),
            Column("dominant_emotion", String(16)),
            Column("hateful", Float),
            Column("targeted", Float),
            Column("aggressive", Float),
            Column("is_hateful", Integer),
            # Added by migration 005_add_taxonomy_version.py.
            Column("taxonomy_version", String(16), nullable=True),
            **common_table_kwargs,
        )

        chameleon_table_name = f"chameleon_events{suffix}"
        self.chameleon_events_table = Table(
            chameleon_table_name,
            self.metadata,
            Column("id", BigInteger, primary_key=True, autoincrement=True),
            Column("username", String(255), nullable=False),
            Column("snapshot_old_id", BigInteger, nullable=False),
            Column("snapshot_new_id", BigInteger, nullable=False),
            Column("old_bio", Text),
            Column("new_bio", Text),
            Column("old_role", String(64)),
            Column("new_role", String(64)),
            Column("bio_similarity", Float),
            Column("bio_distance", Float),
            Column("role_changed", Boolean),
            Column("name_changed", Boolean),
            Column("old_name", String(255)),
            Column("new_name", String(255)),
            Column("location_changed", Boolean),
            Column("website_changed", Boolean),
            Column("image_changed", Boolean),
            Column("banner_changed", Boolean),
            Column("chameleon_score", Float),
            Column("severity", String(32)),
            Column("detected_at", DateTime, server_default=func.now(), nullable=False),
            Column("snapshot_old_date", DateTime),
            Column("snapshot_new_date", DateTime),
            **common_table_kwargs,
        )

        network_table_name = f"network_edges{suffix}"
        self.network_edges_table = Table(
            network_table_name,
            self.metadata,
            Column("id", BigInteger, primary_key=True, autoincrement=True),
            Column("source_user", String(255), nullable=False, index=True),
            Column("target_user", String(255), nullable=False, index=True),
            Column("edge_type", String(32), nullable=False),
            Column("weight", Integer, nullable=False, server_default=text("1")),
            Column("sample_tweet_ids", JSON),
            Column("computed_at", DateTime, server_default=func.now(), nullable=False),
            **common_table_kwargs,
        )

    def _ensure_schema(self) -> None:
        """
        Ensures new columns exist in existing tables.
        """

        comments_column = "comments_json"
        tweet_tables = [
            self.tweets_users_posts_table.name,
            self.tweets_hashtags_posts_table.name,
        ]
        for table_name in tweet_tables:
            self._ensure_column_exists(
                table_name,
                comments_column,
                "JSON NULL",
            )
            for col_name, col_def in self._IDENTITY_COLUMN_DEFS:
                self._ensure_column_exists(table_name, col_name, col_def)
            for column_name in ("x_user_id", "x_user_id_status", "identity_queue_id"):
                self._ensure_index_exists(
                    table_name,
                    f"idx_{table_name}_{column_name}",
                    column_name,
                )

        profiles_table = self.user_profiles_table.name
        for col_name, col_def in [
            ("account_created_at", "VARCHAR(255) NULL"),
            ("username_changes_count", "INT NULL"),
            ("last_username_change", "VARCHAR(255) NULL"),
            *self._IDENTITY_COLUMN_DEFS,
        ]:
            self._ensure_column_exists(profiles_table, col_name, col_def)
        for column_name in ("x_user_id", "x_user_id_status"):
            self._ensure_index_exists(
                profiles_table,
                f"idx_{profiles_table}_{column_name}",
                column_name,
            )
        self._ensure_index_exists(
            profiles_table,
            f"uq_{profiles_table}_identity_queue_id",
            "identity_queue_id",
            unique=True,
        )

        sentiment_table = self.tweet_sentiment_table.name
        try:
            with self.engine.begin() as conn:
                conn.execute(text(
                    f"ALTER TABLE `{sentiment_table}` MODIFY COLUMN model_used VARCHAR(64) NULL"
                ))
        except Exception:
            pass
        for col_name, col_def in [
            ("translated_text", "TEXT NULL"),
            ("source_lang", "VARCHAR(8) NULL"),
            ("joy", "FLOAT NULL"),
            ("sadness", "FLOAT NULL"),
            ("anger", "FLOAT NULL"),
            ("surprise", "FLOAT NULL"),
            ("disgust", "FLOAT NULL"),
            ("fear", "FLOAT NULL"),
            ("others_emotion", "FLOAT NULL"),
            ("dominant_emotion", "VARCHAR(16) NULL"),
            ("hateful", "FLOAT NULL"),
            ("targeted", "FLOAT NULL"),
            ("aggressive", "FLOAT NULL"),
            ("is_hateful", "TINYINT(1) NULL"),
            # Paper reproducibility — see migration 005.
            ("taxonomy_version", "VARCHAR(16) NULL"),
        ]:
            self._ensure_column_exists(sentiment_table, col_name, col_def)

        # Feature table needs the same column; migration 005 also covers this,
        # but _ensure_schema runs before migrations on new installs.
        self._ensure_column_exists(
            self.user_features_table.name, "taxonomy_version", "VARCHAR(16) NULL"
        )

        changes_table = self.post_changes_table.name
        for col_name, col_def in [
            ("edit_distance", "INT NULL"),
            ("edit_distance_normalized", "FLOAT NULL"),
            ("change_significance", "VARCHAR(32) NULL"),
            ("verified", "INT NOT NULL DEFAULT 0"),
            ("link_status", "VARCHAR(32) NOT NULL DEFAULT 'unknown'"),
            ("change_category", "VARCHAR(32) NULL"),
        ]:
            self._ensure_column_exists(changes_table, col_name, col_def)

    def _ensure_column_exists(self, table_name: str, column_name: str, column_def: str) -> None:
        query = text(
            "SELECT COUNT(*) FROM information_schema.columns "
            "WHERE table_schema = DATABASE() AND table_name = :table AND column_name = :column"
        )
        with self.engine.begin() as conn:
            count = conn.execute(query, {"table": table_name, "column": column_name}).scalar() or 0
            if count == 0:
                conn.execute(
                    text(f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_def}")
                )

    def _ensure_index_exists(
        self,
        table_name: str,
        index_name: str,
        column_name: str,
        *,
        unique: bool = False,
    ) -> None:
        with self.engine.begin() as conn:
            exists = conn.execute(text(
                "SELECT 1 FROM information_schema.statistics "
                "WHERE table_schema=DATABASE() AND table_name=:table AND index_name=:index"
            ), {"table": table_name, "index": index_name}).first()
            if not exists:
                kind = "UNIQUE " if unique else ""
                conn.execute(text(
                    f"CREATE {kind}INDEX `{index_name}` ON `{table_name}` (`{column_name}`)"
                ))

    def _tweet_table(self, name: str, table_kwargs: dict[str, Any]) -> Table:
        return Table(
            name,
            self.metadata,
            Column("id", BigInteger, primary_key=True),
            Column("text", Text),
            Column("username", String(255)),
            Column("fullname", String(255)),
            Column("url", String(500)),
            Column("publication_date", DateTime),
            Column("photo_url", String(500)),
            Column("photo_preview_image_url", String(500)),
            Column("photo_alt_text", Text),
            Column("video_url", String(500)),
            Column("video_preview_image_url", Text),
            Column("video_alt_text", Text),
            Column("animated_gif_url", String(500)),
            Column("animated_gif_preview_image_url", String(500)),
            Column("animated_gif_alt_text", Text),
            Column("replies", Integer),
            Column("retweets", Integer),
            Column("quotes", Integer),
            Column("likes", Integer),
            Column("hashtags", JSON),
            Column("views", Integer),
            Column("target", String(255)),
            Column("comments_json", JSON),
            Column("bookmarks", Integer),
            Column("is_reply", Boolean, server_default=text("0"), nullable=False),
            Column("in_reply_to", String(255)),
            Column("is_retweet", Boolean, server_default=text("0"), nullable=False),
            Column("retweeted_by", String(255)),
            Column("x_user_id", String(32)),
            Column("x_user_id_status", String(16)),
            Column("x_resolved_username", String(15)),
            Column("x_user_id_checked_at", DateTime),
            Column("identity_queue_id", BigInteger),
            Column("created_at", DateTime, server_default=func.now(), nullable=False),
            **table_kwargs,
        )

    def _prepare_tweet_row(self, row: Mapping[str, Any]) -> dict[str, Any]:
        """
        Normalizes a tweet row into DB-ready values.
        """

        hashtags = self._normalize_hashtags(row.get("hashtags"))
        return {
            "id": self._to_int(row.get("id")),
            "text": row.get("text"),
            "username": row.get("username"),
            "fullname": row.get("fullname"),
            "url": row.get("url"),
            "publication_date": self._normalize_ts(row.get("publication_date")),
            "photo_url": row.get("photo_url"),
            "photo_preview_image_url": row.get("photo_preview_image_url"),
            "photo_alt_text": row.get("photo_alt_text"),
            "video_url": row.get("video_url"),
            "video_preview_image_url": row.get("video_preview_image_url"),
            "video_alt_text": row.get("video_alt_text"),
            "animated_gif_url": row.get("animated_gif_url"),
            "animated_gif_preview_image_url": row.get("animated_gif_preview_image_url"),
            "animated_gif_alt_text": row.get("animated_gif_alt_text"),
            "replies": self._to_int(row.get("replies")),
            "retweets": self._to_int(row.get("retweets")),
            "quotes": self._to_int(row.get("quotes")),
            "likes": self._to_int(row.get("likes")),
            "hashtags": hashtags,
            "views": self._to_int(row.get("views")),
            "target": row.get("target"),
            "comments_json": row.get("comments_json"),
            "bookmarks": self._to_int(row.get("bookmarks")),
            "is_reply": bool(row.get("is_reply")),
            "in_reply_to": row.get("in_reply_to"),
            "is_retweet": bool(row.get("is_retweet")),
            "retweeted_by": row.get("retweeted_by"),
            "x_user_id": row.get("x_user_id"),
            "x_user_id_status": row.get("x_user_id_status"),
            "x_resolved_username": row.get("x_resolved_username"),
            "x_user_id_checked_at": self._normalize_ts(row.get("x_user_id_checked_at")),
            "identity_queue_id": self._to_int(row.get("identity_queue_id")),
        }

    def _prepare_profile_row(self, row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "username": row.get("username"),
            "full_name": row.get("full_name"),
            "bio": row.get("bio"),
            "followers": self._to_int(row.get("followers")),
            "following": self._to_int(row.get("following")),
            "location": row.get("location"),
            "website": row.get("website"),
            "verified": int(bool(row.get("verified"))),
            "profile_image_url": row.get("profile_image_url"),
            "banner_url": row.get("banner_url"),
            "total_posts": self._to_int(row.get("total_posts")),
            "account_created_at": row.get("account_created_at"),
            "username_changes_count": self._to_int(row.get("username_changes_count")),
            "last_username_change": row.get("last_username_change"),
            "x_user_id": row.get("x_user_id"),
            "x_user_id_status": row.get("x_user_id_status"),
            "x_resolved_username": row.get("x_resolved_username"),
            "x_user_id_checked_at": self._normalize_ts(row.get("x_user_id_checked_at")),
            "identity_queue_id": self._to_int(row.get("identity_queue_id")),
        }

    def _upsert_tweets(
        self,
        table: Table,
        rows: Sequence[Mapping[str, Any]],
        source: str,
    ) -> None:
        if not rows:
            return

        # Validate the scraper's raw output first. Bad rows (e.g. non-
        # numeric tweet ids, strings for like counts) are dropped with
        # a reason so the row never corrupts the table.
        valid, rejected = validate_batch((dict(r) for r in rows), TweetRow)
        self.stats.record_validation(len(valid), rejected)
        for bad_row, reason in rejected:
            self.logger.warning(
                "Rejecting tweet row (reason=%s): id=%s text=%s",
                reason,
                bad_row.get("id"),
                (bad_row.get("text") or "")[:80],
            )
        if not valid:
            return

        prepared = [self._prepare_tweet_row(row) for row in valid]
        stmt = mysql_insert(table).values(prepared)
        update_cols = {
            col.name: stmt.inserted[col.name]
            for col in table.columns
            if col.name not in {"id", "created_at"}
        }

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        schedule_rows = []
        for row, prepared_row in zip(valid, prepared):
            if not prepared_row.get("url"):
                self.logger.warning(
                    "Tweet %s persisted without URL; post-change check not scheduled",
                    prepared_row["id"],
                )
                continue
            first_seen = (
                prepared_row.get("publication_date")
                or self._normalize_ts(row.get("collected_at"))
                or now
            )
            schedule_rows.append({
                "tweet_id": prepared_row["id"],
                "url": prepared_row["url"],
                "first_seen_at": first_seen,
            })

        with self.engine.begin() as conn:
            result = conn.execute(stmt.on_duplicate_key_update(**update_cols))
            register_post_checks(
                conn,
                self.table_suffix,
                schedule_rows,
                source,
                now=now,
                first_days=self.change_check_first_days,
                early_days=self.change_check_early_days,
                late_days=self.change_check_late_days,
            )

        # MySQL's ``rowcount`` for ``INSERT ... ON DUPLICATE KEY UPDATE``
        # is "1 per insert, 2 per update" when client_flag CLIENT_FOUND_ROWS
        # is not set. We can't differentiate perfectly here, so we bucket
        # the whole batch as "inserted" — the split is good-enough for
        # our operational metrics and the data-quality checker owns the
        # authoritative counts.
        self.stats.inserted += len(prepared)
        _ = result

    def update_tweet_text(self, tweet_id: str, text: str | None, sources: set[str]) -> None:
        """
        Updates tweet text in the appropriate tables based on sources.
        """

        tables = self._tables_for_sources(sources)
        with self.engine.begin() as conn:
            for table in tables:
                stmt = (
                    update(table)
                    .where(table.c.id == self._to_int(tweet_id))
                    .values(text=text)
                )
                conn.execute(stmt)

    def update_user_post_comments(self, tweet_id: str, comments_json) -> None:
        """
        Updates comments JSON for a user post.
        """

        with self.engine.begin() as conn:
            stmt = (
                update(self.tweets_users_posts_table)
                .where(self.tweets_users_posts_table.c.id == self._to_int(tweet_id))
                .values(comments_json=comments_json)
            )
            conn.execute(stmt)

    def fetch_tweet_metadata(self, tweet_id: str, sources: set[str]) -> dict[str, Any]:
        """
        Fetches stored tweet text and metadata for the given sources.
        """

        tables = self._tables_for_sources(sources)
        with self.engine.begin() as conn:
            for table in tables:
                stmt = select(table.c.text, table.c.username, table.c.target).where(
                    table.c.id == self._to_int(tweet_id)
                )
                row = conn.execute(stmt).fetchone()
                if row is not None:
                    return {
                        "text": row[0],
                        "username": row[1],
                        "target": row[2],
                    }
        return {"text": None, "username": None, "target": None}

    def find_missing_user_posts(
        self,
        username: str,
        observed_ids: set[str],
        oldest_observed_at: datetime,
        *,
        limit: int = 5,
        now: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Return old authored posts absent from the profile timeline window."""

        if limit <= 0:
            return []
        posts = self.tweets_users_posts_table
        cutoff = (
            self._normalize_ts(now)
            or datetime.now(timezone.utc).replace(tzinfo=None)
        ) - EDIT_WINDOW
        deleted_ids = select(self.post_changes_table.c.tweet_id).where(
            self.post_changes_table.c.change_type == "deleted"
        )
        statement = select(posts.c.id, posts.c.url).where(
            func.lower(posts.c.username) == username.lstrip("@").lower(),
            posts.c.publication_date >= self._normalize_ts(oldest_observed_at),
            posts.c.publication_date <= cutoff,
            posts.c.is_reply.is_(False),
            posts.c.url.is_not(None),
            ~posts.c.id.in_(deleted_ids),
        )
        if observed_ids:
            statement = statement.where(
                ~posts.c.id.in_([self._to_int(value) for value in observed_ids])
            )
        with self.engine.connect() as conn:
            rows = conn.execute(
                statement.order_by(posts.c.publication_date.desc()).limit(int(limit))
            ).fetchall()
        return [{"tweet_id": str(row[0]), "url": row[1]} for row in rows]

    def fetch_user_post_comments(self, tweet_id: str):
        """
        Fetches stored comments JSON for a user post.
        """

        with self.engine.begin() as conn:
            stmt = select(self.tweets_users_posts_table.c.comments_json).where(
                self.tweets_users_posts_table.c.id == self._to_int(tweet_id)
            )
            row = conn.execute(stmt).fetchone()
        return row[0] if row else None

    def insert_post_changes(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Inserts change records, skipping duplicates.

        For deletions: skip if any record with the same tweet_id + change_type exists.
        For edits: skip if a record with the same tweet_id has matching current_text
        (avoids re-recording the same edit from multiple detection cycles).
        """
        if not rows:
            return
        with self.engine.begin() as conn:
            for row in rows:
                tid = row.get("tweet_id")
                ctype = row.get("change_type")
                if not tid or not ctype:
                    conn.execute(self.post_changes_table.insert().values(row))
                    continue
                if ctype == "deleted":
                    exists = conn.execute(
                        self.post_changes_table.select().where(
                            (self.post_changes_table.c.tweet_id == tid)
                            & (self.post_changes_table.c.change_type == "deleted")
                        )
                    ).first()
                    if exists:
                        continue
                else:
                    curr_text = row.get("current_text") or ""
                    existing = conn.execute(
                        self.post_changes_table.select().where(
                            (self.post_changes_table.c.tweet_id == tid)
                            & (self.post_changes_table.c.change_type == ctype)
                        )
                    ).fetchall()
                    dup = False
                    for ex in existing:
                        ex_text = (getattr(ex, "current_text", None) or "")
                        if ex_text == curr_text:
                            dup = True
                            break
                    if dup:
                        continue
                conn.execute(self.post_changes_table.insert().values(row))

    def upsert_features(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Upserts computed feature rows (username + feature_name as logical key)."""
        if not rows:
            return
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        prepared = []
        for row in rows:
            prepared.append({
                "username": row["username"],
                "feature_name": row["feature_name"],
                "value": float(row["value"]) if row.get("value") is not None else None,
                "computed_at": now,
                "taxonomy_version": self.taxonomy_version,
            })

        with self.engine.begin() as conn:
            for row in prepared:
                existing = conn.execute(
                    select(self.user_features_table).where(
                        self.user_features_table.c.username == row["username"],
                        self.user_features_table.c.feature_name == row["feature_name"],
                    )
                ).first()
                if existing:
                    conn.execute(
                        update(self.user_features_table).where(
                            self.user_features_table.c.username == row["username"],
                            self.user_features_table.c.feature_name == row["feature_name"],
                        ).values(
                            value=row["value"],
                            computed_at=row["computed_at"],
                            taxonomy_version=row["taxonomy_version"],
                        )
                    )
                else:
                    conn.execute(self.user_features_table.insert().values(row))

    def upsert_sentiment(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Upsert sentiment scores keyed by tweet_id."""
        if not rows:
            return

        valid, rejected = validate_batch((dict(r) for r in rows), SentimentRow)
        self.stats.record_validation(len(valid), rejected)
        for bad_row, reason in rejected:
            self.logger.warning(
                "Rejecting sentiment row (reason=%s): tweet_id=%s",
                reason,
                bad_row.get("tweet_id"),
            )
        if not valid:
            return

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        prepared = []
        for row in valid:
            prepared.append({
                "tweet_id": self._to_int(row["tweet_id"]),
                "compound_score": row.get("compound_score"),
                "positive": row.get("positive"),
                "negative": row.get("negative"),
                "neutral": row.get("neutral"),
                "label": row.get("label"),
                "model_used": row.get("model_used"),
                "computed_at": now,
                "taxonomy_version": self.taxonomy_version,
            })
        stmt = mysql_insert(self.tweet_sentiment_table).values(prepared)
        update_cols = {
            col.name: stmt.inserted[col.name]
            for col in self.tweet_sentiment_table.columns
            if col.name != "tweet_id"
        }
        with self.engine.begin() as conn:
            conn.execute(stmt.on_duplicate_key_update(**update_cols))
        self.stats.inserted += len(prepared)

    def _tables_for_sources(self, sources: set[str]) -> list[Table]:
        tables = []
        if "user" in sources:
            tables.append(self.tweets_users_posts_table)
        if "hashtag" in sources:
            tables.append(self.tweets_hashtags_posts_table)
        if not tables:
            tables = [self.tweets_users_posts_table, self.tweets_hashtags_posts_table]
        return tables

    def _normalize_ts(self, value: Any) -> datetime | None:
        """
        Converts the timestamp to a naive UTC datetime.
        """

        if not value:
            return None

        try:
            if isinstance(value, datetime):
                dt = value
            else:
                ts_str = str(value)
                if ts_str.endswith("Z"):
                    ts_str = ts_str[:-1] + "+00:00"
                dt = datetime.fromisoformat(ts_str)
            if dt.tzinfo:
                dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
            return dt
        except Exception:
            return None

    def _normalize_hashtags(self, value: Any) -> list[str]:
        """
        Parses tuple-like hashtag representations into a list.
        """

        if value is None:
            return []

        items: Iterable[Any]
        if isinstance(value, (list, tuple, set)):
            items = value
        elif isinstance(value, str):
            text = value.strip()
            if not text:
                return []
            try:
                parsed = ast.literal_eval(text)
                if isinstance(parsed, (list, tuple, set)):
                    items = parsed
                else:
                    items = (text,)
            except Exception:
                trimmed = text.strip("()[]")
                parts = [p for p in trimmed.split(",") if p]
                items = parts or (text,)
        else:
            items = (value,)

        normalized = []
        for item in items:
            if item is None:
                continue
            text = str(item).strip().strip("'").strip('"')
            if text:
                normalized.append(text)
        return normalized

    def _to_int(self, value: Any) -> int | None:
        """
        Safely converts counters to integers.
        Avoids float() for plain numeric strings to prevent precision loss
        on large IDs (tweet IDs exceed 2^53).
        """

        if value is None:
            return None

        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)

        if isinstance(value, str):
            cleaned = value.replace(",", "").strip()
            if not cleaned:
                return None

            multiplier = 1
            last = cleaned[-1].lower()
            if last == "k":
                multiplier = 1_000
                cleaned = cleaned[:-1]
            elif last == "m":
                multiplier = 1_000_000
                cleaned = cleaned[:-1]

            try:
                if multiplier == 1:
                    return int(cleaned)
                return int(float(cleaned) * multiplier)
            except ValueError:
                return None

        try:
            return int(value)
        except Exception:
            return None
