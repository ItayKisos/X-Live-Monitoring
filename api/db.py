"""Shared database access layer for the X Monitor API."""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import yaml
from fastapi import HTTPException
from sqlalchemy import MetaData, Table, create_engine, text

logger = logging.getLogger("xmonitor.db")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"

DB_URL = os.environ.get(
    "DATABASE_URL",
    "mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live",
)

_JS_MAX_SAFE_INT = 2**53 - 1
_SQL_UNSAFE_RE = re.compile(r"['\";\\]|--|/\*|\*/")

engine = None
metadata = MetaData()
tables: dict[str, Table] = {}


def reset_engine() -> None:
    """Drop the cached engine + table reflection.

    Called after the user edits config.yaml so the next DB access picks up the
    new URL / table_suffix without restarting uvicorn.
    """
    global engine
    engine = None
    tables.clear()


def safe_value(v: Any) -> Any:
    """Convert integers exceeding JS Number.MAX_SAFE_INTEGER to strings."""
    if isinstance(v, int) and (v > _JS_MAX_SAFE_INT or v < -_JS_MAX_SAFE_INT):
        return str(v)
    if isinstance(v, datetime):
        return v.isoformat()
    return v


def check_sql_param(value: str | None, name: str = "parameter") -> str | None:
    """Reject query-string values that contain SQL metacharacters."""
    if value and _SQL_UNSAFE_RE.search(value):
        raise HTTPException(status_code=400, detail=f"Invalid characters in {name}")
    return value


def get_engine():
    global engine
    if engine is None:
        try:
            url = DB_URL
            if CONFIG_PATH.exists():
                with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                    cfg = yaml.safe_load(f) or {}
                db_cfg = cfg.get("db", {})
                if db_cfg.get("url"):
                    url = db_cfg["url"]
            engine = create_engine(
                url,
                connect_args={"charset": "utf8mb4"},
                pool_pre_ping=True,
                pool_recycle=3600,
            )
        except Exception:
            engine = create_engine(
                DB_URL,
                connect_args={"charset": "utf8mb4"},
                pool_pre_ping=True,
                pool_recycle=3600,
            )
    return engine


def get_suffix() -> str:
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
        return cfg.get("db", {}).get("table_suffix", "live") or "live"
    return "live"


def get_taxonomy_version() -> str | None:
    """Return the current ``taxonomy_version`` from ``config.yaml``.

    The value is stamped on every new row in ``user_features_<suffix>``,
    ``tweet_sentiment_<suffix>``, and (when present)
    ``suspicious_snapshots_<suffix>`` so paper figures can slice
    results by taxonomy version. See
    ``paper/methodology/taxonomy-versioning.md``.

    Returns ``None`` when the config file or key is missing — callers
    should pass that straight through (the column is NULLable).
    """
    try:
        if CONFIG_PATH.exists():
            with open(CONFIG_PATH, "r", encoding="utf-8") as f:
                cfg = yaml.safe_load(f) or {}
            val = cfg.get("taxonomy_version")
            if val:
                return str(val)
    except Exception:
        logger.debug("Failed to read taxonomy_version from config", exc_info=True)
    return None


def get_table(name: str) -> Table:
    if not tables:
        reflect_tables()
    if name not in tables:
        reflect_tables()
    if name not in tables:
        raise HTTPException(status_code=404, detail=f"Table '{name}' not found")
    return tables[name]


def reflect_tables() -> dict[str, Table]:
    """Reflect DB tables and run migrations. Imported by main.py startup."""
    global tables, metadata
    eng = get_engine()
    suffix = get_suffix()

    _run_migrations(eng, suffix)

    # Run any versioned migrations after the CREATE TABLE IF NOT EXISTS pass.
    # Imported lazily to avoid a circular import at module load.
    try:
        from api.migrations import run_pending_migrations

        run_pending_migrations()
    except Exception:
        logger.warning("Versioned migrations failed; continuing", exc_info=True)

    metadata = MetaData()
    metadata.reflect(bind=eng)
    tables = {t.name: t for t in metadata.tables.values()}
    return tables


def _run_migrations(eng, suffix: str):
    """Run table creation and column migrations."""
    changes_tbl = f"post_changes_{suffix}"
    _migrate_cols = [
        ("verified", "INT NOT NULL DEFAULT 0"),
        ("link_status", "VARCHAR(32) NOT NULL DEFAULT 'unknown'"),
    ]
    try:
        for col_name, col_def in _migrate_cols:
            with eng.connect() as conn:
                exists = conn.execute(text(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = :col"
                ), {"tbl": changes_tbl, "col": col_name}).scalar() or 0
                if not exists:
                    with eng.begin() as inner:
                        inner.execute(text(f"ALTER TABLE `{changes_tbl}` ADD COLUMN {col_name} {col_def}"))
    except Exception:
        logger.debug("Migration failed for post_changes columns", exc_info=True)

    try:
        with eng.begin() as conn:
            conn.execute(text(
                f"UPDATE `{changes_tbl}` SET verified = 1 "
                f"WHERE change_type = 'deleted' AND verified = 0"
            ))
            conn.execute(text(
                f"UPDATE `{changes_tbl}` SET change_significance = NULL, "
                f"edit_distance = NULL, edit_distance_normalized = NULL "
                f"WHERE change_type = 'deleted' AND "
                f"(change_significance IS NOT NULL OR edit_distance IS NOT NULL)"
            ))
            conn.execute(text(
                f"DELETE d FROM `{changes_tbl}` d "
                f"INNER JOIN ("
                f"  SELECT tweet_id, MIN(id) as keep_id "
                f"  FROM `{changes_tbl}` "
                f"  WHERE change_type = 'deleted' "
                f"  GROUP BY tweet_id HAVING COUNT(*) > 1"
                f") dups ON d.tweet_id = dups.tweet_id AND d.id != dups.keep_id "
                f"WHERE d.change_type = 'deleted'"
            ))
    except Exception:
        logger.debug("Deletion dedup failed", exc_info=True)

    _ensure_table(eng, f"user_labels_{suffix}",
        f"CREATE TABLE IF NOT EXISTS `user_labels_{suffix}` ("
        f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
        f"  username VARCHAR(255) NOT NULL UNIQUE,"
        f"  label VARCHAR(50) NOT NULL,"
        f"  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")

    _ensure_table(eng, f"label_categories_{suffix}",
        f"CREATE TABLE IF NOT EXISTS `label_categories_{suffix}` ("
        f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
        f"  value VARCHAR(50) NOT NULL UNIQUE,"
        f"  display_name VARCHAR(100) NOT NULL,"
        f"  color VARCHAR(30) NOT NULL DEFAULT 'zinc',"
        f"  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"
        f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")

    _ensure_chameleon_table(eng, suffix)
    _ensure_coordination_table(eng, suffix)


def _ensure_table(eng, name: str, create_sql: str):
    try:
        with eng.begin() as conn:
            conn.execute(text(create_sql))
    except Exception:
        logger.debug("Table creation failed for %s", name, exc_info=True)


def _ensure_chameleon_table(eng, suffix: str):
    tbl = f"chameleon_events_{suffix}"
    try:
        with eng.begin() as conn:
            conn.execute(text(
                f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
                f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                f"  username VARCHAR(255) NOT NULL,"
                f"  snapshot_old_id BIGINT NOT NULL,"
                f"  snapshot_new_id BIGINT NOT NULL,"
                f"  old_bio TEXT, new_bio TEXT,"
                f"  old_role VARCHAR(64), new_role VARCHAR(64),"
                f"  bio_similarity FLOAT, bio_distance FLOAT,"
                f"  role_changed TINYINT(1), name_changed TINYINT(1),"
                f"  old_name VARCHAR(255), new_name VARCHAR(255),"
                f"  location_changed TINYINT(1),"
                f"  old_location VARCHAR(255), new_location VARCHAR(255),"
                f"  website_changed TINYINT(1),"
                f"  old_website VARCHAR(500), new_website VARCHAR(500),"
                f"  image_changed TINYINT(1),"
                f"  old_image_url TEXT, new_image_url TEXT,"
                f"  banner_changed TINYINT(1),"
                f"  old_banner_url TEXT, new_banner_url TEXT,"
                f"  chameleon_score FLOAT, severity VARCHAR(32),"
                f"  detected_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
                f"  snapshot_old_date DATETIME, snapshot_new_date DATETIME,"
                f"  likely_contamination TINYINT(1) DEFAULT 0,"
                f"  UNIQUE KEY uq_snapshots (snapshot_old_id, snapshot_new_id)"
                f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ))
        with eng.begin() as conn:
            exists = conn.execute(text(
                "SELECT COUNT(*) FROM information_schema.columns "
                "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = 'likely_contamination'"
            ), {"tbl": tbl}).scalar()
            if not exists:
                conn.execute(text(f"ALTER TABLE `{tbl}` ADD COLUMN likely_contamination TINYINT(1) DEFAULT 0"))
        detail_cols = [
            ("old_location", "VARCHAR(255)"), ("new_location", "VARCHAR(255)"),
            ("old_website", "VARCHAR(500)"), ("new_website", "VARCHAR(500)"),
            ("old_image_url", "TEXT"), ("new_image_url", "TEXT"),
            ("old_banner_url", "TEXT"), ("new_banner_url", "TEXT"),
        ]
        with eng.begin() as conn:
            for col_name, col_type in detail_cols:
                col_exists = conn.execute(text(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    "WHERE table_schema = DATABASE() AND table_name = :tbl AND column_name = :col"
                ), {"tbl": tbl, "col": col_name}).scalar()
                if not col_exists:
                    conn.execute(text(f"ALTER TABLE `{tbl}` ADD COLUMN `{col_name}` {col_type}"))
    except Exception:
        logger.debug("Chameleon table setup failed", exc_info=True)


def _ensure_coordination_table(eng, suffix: str):
    tbl = f"coordination_groups_{suffix}"
    try:
        with eng.begin() as conn:
            conn.execute(text(
                f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
                f"  id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                f"  group_type VARCHAR(32) NOT NULL,"
                f"  members JSON NOT NULL,"
                f"  member_count INT NOT NULL,"
                f"  evidence JSON,"
                f"  coordination_score FLOAT NOT NULL DEFAULT 0,"
                f"  severity VARCHAR(32) NOT NULL DEFAULT 'low',"
                f"  description TEXT,"
                f"  sample_tweet_ids JSON,"
                f"  computed_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,"
                f"  INDEX idx_group_type (group_type),"
                f"  INDEX idx_score (coordination_score)"
                f") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
            ))
    except Exception:
        logger.debug("Coordination table setup failed", exc_info=True)
