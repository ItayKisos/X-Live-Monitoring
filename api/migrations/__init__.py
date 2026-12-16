"""Forward-only versioned migrations.

This is a 30-line stand-in for Alembic so we can add indexes / schema tweaks
with a clear audit trail without the surgery needed to rip out the existing
`CREATE TABLE IF NOT EXISTS` pattern. When the schema stops changing weekly
and we have CI coverage, graduate to Alembic proper.

Usage:
    from api.migrations import run_pending_migrations
    run_pending_migrations()

Adding a new migration: create `NNN_description.py` in this folder with:

    def upgrade(conn, suffix): ...
"""

from __future__ import annotations

import importlib
import logging
import pkgutil
import re
from pathlib import Path

from sqlalchemy import text

from api.db import get_engine, get_suffix

logger = logging.getLogger("xmonitor.migrations")

_MIGRATION_FILENAME = re.compile(r"^(\d{3})_[a-z0-9_]+\.py$")


def _schema_versions_table(suffix: str) -> str:
    return f"schema_versions_{suffix}"


def _ensure_versions_table(conn, suffix: str) -> None:
    tbl = _schema_versions_table(suffix)
    conn.execute(text(
        f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
        f"  version VARCHAR(16) PRIMARY KEY,"
        f"  applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"
        f") ENGINE=InnoDB"
    ))


def _applied_versions(conn, suffix: str) -> set[str]:
    rows = conn.execute(
        text(f"SELECT version FROM `{_schema_versions_table(suffix)}`")
    ).scalars().all()
    return set(rows)


def _discover_migrations() -> list[tuple[str, object]]:
    here = Path(__file__).parent
    mods: list[tuple[str, object]] = []
    for info in pkgutil.iter_modules([str(here)]):
        m = _MIGRATION_FILENAME.match(info.name + ".py")
        if not m:
            continue
        version = m.group(1)
        mod = importlib.import_module(f"api.migrations.{info.name}")
        if not hasattr(mod, "upgrade"):
            logger.warning("Migration %s has no upgrade() function; skipping", info.name)
            continue
        mods.append((version, mod))
    mods.sort(key=lambda t: t[0])
    return mods


def run_pending_migrations(eng=None, suffix: str | None = None) -> list[str]:
    """Apply any migrations not yet recorded in schema_versions. Returns list
    of applied version strings (empty on no-op)."""
    if eng is None:
        eng = get_engine()
    if suffix is None:
        suffix = get_suffix()
    applied: list[str] = []

    with eng.begin() as conn:
        _ensure_versions_table(conn, suffix)
        done = _applied_versions(conn, suffix)

    for version, mod in _discover_migrations():
        if version in done:
            continue
        logger.info("Applying migration %s (%s)", version, mod.__name__)
        try:
            with eng.begin() as conn:
                mod.upgrade(conn, suffix)  # type: ignore[attr-defined]
                conn.execute(
                    text(f"INSERT INTO `{_schema_versions_table(suffix)}` (version) VALUES (:v)"),
                    {"v": version},
                )
            applied.append(version)
        except Exception:
            logger.exception("Migration %s failed — halting", version)
            raise

    return applied
