"""Idempotent migration runner.

Applies every .sql file in this directory in alphabetical order and records
them in a `schema_migrations` table so repeated runs are safe.

Usage:
    python -m db.migrations.run_migrations
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path

import yaml
from sqlalchemy import create_engine, text

HERE = Path(__file__).resolve().parent
PROJECT_ROOT = HERE.parent.parent

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("xmonitor.migrations")


def _db_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if url:
        return url
    cfg_path = PROJECT_ROOT / "config" / "config.yaml"
    if cfg_path.exists():
        cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        db_cfg = (cfg.get("db") or {})
        if db_cfg.get("url"):
            return db_cfg["url"]
    return "mysql+pymysql://xuser:xpass@127.0.0.1:3306/x_scraper_live"


def _suffix() -> str:
    cfg_path = PROJECT_ROOT / "config" / "config.yaml"
    if cfg_path.exists():
        cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        return (cfg.get("db") or {}).get("table_suffix", "live") or "live"
    return "live"


def _split_statements(sql: str) -> list[str]:
    stmts = []
    buf: list[str] = []
    for line in sql.splitlines():
        if line.strip().startswith("--") or not line.strip():
            continue
        buf.append(line)
        if line.rstrip().endswith(";"):
            stmts.append("\n".join(buf).rstrip(";\n "))
            buf = []
    return [s for s in stmts if s.strip()]


def main() -> int:
    engine = create_engine(_db_url(), connect_args={"charset": "utf8mb4"})
    suffix = _suffix()

    with engine.begin() as conn:
        conn.execute(text(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            " name VARCHAR(255) PRIMARY KEY,"
            " applied_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        ))

    migration_files = sorted(p for p in HERE.glob("*.sql") if p.is_file())
    for path in migration_files:
        with engine.begin() as conn:
            already = conn.execute(
                text("SELECT 1 FROM schema_migrations WHERE name = :n"),
                {"n": path.name},
            ).scalar()
            if already:
                logger.info("skip %s (already applied)", path.name)
                continue

        raw = path.read_text(encoding="utf-8").replace("${SUFFIX}", suffix)
        # Replace hard-coded `_live` with the configured suffix.
        if suffix != "live":
            raw = raw.replace("_live", f"_{suffix}")
        statements = _split_statements(raw)

        logger.info("applying %s (%d statements)", path.name, len(statements))
        applied = 0
        for stmt in statements:
            try:
                with engine.begin() as conn:
                    conn.execute(text(stmt))
                applied += 1
            except Exception as exc:  # noqa: BLE001
                msg = str(exc).lower()
                if "duplicate" in msg or "already exists" in msg:
                    logger.info("  - skipping (already exists): %s", stmt.split("\n", 1)[0])
                else:
                    logger.error("  ! failed statement: %s", stmt.split("\n", 1)[0])
                    logger.error("    %s", exc)
                    return 1

        with engine.begin() as conn:
            conn.execute(
                text("INSERT INTO schema_migrations (name) VALUES (:n)"),
                {"n": path.name},
            )
        logger.info("applied %s (%d/%d statements)", path.name, applied, len(statements))

    return 0


if __name__ == "__main__":
    sys.exit(main())
