"""Shared filter and date-range helpers for SQL query construction."""

from __future__ import annotations

from datetime import datetime

VALID_GRANULARITIES = {"daily", "weekly", "monthly"}


def parse_date_param(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val)
    except ValueError:
        return None


def date_clause(column: str, dt_from: datetime | None, dt_to: datetime | None) -> str:
    """Build a SQL WHERE fragment for a date range (inclusive)."""
    parts = []
    if dt_from:
        parts.append(f"{column} >= '{dt_from.strftime('%Y-%m-%d')}'")
    if dt_to:
        parts.append(f"{column} <= '{dt_to.strftime('%Y-%m-%d')} 23:59:59'")
    return " AND ".join(parts) if parts else "1=1"


def date_bucket(column: str, granularity: str = "daily") -> str:
    """Return a SQL expression that buckets a datetime column."""
    if granularity == "weekly":
        return f"DATE({column} - INTERVAL WEEKDAY({column}) DAY)"
    if granularity == "monthly":
        return f"DATE(DATE_FORMAT({column}, '%Y-%m-01'))"
    return f"DATE({column})"
