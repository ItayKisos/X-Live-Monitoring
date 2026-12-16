"""Generic paginated SQL query helper."""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import func, select

from api.db import get_engine, get_table, safe_value
from api.helpers.filters import parse_date_param


def paginated_query(
    table_name: str,
    page: int = 1,
    per_page: int = 50,
    order_col: str = "id",
    order_dir: str = "desc",
    filters: dict[str, Any] | None = None,
    search_col: str | None = None,
    search_text: str | None = None,
    extra_where: Any = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    date_col: str = "publication_date",
) -> dict:
    tbl = get_table(table_name)
    eng = get_engine()
    stmt = select(tbl)

    if filters:
        for col, val in filters.items():
            if val is not None and hasattr(tbl.c, col):
                stmt = stmt.where(tbl.c[col] == val)

    if search_text and search_col and hasattr(tbl.c, search_col):
        stmt = stmt.where(tbl.c[search_col].like(f"%{search_text}%"))

    if extra_where is not None:
        stmt = stmt.where(extra_where)

    if date_col and hasattr(tbl.c, date_col):
        dt_from = parse_date_param(date_from)
        if dt_from is not None:
            stmt = stmt.where(tbl.c[date_col] >= dt_from)
        dt_to = parse_date_param(date_to)
        if dt_to is not None:
            end = dt_to.replace(hour=23, minute=59, second=59, microsecond=999999)
            stmt = stmt.where(tbl.c[date_col] <= end)

    count_stmt = select(func.count()).select_from(stmt.subquery())

    if order_col and hasattr(tbl.c, order_col):
        col = tbl.c[order_col]
        stmt = stmt.order_by(col.desc() if order_dir == "desc" else col.asc())

    stmt = stmt.limit(per_page).offset((page - 1) * per_page)

    with eng.connect() as conn:
        total = conn.execute(count_stmt).scalar() or 0
        rows = conn.execute(stmt).mappings().all()

    data = []
    for row in rows:
        data.append({k: safe_value(v) for k, v in row.items()})

    return {"data": data, "total": total, "page": page, "per_page": per_page}
