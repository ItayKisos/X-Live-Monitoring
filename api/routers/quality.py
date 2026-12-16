"""Data-quality report router.

Serves the aggregate output of ``scripts.data_quality.run_all`` as JSON.
Useful for:
  - The dashboard: a single endpoint that surfaces every check's status.
  - Ops: curlable endpoint for alerting (``jq '.status'`` → ok/warn/fail).

The checks themselves are executed inside the request handler. They are
all read-only and each one runs in milliseconds over our current row
counts (< 1M rows), but the endpoint still supports ``?only=freshness``
to scope execution for tight SLA pages.
"""

from __future__ import annotations

import logging
from typing import Annotated

from fastapi import APIRouter, Query

from scripts.data_quality.run_all import available_checks, run_all

logger = logging.getLogger(__name__)

router = APIRouter(tags=["quality"])


@router.get("/api/quality-report")
def quality_report(
    only: Annotated[list[str] | None, Query(description="Run only the named checks")] = None,
) -> dict:
    """Run data-quality checks and return the aggregate report.

    Example::

        GET /api/quality-report
        GET /api/quality-report?only=freshness&only=gaps
    """
    try:
        return run_all(only=only)
    except Exception as exc:
        # run_all() already catches per-check exceptions; this is the
        # last-resort guard for runner-level failures (bad config etc).
        logger.exception("quality-report runner crashed")
        return {
            "status": "unknown",
            "error": f"{type(exc).__name__}: {exc}"[:500],
            "checks": [],
        }


@router.get("/api/quality-report/checks")
def list_checks() -> dict:
    """List the names of every check the runner knows about."""
    return {"checks": available_checks()}
