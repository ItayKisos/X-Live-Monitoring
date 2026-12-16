"""HTTP surface for the background job manager (see api/services/jobs.py)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from api.services import jobs as jobs_service

router = APIRouter(prefix="/api/jobs", tags=["jobs"])


@router.get("")
def list_jobs(
    limit: int = Query(50, ge=1, le=500),
    kind: str | None = Query(None),
):
    return {"jobs": jobs_service.list_jobs(limit=limit, kind=kind)}


@router.get("/{job_id}")
def get_job(job_id: str):
    job = jobs_service.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail=f"Job {job_id} not found")
    return job
