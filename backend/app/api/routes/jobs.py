"""Job endpoints: status/results, pages, download, retry, cancel, delete."""

from __future__ import annotations

import json
import re
from typing import Annotated, Any

from fastapi import APIRouter, Body, Depends, Query, Response
from fastapi.responses import PlainTextResponse

from app.api.deps import AppState, get_state
from app.core.errors import BadRequest, Conflict, Gone, NotFound
from app.core.logging import get_logger
from app.models import (
    ErrorResponse,
    JobStatus,
    JobView,
    PageStatus,
    PagesView,
    ParserName,
    SummaryStatus,
)

router = APIRouter(prefix="/jobs", tags=["jobs"])
log = get_logger(__name__)
_JOB_ID = re.compile(r"^[0-9a-f]{32}$")
_ERRORS = {404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}, 410: {"model": ErrorResponse}}


async def load_job(state: AppState, job_id: str) -> dict[str, Any]:
    if not _JOB_ID.match(job_id):
        raise NotFound("Job not found.", code="job_not_found")
    job = await state.repo.get(job_id)
    if job is None:
        if await state.repo.was_seen("job", job_id):
            raise Gone(f"This job is no longer available: it was deleted, or its results expired "
                       f"(they are kept for {state.settings.result_ttl_s // 3600}h).", code="job_expired")
        raise NotFound("Job not found.", code="job_not_found")
    return job


@router.get("/{job_id}", response_model=JobView, responses=_ERRORS, summary="Job status and results")
async def get_job(job_id: str, include_pages: bool = True, state: AppState = Depends(get_state)) -> JobView:
    job = await load_job(state, job_id)
    summary = await state.repo.get_summary(job_id)
    pages = None
    if include_pages and JobStatus(job["status"]) in (JobStatus.COMPLETED, JobStatus.PARTIAL,
                                                      JobStatus.SUMMARIZING):
        pages = await state.repo.get_pages(job_id, page_count=job.get("page_count"))
    return state.repo.to_view(job, summary=summary, pages=pages)


@router.get("/{job_id}/pages", response_model=PagesView, responses=_ERRORS, summary="Paginated page content")
async def get_pages(job_id: str, offset: Annotated[int, Query(ge=0)] = 0,
                    limit: Annotated[int, Query(ge=1, le=100)] = 20,
                    state: AppState = Depends(get_state)) -> PagesView:
    job = await load_job(state, job_id)
    page_count = int(job.get("page_count") or 0)
    pages = await state.repo.get_pages(job_id, offset=offset, limit=limit, page_count=page_count)
    return PagesView(job_id=job_id, page_count=page_count, offset=offset, limit=limit, pages=pages)


@router.get("/{job_id}/download", responses=_ERRORS, summary="Download parsed content (md, txt or json)")
async def download(job_id: str, format: Annotated[str, Query(pattern="^(md|txt|json)$")] = "md",
                   state: AppState = Depends(get_state)) -> Response:
    job = await load_job(state, job_id)
    if not await state.repo.has_results(job_id):
        raise Conflict("Results are not available yet.", code="results_not_ready")
    pages = await state.repo.get_pages(job_id, page_count=job.get("page_count"))
    summary = await state.repo.get_summary(job_id)
    stem = re.sub(r"[^A-Za-z0-9._-]+", "_", job.get("filename", "document").rsplit(".", 1)[0])[:100] or "document"

    if format == "json":
        body = json.dumps({"job": state.repo.to_view(job, summary=summary).model_dump(mode="json"),
                           "pages": [p.model_dump(mode="json") for p in pages]}, ensure_ascii=False, indent=2)
        media = "application/json"
    else:
        parts = [f"# {job.get('filename', 'Document')}"]
        if summary:
            parts += ["## Summary", summary]
        for p in pages:
            parts.append(f"## Page {p.page}")
            parts.append(p.content if p.content else f"*{p.note or 'No content.'}*")
        body = "\n\n".join(parts) + "\n"
        media = "text/markdown" if format == "md" else "text/plain"
    return PlainTextResponse(body, media_type=f"{media}; charset=utf-8",
                             headers={"Content-Disposition": f'attachment; filename="{stem}.{format}"'})


@router.post("/{job_id}/retry", response_model=JobView, responses=_ERRORS,
             summary="Re-process a finished job, optionally with a different parser")
async def retry_job(job_id: str, payload: Annotated[dict[str, Any] | None, Body()] = None,
                    state: AppState = Depends(get_state)) -> JobView:
    job = await load_job(state, job_id)
    status = JobStatus(job["status"])
    if not status.is_terminal:
        raise Conflict(f"The job is still {status.value}; wait for it to finish or cancel it first.",
                       code="job_in_progress")
    parser = job["parser"]
    if payload and payload.get("parser"):
        try:
            parser = ParserName(str(payload["parser"]).lower()).value
        except ValueError:
            raise BadRequest(f"Unknown parser '{payload['parser']}'.", code="invalid_parser") from None
        if parser != "pypdf" and state.registry.modes().get(parser) == "disabled":
            raise BadRequest(f"The '{parser}' parser is disabled on this server.", code="parser_unavailable")
    if not state.storage.path_for(job_id).exists():
        raise Gone("The original file is no longer stored; upload it again.", code="file_missing")

    try:
        warnings = json.loads(job.get("upload_warnings") or "[]")
    except ValueError:
        warnings = []
    await state.queue.remove_delayed(job_id)
    await state.repo.save_pages(job_id, [])
    await state.redis.delete(f"job:{job_id}:summary")
    await state.repo.set_status(
        job_id, JobStatus.QUEUED, parser=parser, attempts=0, pages_done=0, warnings=warnings, stats={},
        error_code=None, error_message=None, started_at=None, finished_at=None, cancel_requested=None,
        summary_status=SummaryStatus.PENDING, summary_error=None)
    await state.queue.enqueue(job_id)
    log.info("job_retry_requested", job_id=job_id, parser=parser)
    return state.repo.to_view(await state.repo.get(job_id))


@router.post("/{job_id}/summary/retry", response_model=JobView, responses=_ERRORS,
             summary="Re-run only the summary for a finished job")
async def retry_summary(job_id: str, state: AppState = Depends(get_state)) -> JobView:
    job = await load_job(state, job_id)
    status = JobStatus(job["status"])
    if status not in (JobStatus.COMPLETED, JobStatus.PARTIAL):
        raise Conflict(f"A summary can only be re-run for a completed job (this one is {status.value}).",
                       code="job_not_completed")
    pages = await state.repo.get_pages(job_id, page_count=job.get("page_count"))
    if not any(p.status in (PageStatus.OK, PageStatus.FALLBACK) and p.content for p in pages):
        raise Conflict("This document has no extracted text to summarise.", code="nothing_to_summarize")
    await state.repo.update(job_id, summary_status=SummaryStatus.PENDING, summary_error=None)
    await state.queue.enqueue(job_id, action="summary")
    await state.repo.publish(job_id)
    return state.repo.to_view(await state.repo.get(job_id), summary=await state.repo.get_summary(job_id))


@router.post("/{job_id}/cancel", response_model=JobView, responses=_ERRORS, summary="Cancel a queued or running job")
async def cancel_job(job_id: str, state: AppState = Depends(get_state)) -> JobView:
    job = await load_job(state, job_id)
    status = JobStatus(job["status"])
    if status.is_terminal:
        raise Conflict(f"The job already finished ({status.value}).", code="job_finished")
    await state.repo.update(job_id, cancel_requested="1")
    if status in (JobStatus.QUEUED, JobStatus.RETRYING):
        # Not running anywhere: cancel immediately. A worker that later receives the
        # stream message sees the flag and simply acknowledges it.
        await state.queue.remove_delayed(job_id)
        await state.repo.set_status(job_id, JobStatus.CANCELLED)
    else:
        await state.repo.publish(job_id)  # running: the worker stops at the next checkpoint
    log.info("job_cancel_requested", job_id=job_id, previous_status=status.value)
    return state.repo.to_view(await state.repo.get(job_id))


@router.delete("/{job_id}", status_code=204, responses=_ERRORS, summary="Delete a job, its results and its file")
async def delete_job(job_id: str, state: AppState = Depends(get_state)) -> Response:
    job = await load_job(state, job_id)
    if not JobStatus(job["status"]).is_terminal:
        await state.repo.update(job_id, cancel_requested="1")
        await state.queue.remove_delayed(job_id)
    await state.repo.delete(job_id, job["batch_id"])
    await state.storage.remove(state.storage.path_for(job_id))
    log.info("job_deleted", job_id=job_id)
    return Response(status_code=204)
