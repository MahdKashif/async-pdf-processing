"""Parsers list, operational stats and health checks."""

from __future__ import annotations

import os
import uuid

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse

from app.api.deps import AppState, get_state
from app.core.redis import Keys
from app.models import ParserInfo, ParserName

router = APIRouter(tags=["meta"])
health_router = APIRouter(tags=["health"])


@router.get("/parsers", response_model=list[ParserInfo], summary="Parsers available on this server")
async def list_parsers(state: AppState = Depends(get_state)) -> list[ParserInfo]:
    modes = state.registry.modes()
    s = state.settings
    return [
        ParserInfo(name=ParserName.PYPDF, label="PyPDF", available=True, mode="builtin", output_format="text",
                   description="Fast local text extraction. Scanned pages are escalated to Gemini OCR."
                   if s.ocr_escalation_enabled and modes["gemini"] != "disabled"
                   else "Fast local text extraction (no OCR)."),
        ParserInfo(name=ParserName.GEMINI, label="Google Gemini Flash Lite", available=modes["gemini"] != "disabled",
                   mode=modes["gemini"], output_format="markdown",
                   description=f"{s.gemini_model_id}: layout-aware Markdown with OCR for scanned pages."),
        ParserInfo(name=ParserName.OPENAI, label="GPT-5 Mini (OCR)", available=modes["openai"] != "disabled",
                   mode=modes["openai"], output_format="markdown",
                   description=f"{s.openai_model_id}: Markdown with OCR via OpenAI."),
    ]


@router.get("/config", summary="Client-relevant limits (used by the UI for early validation)")
async def client_config(state: AppState = Depends(get_state)) -> dict:
    s = state.settings
    return {"max_file_size_mb": s.max_file_size_mb, "max_files_per_upload": s.max_files_per_upload,
            "max_pages_per_file": s.max_pages_per_file, "result_ttl_hours": s.result_ttl_s // 3600}


@router.get("/stats", summary="Queue and worker statistics")
async def stats(state: AppState = Depends(get_state)) -> dict:
    workers = {}
    async for key in state.redis.scan_iter(match="worker:*", count=100):
        workers[key.split(":", 1)[1]] = int(await state.redis.get(key) or 0)
    return {
        "queue": await state.queue.depth(),
        "workers": {"alive": len(workers), "busy_slots": sum(workers.values()), "consumers": sorted(workers)},
        "jobs_finished": {k: int(v) for k, v in (await state.redis.hgetall(Keys.STATS_PREFIX + "status")).items()},
        "providers": state.registry.modes(),
    }


@health_router.get("/health/live", summary="Process is up")
async def live() -> dict:
    return {"status": "ok"}


@health_router.get("/health/ready", summary="Dependencies reachable (Redis, storage)")
async def ready(state: AppState = Depends(get_state)) -> JSONResponse:
    checks: dict[str, str] = {}
    try:
        await state.redis.ping()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {type(exc).__name__}"
    try:
        probe = state.storage.tmp / f".probe-{uuid.uuid4().hex}"
        probe.write_bytes(b"ok")
        os.remove(probe)
        checks["storage"] = "ok"
    except Exception as exc:
        checks["storage"] = f"error: {type(exc).__name__}"
    healthy = all(v == "ok" for v in checks.values())
    return JSONResponse({"status": "ok" if healthy else "degraded", "checks": checks},
                        status_code=200 if healthy else 503)
