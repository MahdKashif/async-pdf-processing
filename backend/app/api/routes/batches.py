"""Batch endpoints: aggregate status and the live Server-Sent Events stream."""

from __future__ import annotations

import asyncio
import json
import re
import time
from collections.abc import AsyncIterator

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.api.deps import AppState, get_state
from app.core.errors import Gone, NotFound
from app.core.logging import get_logger
from app.core.redis import Keys
from app.models import BatchView, ErrorResponse, JobStatus

router = APIRouter(prefix="/batches", tags=["batches"])
log = get_logger(__name__)
_BATCH_ID = re.compile(r"^[0-9a-f]{32}$")
_SNAPSHOT_EVERY_S = 30  # periodic full resync, covers any missed pub/sub message


async def load_batch(state: AppState, batch_id: str, include_results: bool = True) -> BatchView:
    if not _BATCH_ID.match(batch_id):
        raise NotFound("Batch not found.", code="batch_not_found")
    view = await state.repo.batch_view(batch_id, include_results=include_results)
    if view is None:
        if await state.repo.was_seen("batch", batch_id):
            raise Gone("This batch has expired; its results are no longer stored.", code="batch_expired")
        raise NotFound("Batch not found.", code="batch_not_found")
    return view


@router.get("/{batch_id}", response_model=BatchView,
            responses={404: {"model": ErrorResponse}, 410: {"model": ErrorResponse}},
            summary="Status (and summaries) of every file in an upload")
async def get_batch(batch_id: str, state: AppState = Depends(get_state)) -> BatchView:
    return await load_batch(state, batch_id)


def _sse(event: str, data: dict | str, event_id: str | None = None) -> str:
    payload = data if isinstance(data, str) else json.dumps(data, default=str)
    lines = [f"event: {event}"]
    if event_id:
        lines.append(f"id: {event_id}")
    lines += [f"data: {line}" for line in payload.splitlines() or [""]]
    return "\n".join(lines) + "\n\n"


@router.get("/{batch_id}/events", summary="Live status updates (Server-Sent Events)",
            responses={200: {"content": {"text/event-stream": {}}}, 404: {"model": ErrorResponse}})
async def batch_events(batch_id: str, request: Request, state: AppState = Depends(get_state)) -> StreamingResponse:
    await load_batch(state, batch_id, include_results=False)  # 404/410 before opening the stream
    heartbeat_s = state.settings.sse_heartbeat_s

    async def stream() -> AsyncIterator[str]:
        pubsub = state.redis.pubsub()
        await pubsub.subscribe(Keys.batch_events(batch_id))  # subscribe *before* the snapshot: no gap
        try:
            yield "retry: 3000\n\n"
            snapshot = await load_batch(state, batch_id)
            yield _sse("snapshot", snapshot.model_dump(mode="json"), str(int(time.time() * 1000)))
            if snapshot.done:
                yield _sse("done", {"batch_id": batch_id})
                return
            last_send = last_snapshot = time.monotonic()
            while True:
                if await request.is_disconnected():
                    return
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                now = time.monotonic()
                if message and message.get("type") == "message":
                    data = message["data"]
                    yield _sse("job", data, str(int(time.time() * 1000)))
                    last_send = now
                    try:
                        status = JobStatus(json.loads(data)["job"]["status"])
                    except (ValueError, KeyError, TypeError):
                        status = None
                    if status is not None and status.is_terminal:
                        view = await state.repo.batch_view(batch_id)
                        if view is None:
                            yield _sse("done", {"batch_id": batch_id, "reason": "deleted"})
                            return
                        if view.done:
                            yield _sse("snapshot", view.model_dump(mode="json"))
                            yield _sse("done", {"batch_id": batch_id})
                            return
                if now - last_snapshot >= _SNAPSHOT_EVERY_S:
                    last_snapshot = last_send = now
                    view = await state.repo.batch_view(batch_id)
                    if view is None:
                        yield _sse("done", {"batch_id": batch_id, "reason": "expired"})
                        return
                    yield _sse("snapshot", view.model_dump(mode="json"))
                    if view.done:
                        yield _sse("done", {"batch_id": batch_id})
                        return
                elif now - last_send >= heartbeat_s:
                    last_send = now
                    yield ": ping\n\n"  # keeps proxies from closing an idle connection
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            log.warning("sse_stream_error", batch_id=batch_id, error=str(exc))
            yield _sse("error", {"message": "Live updates interrupted; reconnecting."})
        finally:
            try:
                await pubsub.unsubscribe()
                await pubsub.aclose()
            except Exception:
                pass

    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no",
                                      "Connection": "keep-alive"})
