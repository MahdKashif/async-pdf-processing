"""Live job events via Redis Pub/Sub (fan-out to SSE connections).

Pub/Sub is fire-and-forget, so it is used only for *notifications*. The source
of truth is always the job hash: SSE clients get a full snapshot on connect and
on every reconnect, so a missed event can never leave the UI stale.
"""

from __future__ import annotations

import json
from typing import Any

import redis.asyncio as aioredis

from app.core.logging import get_logger
from app.core.redis import Keys

log = get_logger(__name__)


async def publish(redis: aioredis.Redis, batch_id: str, payload: dict[str, Any]) -> None:
    try:
        await redis.publish(Keys.batch_events(batch_id), json.dumps(payload, default=str))
    except Exception as exc:  # events are best-effort; never fail a job because of them
        log.warning("event_publish_failed", batch_id=batch_id, error=str(exc))
