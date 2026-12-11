"""Job queue on Redis Streams.

Layout
  docs:jobs          stream, consumer group "workers"; each entry = {job_id}
  docs:jobs:delayed  sorted set (score = due timestamp) for retry backoff
  docs:jobs:dlq      stream of jobs that exhausted their retries

Delivery semantics are at-least-once:
  * a message stays in the consumer group's Pending Entries List until XACK;
  * a worker that crashes leaves its message pending, and another worker takes
    it over with XAUTOCLAIM after `visibility_timeout_s` of inactivity;
  * long-running jobs keep their claim alive by re-claiming their own message
    (resets the idle timer) on every heartbeat.
Duplicate processing is prevented separately by a per-job lock.
"""

from __future__ import annotations

import time

import redis.asyncio as aioredis
from redis.exceptions import ResponseError

from app.core.config import Settings

_PROMOTE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
for _, id in ipairs(due) do
  if redis.call('ZREM', KEYS[1], id) == 1 then
    redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[3], '*', 'job_id', id, 'action', 'process')
  end
end
return #due
"""


class JobQueue:
    def __init__(self, redis: aioredis.Redis, settings: Settings):
        self.r = redis
        self.s = settings
        self._promote = self.r.register_script(_PROMOTE_LUA)

    async def ensure_group(self) -> None:
        try:
            await self.r.xgroup_create(self.s.stream_key, self.s.consumer_group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def enqueue(self, job_id: str, action: str = "process") -> str:
        """`action` is "process" (full pipeline) or "summary" (re-run only the summary)."""
        return await self.r.xadd(self.s.stream_key, {"job_id": job_id, "action": action},
                                 maxlen=self.s.stream_maxlen, approximate=True)

    async def read(self, consumer: str, count: int = 1, block_ms: int = 5000) -> list[tuple[str, dict]]:
        try:
            resp = await self.r.xreadgroup(self.s.consumer_group, consumer, {self.s.stream_key: ">"},
                                           count=count, block=block_ms)
        except ResponseError as exc:
            if "NOGROUP" in str(exc):  # stream/group deleted (e.g. FLUSHALL) -> recreate
                await self.ensure_group()
                return []
            raise
        return [(msg_id, fields) for _, messages in resp or [] for msg_id, fields in messages]

    async def ack(self, msg_id: str) -> None:
        pipe = self.r.pipeline(transaction=True)
        pipe.xack(self.s.stream_key, self.s.consumer_group, msg_id)
        pipe.xdel(self.s.stream_key, msg_id)
        await pipe.execute()

    async def touch(self, consumer: str, msg_id: str) -> bool:
        """Reset the idle time of a message we are still working on."""
        claimed = await self.r.xclaim(self.s.stream_key, self.s.consumer_group, consumer,
                                      min_idle_time=0, message_ids=[msg_id], justid=True)
        return bool(claimed)

    async def reclaim_stale(self, consumer: str, count: int = 10) -> list[tuple[str, dict]]:
        """Take over messages abandoned by dead/stuck consumers."""
        min_idle_ms = self.s.visibility_timeout_s * 1000
        try:
            resp = await self.r.xautoclaim(self.s.stream_key, self.s.consumer_group, consumer,
                                           min_idle_time=min_idle_ms, start_id="0-0", count=count)
        except ResponseError as exc:
            if "NOGROUP" in str(exc):
                await self.ensure_group()
                return []
            raise
        messages = resp[1] if len(resp) > 1 else []
        out = []
        for msg_id, fields in messages:
            if fields is None:  # entry was deleted while pending
                await self.r.xack(self.s.stream_key, self.s.consumer_group, msg_id)
                continue
            out.append((msg_id, fields))
        return out

    async def schedule_retry(self, job_id: str, delay_s: float) -> None:
        await self.r.zadd(self.s.delayed_key, {job_id: time.time() + delay_s})

    async def promote_due(self, limit: int = 100) -> int:
        return int(await self._promote(keys=[self.s.delayed_key, self.s.stream_key],
                                       args=[time.time(), limit, self.s.stream_maxlen]))

    async def remove_delayed(self, job_id: str) -> None:
        await self.r.zrem(self.s.delayed_key, job_id)

    async def to_dlq(self, job_id: str, reason: str, attempts: int) -> None:
        await self.r.xadd(self.s.dlq_stream_key,
                          {"job_id": job_id, "reason": reason[:500], "attempts": str(attempts),
                           "at": str(time.time())},
                          maxlen=10_000, approximate=True)

    async def depth(self) -> dict[str, int]:
        """Backlog = entries not yet delivered (lag) + delivered but unacked (pending) + delayed."""
        lag = pending = 0
        try:
            for group in await self.r.xinfo_groups(self.s.stream_key):
                if group.get("name") == self.s.consumer_group:
                    pending = int(group.get("pending") or 0)
                    raw_lag = group.get("lag")
                    lag = int(raw_lag) if raw_lag is not None else max(
                        0, int(await self.r.xlen(self.s.stream_key)) - pending)
        except ResponseError:
            pass
        delayed = int(await self.r.zcard(self.s.delayed_key))
        dlq = int(await self.r.xlen(self.s.dlq_stream_key))
        return {"lag": lag, "pending": pending, "delayed": delayed, "dlq": dlq,
                "backlog": lag + pending + delayed}
