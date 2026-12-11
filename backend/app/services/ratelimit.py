"""Distributed rate limiter shared by all worker processes.

Free-tier LLM APIs enforce requests-per-minute limits per API key, not per
process. A sliding-window counter in Redis makes N workers behave as one
client. When a provider answers 429, `cooldown()` pauses *every* worker for the
advised period instead of each discovering the limit separately.
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid

import redis.asyncio as aioredis

from app.core.errors import LLMRateLimitError
from app.core.logging import get_logger
from app.core.redis import Keys

log = get_logger(__name__)

_ACQUIRE_LUA = """
local cooldown = redis.call('PTTL', KEYS[2])
if cooldown > 0 then return cooldown end
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)
if redis.call('ZCARD', KEYS[1]) < tonumber(ARGV[3]) then
  redis.call('ZADD', KEYS[1], now, ARGV[4])
  redis.call('PEXPIRE', KEYS[1], window)
  return 0
end
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
return math.max(1, math.floor(tonumber(oldest[2]) + window - now))
"""


class RateLimiter:
    def __init__(self, redis: aioredis.Redis, provider: str, per_minute: int):
        self.r = redis
        self.provider = provider
        self.limit = max(1, per_minute)
        self._script = redis.register_script(_ACQUIRE_LUA)

    async def acquire(self, max_wait_s: float = 300.0) -> None:
        deadline = time.monotonic() + max_wait_s
        while True:
            wait_ms = int(await self._script(
                keys=[Keys.rate_limit(self.provider), Keys.rate_cooldown(self.provider)],
                args=[int(time.time() * 1000), 60_000, self.limit, uuid.uuid4().hex],
            ))
            if wait_ms <= 0:
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise LLMRateLimitError(f"{self.provider}: local rate limit wait exceeded",
                                        provider=self.provider, retry_after=wait_ms / 1000)
            sleep_s = min(wait_ms / 1000 + random.uniform(0, 0.25), remaining)
            log.debug("rate_limit_wait", provider=self.provider, wait_s=round(sleep_s, 2))
            await asyncio.sleep(sleep_s)

    async def cooldown(self, seconds: float) -> None:
        seconds = max(1.0, min(seconds, 600.0))
        await self.r.set(Keys.rate_cooldown(self.provider), "1", px=int(seconds * 1000))
        log.warning("rate_limit_cooldown", provider=self.provider, seconds=round(seconds, 1))
