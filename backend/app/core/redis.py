"""Redis connection management and key naming.

A single connection pool per process. Key names are built only through
`Keys`, so the full Redis layout can be read in one place.
"""

from __future__ import annotations

import redis.asyncio as aioredis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff
from redis.exceptions import BusyLoadingError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.core.config import Settings, get_settings

_client: aioredis.Redis | None = None


def create_redis(settings: Settings | None = None) -> aioredis.Redis:
    s = settings or get_settings()
    return aioredis.from_url(
        s.redis_url,
        decode_responses=True,
        socket_timeout=s.redis_socket_timeout,
        socket_connect_timeout=5,
        health_check_interval=30,
        max_connections=s.redis_max_connections,
        retry=Retry(ExponentialBackoff(cap=5, base=0.2), retries=5),
        retry_on_error=[RedisConnectionError, RedisTimeoutError, BusyLoadingError],
    )


def get_redis() -> aioredis.Redis:
    global _client
    if _client is None:
        _client = create_redis()
    return _client


def set_redis(client: aioredis.Redis | None) -> None:
    """Override the process-wide client (used by tests)."""
    global _client
    _client = client


async def close_redis() -> None:
    global _client
    if _client is not None:
        await _client.aclose()
        _client = None


class Keys:
    """Every Redis key used by the application."""

    @staticmethod
    def job(job_id: str) -> str:
        return f"job:{job_id}"

    @staticmethod
    def job_pages(job_id: str) -> str:
        return f"job:{job_id}:pages"

    @staticmethod
    def job_summary(job_id: str) -> str:
        return f"job:{job_id}:summary"

    @staticmethod
    def job_lock(job_id: str) -> str:
        return f"job:{job_id}:lock"

    @staticmethod
    def batch(batch_id: str) -> str:
        return f"batch:{batch_id}"

    @staticmethod
    def batch_events(batch_id: str) -> str:
        return f"events:batch:{batch_id}"

    @staticmethod
    def idempotency(key: str) -> str:
        return f"idem:{key}"

    @staticmethod
    def rate_limit(provider: str) -> str:
        return f"ratelimit:{provider}"

    @staticmethod
    def rate_cooldown(provider: str) -> str:
        return f"ratelimit:{provider}:cooldown"

    STATS_PREFIX = "stats:"
