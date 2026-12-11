"""Resilient LLM call wrapper: rate limiting, retries with backoff + jitter,
respect for provider-advised retry delays, and a hard timeout guard."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Awaitable, Callable
from typing import TypeVar

from app.core.config import Settings
from app.core.errors import LLMRateLimitError, LLMRetryableError
from app.core.logging import get_logger
from app.services.ratelimit import RateLimiter

log = get_logger(__name__)
T = TypeVar("T")


async def call_with_retries(
    func: Callable[[], Awaitable[T]],
    *,
    settings: Settings,
    provider: str,
    op: str,
    limiter: RateLimiter | None = None,
    timeout_s: float | None = None,
) -> T:
    attempt = 0
    while True:
        if limiter is not None:
            await limiter.acquire()
        started = time.monotonic()
        try:
            coro = func()
            result = await (asyncio.wait_for(coro, timeout_s) if timeout_s else coro)
            log.debug("llm_call_ok", provider=provider, op=op, attempt=attempt + 1,
                      latency_ms=int((time.monotonic() - started) * 1000))
            return result
        except asyncio.TimeoutError as exc:
            error: LLMRetryableError = LLMRetryableError(f"timed out after {timeout_s}s", provider=provider)
            cause: Exception = exc
        except LLMRetryableError as exc:
            error, cause = exc, exc
            if isinstance(exc, LLMRateLimitError) and limiter is not None:
                await limiter.cooldown(exc.retry_after or settings.llm_backoff_base_s * 4)

        attempt += 1
        if attempt > settings.llm_max_retries:
            log.warning("llm_call_gave_up", provider=provider, op=op, attempts=attempt, error=error.message)
            raise error from cause

        backoff = min(settings.llm_backoff_max_s, settings.llm_backoff_base_s * (2 ** (attempt - 1)))
        delay = max(error.retry_after or 0.0, backoff) * random.uniform(0.8, 1.2)
        log.info("llm_call_retry", provider=provider, op=op, attempt=attempt,
                 delay_s=round(delay, 2), reason=error.message, kind=type(error).__name__)
        await asyncio.sleep(delay)
