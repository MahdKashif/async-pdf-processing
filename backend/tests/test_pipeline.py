"""Integration tests for the queue, rate limiter and the chunk/fallback engine."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.core.errors import (
    JobCancelled,
    LLMOutputError,
    LLMPermanentError,
    LLMRateLimitError,
    LLMRetryableError,
)
from app.llm.base import LLMProvider
from app.llm.registry import ProviderHandle, ProviderRegistry
from app.models import PageStatus
from app.parsers.base import ParseContext
from app.parsers.chunking import ChunkProcessor
from app.pdf import ops
from app.services.queue import JobQueue
from app.services.ratelimit import RateLimiter


# ── Redis Streams queue ──────────────────────────────────────────────────────
async def test_queue_enqueue_read_ack(redis, settings):
    q = JobQueue(redis, settings)
    await q.ensure_group()
    await q.ensure_group()  # idempotent
    await q.enqueue("job1")
    msgs = await q.read("c1", block_ms=100)
    assert len(msgs) == 1 and msgs[0][1] == {"job_id": "job1", "action": "process"}
    assert (await q.depth())["pending"] == 1
    await q.ack(msgs[0][0])
    depth = await q.depth()
    assert depth["pending"] == 0 and depth["lag"] == 0


async def test_queue_reclaims_messages_of_dead_consumer(redis, settings):
    settings.visibility_timeout_s = 1  # reclaimable after 1s idle
    q = JobQueue(redis, settings)
    await q.ensure_group()
    await q.enqueue("job1")
    (msg_id, _), = await q.read("dead-consumer", block_ms=100)
    assert await q.reclaim_stale("live-consumer") == []  # not idle long enough yet
    await asyncio.sleep(1.1)
    reclaimed = await q.reclaim_stale("live-consumer")
    assert [m for m, _ in reclaimed] == [msg_id]


async def test_queue_touch_keeps_message_from_being_reclaimed(redis, settings):
    settings.visibility_timeout_s = 1
    q = JobQueue(redis, settings)
    await q.ensure_group()
    await q.enqueue("job1")
    (msg_id, _), = await q.read("worker", block_ms=100)
    await asyncio.sleep(0.7)
    assert await q.touch("worker", msg_id)
    await asyncio.sleep(0.5)
    assert await q.reclaim_stale("other") == []


async def test_queue_delayed_retry_and_dlq(redis, settings):
    q = JobQueue(redis, settings)
    await q.ensure_group()
    await q.schedule_retry("job1", 0.2)
    assert await q.promote_due() == 0
    await asyncio.sleep(0.3)
    assert await q.promote_due() == 1
    msgs = await q.read("c", block_ms=100)
    assert msgs[0][1]["job_id"] == "job1"
    await q.to_dlq("job1", "boom", 3)
    assert (await q.depth())["dlq"] == 1


async def test_queue_recovers_from_deleted_group(redis, settings):
    q = JobQueue(redis, settings)
    await q.ensure_group()
    await redis.delete(settings.stream_key)
    assert await q.read("c", block_ms=50) == []  # recreates the group instead of crashing
    await q.enqueue("job1")
    assert len(await q.read("c", block_ms=100)) == 1


# ── distributed rate limiter ─────────────────────────────────────────────────
async def test_rate_limiter_blocks_over_limit_and_honours_cooldown(redis):
    limiter = RateLimiter(redis, "test", per_minute=2)
    await limiter.acquire()
    await limiter.acquire()
    with pytest.raises(LLMRateLimitError):
        await limiter.acquire(max_wait_s=0.3)
    other = RateLimiter(redis, "other", per_minute=100)
    await other.cooldown(1)
    started = time.monotonic()
    await other.acquire(max_wait_s=5)
    assert time.monotonic() - started >= 0.9  # waited out the shared cooldown


# ── chunk processor with fake providers ──────────────────────────────────────
class FakeProvider(LLMProvider):
    name = "fake"
    mode = "real"
    model_id = "fake-model"

    def __init__(self, behaviour):
        self.behaviour = behaviour
        self.calls: list[int] = []

    async def parse_pdf(self, pdf: bytes, page_count: int) -> list[str]:
        self.calls.append(page_count)
        return await self.behaviour(pdf, page_count)

    async def summarize(self, text, *, kind="final"):
        return "summary"


def _ctx(settings, pdf_path, cancel_after: int | None = None) -> ParseContext:
    analysis = ops.analyze_pages(str(pdf_path), 0, 1000, settings.min_text_chars_per_page)
    progress: list[int] = []
    checks = {"n": 0}

    async def check_cancel():
        checks["n"] += 1
        if cancel_after is not None and checks["n"] > cancel_after:
            raise JobCancelled()

    async def report(n):
        progress.append(n)

    ctx = ParseContext(job_id="t", pdf_path=str(pdf_path), analysis=analysis, settings=settings,
                       registry=ProviderRegistry(settings), check_cancel=check_cancel, report_progress=report)
    ctx.progress = progress  # type: ignore[attr-defined]
    return ctx


async def _ok(pdf, n):
    return [f"# page {i}" for i in range(n)]


async def test_chunks_respect_max_pages(settings, samples):
    settings.chunk_max_pages = 8
    provider = FakeProvider(_ok)
    ctx = _ctx(settings, samples / "04_long_60_pages.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(provider, None, 10), method="fake").run(list(range(1, 61)))
    assert sorted(provider.calls) == sorted([8] * 7 + [4])
    assert all(r.status == PageStatus.OK for r in results.values()) and len(results) == 60
    assert ctx.progress[-1] == 60  # type: ignore[attr-defined]


async def test_bad_output_splits_chunk_down_to_single_pages(settings, samples):
    async def only_single_pages(pdf, n):
        if n > 1:
            raise LLMOutputError("page mismatch")
        return ["# ok"]

    settings.chunk_max_pages = 4
    settings.chunk_concurrency = 1
    provider = FakeProvider(only_single_pages)
    ctx = _ctx(settings, samples / "01_text_report.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(provider, None, 10), method="fake").run([1, 2, 3, 4])
    assert provider.calls == [4, 2, 1, 1, 2, 1, 1]
    assert all(r.status == PageStatus.OK for r in results.values())


async def test_permanent_error_falls_back_and_short_circuits(settings, samples):
    async def bad_key(pdf, n):
        raise LLMPermanentError("API key rejected")

    settings.chunk_max_pages = 2
    settings.chunk_concurrency = 1
    provider = FakeProvider(bad_key)
    ctx = _ctx(settings, samples / "01_text_report.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(provider, None, 10), method="fake").run([1, 2, 3, 4])
    assert provider.calls == [2]  # second chunk never hits the API
    assert all(r.status == PageStatus.FALLBACK and r.method == "pypdf (fallback)" for r in results.values())
    assert any("API key rejected" in w for w in ctx.warnings)


async def test_retryable_errors_exhaust_then_fall_back(settings, samples):
    async def flaky(pdf, n):
        raise LLMRetryableError("503")

    settings.llm_max_retries = 2
    provider = FakeProvider(flaky)
    ctx = _ctx(settings, samples / "01_text_report.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(provider, None, 10), method="fake").run([1, 2, 3, 4])
    assert len(provider.calls) == 3  # 1 try + 2 retries
    assert {r.status for r in results.values()} == {PageStatus.FALLBACK}


async def test_scanned_page_without_text_fails_when_llm_fails(settings, samples):
    async def flaky(pdf, n):
        raise LLMRetryableError("503")

    settings.llm_max_retries = 0
    ctx = _ctx(settings, samples / "02_scanned_invoice.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(FakeProvider(flaky), None, 10), method="fake").run([1])
    assert results[1].status == PageStatus.FAILED  # no text layer to fall back to


async def test_empty_output_for_text_page_falls_back(settings, samples):
    async def empty(pdf, n):
        return [""] * n

    settings.chunk_max_pages = 1
    ctx = _ctx(settings, samples / "01_text_report.pdf")
    results = await ChunkProcessor(ctx, ProviderHandle(FakeProvider(empty), None, 10), method="fake").run([1])
    assert results[1].status == PageStatus.FALLBACK


async def test_cancellation_propagates_cleanly(settings, samples):
    settings.chunk_max_pages = 2
    settings.chunk_concurrency = 1
    ctx = _ctx(settings, samples / "01_text_report.pdf", cancel_after=1)
    with pytest.raises(JobCancelled):  # not an ExceptionGroup
        await ChunkProcessor(ctx, ProviderHandle(FakeProvider(_ok), None, 10), method="fake").run([1, 2, 3, 4])
