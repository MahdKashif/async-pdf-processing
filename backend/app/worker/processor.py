"""Processes one stream message end to end.

Guarantees, in order of precedence:
  * a job is never processed by two workers at once (per-job lock);
  * a job never loops forever: attempts are counted *before* work starts, so
    even a file that crashes the worker outright ends up `dead` after
    MAX_JOB_ATTEMPTS deliveries;
  * permanent problems (bad file, unsupported content) fail fast, transient
    ones are retried with exponential backoff via the delayed set;
  * the message is acknowledged only once the outcome is durably recorded;
  * an in-flight job interrupted by shutdown is left pending and will be
    reclaimed by another worker, without consuming an attempt.
"""

from __future__ import annotations

import asyncio
import os
import random
import time
from collections import Counter
from typing import Any

import redis.asyncio as aioredis
import structlog

from app.core.config import Settings
from app.core.errors import JobCancelled, LLMError, PermanentProcessingError, ProcessingError
from app.core.logging import get_logger
from app.core.redis import Keys
from app.llm.registry import ProviderRegistry
from app.llm.summarizer import NothingToSummarize, Summarizer
from app.models import JobStatus, PageResult, PageStatus, ParserName, SummaryStatus
from app.parsers import get_parser
from app.parsers.base import ParseContext
from app.pdf.ops import PdfOpError
from app.pdf.sandbox import run_sandboxed_async
from app.services.jobs import JobRepository
from app.services.queue import JobQueue
from app.services.storage import Storage

log = get_logger(__name__)

ANALYZE_RANGE = 25  # pages per sandboxed analysis call


class JobProcessor:
    def __init__(self, redis: aioredis.Redis, settings: Settings, registry: ProviderRegistry,
                 repo: JobRepository, queue: JobQueue, storage: Storage, consumer: str):
        self.r = redis
        self.s = settings
        self.registry = registry
        self.repo = repo
        self.queue = queue
        self.storage = storage
        self.consumer = consumer

    # ── message handling ─────────────────────────────────────────────────────
    async def handle(self, msg_id: str, fields: dict[str, Any]) -> None:
        job_id = fields.get("job_id", "")
        action = fields.get("action", "process")
        structlog.contextvars.bind_contextvars(job_id=job_id, msg_id=msg_id, action=action)
        try:
            await self._handle(msg_id, job_id, action)
        finally:
            structlog.contextvars.unbind_contextvars("job_id", "msg_id", "action", "batch_id")

    async def _handle(self, msg_id: str, job_id: str, action: str) -> None:
        job = await self.repo.get(job_id) if job_id else None
        if job is None:
            log.warning("job_missing_skipping", reason="expired or deleted")
            await self.queue.ack(msg_id)
            return
        structlog.contextvars.bind_contextvars(batch_id=job["batch_id"])

        status = JobStatus(job["status"])
        if job.get("cancel_requested") == "1":
            if not status.is_terminal:
                await self.repo.set_status(job_id, JobStatus.CANCELLED)
            await self.queue.ack(msg_id)
            return
        if action == "process" and status.is_terminal:
            log.info("duplicate_delivery_skipped", status=status.value)
            await self.queue.ack(msg_id)
            return

        # The lock must expire *before* the message becomes reclaimable, so a worker that
        # reclaims a dead worker's message always finds the lock free.
        lock_ttl = max(self.s.heartbeat_interval_s * 3, int(self.s.visibility_timeout_s * 0.8))
        if not await self.repo.acquire_lock(job_id, self.consumer, lock_ttl):
            # Another worker is actively processing this job (e.g. a duplicate delivery). Do NOT ack:
            # if that worker dies, this message is our safety net and will be reclaimed later; once the
            # job is terminal the duplicate is acknowledged by the check above.
            log.info("job_locked_by_other_worker_leaving_pending")
            return

        heartbeat = asyncio.create_task(self._heartbeat(job_id, msg_id, lock_ttl))
        try:
            if action == "summary":
                try:
                    await self._run_summary_only(job)
                except (asyncio.CancelledError, JobCancelled):
                    raise
                except Exception as exc:
                    # Not retried automatically (the user can request it again), so it can never loop.
                    message = exc.message if isinstance(exc, LLMError) else f"{type(exc).__name__}: {exc}"
                    log.error("summary_rerun_failed", error=message[:500], exc_info=True)
                    await self.repo.set_status(job_id, self._finished_status(job),
                                               summary_status=SummaryStatus.FAILED, summary_error=message[:500])
                await self.queue.ack(msg_id)
                return

            attempts = await self.repo.incr_attempts(job_id)
            structlog.contextvars.bind_contextvars(attempt=attempts)
            if attempts > self.s.max_job_attempts:
                await self._dead(job_id, msg_id, attempts, "Retries exhausted (the job failed or crashed the "
                                                          "worker on every attempt).")
                return
            await self._process_with_outcome(job, msg_id, attempts)
        except asyncio.CancelledError:
            # Graceful shutdown mid-job: leave the message pending for another worker,
            # and give the attempt back since it was not the job's fault.
            log.warning("job_interrupted_by_shutdown")
            if action == "process":
                try:
                    await asyncio.shield(self.r.hincrby(Keys.job(job_id), "attempts", -1))
                    await asyncio.shield(self.repo.set_status(job_id, JobStatus.QUEUED))
                except Exception:
                    pass
            raise
        finally:
            heartbeat.cancel()
            try:
                await asyncio.shield(self.repo.release_lock(job_id, self.consumer))
            except Exception:
                pass
            structlog.contextvars.unbind_contextvars("attempt")

    async def _process_with_outcome(self, job: dict[str, Any], msg_id: str, attempts: int) -> None:
        job_id = job["job_id"]
        started = time.monotonic()
        try:
            await self._run(job)
            await self.queue.ack(msg_id)
            log.info("job_finished", duration_ms=int((time.monotonic() - started) * 1000))
        except JobCancelled:
            await self.repo.set_status(job_id, JobStatus.CANCELLED)
            await self.queue.ack(msg_id)
            log.info("job_cancelled")
        except (PermanentProcessingError, PdfOpError) as exc:
            code = getattr(exc, "code", "processing_error")
            await self.repo.set_status(job_id, JobStatus.FAILED, error_code=code, error_message=exc.message)
            await self.queue.ack(msg_id)
            log.warning("job_failed_permanently", code=code, error=exc.message)
        except Exception as exc:  # transient / unexpected -> retry with backoff
            message = exc.message if isinstance(exc, (ProcessingError, LLMError)) else f"{type(exc).__name__}: {exc}"
            if attempts >= self.s.max_job_attempts:
                await self._dead(job_id, msg_id, attempts, message)
                log.error("job_dead", error=message, exc_info=True)
                return
            delay = min(self.s.retry_max_delay_s, self.s.retry_base_delay_s * (2 ** (attempts - 1)))
            delay *= random.uniform(0.8, 1.2)
            await self.repo.set_status(job_id, JobStatus.RETRYING, error_code="transient_error",
                                       error_message=f"Attempt {attempts} failed: {message[:300]}. "
                                                     f"Retrying in {int(delay)}s.")
            await self.queue.schedule_retry(job_id, delay)
            await self.queue.ack(msg_id)
            log.warning("job_retry_scheduled", error=message[:500], delay_s=round(delay, 1), exc_info=True)

    async def _dead(self, job_id: str, msg_id: str, attempts: int, reason: str) -> None:
        await self.repo.set_status(job_id, JobStatus.DEAD, error_code="retries_exhausted",
                                   error_message=f"Gave up after {min(attempts, self.s.max_job_attempts)} "
                                                 f"attempt(s): {reason[:400]}")
        await self.queue.to_dlq(job_id, reason, attempts)
        await self.queue.ack(msg_id)

    async def _heartbeat(self, job_id: str, msg_id: str, lock_ttl: int) -> None:
        while True:
            await asyncio.sleep(self.s.heartbeat_interval_s)
            try:
                await self.repo.refresh_lock(job_id, self.consumer, lock_ttl)
                await self.queue.touch(self.consumer, msg_id)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("heartbeat_failed", error=str(exc))

    # ── pipeline ─────────────────────────────────────────────────────────────
    async def _check_cancel(self, job_id: str) -> None:
        flag = await self.r.hmget(Keys.job(job_id), ["cancel_requested", "job_id"])
        if flag[0] == "1" or flag[1] is None:  # cancel requested, or the job was deleted
            raise JobCancelled()

    def _progress_reporter(self, job_id: str):
        last = {"t": 0.0, "n": -1}

        async def report(done: int) -> None:
            now = time.monotonic()
            if done == last["n"]:
                return
            last["n"] = done
            await self.repo.update(job_id, pages_done=done)
            if now - last["t"] >= 0.5:  # throttle events, the hash is always current
                last["t"] = now
                await self.repo.publish(job_id)

        return report

    async def _run(self, job: dict[str, Any]) -> None:
        job_id = job["job_id"]
        parser_name = ParserName(job["parser"])
        timings: dict[str, int] = {}

        await self.repo.set_status(job_id, JobStatus.PARSING, started_at=time.time(), pages_done=0,
                                   error_code=None, error_message=None, summary_status=SummaryStatus.PENDING,
                                   summary_error=None)
        log.info("job_started", parser=parser_name.value, pages=job.get("page_count"))

        path = self.storage.path_for(job_id)
        if not path.exists():
            raise PermanentProcessingError("The uploaded file is no longer available on the server "
                                           "(it may have expired). Please upload it again.", code="file_missing")

        t0 = time.monotonic()
        analysis = await self._analyze(str(path), int(job.get("page_count") or 0))
        timings["analyze_ms"] = int((time.monotonic() - t0) * 1000)
        await self._check_cancel(job_id)

        ctx = ParseContext(job_id=job_id, pdf_path=str(path), analysis=analysis, settings=self.s,
                           registry=self.registry, check_cancel=lambda: self._check_cancel(job_id),
                           report_progress=self._progress_reporter(job_id),
                           warnings=list(job.get("warnings") or []))
        t0 = time.monotonic()
        pages = await get_parser(parser_name).parse(ctx)
        timings["parse_ms"] = int((time.monotonic() - t0) * 1000)
        if len(pages) != len(analysis):
            raise PermanentProcessingError(f"Parser returned {len(pages)} pages for a {len(analysis)}-page PDF.",
                                           code="internal_page_mismatch")
        await self.repo.save_pages(job_id, pages)
        await self.repo.set_status(job_id, JobStatus.SUMMARIZING, pages_done=len(pages))
        await self._check_cancel(job_id)

        t0 = time.monotonic()
        summary_fields = await self._summarize(job_id, pages, ctx.warnings, ctx.stats)
        timings["summary_ms"] = int((time.monotonic() - t0) * 1000)

        statuses = Counter(p.status.value for p in pages)
        kinds = Counter(p.kind.value for p in pages)
        stats = {**ctx.stats, "timings": timings, "page_status": dict(statuses), "page_kinds": dict(kinds),
                 "chars": sum(p.char_count for p in pages), "parser": parser_name.value}
        final = JobStatus.PARTIAL if statuses.get(PageStatus.FAILED.value) else JobStatus.COMPLETED
        if final == JobStatus.PARTIAL:
            ctx.warn(f"{statuses[PageStatus.FAILED.value]} page(s) could not be extracted by any method.")
        await self.repo.set_status(job_id, final, warnings=ctx.warnings, stats=stats, **summary_fields)
        log.info("job_completed", status=final.value, **timings, page_status=dict(statuses))

    async def _analyze(self, path: str, page_count: int) -> list[dict[str, Any]]:
        """Sandboxed text extraction + page classification, in ranges, degrading to single pages."""
        if page_count <= 0:
            info = await run_sandboxed_async(
                "app.pdf.ops:inspect_and_normalize",
                {"src": path, "dst": path + ".tmp", "password": None, "max_pages": self.s.max_pages_per_file},
                timeout_s=self.s.parse_timeout_s, mem_limit_mb=self.s.parse_memory_limit_mb)
            os.replace(path + ".tmp", path)
            page_count = info["page_count"]

        results: list[dict[str, Any]] = []
        last_error: PdfOpError | None = None
        for start in range(0, page_count, ANALYZE_RANGE):
            end = min(page_count, start + ANALYZE_RANGE)
            try:
                results += await self._analyze_range(path, start, end, self.s.parse_timeout_s)
            except PdfOpError as exc:
                last_error = exc
                log.warning("analyze_range_failed", pages=f"{start + 1}-{end}", code=exc.code, error=exc.message)
                per_page_timeout = max(10.0, self.s.parse_timeout_s / 4)
                for page in range(start, end):
                    try:
                        results += await self._analyze_range(path, page, page + 1, per_page_timeout)
                    except PdfOpError as page_exc:
                        last_error = page_exc
                        results.append({"page": page + 1, "text": "", "char_count": 0, "image_count": 0,
                                        "kind": "blank", "error": page_exc.message})
        if results and all(r.get("error") and not r.get("text") for r in results):
            raise PermanentProcessingError(
                last_error.message if last_error else "No page of this PDF could be read.",
                code=last_error.code if last_error else "pdf_unreadable")
        return results

    async def _analyze_range(self, path: str, start: int, end: int, timeout: float) -> list[dict[str, Any]]:
        return await run_sandboxed_async(
            "app.pdf.ops:analyze_pages",
            {"path": path, "start": start, "end": end, "min_text_chars": self.s.min_text_chars_per_page},
            timeout_s=timeout, mem_limit_mb=self.s.parse_memory_limit_mb)

    async def _summarize(self, job_id: str, pages: list[PageResult], warnings: list[str],
                         stats: dict[str, Any]) -> dict[str, Any]:
        handle = self.registry.get("gemini")
        if handle is None:
            return {"summary_status": SummaryStatus.SKIPPED,
                    "summary_error": "Summarisation is disabled on this server (GEMINI_MODE=disabled)."}
        summarizer = Summarizer(handle, self.s, job_id)
        try:
            summary = await summarizer.summarize(pages)
        except NothingToSummarize as exc:
            return {"summary_status": SummaryStatus.SKIPPED, "summary_error": str(exc)}
        except (asyncio.CancelledError, JobCancelled):
            raise
        except Exception as exc:  # the parsed content is still valuable: complete without a summary
            message = exc.message if isinstance(exc, LLMError) else f"{type(exc).__name__}: {exc}"
            log.warning("summary_failed", error=message[:500])
            warnings.append("The summary could not be generated; retry it from the job page.")
            return {"summary_status": SummaryStatus.FAILED, "summary_error": message[:500]}
        finally:
            stats["summary"] = {"provider": handle.provider.name, "mode": handle.provider.mode,
                                "model": handle.provider.model_id, "calls": summarizer.calls}
        await self.repo.save_summary(job_id, summary)
        return {"summary_status": SummaryStatus.OK, "summary_error": None}

    async def _run_summary_only(self, job: dict[str, Any]) -> None:
        job_id = job["job_id"]
        pages = await self.repo.get_pages(job_id, page_count=int(job.get("page_count") or 0))
        if not pages:
            await self.repo.update(job_id, summary_status=SummaryStatus.FAILED,
                                   summary_error="No parsed pages are stored for this job.")
            await self.repo.publish(job_id)
            return
        await self.repo.set_status(job_id, JobStatus.SUMMARIZING, summary_status=SummaryStatus.PENDING,
                                   summary_error=None)
        warnings = [w for w in (job.get("warnings") or []) if "summary could not be generated" not in w]
        stats = dict(job.get("stats") or {})
        fields = await self._summarize(job_id, pages, warnings, stats)
        await self.repo.set_status(job_id, self._finished_status(job), warnings=warnings, stats=stats, **fields)
        log.info("summary_rerun_finished", summary_status=fields["summary_status"].value)

    @staticmethod
    def _finished_status(job: dict[str, Any]) -> JobStatus:
        """COMPLETED or PARTIAL, derived from the stored page outcomes (not the current status,
        which is SUMMARIZING when a summary re-run is reclaimed after a worker restart)."""
        failed = (job.get("stats") or {}).get("page_status", {}).get(PageStatus.FAILED.value)
        return JobStatus.PARTIAL if failed else JobStatus.COMPLETED
