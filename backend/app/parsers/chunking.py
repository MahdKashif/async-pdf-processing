"""Adaptive chunked processing of pages through an LLM, with a per-page
fallback chain.

For each set of pages:
  1. Group consecutive pages into chunks bounded by page count AND real byte
     size (a scanned page can be 5 MB, 50 text pages can be 200 KB).
  2. Send each chunk; validate the output (page count, no suspicious blanks).
  3. On unusable output (bad JSON, truncation, page mismatch, too large):
     split the chunk in half and retry each half, down to single pages.
  4. On provider failure after retries (or a permanent error such as a bad
     key): fall back to the PyPDF text for those pages and flag them.
  5. A permanent provider error short-circuits remaining chunks straight to
     the fallback, so a bad key does not burn time on every chunk.
"""

from __future__ import annotations

import asyncio
import time

from app.core.errors import LLMError, LLMOutputError, LLMPermanentError, LLMRetryableError
from app.core.logging import get_logger
from app.llm.policy import call_with_retries
from app.llm.registry import ProviderHandle
from app.models import PageResult, PageStatus
from app.parsers.base import ParseContext
from app.pdf.sandbox import run_sandboxed_async

log = get_logger(__name__)

Range = tuple[int, int]  # 0-based [start, end)
_SUSPICIOUS_EMPTY_CHARS = 200


def consecutive_runs(pages: list[int]) -> list[list[int]]:
    runs: list[list[int]] = []
    for p in sorted(pages):
        if runs and p == runs[-1][-1] + 1:
            runs[-1].append(p)
        else:
            runs.append([p])
    return runs


def plan_ranges(pages: list[int], max_pages: int) -> list[Range]:
    """1-based page numbers -> 0-based [start, end) ranges of <= max_pages."""
    ranges: list[Range] = []
    for run in consecutive_runs(pages):
        for i in range(0, len(run), max_pages):
            group = run[i:i + max_pages]
            ranges.append((group[0] - 1, group[-1]))
    return ranges


def _append_form_fields(markdown: str, fields: list[list[str]]) -> str:
    """AcroForm values are not part of the page content stream, so a model may not see them.
    Append any that are missing from the markdown."""
    missing = [(name, value) for name, value in fields if value and value not in markdown]
    if not missing:
        return markdown
    lines = "\n".join(f"- **{name}:** {value}" for name, value in missing)
    return f"{markdown}\n\n**Form fields**\n\n{lines}"


class ChunkProcessor:
    def __init__(self, ctx: ParseContext, handle: ProviderHandle, *, method: str,
                 no_text_failure_status: PageStatus = PageStatus.FAILED):
        self.ctx = ctx
        self.handle = handle
        self.method = method
        self.no_text_failure_status = no_text_failure_status
        self.results: dict[int, PageResult] = {}
        self.permanent_error: str | None = None
        self.calls = 0
        self.splits = 0
        self.fallbacks = 0
        self._done_pages = 0
        self._progress_lock = asyncio.Lock()

    # ── public ───────────────────────────────────────────────────────────────
    async def run(self, pages: list[int], progress_offset: int = 0) -> dict[int, PageResult]:
        if not pages:
            return {}
        self._progress_offset = progress_offset
        ranges = await self._size_ranges(plan_ranges(pages, max(1, self.ctx.settings.chunk_max_pages)))
        log.info("chunks_planned", job_id=self.ctx.job_id, provider=self.handle.provider.name,
                 pages=len(pages), chunks=len(ranges))
        semaphore = asyncio.Semaphore(max(1, self.ctx.settings.chunk_concurrency))

        async def worker(rng: Range, data: bytes) -> None:
            async with semaphore:
                await self._process(rng, data)

        try:
            async with asyncio.TaskGroup() as tg:  # a failure/cancel in one chunk cancels the siblings
                for rng, data in ranges:
                    tg.create_task(worker(rng, data))
        except BaseExceptionGroup as group:
            # Surface the first real error (e.g. JobCancelled) instead of an ExceptionGroup.
            first = group.exceptions[0]
            while isinstance(first, BaseExceptionGroup):
                first = first.exceptions[0]
            raise first from None

        self.ctx.stats.setdefault("llm", {})[self.handle.provider.name] = {
            "mode": self.handle.provider.mode, "model": self.handle.provider.model_id,
            "calls": self.calls, "chunk_splits": self.splits, "fallback_pages": self.fallbacks,
        }
        return self.results

    # ── sizing ───────────────────────────────────────────────────────────────
    async def _split(self, ranges: list[Range]) -> list[bytes]:
        return await run_sandboxed_async(
            "app.pdf.ops:split_pages", {"path": self.ctx.pdf_path, "ranges": ranges},
            timeout_s=self.ctx.settings.parse_timeout_s, mem_limit_mb=self.ctx.settings.parse_memory_limit_mb)

    async def _size_ranges(self, ranges: list[Range]) -> list[tuple[Range, bytes]]:
        """Split ranges until each chunk is under the byte limit (single pages are kept as-is)."""
        limit = self.ctx.settings.chunk_max_bytes
        pending = ranges
        sized: list[tuple[Range, bytes]] = []
        for _ in range(12):  # 2^12 halvings is far beyond any realistic page count
            if not pending:
                break
            blobs = await self._split(pending)
            next_round: list[Range] = []
            for rng, blob in zip(pending, blobs, strict=True):
                start, end = rng
                if len(blob) > limit and end - start > 1:
                    mid = (start + end) // 2
                    next_round += [(start, mid), (mid, end)]
                else:
                    sized.append((rng, blob))
            pending = next_round
        sized.sort(key=lambda item: item[0][0])
        return sized

    # ── processing ───────────────────────────────────────────────────────────
    async def _process(self, rng: Range, data: bytes) -> None:
        await self.ctx.check_cancel()
        start, end = rng
        count = end - start

        if self.permanent_error:
            await self._fallback_range(rng, self.permanent_error)
            return

        provider = self.handle.provider
        started = time.monotonic()
        try:
            self.calls += 1
            pages_md = await call_with_retries(
                lambda: provider.parse_pdf(data, count), settings=self.ctx.settings,
                provider=provider.name, op="parse_pdf", limiter=self.handle.limiter,
                timeout_s=self.handle.timeout_s)
            suspicious = [start + i + 1 for i, md in enumerate(pages_md)
                          if not md.strip() and self.ctx.page_info(start + i + 1)["char_count"] >= _SUSPICIOUS_EMPTY_CHARS]
            if suspicious and count > 1:
                raise LLMOutputError(f"model returned empty markdown for text pages {suspicious}",
                                     provider=provider.name)
        except LLMOutputError as exc:
            if count > 1:
                self.splits += 1
                mid = (start + end) // 2
                log.info("chunk_split", job_id=self.ctx.job_id, provider=provider.name,
                         pages=f"{start + 1}-{end}", reason=exc.message)
                left, right = await self._split([(start, mid), (mid, end)])
                await self._process((start, mid), left)
                await self._process((mid, end), right)
            else:
                await self._fallback_range(rng, f"unusable model output ({exc.message})")
            return
        except LLMPermanentError as exc:
            self.permanent_error = exc.message
            self.ctx.warn(f"{provider.name}: {exc.message}")
            log.error("llm_permanent_error", job_id=self.ctx.job_id, provider=provider.name, error=exc.message)
            await self._fallback_range(rng, exc.message)
            return
        except (LLMRetryableError, LLMError) as exc:
            await self._fallback_range(rng, f"{provider.name} unavailable after retries ({exc.message})")
            return

        for i, markdown in enumerate(pages_md):
            page = start + i + 1
            info = self.ctx.page_info(page)
            if not markdown.strip():
                if info["char_count"] >= _SUSPICIOUS_EMPTY_CHARS:
                    await self._fallback_range((page - 1, page), "model returned no text for this page",
                                               report=False)
                    continue
                note = "No content on this page."
                if info["kind"] == "image_only" and provider.mode == "mock":
                    note = (f"Scanned page with no text layer. The mock {provider.name} provider cannot OCR "
                            f"images; set a real API key to transcribe it.")
                self.results[page] = PageResult(page=page, content="", format="markdown", kind=info["kind"],
                                                status=PageStatus.EMPTY, method=self.method, note=note)
                continue
            markdown = _append_form_fields(markdown, info.get("form_fields") or [])
            self.results[page] = PageResult(page=page, content=markdown, format="markdown", kind=info["kind"],
                                            status=PageStatus.OK, method=self.method,
                                            char_count=len(markdown))
        log.debug("chunk_done", job_id=self.ctx.job_id, provider=provider.name, pages=f"{start + 1}-{end}",
                  latency_ms=int((time.monotonic() - started) * 1000))
        await self._advance(count)

    async def _fallback_range(self, rng: Range, reason: str, *, report: bool = True) -> None:
        start, end = rng
        reason = reason.rstrip(". ")  # provider messages often end in "."; the notes add their own
        for page in range(start + 1, end + 1):
            info = self.ctx.page_info(page)
            text = info.get("text") or ""
            self.fallbacks += 1
            if text and self.ctx.settings.fallback_to_pypdf:
                self.results[page] = PageResult(
                    page=page, content=text, format="text", kind=info["kind"], status=PageStatus.FALLBACK,
                    method="pypdf (fallback)", char_count=len(text),
                    note=f"{self.method} failed: {reason}. Showing PyPDF text instead.")
            else:
                self.results[page] = PageResult(
                    page=page, content="", format="text", kind=info["kind"], status=self.no_text_failure_status,
                    method=self.method, note=f"Could not extract this page: {reason}.")
        log.warning("pages_fallback", job_id=self.ctx.job_id, provider=self.handle.provider.name,
                    pages=f"{start + 1}-{end}", reason=reason[:300])
        if report:
            await self._advance(end - start)

    async def _advance(self, pages: int) -> None:
        async with self._progress_lock:
            self._done_pages += pages
            await self.ctx.report_progress(self._progress_offset + self._done_pages)
