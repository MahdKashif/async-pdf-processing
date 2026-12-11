"""Document summarisation with map-reduce for long documents.

Short documents: one call. Long documents: summarise sections that fit the
input budget (split on page boundaries), then merge the section summaries;
repeat the merge if the combined summaries are themselves too long.
"""

from __future__ import annotations

import asyncio

from app.core.config import Settings
from app.core.logging import get_logger
from app.llm.policy import call_with_retries
from app.llm.registry import ProviderHandle
from app.models import PageResult, PageStatus

log = get_logger(__name__)

MIN_SUMMARY_CHARS = 40


class NothingToSummarize(Exception):
    pass


def build_document_text(pages: list[PageResult]) -> list[str]:
    """One text block per page that has content."""
    blocks = []
    for page in pages:
        if page.status in (PageStatus.OK, PageStatus.FALLBACK) and page.content.strip():
            blocks.append(f"--- Page {page.page} ---\n{page.content.strip()}")
    return blocks


def pack(blocks: list[str], max_chars: int) -> list[str]:
    """Greedily pack blocks into parts of <= max_chars (hard-splitting oversized blocks)."""
    parts: list[str] = []
    current: list[str] = []
    size = 0
    for block in blocks:
        while len(block) > max_chars:  # a single huge page
            if current:
                parts.append("\n\n".join(current))
                current, size = [], 0
            parts.append(block[:max_chars])
            block = block[max_chars:]
        if size + len(block) + 2 > max_chars and current:
            parts.append("\n\n".join(current))
            current, size = [], 0
        current.append(block)
        size += len(block) + 2
    if current:
        parts.append("\n\n".join(current))
    return parts


class Summarizer:
    def __init__(self, handle: ProviderHandle, settings: Settings, job_id: str = ""):
        self.handle = handle
        self.s = settings
        self.job_id = job_id
        self.calls = 0

    async def _call(self, text: str, kind: str) -> str:
        self.calls += 1
        provider = self.handle.provider
        return await call_with_retries(
            lambda: provider.summarize(text, kind=kind), settings=self.s, provider=provider.name,
            op=f"summarize:{kind}", limiter=self.handle.limiter, timeout_s=self.handle.timeout_s)

    async def summarize(self, pages: list[PageResult]) -> str:
        blocks = build_document_text(pages)
        total = sum(len(b) for b in blocks)
        if total < MIN_SUMMARY_CHARS:
            raise NothingToSummarize("The document contains no extractable text to summarise.")

        max_chars = max(2_000, self.s.summary_max_input_chars)
        if total <= max_chars:
            return await self._call("\n\n".join(blocks), "final")

        parts = pack(blocks, max_chars)
        log.info("summary_map_reduce", job_id=self.job_id, parts=len(parts), chars=total)
        semaphore = asyncio.Semaphore(max(1, self.s.chunk_concurrency))

        async def summarize_part(part: str) -> str:
            async with semaphore:
                return await self._call(part, "partial")

        partials = await asyncio.gather(*(summarize_part(p) for p in parts))
        for _ in range(5):  # merge level by level until it fits
            combined_blocks = [f"--- Section {i + 1} ---\n{s}" for i, s in enumerate(partials)]
            if sum(len(b) for b in combined_blocks) <= max_chars:
                return await self._call("\n\n".join(combined_blocks), "combine")
            groups = pack(combined_blocks, max_chars)
            partials = await asyncio.gather(*(summarize_part(g) for g in groups))
        return await self._call("\n\n".join(partials)[:max_chars], "combine")
