"""LLM provider interface.

Real providers (Gemini, OpenAI) and the local mock all implement the same two
operations, so swapping a mock for a real key changes nothing else.
"""

from __future__ import annotations

import json
import re
from abc import ABC, abstractmethod
from typing import Literal

from app.core.errors import LLMOutputError

SummaryKind = Literal["final", "partial", "combine"]


class LLMProvider(ABC):
    #: stable identifier, e.g. "gemini"
    name: str = ""
    #: "real" or "mock"
    mode: str = "real"
    #: shown in UI / logs, e.g. "gemini-3.1-flash-lite"
    model_id: str = ""

    @abstractmethod
    async def parse_pdf(self, pdf: bytes, page_count: int) -> list[str]:
        """Convert a (small) PDF into one markdown string per page.

        Must return exactly `page_count` items or raise LLMOutputError.
        """

    @abstractmethod
    async def summarize(self, text: str, *, kind: SummaryKind = "final") -> str:
        """Summarise text. `partial` = one section of a long document,
        `combine` = merge several partial summaries into the final one."""

    async def aclose(self) -> None:  # pragma: no cover - optional
        return None

    @property
    def label(self) -> str:
        return f"{self.model_id} ({self.mode})"


_FENCE = re.compile(r"^```(?:json)?\s*|\s*```$", re.MULTILINE)


def parse_pages_json(raw: str, expected: int, provider: str) -> list[str]:
    """Validate the structured parse output: {"pages":[{"page":1,"markdown":"..."}]}.

    Tolerates code fences and a bare list. Raises LLMOutputError if the page
    numbering does not exactly match what was sent, so the caller can split the
    chunk and retry instead of silently storing misaligned pages.
    """
    if not raw or not raw.strip():
        raise LLMOutputError("empty response", provider=provider)
    text = _FENCE.sub("", raw.strip())
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise LLMOutputError(f"response is not valid JSON ({exc.msg})", provider=provider) from exc

    items = data.get("pages") if isinstance(data, dict) else data
    if not isinstance(items, list):
        raise LLMOutputError("JSON has no 'pages' list", provider=provider)

    by_number: dict[int, str] = {}
    for i, item in enumerate(items, start=1):
        if isinstance(item, str):
            number, markdown = i, item
        elif isinstance(item, dict):
            try:
                number = int(item.get("page", i))
            except (TypeError, ValueError):
                number = i
            markdown = item.get("markdown") or item.get("content") or ""
        else:
            raise LLMOutputError("unexpected item in 'pages'", provider=provider)
        if not isinstance(markdown, str):
            markdown = str(markdown)
        if number in by_number:
            by_number[number] += "\n\n" + markdown  # model split one page in two
        else:
            by_number[number] = markdown

    if sorted(by_number) != list(range(1, expected + 1)):
        raise LLMOutputError(
            f"page mismatch: expected pages 1..{expected}, got {sorted(by_number)[:20]}", provider=provider)
    return [by_number[n].strip() for n in range(1, expected + 1)]
