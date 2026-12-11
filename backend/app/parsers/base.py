"""Parser interface and shared context."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from app.core.config import Settings
from app.llm.registry import ProviderRegistry
from app.models import PageResult


@dataclass
class ParseContext:
    job_id: str
    pdf_path: str
    #: per-page analysis from the sandbox: page, text, char_count, image_count, kind, error
    analysis: list[dict[str, Any]]
    settings: Settings
    registry: ProviderRegistry
    check_cancel: Callable[[], Awaitable[None]]
    report_progress: Callable[[int], Awaitable[None]]
    warnings: list[str] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def page_info(self, page: int) -> dict[str, Any]:
        return self.analysis[page - 1]

    def warn(self, message: str) -> None:
        if message not in self.warnings:
            self.warnings.append(message)


class BaseParser(ABC):
    name: str = ""
    output_format: str = "text"

    @abstractmethod
    async def parse(self, ctx: ParseContext) -> list[PageResult]:
        """Return exactly one PageResult per page, in order."""
