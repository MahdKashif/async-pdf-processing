"""LLM parser (Gemini Flash Lite or GPT-5 Mini) -> Markdown per page."""

from __future__ import annotations

from app.core.errors import PermanentProcessingError
from app.models import PageKind, PageResult, PageStatus
from app.parsers.base import BaseParser, ParseContext
from app.parsers.chunking import ChunkProcessor


class LLMParser(BaseParser):
    output_format = "markdown"

    def __init__(self, provider_name: str):
        self.name = provider_name

    async def parse(self, ctx: ParseContext) -> list[PageResult]:
        handle = ctx.registry.get(self.name)
        if handle is None:
            raise PermanentProcessingError(f"The '{self.name}' parser is not enabled on this server.",
                                           code="parser_unavailable")

        results: dict[int, PageResult] = {}
        to_send: list[int] = []
        for info in ctx.analysis:
            if info["kind"] == PageKind.BLANK.value and not info.get("error"):
                # No text and no images: nothing for a model to read, save the API call.
                results[info["page"]] = PageResult(page=info["page"], kind=PageKind.BLANK, format="markdown",
                                                   status=PageStatus.EMPTY, method="skipped",
                                                   note="Blank page.")
            else:
                to_send.append(info["page"])
        await ctx.report_progress(len(results))

        if handle.provider.mode == "mock":
            ctx.warn(f"{self.name} is running in mock mode (no API key configured); "
                     f"markdown is generated locally from the PDF text layer.")

        processor = ChunkProcessor(ctx, handle, method=handle.provider.model_id)
        results.update(await processor.run(to_send, progress_offset=len(results)))

        fallback = sum(1 for r in results.values() if r.status == PageStatus.FALLBACK)
        if fallback:
            ctx.warn(f"{fallback} page(s) could not be converted by {handle.provider.model_id} "
                     f"and show PyPDF text instead.")
        return [results[i["page"]] for i in ctx.analysis]
