"""PyPDF parser: local, fast, plain text.

Text comes from the sandboxed page analysis. Pages with no text layer
(scans) are optionally escalated to Gemini OCR (OCR_ESCALATION_ENABLED), so a
mixed digital/scanned document still yields content for every page.
"""

from __future__ import annotations

from app.models import PageKind, PageResult, PageStatus
from app.parsers.base import BaseParser, ParseContext
from app.parsers.chunking import ChunkProcessor


class PyPDFParser(BaseParser):
    name = "pypdf"
    output_format = "text"

    async def parse(self, ctx: ParseContext) -> list[PageResult]:
        results: dict[int, PageResult] = {}
        scanned: list[int] = []

        for info in ctx.analysis:
            page, text, kind = info["page"], info.get("text") or "", PageKind(info["kind"])
            if text:
                results[page] = PageResult(page=page, content=text, format="text", kind=kind,
                                           status=PageStatus.OK, method="pypdf", char_count=len(text))
            elif info.get("error"):
                results[page] = PageResult(page=page, kind=kind, status=PageStatus.FAILED, method="pypdf",
                                           note=f"Could not read this page ({info['error']}).")
            elif kind == PageKind.IMAGE_ONLY:
                scanned.append(page)
            else:
                results[page] = PageResult(page=page, kind=kind, status=PageStatus.EMPTY, method="pypdf",
                                           note="Blank page.")
        await ctx.report_progress(len(results))

        if scanned:
            handle = ctx.registry.get("gemini") if ctx.settings.ocr_escalation_enabled else None
            if handle is not None:
                processor = ChunkProcessor(ctx, handle, method=f"{handle.provider.model_id} OCR",
                                           no_text_failure_status=PageStatus.EMPTY)
                escalated = await processor.run(scanned, progress_offset=len(results))
                transcribed = 0
                for page, result in escalated.items():
                    if result.status == PageStatus.OK:
                        result.status = PageStatus.FALLBACK
                        result.note = "No text layer (scanned page): transcribed automatically with Gemini OCR."
                        transcribed += 1
                    results[page] = result
                if transcribed:
                    ctx.warn(f"{transcribed} of {len(scanned)} scanned page(s) had no text layer and were "
                             f"transcribed with Gemini OCR.")
                if transcribed < len(scanned):
                    hint = (" (Gemini is in mock mode and cannot OCR images; set GEMINI_API_KEY)"
                            if handle.provider.mode == "mock" else "")
                    ctx.warn(f"{len(scanned) - transcribed} scanned page(s) have no text layer and could not "
                             f"be transcribed{hint}.")
            else:
                for page in scanned:
                    results[page] = PageResult(
                        page=page, kind=PageKind.IMAGE_ONLY, status=PageStatus.EMPTY, method="pypdf",
                        note="No text layer (scanned image). Re-process with Gemini or GPT-5 Mini for OCR.")
                ctx.warn(f"{len(scanned)} page(s) are scanned images with no text layer; "
                         f"PyPDF cannot read them. Use Gemini or GPT-5 Mini for OCR.")
            await ctx.report_progress(len(results))

        return [results[i["page"]] for i in ctx.analysis]
