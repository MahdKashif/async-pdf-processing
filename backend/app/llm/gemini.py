"""Google Gemini provider (google-genai SDK).

Parsing sends the PDF chunk natively (Gemini reads PDFs, including scanned
pages) and asks for structured JSON so page alignment can be verified.
Chunks above the inline-request limit go through the Files API instead.
"""

from __future__ import annotations

import asyncio
import io
import re

import httpx
from google import genai
from google.genai import errors as genai_errors
from google.genai import types

from app.core.config import Settings
from app.core.errors import LLMOutputError, LLMPermanentError, LLMRateLimitError, LLMRetryableError
from app.core.logging import get_logger
from app.llm.base import LLMProvider, SummaryKind, parse_pages_json
from app.llm.prompts import PARSE_PROMPT, summary_prompt

log = get_logger(__name__)

_RETRY_DELAY = re.compile(r"retryDelay['\"]?\s*[:=]\s*['\"]?(\d+(?:\.\d+)?)s")

_PAGES_SCHEMA = {
    "type": "object",
    "properties": {
        "pages": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {"page": {"type": "integer"}, "markdown": {"type": "string"}},
                "required": ["page", "markdown"],
            },
        }
    },
    "required": ["pages"],
}

_BLOCKING_FINISH = {"SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII", "OTHER", "LANGUAGE"}


class GeminiProvider(LLMProvider):
    name = "gemini"
    mode = "real"

    def __init__(self, settings: Settings):
        if not settings.gemini_api_key:
            raise ValueError("GEMINI_API_KEY is required for the real Gemini provider")
        self.s = settings
        self.model_id = settings.gemini_model_id.strip()
        self.client = genai.Client(
            api_key=settings.gemini_api_key,
            http_options=types.HttpOptions(timeout=int(settings.gemini_timeout_s * 1000)),
        )

    # ── public API ───────────────────────────────────────────────────────────
    async def parse_pdf(self, pdf: bytes, page_count: int) -> list[str]:
        uploaded = None
        try:
            if len(pdf) > self.s.inline_pdf_limit_bytes:
                uploaded = await self._upload(pdf)
                part: types.Part | types.File = uploaded
            else:
                part = types.Part.from_bytes(data=pdf, mime_type="application/pdf")
            config = types.GenerateContentConfig(
                temperature=0,
                response_mime_type="application/json",
                response_json_schema=_PAGES_SCHEMA,
                max_output_tokens=65_536,
            )
            text = await self._generate([part, PARSE_PROMPT.format(page_count=page_count)], config)
            return parse_pages_json(text, page_count, self.name)
        finally:
            if uploaded is not None and uploaded.name:
                try:
                    await self.client.aio.files.delete(name=uploaded.name)
                except Exception as exc:  # cleanup is best-effort; files auto-expire after 48h
                    log.debug("gemini_file_delete_failed", error=str(exc))

    async def summarize(self, text: str, *, kind: SummaryKind = "final") -> str:
        config = types.GenerateContentConfig(temperature=0.2, max_output_tokens=2048)
        result = await self._generate([summary_prompt(text, kind, self.s.summary_target_words)], config)
        if not result.strip():
            raise LLMOutputError("empty summary", provider=self.name)
        return result.strip()

    # ── internals ────────────────────────────────────────────────────────────
    async def _upload(self, pdf: bytes) -> types.File:
        try:
            file = await self.client.aio.files.upload(
                file=io.BytesIO(pdf), config=types.UploadFileConfig(mime_type="application/pdf"))
            # Large files are processed asynchronously by the Files API.
            for _ in range(30):
                state = str(getattr(file.state, "name", file.state) or "")
                if state in ("", "ACTIVE", "STATE_UNSPECIFIED"):
                    return file
                if state == "FAILED":
                    raise LLMOutputError("Gemini could not process the uploaded file", provider=self.name)
                await asyncio.sleep(2)
                file = await self.client.aio.files.get(name=file.name)
            raise LLMRetryableError("Gemini file processing timed out", provider=self.name)
        except (genai_errors.APIError, httpx.HTTPError) as exc:
            raise self._map_error(exc) from exc

    async def _generate(self, contents: list, config: types.GenerateContentConfig) -> str:
        try:
            resp = await self.client.aio.models.generate_content(
                model=self.model_id, contents=contents, config=config)
        except (genai_errors.APIError, httpx.HTTPError) as exc:
            raise self._map_error(exc) from exc

        feedback = getattr(resp, "prompt_feedback", None)
        if feedback is not None and getattr(feedback, "block_reason", None):
            raise LLMOutputError(f"request blocked: {feedback.block_reason}", provider=self.name)
        if not resp.candidates:
            raise LLMOutputError("no candidates returned", provider=self.name)
        finish = str(getattr(resp.candidates[0].finish_reason, "name", resp.candidates[0].finish_reason) or "")
        if finish == "MAX_TOKENS":
            raise LLMOutputError("output truncated (MAX_TOKENS)", provider=self.name)
        if finish in _BLOCKING_FINISH:
            raise LLMOutputError(f"generation stopped: {finish}", provider=self.name)
        try:
            return resp.text or ""
        except ValueError as exc:
            raise LLMOutputError(f"no text in response ({exc})", provider=self.name) from exc

    def _map_error(self, exc: Exception) -> Exception:
        if isinstance(exc, httpx.TimeoutException):
            return LLMRetryableError("request timed out", provider=self.name)
        if isinstance(exc, httpx.HTTPError):
            return LLMRetryableError(f"network error: {type(exc).__name__}", provider=self.name)

        code = getattr(exc, "code", None) or 0
        message = str(exc)[:500]
        if code == 429:
            match = _RETRY_DELAY.search(message)
            retry_after = float(match.group(1)) if match else None
            return LLMRateLimitError(f"rate limited: {message}", provider=self.name, retry_after=retry_after)
        if code in (408, 499) or code >= 500 or isinstance(exc, genai_errors.ServerError):
            return LLMRetryableError(f"server error {code}: {message}", provider=self.name)
        if code in (401, 403):
            return LLMPermanentError(f"Gemini rejected the API key ({code}). Check GEMINI_API_KEY.",
                                     provider=self.name)
        if code == 404:
            return LLMPermanentError(f"Gemini model '{self.model_id}' was not found. Check GEMINI_MODEL_ID.",
                                     provider=self.name)
        if code == 400 and ("too large" in message.lower() or "exceeds" in message.lower()):
            # Input too big for one request: the caller will split the chunk.
            return LLMOutputError(f"input too large: {message}", provider=self.name)
        return LLMPermanentError(f"Gemini request failed ({code}): {message}", provider=self.name)
