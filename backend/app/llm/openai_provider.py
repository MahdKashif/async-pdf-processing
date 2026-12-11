"""OpenAI GPT-5 Mini provider (Responses API with native PDF file input).

GPT-5 Mini reads PDFs as text + page images, so it handles scanned pages
(the "OCR" option). Structured output (JSON schema) keeps page alignment
verifiable, exactly like the Gemini provider.
"""

from __future__ import annotations

import base64

import openai
from openai import AsyncOpenAI

from app.core.config import Settings
from app.core.errors import LLMOutputError, LLMPermanentError, LLMRateLimitError, LLMRetryableError
from app.llm.base import LLMProvider, SummaryKind, parse_pages_json
from app.llm.prompts import PARSE_PROMPT, summary_prompt

_PAGES_FORMAT = {
    "type": "json_schema",
    "name": "pdf_pages",
    "strict": True,
    "schema": {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            "pages": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "properties": {"page": {"type": "integer"}, "markdown": {"type": "string"}},
                    "required": ["page", "markdown"],
                },
            }
        },
        "required": ["pages"],
    },
}


class OpenAIProvider(LLMProvider):
    name = "openai"
    mode = "real"

    def __init__(self, settings: Settings):
        if not settings.openai_api_key:
            raise ValueError("OPENAI_API_KEY is required for the real OpenAI provider")
        self.s = settings
        self.model_id = settings.openai_model_id.strip()
        # Retries are handled by our own policy (shared rate limiter + backoff).
        self.client = AsyncOpenAI(api_key=settings.openai_api_key, timeout=settings.openai_timeout_s,
                                  max_retries=0)

    async def parse_pdf(self, pdf: bytes, page_count: int) -> list[str]:
        data_url = "data:application/pdf;base64," + base64.b64encode(pdf).decode("ascii")
        text = await self._respond(
            [{"role": "user", "content": [
                {"type": "input_file", "filename": "chunk.pdf", "file_data": data_url},
                {"type": "input_text", "text": PARSE_PROMPT.format(page_count=page_count)},
            ]}],
            text_format=_PAGES_FORMAT,
            max_output_tokens=64_000,
        )
        return parse_pages_json(text, page_count, self.name)

    async def summarize(self, text: str, *, kind: SummaryKind = "final") -> str:
        out = await self._respond(
            [{"role": "user", "content": [
                {"type": "input_text", "text": summary_prompt(text, kind, self.s.summary_target_words)}]}],
            max_output_tokens=4_000,
        )
        if not out.strip():
            raise LLMOutputError("empty summary", provider=self.name)
        return out.strip()

    async def aclose(self) -> None:
        await self.client.close()

    async def _respond(self, input_items: list, *, text_format: dict | None = None,
                       max_output_tokens: int) -> str:
        kwargs: dict = {"model": self.model_id, "input": input_items, "max_output_tokens": max_output_tokens,
                        "reasoning": {"effort": "minimal"}}
        if text_format:
            kwargs["text"] = {"format": text_format}
        try:
            resp = await self.client.responses.create(**kwargs)
        except openai.APIError as exc:
            raise self._map_error(exc) from exc

        if getattr(resp, "status", None) == "incomplete":
            reason = getattr(getattr(resp, "incomplete_details", None), "reason", "unknown")
            raise LLMOutputError(f"response incomplete ({reason})", provider=self.name)
        if getattr(resp, "error", None):
            raise LLMOutputError(f"response error: {resp.error}", provider=self.name)
        return resp.output_text or ""

    def _map_error(self, exc: openai.APIError) -> Exception:
        msg = str(exc)[:500]
        if isinstance(exc, openai.RateLimitError):
            # Out of credits is also a 429, but waiting will not fix it: fail fast to the fallback.
            lowered = msg.lower()
            if (getattr(exc, "code", None) == "insufficient_quota" or "insufficient_quota" in lowered
                    or "no credits" in lowered or "billing" in lowered):
                return LLMPermanentError("OpenAI quota exhausted for this API key (no credits left; "
                                         "add billing credits).", provider=self.name)
            retry_after = None
            try:
                retry_after = float(exc.response.headers.get("retry-after", "")) if exc.response else None
            except (TypeError, ValueError):
                pass
            return LLMRateLimitError(f"rate limited: {msg}", provider=self.name, retry_after=retry_after)
        if isinstance(exc, (openai.APITimeoutError, openai.APIConnectionError, openai.InternalServerError)):
            return LLMRetryableError(f"{type(exc).__name__}: {msg}", provider=self.name)
        if isinstance(exc, (openai.AuthenticationError, openai.PermissionDeniedError)):
            return LLMPermanentError("OpenAI rejected the API key. Check OPENAI_API_KEY.", provider=self.name)
        if isinstance(exc, openai.NotFoundError):
            return LLMPermanentError(f"OpenAI model '{self.model_id}' not found.", provider=self.name)
        if isinstance(exc, openai.BadRequestError) and ("too large" in msg.lower() or "context" in msg.lower()):
            return LLMOutputError(f"input too large: {msg}", provider=self.name)
        status = getattr(exc, "status_code", 0) or 0
        if status >= 500:
            return LLMRetryableError(f"server error {status}", provider=self.name)
        return LLMPermanentError(f"OpenAI request failed: {msg}", provider=self.name)
