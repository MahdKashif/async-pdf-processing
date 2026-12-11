"""Offline tests for the real Gemini / OpenAI providers.

The SDK network calls are stubbed, so these verify request handling,
response parsing and error mapping without API keys.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import openai
import pytest
from google.genai import errors as genai_errors
from google.genai import types

from app.core.config import ProviderMode
from app.core.errors import LLMOutputError, LLMPermanentError, LLMRateLimitError, LLMRetryableError
from app.llm.gemini import GeminiProvider
from app.llm.openai_provider import OpenAIProvider
from app.llm.registry import ProviderRegistry, resolve_mode

PAGES_JSON = json.dumps({"pages": [{"page": 1, "markdown": "# One"}, {"page": 2, "markdown": "Two"}]})


# ── mode resolution ──────────────────────────────────────────────────────────
def test_resolve_mode():
    assert resolve_mode(ProviderMode.AUTO, "") == "mock"
    assert resolve_mode(ProviderMode.AUTO, "key") == "real"
    assert resolve_mode(ProviderMode.MOCK, "key") == "mock"
    assert resolve_mode(ProviderMode.DISABLED, "key") == "disabled"
    with pytest.raises(RuntimeError):
        resolve_mode(ProviderMode.REAL, "")


def test_registry_builds_real_providers_when_keys_present(settings):
    settings.gemini_mode = ProviderMode.AUTO
    settings.gemini_api_key = "test-key"
    settings.openai_mode = ProviderMode.DISABLED
    registry = ProviderRegistry(settings)
    assert isinstance(registry.get("gemini").provider, GeminiProvider)
    assert registry.get("openai") is None


# ── Gemini ───────────────────────────────────────────────────────────────────
def _gemini(settings, responder):
    settings.gemini_api_key = "test-key"
    provider = GeminiProvider(settings)

    async def generate_content(*, model, contents, config):
        return await responder(model=model, contents=contents, config=config)

    provider.client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate_content)))
    return provider


def _response(text: str, finish=types.FinishReason.STOP) -> types.GenerateContentResponse:
    return types.GenerateContentResponse(candidates=[types.Candidate(
        content=types.Content(parts=[types.Part(text=text)], role="model"), finish_reason=finish)])


async def test_gemini_parse_sends_pdf_inline_with_json_schema(settings):
    seen = {}

    async def responder(model, contents, config):
        seen.update(model=model, contents=contents, config=config)
        return _response(PAGES_JSON)

    pages = await _gemini(settings, responder).parse_pdf(b"%PDF-1.4 tiny", 2)
    assert pages == ["# One", "Two"]
    assert seen["model"] == "gemini-3.1-flash-lite"
    assert seen["contents"][0].inline_data.mime_type == "application/pdf"
    assert seen["config"].response_mime_type == "application/json"


@pytest.mark.parametrize("finish, expected", [
    (types.FinishReason.MAX_TOKENS, "truncated"),
    (types.FinishReason.SAFETY, "SAFETY"),
])
async def test_gemini_unusable_output_raises_output_error(settings, finish, expected):
    async def responder(**_):
        return _response("{}", finish)

    with pytest.raises(LLMOutputError, match=expected):
        await _gemini(settings, responder).parse_pdf(b"%PDF", 2)


async def test_gemini_wrong_page_count_raises_output_error(settings):
    async def responder(**_):
        return _response(PAGES_JSON)

    with pytest.raises(LLMOutputError, match="page mismatch"):
        await _gemini(settings, responder).parse_pdf(b"%PDF", 3)


@pytest.mark.parametrize("error, expected_type", [
    (genai_errors.ClientError(429, {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "details": [
        {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "37s"}]}}), LLMRateLimitError),
    (genai_errors.ServerError(503, {"error": {"code": 503, "status": "UNAVAILABLE"}}), LLMRetryableError),
    (genai_errors.ClientError(403, {"error": {"code": 403, "status": "PERMISSION_DENIED"}}), LLMPermanentError),
    (genai_errors.ClientError(404, {"error": {"code": 404, "status": "NOT_FOUND"}}), LLMPermanentError),
    (genai_errors.ClientError(400, {"error": {"code": 400, "message": "Request payload size exceeds the limit"}}),
     LLMOutputError),
    (httpx.ReadTimeout("slow"), LLMRetryableError),
])
async def test_gemini_error_mapping(settings, error, expected_type):
    async def responder(**_):
        raise error

    with pytest.raises(expected_type) as exc:
        await _gemini(settings, responder).parse_pdf(b"%PDF", 2)
    if expected_type is LLMRateLimitError:
        assert exc.value.retry_after == 37.0


async def test_gemini_summarize(settings):
    async def responder(model, contents, config):
        assert "<document>" in contents[0]
        return _response("**Title**\n\nSummary text.")

    assert (await _gemini(settings, responder).summarize("doc text")).startswith("**Title**")


# ── OpenAI ───────────────────────────────────────────────────────────────────
def _openai(settings, responder):
    settings.openai_api_key = "sk-test"
    provider = OpenAIProvider(settings)

    async def create(**kwargs):
        return await responder(**kwargs)

    provider.client = SimpleNamespace(responses=SimpleNamespace(create=create), close=lambda: None)
    return provider


def _http_error(cls, status: int, body: dict | None = None, headers: dict | None = None):
    request = httpx.Request("POST", "https://api.openai.com/v1/responses")
    response = httpx.Response(status, request=request, json=body or {}, headers=headers or {})
    return cls(message=json.dumps(body or {}), response=response, body=body)


async def test_openai_parse_sends_pdf_as_input_file(settings):
    seen = {}

    async def responder(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace(status="completed", output_text=PAGES_JSON, error=None)

    assert await _openai(settings, responder).parse_pdf(b"%PDF-1.4", 2) == ["# One", "Two"]
    content = seen["input"][0]["content"]
    assert content[0]["type"] == "input_file" and content[0]["file_data"].startswith("data:application/pdf;base64,")
    assert seen["text"]["format"]["type"] == "json_schema" and seen["model"] == "gpt-5-mini"


async def test_openai_incomplete_response_is_output_error(settings):
    async def responder(**_):
        return SimpleNamespace(status="incomplete", incomplete_details=SimpleNamespace(reason="max_output_tokens"),
                               output_text="", error=None)

    with pytest.raises(LLMOutputError, match="max_output_tokens"):
        await _openai(settings, responder).parse_pdf(b"%PDF", 2)


@pytest.mark.parametrize("factory, expected_type", [
    (lambda: _http_error(openai.RateLimitError, 429, {"error": {"code": "rate_limit_exceeded"}},
                         {"retry-after": "12"}), LLMRateLimitError),
    (lambda: _http_error(openai.RateLimitError, 429, {"error": {"code": "insufficient_quota"}}), LLMPermanentError),
    # Plain-text variant seen live: no error code, only the billing message.
    (lambda: openai.RateLimitError(
        message="Error code: 429 - You have no credits remaining. Add credits to continue using the API at "
                "https://platform.openai.com/settings/organization/billing/.",
        response=httpx.Response(429, request=httpx.Request("POST", "https://api.openai.com/v1/responses")),
        body=None), LLMPermanentError),
    (lambda: _http_error(openai.AuthenticationError, 401), LLMPermanentError),
    (lambda: _http_error(openai.InternalServerError, 500), LLMRetryableError),
    (lambda: openai.APITimeoutError(request=httpx.Request("POST", "https://x")), LLMRetryableError),
])
async def test_openai_error_mapping(settings, factory, expected_type):
    async def responder(**_):
        raise factory()

    with pytest.raises(expected_type) as exc:
        await _openai(settings, responder).parse_pdf(b"%PDF", 2)
    if expected_type is LLMRateLimitError:
        assert exc.value.retry_after == 12.0
