"""Builds LLM providers from configuration (real, mock, or disabled)."""

from __future__ import annotations

from dataclasses import dataclass

import redis.asyncio as aioredis

from app.core.config import ProviderMode, Settings
from app.core.logging import get_logger
from app.llm.base import LLMProvider
from app.llm.mock import MockProvider
from app.services.ratelimit import RateLimiter

log = get_logger(__name__)


def resolve_mode(mode: ProviderMode, api_key: str) -> str:
    if mode == ProviderMode.DISABLED:
        return "disabled"
    if mode == ProviderMode.MOCK:
        return "mock"
    if mode == ProviderMode.REAL:
        if not api_key:
            raise RuntimeError("Provider mode is 'real' but no API key is configured")
        return "real"
    return "real" if api_key else "mock"


@dataclass
class ProviderHandle:
    provider: LLMProvider
    limiter: RateLimiter | None  # None for mocks (they simulate their own limits)
    timeout_s: float


class ProviderRegistry:
    def __init__(self, settings: Settings, redis: aioredis.Redis | None = None):
        self.s = settings
        self.r = redis
        self._handles: dict[str, ProviderHandle] = {}

    def modes(self) -> dict[str, str]:
        return {
            "gemini": resolve_mode(self.s.gemini_mode, self.s.gemini_api_key),
            "openai": resolve_mode(self.s.openai_mode, self.s.openai_api_key),
        }

    def get(self, name: str) -> ProviderHandle | None:
        if name in self._handles:
            return self._handles[name]
        mode = self.modes().get(name, "disabled")
        if mode == "disabled":
            return None
        handle = self._build(name, mode)
        self._handles[name] = handle
        log.info("llm_provider_ready", provider=name, mode=mode, model=handle.provider.model_id)
        return handle

    def _build(self, name: str, mode: str) -> ProviderHandle:
        if name == "gemini":
            model, rpm, timeout = self.s.gemini_model_id, self.s.gemini_rpm, self.s.gemini_timeout_s
            if mode == "real":
                from app.llm.gemini import GeminiProvider
                provider: LLMProvider = GeminiProvider(self.s)
            else:
                provider = MockProvider("gemini", self.s, model)
        elif name == "openai":
            model, rpm, timeout = self.s.openai_model_id, self.s.openai_rpm, self.s.openai_timeout_s
            if mode == "real":
                from app.llm.openai_provider import OpenAIProvider
                provider = OpenAIProvider(self.s)
            else:
                provider = MockProvider("openai", self.s, model)
        else:
            raise ValueError(f"unknown provider {name}")
        limiter = RateLimiter(self.r, name, rpm) if (mode == "real" and self.r is not None) else None
        # Outer guard slightly above the SDK timeout, so a hung connection can never block forever.
        return ProviderHandle(provider=provider, limiter=limiter, timeout_s=timeout * 1.25 + 5)

    async def aclose(self) -> None:
        for handle in self._handles.values():
            try:
                await handle.provider.aclose()
            except Exception:
                pass
        self._handles.clear()
