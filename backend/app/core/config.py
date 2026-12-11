"""Application configuration.

Every tunable lives here and is read from environment variables (or a `.env`
file). Nothing else in the codebase reads `os.environ` directly, so this file
is the single reference for what can be configured.
"""

from __future__ import annotations

import json
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Annotated

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


class ProviderMode(str, Enum):
    """How an LLM provider is wired up.

    auto     -> real client if an API key is present, otherwise the mock
    real     -> always the real client (startup fails loudly without a key)
    mock     -> always the deterministic local mock (no network)
    disabled -> provider is not offered at all
    """

    AUTO = "auto"
    REAL = "real"
    MOCK = "mock"
    DISABLED = "disabled"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    # ── General ──────────────────────────────────────────────────────────────
    app_name: str = "docproc"
    environment: str = "development"
    log_level: str = "INFO"
    log_format: str = Field("json", description="json | console")

    # ── Redis ────────────────────────────────────────────────────────────────
    redis_url: str = "redis://localhost:6379/0"
    redis_socket_timeout: float = 10.0
    redis_max_connections: int = 100

    stream_key: str = "docs:jobs"
    dlq_stream_key: str = "docs:jobs:dlq"
    delayed_key: str = "docs:jobs:delayed"
    consumer_group: str = "workers"
    stream_maxlen: int = 100_000

    # ── Storage ──────────────────────────────────────────────────────────────
    storage_dir: Path = Path("/data/uploads")
    min_free_disk_mb: int = 200

    # ── Upload limits ────────────────────────────────────────────────────────
    max_file_size_mb: int = 20
    max_files_per_upload: int = 10
    max_pages_per_file: int = 200
    upload_inspect_timeout_s: float = 20.0
    upload_inspect_concurrency: int = 4
    max_queue_depth: int = 500
    idempotency_ttl_s: int = 24 * 3600

    # ── Results ──────────────────────────────────────────────────────────────
    result_ttl_s: int = 24 * 3600

    # ── Worker ───────────────────────────────────────────────────────────────
    worker_concurrency: int = 2
    worker_block_ms: int = 5000
    visibility_timeout_s: int = 300
    heartbeat_interval_s: int = 30
    max_job_attempts: int = 3
    retry_base_delay_s: float = 5.0
    retry_max_delay_s: float = 300.0
    shutdown_grace_s: int = 45
    janitor_interval_s: int = 600

    # ── PDF sandbox ──────────────────────────────────────────────────────────
    parse_timeout_s: float = 120.0
    parse_memory_limit_mb: int = 1024
    min_text_chars_per_page: int = 20

    # ── Chunking (LLM parsers) ───────────────────────────────────────────────
    chunk_max_pages: int = 8
    chunk_max_bytes_mb: float = 15.0
    chunk_concurrency: int = 2
    inline_pdf_limit_mb: float = 18.0

    # ── Gemini ───────────────────────────────────────────────────────────────
    gemini_mode: ProviderMode = ProviderMode.AUTO
    gemini_api_key: str = ""
    gemini_model_id: str = "gemini-3.1-flash-lite"
    gemini_rpm: int = 15
    gemini_timeout_s: float = 120.0

    # ── OpenAI (GPT-5 Mini) ──────────────────────────────────────────────────
    openai_mode: ProviderMode = ProviderMode.AUTO
    openai_api_key: str = ""
    openai_model_id: str = "gpt-5-mini"
    openai_rpm: int = 30
    openai_timeout_s: float = 180.0

    # ── LLM call policy ──────────────────────────────────────────────────────
    llm_max_retries: int = 4
    llm_backoff_base_s: float = 2.0
    llm_backoff_max_s: float = 60.0

    # ── Summaries ────────────────────────────────────────────────────────────
    summary_max_input_chars: int = 120_000
    summary_target_words: str = "150-300"

    # ── Fallbacks ────────────────────────────────────────────────────────────
    ocr_escalation_enabled: bool = True
    fallback_to_pypdf: bool = True

    # ── Mock behaviour (used when a provider runs in mock mode) ─────────────
    mock_latency_ms: int = 400
    mock_failure_rate: float = 0.0
    mock_rate_limit_rate: float = 0.0
    mock_seed: int | None = None

    # ── HTTP ─────────────────────────────────────────────────────────────────
    # Comma-separated in the environment (NoDecode: not parsed as JSON).
    cors_origins: Annotated[list[str], NoDecode] = ["http://localhost:3000", "http://localhost:5173"]
    sse_heartbeat_s: int = 15

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _split_origins(cls, v: object) -> object:
        if isinstance(v, str):
            if v.strip().startswith("["):
                return json.loads(v)
            return [o.strip() for o in v.split(",") if o.strip()]
        return v

    @model_validator(mode="after")
    def _check_timeouts(self) -> "Settings":
        if self.visibility_timeout_s < self.heartbeat_interval_s * 3:
            raise ValueError("VISIBILITY_TIMEOUT_S must be at least 3x HEARTBEAT_INTERVAL_S")
        return self

    @field_validator("mock_failure_rate", "mock_rate_limit_rate")
    @classmethod
    def _rate_in_range(cls, v: float) -> float:
        if not 0.0 <= v <= 1.0:
            raise ValueError("must be between 0 and 1")
        return v

    # ── Derived values ───────────────────────────────────────────────────────
    @property
    def max_file_size_bytes(self) -> int:
        return self.max_file_size_mb * 1024 * 1024

    @property
    def chunk_max_bytes(self) -> int:
        return int(self.chunk_max_bytes_mb * 1024 * 1024)

    @property
    def inline_pdf_limit_bytes(self) -> int:
        return int(self.inline_pdf_limit_mb * 1024 * 1024)

    @property
    def max_request_bytes(self) -> int:
        # Body limit for the whole multipart request, with headroom for form overhead.
        return self.max_file_size_bytes * self.max_files_per_upload + 1024 * 1024


@lru_cache
def get_settings() -> Settings:
    return Settings()
