"""Test fixtures.

Integration tests run against a real, throwaway redis-server (Streams, Lua and
consumer-group semantics matter here, so no fakes). If `redis-server` is not
installed, those tests are skipped; set TEST_REDIS_URL to use an existing
instance instead (its selected DB is flushed between tests!).
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
import pytest_asyncio
import redis.asyncio as aioredis

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND / "scripts"))

from app.core.config import ProviderMode, Settings  # noqa: E402


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def redis_url():
    if os.environ.get("TEST_REDIS_URL"):
        yield os.environ["TEST_REDIS_URL"]
        return
    binary = shutil.which("redis-server")
    if not binary:
        pytest.skip("redis-server not installed (set TEST_REDIS_URL to use an existing Redis)")
    port = _free_port()
    proc = subprocess.Popen([binary, "--port", str(port), "--save", "", "--appendonly", "no"],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(50):
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.1)
    yield f"redis://127.0.0.1:{port}/0"
    proc.terminate()
    proc.wait(5)


@pytest.fixture(scope="session")
def samples(tmp_path_factory) -> Path:
    """Generate the edge-case PDFs once per session."""
    import make_samples

    out = tmp_path_factory.mktemp("samples")
    make_samples.OUT = out
    make_samples.main()
    return out


@pytest.fixture
def settings(tmp_path, redis_url) -> Settings:
    return Settings(
        _env_file=None,
        redis_url=redis_url,
        storage_dir=tmp_path / "uploads",
        log_format="console",
        log_level="WARNING",
        gemini_mode=ProviderMode.MOCK,
        openai_mode=ProviderMode.MOCK,
        gemini_api_key="",
        openai_api_key="",
        mock_latency_ms=0,
        mock_seed=1,
        llm_max_retries=1,
        llm_backoff_base_s=0.01,
        retry_base_delay_s=0.05,
        visibility_timeout_s=30,
        heartbeat_interval_s=5,
        parse_timeout_s=60,
        max_file_size_mb=2,
        max_files_per_upload=5,
    )


@pytest_asyncio.fixture
async def redis(settings):
    client = aioredis.from_url(settings.redis_url, decode_responses=True)
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()
