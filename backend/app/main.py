"""FastAPI application factory: `uvicorn app.main:app`."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.deps import AppState
from app.api.errors import install_error_handlers
from app.api.middleware import RequestContextMiddleware
from app.api.routes import batches, documents, jobs, meta
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging, get_logger
from app.core.redis import create_redis
from app.llm.registry import ProviderRegistry
from app.services.jobs import JobRepository
from app.services.queue import JobQueue
from app.services.storage import Storage

log = get_logger("api")


def create_app(settings: Settings | None = None) -> FastAPI:
    s = settings or get_settings()
    configure_logging(s.log_level, s.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        redis = create_redis(s)
        storage = Storage(s)
        storage.ensure_dirs()
        queue = JobQueue(redis, s)
        registry = ProviderRegistry(s, redis)
        registry.modes()  # validates provider configuration (e.g. mode=real without a key) at startup
        try:
            await queue.ensure_group()
        except Exception as exc:  # Redis may still be starting; readiness reports it, requests get 503
            log.warning("startup_redis_unavailable", error=str(exc))
        app.state.services = AppState(
            settings=s, redis=redis, repo=JobRepository(redis, s), queue=queue, storage=storage,
            registry=registry, inspect_semaphore=asyncio.Semaphore(max(1, s.upload_inspect_concurrency)))
        log.info("api_started", providers=registry.modes(), max_file_mb=s.max_file_size_mb,
                 max_files=s.max_files_per_upload)
        yield
        await registry.aclose()
        await redis.aclose()
        log.info("api_stopped")

    app = FastAPI(
        title="Async PDF Processing API",
        version="1.0.0",
        description="Upload PDFs, parse them with PyPDF, Gemini or GPT-5 Mini, and get per-page Markdown "
                    "plus a summary. Processing is asynchronous via Redis Streams.",
        lifespan=lifespan,
    )
    install_error_handlers(app)
    app.add_middleware(CORSMiddleware, allow_origins=s.cors_origins, allow_credentials=False,
                       allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
                       allow_headers=["*"], expose_headers=["X-Request-ID", "Location", "Retry-After"])
    app.add_middleware(RequestContextMiddleware, max_body_bytes=s.max_request_bytes)

    api_prefix = "/api/v1"
    app.include_router(documents.router, prefix=api_prefix)
    app.include_router(jobs.router, prefix=api_prefix)
    app.include_router(batches.router, prefix=api_prefix)
    app.include_router(meta.router, prefix=api_prefix)
    app.include_router(meta.health_router)
    return app


app = create_app()
