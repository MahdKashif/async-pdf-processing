"""Shared application state for request handlers."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

import redis.asyncio as aioredis
from fastapi import Request

from app.core.config import Settings
from app.llm.registry import ProviderRegistry
from app.services.jobs import JobRepository
from app.services.queue import JobQueue
from app.services.storage import Storage


@dataclass
class AppState:
    settings: Settings
    redis: aioredis.Redis
    repo: JobRepository
    queue: JobQueue
    storage: Storage
    registry: ProviderRegistry
    inspect_semaphore: asyncio.Semaphore


def get_state(request: Request) -> AppState:
    return request.app.state.services
