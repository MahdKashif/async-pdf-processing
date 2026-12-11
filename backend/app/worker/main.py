"""Worker process entry point: `python -m app.worker.main`.

Runs WORKER_CONCURRENCY job slots plus three housekeeping loops:
  * promoter  - moves due retries from the delayed set back into the stream
  * janitor   - deletes files whose jobs have expired, and abandoned uploads
  * liveness  - heartbeat key/file used by /api/v1/stats and the Docker healthcheck
Scale horizontally with `docker compose up --scale worker=N`.
"""

from __future__ import annotations

import asyncio
import os
import signal
import socket
import time
from pathlib import Path

from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.core.redis import create_redis
from app.llm.registry import ProviderRegistry
from app.services.jobs import JobRepository
from app.services.queue import JobQueue
from app.services.storage import Storage
from app.worker.processor import JobProcessor

log = get_logger("worker")
HEARTBEAT_FILE = Path(os.environ.get("WORKER_HEARTBEAT_FILE", "/tmp/worker-heartbeat"))


class Worker:
    def __init__(self) -> None:
        self.s = get_settings()
        self.consumer = f"{socket.gethostname()}-{os.getpid()}"
        self.r = create_redis(self.s)
        self.queue = JobQueue(self.r, self.s)
        self.repo = JobRepository(self.r, self.s)
        self.storage = Storage(self.s)
        self.registry = ProviderRegistry(self.s, self.r)
        self.processor = JobProcessor(self.r, self.s, self.registry, self.repo, self.queue, self.storage,
                                      self.consumer)
        self.stopping = asyncio.Event()
        self._last_reclaim = 0.0
        self._busy = 0

    # ── lifecycle ────────────────────────────────────────────────────────────
    async def start(self) -> None:
        log.info("worker_starting", consumer=self.consumer, concurrency=self.s.worker_concurrency,
                 providers=self.registry.modes())
        await self._wait_for_redis()
        self.storage.ensure_dirs()
        await self.queue.ensure_group()
        await self._cleanup_stale_consumers()
        # Build providers eagerly so a misconfiguration (e.g. mode=real without key) fails at startup.
        for name in ("gemini", "openai"):
            self.registry.get(name)

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self._request_stop)
            except NotImplementedError:  # pragma: no cover - Windows
                pass

        slots = [asyncio.create_task(self._slot(i), name=f"slot-{i}") for i in range(self.s.worker_concurrency)]
        housekeeping = [asyncio.create_task(self._promoter(), name="promoter"),
                        asyncio.create_task(self._janitor(), name="janitor"),
                        asyncio.create_task(self._liveness(), name="liveness")]

        await self.stopping.wait()
        log.info("worker_draining", in_flight=self._busy, grace_s=self.s.shutdown_grace_s)
        _, pending = await asyncio.wait(slots, timeout=self.s.shutdown_grace_s)
        for task in pending:  # still mid-job after the grace period: interrupt (message stays pending)
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for task in housekeeping:
            task.cancel()
        await asyncio.gather(*housekeeping, return_exceptions=True)
        try:
            await self.r.delete(f"worker:{self.consumer}")
        except Exception:
            pass
        await self.registry.aclose()
        await self.r.aclose()
        log.info("worker_stopped")

    def _request_stop(self) -> None:
        if not self.stopping.is_set():
            log.info("shutdown_signal_received")
            self.stopping.set()

    async def _wait_for_redis(self) -> None:
        delay = 0.5
        while not self.stopping.is_set():
            try:
                await self.r.ping()
                return
            except (RedisConnectionError, RedisTimeoutError, OSError) as exc:
                log.warning("redis_unavailable_waiting", error=str(exc), retry_in_s=delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10)

    async def _cleanup_stale_consumers(self) -> None:
        """Remove consumers left behind by old containers (no pending messages, idle > 1h)."""
        try:
            for consumer in await self.r.xinfo_consumers(self.s.stream_key, self.s.consumer_group):
                if consumer["pending"] == 0 and consumer["idle"] > 3_600_000 and consumer["name"] != self.consumer:
                    await self.r.xgroup_delconsumer(self.s.stream_key, self.s.consumer_group, consumer["name"])
        except Exception as exc:
            log.debug("consumer_cleanup_skipped", error=str(exc))

    # ── job slots ────────────────────────────────────────────────────────────
    async def _next_messages(self) -> list[tuple[str, dict]]:
        now = time.monotonic()
        if now - self._last_reclaim > max(5.0, self.s.visibility_timeout_s / 4):
            self._last_reclaim = now
            reclaimed = await self.queue.reclaim_stale(self.consumer, count=1)
            if reclaimed:
                log.warning("reclaimed_stale_message", msg_id=reclaimed[0][0], job_id=reclaimed[0][1].get("job_id"))
                return reclaimed
        return await self.queue.read(self.consumer, count=1, block_ms=self.s.worker_block_ms)

    async def _slot(self, index: int) -> None:
        backoff = 0.5
        while not self.stopping.is_set():
            try:
                messages = await self._next_messages()
                backoff = 0.5
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("queue_read_failed", slot=index, error=str(exc), retry_in_s=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10)
                continue
            for msg_id, fields in messages:
                self._busy += 1
                try:
                    await self.processor.handle(msg_id, fields)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # Infrastructure failure while recording the outcome (e.g. Redis blip):
                    # the message stays pending and will be reclaimed after the visibility timeout.
                    log.error("message_handling_failed", msg_id=msg_id, error=str(exc), exc_info=True)
                finally:
                    self._busy -= 1

    # ── housekeeping ─────────────────────────────────────────────────────────
    async def _promoter(self) -> None:
        while True:
            try:
                moved = await self.queue.promote_due()
                if moved:
                    log.info("retries_promoted", count=moved)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.debug("promoter_error", error=str(exc))
            await asyncio.sleep(1)

    async def _janitor(self) -> None:
        while True:
            try:
                await asyncio.to_thread(self.storage.ensure_dirs)
                removed = 0
                for path in await asyncio.to_thread(self.storage.stale_files, 3600):
                    if path.parent == self.storage.tmp:
                        await self.storage.remove(path)  # abandoned partial upload
                        removed += 1
                        continue
                    job_id = path.name.split(".")[0]
                    if not await self.repo.exists(job_id):
                        await self.storage.remove(path)
                        removed += 1
                if removed:
                    log.info("janitor_removed_files", count=removed)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("janitor_error", error=str(exc))
            await asyncio.sleep(self.s.janitor_interval_s)

    async def _liveness(self) -> None:
        while True:
            try:
                HEARTBEAT_FILE.write_text(str(time.time()))
                await self.r.set(f"worker:{self.consumer}", str(self._busy), ex=30)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            await asyncio.sleep(10)


def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level, settings.log_format)
    try:
        import uvloop
        uvloop.run(Worker().start())
    except ImportError:
        asyncio.run(Worker().start())


if __name__ == "__main__":
    main()
