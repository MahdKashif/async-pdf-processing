"""Job repository: the job hash, its pages and summary, and batch membership.

All writes refresh the TTL, so results live `result_ttl_s` after the last
activity. Every status change is also published as an event.
"""

from __future__ import annotations

import json
import time
from typing import Any

import redis.asyncio as aioredis

from app.core.config import Settings
from app.core.redis import Keys
from app.models import (
    BatchView,
    ErrorBody,
    JobStatus,
    JobView,
    PageResult,
    ParserName,
    SummaryStatus,
)
from app.services import events

_JSON_FIELDS = {"warnings", "stats"}
_INT_FIELDS = {"size_bytes", "page_count", "pages_done", "attempts"}
_FLOAT_FIELDS = {"created_at", "updated_at", "started_at", "finished_at"}


def _encode(fields: dict[str, Any]) -> dict[str, str]:
    out = {}
    for key, value in fields.items():
        if value is None:
            continue
        if key in _JSON_FIELDS:
            out[key] = json.dumps(value)
        elif hasattr(value, "value"):  # enums
            out[key] = str(value.value)
        else:
            out[key] = str(value)
    return out


def _decode(raw: dict[str, str]) -> dict[str, Any]:
    out: dict[str, Any] = dict(raw)
    for key in _JSON_FIELDS:
        if key in out:
            try:
                out[key] = json.loads(out[key])
            except (TypeError, ValueError):
                out[key] = [] if key == "warnings" else {}
    for key in _INT_FIELDS:
        if key in out:
            out[key] = int(float(out[key]))
    for key in _FLOAT_FIELDS:
        if key in out and out[key] != "":
            out[key] = float(out[key])
    return out


_UPDATE_LUA = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local n = tonumber(ARGV[2])
for i = 0, n - 1 do
  redis.call('HSET', KEYS[1], ARGV[3 + i * 2], ARGV[4 + i * 2])
end
for i = 3 + n * 2, #ARGV do
  redis.call('HDEL', KEYS[1], ARGV[i])
end
redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1]))
return 1
"""


class JobRepository:
    def __init__(self, redis: aioredis.Redis, settings: Settings):
        self.r = redis
        self.s = settings
        self._update_script = redis.register_script(_UPDATE_LUA)

    @property
    def ttl(self) -> int:
        return self.s.result_ttl_s

    # ── create / read ────────────────────────────────────────────────────────
    async def create(self, job: dict[str, Any]) -> None:
        now = time.time()
        job = {"status": JobStatus.QUEUED, "attempts": 0, "pages_done": 0,
               "summary_status": SummaryStatus.PENDING, "warnings": [], "stats": {},
               "created_at": now, "updated_at": now, **job}
        pipe = self.r.pipeline(transaction=True)
        pipe.hset(Keys.job(job["job_id"]), mapping=_encode(job))
        pipe.expire(Keys.job(job["job_id"]), self.ttl)
        pipe.sadd(Keys.batch(job["batch_id"]), job["job_id"])
        pipe.expire(Keys.batch(job["batch_id"]), self.ttl)
        # Tombstones outlive the data so an expired ID answers 410 Gone instead of 404.
        pipe.set(f"seen:job:{job['job_id']}", "1", ex=self.ttl * 7)
        pipe.set(f"seen:batch:{job['batch_id']}", "1", ex=self.ttl * 7)
        await pipe.execute()

    async def was_seen(self, kind: str, ident: str) -> bool:
        return bool(await self.r.exists(f"seen:{kind}:{ident}"))

    async def get(self, job_id: str) -> dict[str, Any] | None:
        raw = await self.r.hgetall(Keys.job(job_id))
        return _decode(raw) if raw else None

    async def exists(self, job_id: str) -> bool:
        return bool(await self.r.exists(Keys.job(job_id)))

    async def batch_job_ids(self, batch_id: str) -> list[str]:
        return sorted(await self.r.smembers(Keys.batch(batch_id)))

    # ── updates ──────────────────────────────────────────────────────────────
    async def update(self, job_id: str, **fields: Any) -> bool:
        """Update fields of an *existing* job (never resurrects a deleted one).

        Fields set to None are removed. Returns False if the job no longer exists.
        """
        fields["updated_at"] = time.time()
        encoded = _encode(fields)
        nulls = [k for k, v in fields.items() if v is None]
        args: list[Any] = [self.ttl, len(encoded)]
        for k, v in encoded.items():
            args += [k, v]
        args += nulls
        return bool(await self._update_script(keys=[Keys.job(job_id)], args=args))

    async def set_status(self, job_id: str, status: JobStatus, *, publish: bool = True, **fields: Any) -> None:
        if status.is_terminal:
            fields.setdefault("finished_at", time.time())
        if not await self.update(job_id, status=status, **fields):
            return  # job was deleted meanwhile
        if status.is_terminal:
            try:
                await self.r.hincrby(Keys.STATS_PREFIX + "status", status.value, 1)
            except Exception:
                pass
        if publish:
            await self.publish(job_id)

    async def publish(self, job_id: str, extra: dict[str, Any] | None = None) -> None:
        job = await self.get(job_id)
        if not job:
            return
        view = self.to_view(job)
        payload = {"type": "job", "job": view.model_dump(mode="json", exclude={"pages"})}
        if extra:
            payload.update(extra)
        await events.publish(self.r, job["batch_id"], payload)

    async def incr_attempts(self, job_id: str) -> int:
        attempts = await self.r.hincrby(Keys.job(job_id), "attempts", 1)
        return int(attempts)

    async def add_warning(self, job_id: str, warning: str) -> None:
        job = await self.get(job_id)
        if not job:
            return
        warnings = list(job.get("warnings") or [])
        if warning not in warnings:
            warnings.append(warning)
            await self.update(job_id, warnings=warnings)

    # ── locking (prevents two workers processing the same job) ──────────────
    async def acquire_lock(self, job_id: str, owner: str, ttl_s: int) -> bool:
        return bool(await self.r.set(Keys.job_lock(job_id), owner, nx=True, ex=ttl_s))

    async def refresh_lock(self, job_id: str, owner: str, ttl_s: int) -> bool:
        script = ("if redis.call('GET', KEYS[1]) == ARGV[1] then "
                  "return redis.call('EXPIRE', KEYS[1], ARGV[2]) else return 0 end")
        return bool(await self.r.eval(script, 1, Keys.job_lock(job_id), owner, ttl_s))

    async def release_lock(self, job_id: str, owner: str) -> None:
        script = ("if redis.call('GET', KEYS[1]) == ARGV[1] then "
                  "return redis.call('DEL', KEYS[1]) else return 0 end")
        await self.r.eval(script, 1, Keys.job_lock(job_id), owner)

    # ── results ──────────────────────────────────────────────────────────────
    async def save_pages(self, job_id: str, pages: list[PageResult]) -> None:
        if pages and not await self.exists(job_id):
            return
        key = Keys.job_pages(job_id)
        pipe = self.r.pipeline(transaction=True)
        pipe.delete(key)
        if pages:
            pipe.hset(key, mapping={str(p.page): p.model_dump_json() for p in pages})
            pipe.expire(key, self.ttl)
        await pipe.execute()

    async def get_pages(self, job_id: str, offset: int = 0, limit: int | None = None,
                        page_count: int | None = None) -> list[PageResult]:
        key = Keys.job_pages(job_id)
        if page_count is None:
            page_count = int(await self.r.hlen(key))
        end = page_count if limit is None else min(page_count, offset + limit)
        numbers = [str(n) for n in range(offset + 1, end + 1)]
        if not numbers:
            return []
        raws = await self.r.hmget(key, numbers)
        return [PageResult.model_validate_json(raw) for raw in raws if raw]

    async def save_summary(self, job_id: str, summary: str) -> None:
        if not await self.exists(job_id):
            return
        await self.r.set(Keys.job_summary(job_id), summary, ex=self.ttl)

    async def get_summary(self, job_id: str) -> str | None:
        return await self.r.get(Keys.job_summary(job_id))

    async def delete(self, job_id: str, batch_id: str | None = None) -> None:
        pipe = self.r.pipeline(transaction=True)
        pipe.delete(Keys.job(job_id), Keys.job_pages(job_id), Keys.job_summary(job_id), Keys.job_lock(job_id))
        if batch_id:
            pipe.srem(Keys.batch(batch_id), job_id)
        await pipe.execute()

    async def has_results(self, job_id: str) -> bool:
        return bool(await self.r.exists(Keys.job_pages(job_id)))

    # ── views ────────────────────────────────────────────────────────────────
    @staticmethod
    def to_view(job: dict[str, Any], *, summary: str | None = None,
                pages: list[PageResult] | None = None) -> JobView:
        error = None
        if job.get("error_code"):
            error = ErrorBody(code=job["error_code"], message=job.get("error_message", ""))
        return JobView(
            job_id=job["job_id"],
            batch_id=job["batch_id"],
            filename=job.get("filename", ""),
            parser=ParserName(job.get("parser", "pypdf")),
            status=JobStatus(job.get("status", "queued")),
            size_bytes=job.get("size_bytes", 0),
            page_count=job.get("page_count", 0),
            pages_done=job.get("pages_done", 0),
            attempts=job.get("attempts", 0),
            created_at=job.get("created_at", 0.0),
            updated_at=job.get("updated_at", 0.0),
            started_at=job.get("started_at"),
            finished_at=job.get("finished_at"),
            error=error,
            warnings=job.get("warnings") or [],
            summary_status=SummaryStatus(job.get("summary_status", "pending")),
            summary=summary,
            summary_error=job.get("summary_error"),
            stats=job.get("stats") or {},
            pages=pages,
        )

    async def batch_view(self, batch_id: str, *, include_results: bool = True) -> BatchView | None:
        job_ids = await self.batch_job_ids(batch_id)
        if not job_ids:
            return None
        jobs: list[JobView] = []
        for job_id in job_ids:
            job = await self.get(job_id)
            if not job:
                continue
            summary = await self.get_summary(job_id) if include_results else None
            jobs.append(self.to_view(job, summary=summary))
        jobs.sort(key=lambda j: (j.created_at, j.filename))
        counts: dict[str, int] = {}
        for j in jobs:
            counts[j.status.value] = counts.get(j.status.value, 0) + 1
        # A completed job whose summary is being re-run is not done yet: clients keep listening.
        done = bool(jobs) and all(
            j.status.is_terminal and not (j.status in (JobStatus.COMPLETED, JobStatus.PARTIAL)
                                          and j.summary_status == SummaryStatus.PENDING)
            for j in jobs)
        return BatchView(batch_id=batch_id, total=len(jobs), counts=counts, done=done, jobs=jobs)
