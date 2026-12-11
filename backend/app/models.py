"""Domain models and API schemas."""

from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class ParserName(str, Enum):
    PYPDF = "pypdf"
    GEMINI = "gemini"
    OPENAI = "openai"


class JobStatus(str, Enum):
    QUEUED = "queued"
    PARSING = "parsing"
    SUMMARIZING = "summarizing"
    RETRYING = "retrying"        # failed transiently, waiting for its next attempt
    COMPLETED = "completed"      # everything succeeded (possibly with fallbacks, see warnings)
    PARTIAL = "partial"          # finished, but some pages could not be extracted at all
    FAILED = "failed"            # permanent error, will not be retried
    DEAD = "dead"                # retries exhausted, moved to the dead-letter stream
    CANCELLED = "cancelled"

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_STATUSES


TERMINAL_STATUSES = {JobStatus.COMPLETED, JobStatus.PARTIAL, JobStatus.FAILED,
                     JobStatus.DEAD, JobStatus.CANCELLED}


class PageKind(str, Enum):
    TEXT = "text"              # has an extractable text layer
    IMAGE_ONLY = "image_only"  # no/little text but contains images (scanned)
    BLANK = "blank"            # nothing on it


class PageStatus(str, Enum):
    OK = "ok"
    FALLBACK = "fallback"      # produced by a fallback method, not the chosen parser
    EMPTY = "empty"            # processed fine, but no content (blank page / no text layer)
    FAILED = "failed"          # could not be extracted by any method


class SummaryStatus(str, Enum):
    PENDING = "pending"
    OK = "ok"
    SKIPPED = "skipped"        # nothing to summarise
    FAILED = "failed"


class PageResult(BaseModel):
    page: int                                  # 1-based
    content: str = ""
    format: str = "text"                       # "text" | "markdown"
    kind: PageKind = PageKind.TEXT
    status: PageStatus = PageStatus.OK
    method: str = ""                           # which parser actually produced this page
    char_count: int = 0
    note: str | None = None


# ── API schemas ──────────────────────────────────────────────────────────────
class ErrorBody(BaseModel):
    code: str
    message: str
    request_id: str | None = None
    details: Any = None


class ErrorResponse(BaseModel):
    error: ErrorBody


class AcceptedFile(BaseModel):
    job_id: str
    filename: str
    size_bytes: int
    page_count: int
    status: JobStatus = JobStatus.QUEUED
    warnings: list[str] = Field(default_factory=list)


class RejectedFile(BaseModel):
    filename: str
    code: str
    message: str


class UploadResponse(BaseModel):
    batch_id: str
    parser: ParserName
    accepted: list[AcceptedFile]
    rejected: list[RejectedFile]
    status_url: str
    events_url: str


class JobView(BaseModel):
    job_id: str
    batch_id: str
    filename: str
    parser: ParserName
    status: JobStatus
    size_bytes: int = 0
    page_count: int = 0
    pages_done: int = 0
    attempts: int = 0
    created_at: float
    updated_at: float
    started_at: float | None = None
    finished_at: float | None = None
    error: ErrorBody | None = None
    warnings: list[str] = Field(default_factory=list)
    summary_status: SummaryStatus = SummaryStatus.PENDING
    summary: str | None = None
    summary_error: str | None = None
    stats: dict[str, Any] = Field(default_factory=dict)
    pages: list[PageResult] | None = None


class BatchView(BaseModel):
    batch_id: str
    total: int
    counts: dict[str, int]
    done: bool
    jobs: list[JobView]


class PagesView(BaseModel):
    job_id: str
    page_count: int
    offset: int
    limit: int
    pages: list[PageResult]


class ParserInfo(BaseModel):
    name: ParserName
    label: str
    available: bool
    mode: str                  # real | mock | builtin | disabled
    output_format: str
    description: str
