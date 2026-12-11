"""Error taxonomy.

`AppError` subclasses are raised by the API layer and rendered as a uniform
JSON envelope: {"error": {"code", "message", "request_id", "details"}}.

The `*ProcessingError` family is used by the worker to decide what happens to a
job: permanent errors fail it immediately, retryable ones are re-queued with
backoff until `max_job_attempts` is exhausted.
"""

from __future__ import annotations

from typing import Any


# ── API errors ───────────────────────────────────────────────────────────────
class AppError(Exception):
    status_code = 500
    code = "internal_error"

    def __init__(self, message: str, *, code: str | None = None, details: Any = None,
                 status_code: int | None = None, headers: dict[str, str] | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        if status_code:
            self.status_code = status_code
        self.details = details
        self.headers = headers or {}


class BadRequest(AppError):
    status_code = 400
    code = "bad_request"


class NotFound(AppError):
    status_code = 404
    code = "not_found"


class Conflict(AppError):
    status_code = 409
    code = "conflict"


class Gone(AppError):
    status_code = 410
    code = "gone"


class PayloadTooLarge(AppError):
    status_code = 413
    code = "payload_too_large"


class UnsupportedMedia(AppError):
    status_code = 415
    code = "unsupported_media_type"


class TooManyRequests(AppError):
    status_code = 429
    code = "too_many_requests"


class InsufficientStorage(AppError):
    status_code = 507
    code = "insufficient_storage"


class ServiceUnavailable(AppError):
    status_code = 503
    code = "service_unavailable"


# ── Processing errors (worker) ───────────────────────────────────────────────
class ProcessingError(Exception):
    """Base class for errors raised while processing a job."""

    retryable = False
    code = "processing_error"

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code


class PermanentProcessingError(ProcessingError):
    """The job can never succeed (bad file, unsupported content, ...)."""

    retryable = False


class RetryableProcessingError(ProcessingError):
    """Transient failure; the job may succeed if tried again later."""

    retryable = True
    code = "transient_error"


class JobCancelled(Exception):
    """Raised inside the pipeline when a cancellation request is observed."""


# ── LLM errors ───────────────────────────────────────────────────────────────
class LLMError(Exception):
    def __init__(self, message: str, *, provider: str = "", retry_after: float | None = None):
        super().__init__(message)
        self.message = message
        self.provider = provider
        self.retry_after = retry_after


class LLMRetryableError(LLMError):
    """Rate limit, timeout, 5xx — retry the same request after a delay."""


class LLMRateLimitError(LLMRetryableError):
    """HTTP 429 / quota per minute."""


class LLMPermanentError(LLMError):
    """Auth failure, invalid request, quota exhausted for the day — do not retry."""


class LLMOutputError(LLMError):
    """The call succeeded but the output is unusable (bad JSON, truncated,
    wrong page count, safety block). Retrying with a smaller input helps."""
