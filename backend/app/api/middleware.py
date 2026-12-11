"""ASGI middleware: request IDs, access logging, request body size limit.

Pure ASGI (not BaseHTTPMiddleware) so it never buffers streaming responses
such as SSE.
"""

from __future__ import annotations

import json
import re
import time
import uuid

import structlog
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.core.logging import get_logger

log = get_logger("http")
_VALID_REQUEST_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class RequestContextMiddleware:
    def __init__(self, app: ASGIApp, max_body_bytes: int):
        self.app = app
        self.max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}
        incoming = headers.get("x-request-id", "")
        request_id = incoming if _VALID_REQUEST_ID.match(incoming) else uuid.uuid4().hex[:16]
        scope.setdefault("state", {})["request_id"] = request_id
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(request_id=request_id)

        started = time.monotonic()
        status = {"code": 500}
        path, method = scope.get("path", ""), scope.get("method", "")

        async def send_wrapper(message: Message) -> None:
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
                message.setdefault("headers", [])
                message["headers"].append((b"x-request-id", request_id.encode()))
            await send(message)

        content_length = headers.get("content-length")
        if content_length and content_length.isdigit() and int(content_length) > self.max_body_bytes:
            body = json.dumps({"error": {
                "code": "payload_too_large",
                "message": f"Request body exceeds {self.max_body_bytes // (1024 * 1024)} MB.",
                "request_id": request_id}}).encode()
            await send_wrapper({"type": "http.response.start", "status": 413,
                                "headers": [(b"content-type", b"application/json"),
                                            (b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": body})
            log.warning("request_rejected_too_large", method=method, path=path, content_length=content_length)
            return

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            if not path.startswith("/health"):
                log.info("http_request", method=method, path=path, status=status["code"],
                         duration_ms=int((time.monotonic() - started) * 1000),
                         client=(scope.get("client") or ("", 0))[0])
            structlog.contextvars.clear_contextvars()
