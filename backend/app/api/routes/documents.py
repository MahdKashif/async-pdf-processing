"""POST /api/v1/documents - upload one or more PDFs for processing.

Each file is validated independently; valid files are accepted even if
others in the same request are rejected (partial accept). Validation:
  size / emptiness -> magic bytes -> duplicate in batch -> sandboxed inspection
  (opens, repairs, decrypts with the optional password, counts pages).
The password is used only here, to write a decrypted copy; it is never
stored or logged.
"""

from __future__ import annotations

import json
import re
import unicodedata
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, File, Form, Header, Request, UploadFile
from fastapi.responses import JSONResponse

from app.api.deps import AppState, get_state
from app.core.errors import (
    BadRequest,
    Conflict,
    PayloadTooLarge,
    TooManyRequests,
    UnsupportedMedia,
)
from app.core.logging import get_logger
from app.core.redis import Keys
from app.models import AcceptedFile, ErrorResponse, ParserName, RejectedFile, UploadResponse
from app.pdf.ops import PdfOpError
from app.pdf.sandbox import run_sandboxed_async
from app.services.storage import UploadTooLarge

router = APIRouter(tags=["documents"])
log = get_logger(__name__)

_FILENAME_BAD = re.compile(r"[\x00-\x1f\x7f/\\]+")
_IDEMPOTENCY_KEY = re.compile(r"^[A-Za-z0-9._:-]{8,128}$")


def sanitize_filename(raw: str | None) -> str:
    name = unicodedata.normalize("NFC", raw or "").replace("\\", "/").split("/")[-1]
    name = _FILENAME_BAD.sub("_", name).strip(" .") or "document.pdf"
    if len(name) > 200:
        stem, dot, ext = name.rpartition(".")
        name = (stem[:190] + dot + ext[:9]) if dot else name[:200]
    return name


def _status_for(code: str) -> int:
    return {"file_too_large": 413, "not_pdf": 415, "empty_file": 400}.get(code, 400)


@router.post(
    "/documents", status_code=202, response_model=UploadResponse,
    responses={400: {"model": ErrorResponse}, 413: {"model": ErrorResponse}, 415: {"model": ErrorResponse},
               429: {"model": ErrorResponse}, 503: {"model": ErrorResponse}, 507: {"model": ErrorResponse}},
    summary="Upload PDFs for asynchronous parsing and summarisation",
)
async def upload_documents(
    request: Request,
    files: Annotated[list[UploadFile], File(description="One or more PDF files")],
    parser: Annotated[str, Form(description="pypdf | gemini | openai")] = "pypdf",
    password: Annotated[str | None, Form(description="Password for encrypted PDFs (optional)")] = None,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    state: AppState = Depends(get_state),
) -> JSONResponse:
    s = state.settings

    # ── request-level validation ────────────────────────────────────────────
    try:
        parser_name = ParserName(parser.strip().lower())
    except ValueError:
        raise BadRequest(f"Unknown parser '{parser}'. Choose one of: {', '.join(p.value for p in ParserName)}.",
                         code="invalid_parser") from None
    if parser_name != ParserName.PYPDF and state.registry.modes().get(parser_name.value) == "disabled":
        raise BadRequest(f"The '{parser_name.value}' parser is disabled on this server.", code="parser_unavailable")

    files = [f for f in files if f is not None and (f.filename or f.size)]
    if not files:
        raise BadRequest("No files were uploaded. Send them as multipart field 'files'.", code="no_files")
    if len(files) > s.max_files_per_upload:
        raise BadRequest(f"Too many files: {len(files)} (maximum {s.max_files_per_upload} per upload).",
                         code="too_many_files")
    if password is not None and len(password) > 256:
        raise BadRequest("Password is too long.", code="invalid_password")

    idem_key = None
    if idempotency_key:
        if not _IDEMPOTENCY_KEY.match(idempotency_key):
            raise BadRequest("Idempotency-Key must be 8-128 characters of [A-Za-z0-9._:-].",
                             code="invalid_idempotency_key")
        idem_key = Keys.idempotency(idempotency_key)
        if not await state.redis.set(idem_key, "pending", nx=True, ex=300):
            previous = await state.redis.get(idem_key)
            if previous and previous != "pending":
                return JSONResponse(json.loads(previous), status_code=202, headers={"Idempotent-Replay": "true"})
            raise Conflict("A request with this Idempotency-Key is still being processed.",
                           code="idempotency_in_progress")

    try:
        depth = await state.queue.depth()
        if depth["backlog"] >= s.max_queue_depth:
            raise TooManyRequests("The processing queue is full; please retry in a minute.",
                                  code="queue_full", headers={"Retry-After": "60"})
        state.storage.check_free_space(incoming_bytes=sum((f.size or 0) for f in files))

        response = await _accept_files(state, files, parser_name, password)
    except BaseException:
        if idem_key:
            await state.redis.delete(idem_key)
        raise

    if not response.accepted:
        if idem_key:
            await state.redis.delete(idem_key)
        first = response.rejected[0]
        status = _status_for(first.code) if len(response.rejected) == 1 else 400
        exc_cls = {413: PayloadTooLarge, 415: UnsupportedMedia}.get(status, BadRequest)
        raise exc_cls(first.message if len(response.rejected) == 1 else "None of the uploaded files could be accepted.",
                      code=first.code if len(response.rejected) == 1 else "no_valid_files",
                      details=[r.model_dump() for r in response.rejected])

    body = response.model_dump(mode="json")
    if idem_key:
        await state.redis.set(idem_key, json.dumps(body), ex=s.idempotency_ttl_s)
    log.info("upload_accepted", batch_id=response.batch_id, parser=parser_name.value,
             accepted=len(response.accepted), rejected=len(response.rejected))
    return JSONResponse(body, status_code=202, headers={"Location": response.status_url})


async def _accept_files(state: AppState, files: list[UploadFile], parser: ParserName,
                        password: str | None) -> UploadResponse:
    batch_id = uuid.uuid4().hex
    accepted: list[AcceptedFile] = []
    rejected: list[RejectedFile] = []
    seen_hashes: set[str] = set()
    created: list[str] = []

    try:
        for upload in files:
            filename = sanitize_filename(upload.filename)
            result = await _accept_one(state, upload, filename, parser, password, batch_id, seen_hashes)
            if isinstance(result, RejectedFile):
                rejected.append(result)
                log.info("file_rejected", filename=filename, code=result.code)
            else:
                accepted.append(result)
                created.append(result.job_id)
    except BaseException:
        # Roll back anything already created so a failed request leaves no orphans.
        for job_id in created:
            await state.storage.remove(state.storage.path_for(job_id))
            try:
                await state.repo.delete(job_id, batch_id)
            except Exception:
                pass
        raise
    finally:
        for upload in files:
            try:
                await upload.close()
            except Exception:
                pass

    base = "/api/v1/batches/" + batch_id
    return UploadResponse(batch_id=batch_id, parser=parser, accepted=accepted, rejected=rejected,
                          status_url=base, events_url=base + "/events")


async def _accept_one(state: AppState, upload: UploadFile, filename: str, parser: ParserName,
                      password: str | None, batch_id: str, seen_hashes: set[str]) -> AcceptedFile | RejectedFile:
    s = state.settings
    tmp = state.storage.new_tmp_path()
    try:
        try:
            size, sha256, head = await state.storage.save_upload(upload, tmp, s.max_file_size_bytes)
        except UploadTooLarge:
            return RejectedFile(filename=filename, code="file_too_large",
                                message=f"File exceeds the {s.max_file_size_mb} MB limit.")
        if size == 0:
            return RejectedFile(filename=filename, code="empty_file", message="The file is empty.")
        if b"%PDF-" not in head:
            return RejectedFile(filename=filename, code="not_pdf",
                                message="The file is not a PDF (its content does not start with a PDF header).")
        if sha256 in seen_hashes:
            return RejectedFile(filename=filename, code="duplicate_in_batch",
                                message="The same file was included more than once in this upload.")
        seen_hashes.add(sha256)

        job_id = uuid.uuid4().hex
        final_path = state.storage.path_for(job_id)
        try:
            async with state.inspect_semaphore:
                info = await run_sandboxed_async(
                    "app.pdf.ops:inspect_and_normalize",
                    {"src": str(tmp), "dst": str(final_path), "password": password or None,
                     "max_pages": s.max_pages_per_file},
                    timeout_s=s.upload_inspect_timeout_s, mem_limit_mb=s.parse_memory_limit_mb)
        except PdfOpError as exc:
            await state.storage.remove(final_path)
            return RejectedFile(filename=filename, code=exc.code, message=exc.message)

        warnings = list(info.get("warnings") or [])
        await state.repo.create({
            "job_id": job_id, "batch_id": batch_id, "filename": filename, "parser": parser,
            "size_bytes": size, "page_count": info["page_count"], "sha256": sha256,
            "warnings": warnings, "upload_warnings": json.dumps(warnings),
        })
        await state.queue.enqueue(job_id)
        await state.repo.publish(job_id)
        return AcceptedFile(job_id=job_id, filename=filename, size_bytes=size,
                            page_count=info["page_count"], warnings=warnings)
    finally:
        await state.storage.remove(tmp)

