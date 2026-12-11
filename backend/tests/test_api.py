"""End-to-end tests: HTTP API + worker processor against a real Redis.

The worker runs in-process (JobProcessor.handle on each stream message) so the
tests are deterministic, but every Redis interaction is real.
"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest
import pytest_asyncio

from app.llm.registry import ProviderRegistry
from app.main import create_app
from app.worker.processor import JobProcessor

API = "/api/v1"


@pytest_asyncio.fixture
async def api(settings, redis):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test", timeout=60) as client:
            yield client, app.state.services


async def run_worker(state, settings, max_messages: int = 100) -> int:
    """Process queued messages until the stream is empty (promoting due retries)."""
    processor = JobProcessor(state.redis, settings, ProviderRegistry(settings, state.redis), state.repo,
                             state.queue, state.storage, "test-worker")
    handled = 0
    while handled < max_messages:
        await state.queue.promote_due()
        messages = await state.queue.read("test-worker", count=1, block_ms=50)
        if not messages:
            break
        for msg_id, fields in messages:
            await processor.handle(msg_id, fields)
            handled += 1
    return handled


def files_payload(samples, *names):
    return [("files", (name, (samples / name).read_bytes(), "application/pdf")) for name in names]


async def upload(client, samples, *names, parser="pypdf", **data):
    return await client.post(f"{API}/documents", data={"parser": parser, **data},
                             files=files_payload(samples, *names))


# ── meta ─────────────────────────────────────────────────────────────────────
async def test_health_and_parsers(api):
    client, _ = api
    assert (await client.get("/health/live")).json() == {"status": "ok"}
    ready = await client.get("/health/ready")
    assert ready.status_code == 200 and ready.json()["checks"] == {"redis": "ok", "storage": "ok"}
    parsers = {p["name"]: p for p in (await client.get(f"{API}/parsers")).json()}
    assert parsers["pypdf"]["mode"] == "builtin"
    assert parsers["gemini"]["mode"] == "mock" and parsers["openai"]["available"]


async def test_request_id_is_returned_and_propagated(api):
    client, _ = api
    r = await client.get(f"{API}/jobs/" + "0" * 32, headers={"X-Request-ID": "abc-123"})
    assert r.headers["x-request-id"] == "abc-123"
    assert r.json()["error"]["request_id"] == "abc-123"


# ── upload validation ────────────────────────────────────────────────────────
async def test_upload_requires_files(api):
    client, _ = api
    r = await client.post(f"{API}/documents", data={"parser": "pypdf"})
    assert r.status_code == 400 and r.json()["error"]["code"] == "validation_error"


async def test_upload_rejects_unknown_parser(api, samples):
    client, _ = api
    r = await upload(client, samples, "01_text_report.pdf", parser="tesseract")
    assert r.status_code == 400 and r.json()["error"]["code"] == "invalid_parser"


async def test_upload_rejects_too_many_files(api, samples):
    client, _ = api
    files = [("files", (f"f{i}.pdf", (samples / "01_text_report.pdf").read_bytes(), "application/pdf"))
             for i in range(6)]
    r = await client.post(f"{API}/documents", data={"parser": "pypdf"}, files=files)
    assert r.status_code == 400 and r.json()["error"]["code"] == "too_many_files"


@pytest.mark.parametrize("name, status, code", [
    ("09_not_really_a.pdf", 415, "not_pdf"),
    ("11_empty.pdf", 400, "empty_file"),
    ("10_truncated.pdf", 400, "pdf_unreadable"),
    ("06_password_secret.pdf", 400, "password_required"),
])
async def test_upload_single_invalid_file_gets_specific_status(api, samples, name, status, code):
    client, _ = api
    r = await upload(client, samples, name)
    assert r.status_code == status, r.text
    assert r.json()["error"]["code"] == code


async def test_upload_file_too_large(api):
    client, _ = api
    big = b"%PDF-1.4\n" + b"0" * (3 * 1024 * 1024)  # limit in tests is 2 MB
    r = await client.post(f"{API}/documents", data={"parser": "pypdf"},
                          files=[("files", ("big.pdf", big, "application/pdf"))])
    assert r.status_code == 413 and r.json()["error"]["code"] == "file_too_large"


async def test_request_body_limit_enforced_before_parsing(api):
    client, _ = api
    r = await client.post(f"{API}/documents", content=b"x" * 10,
                          headers={"content-type": "multipart/form-data; boundary=x",
                                   "content-length": str(50 * 1024 * 1024)})
    assert r.status_code == 413 and r.json()["error"]["code"] == "payload_too_large"


async def test_partial_accept_and_duplicates(api, samples):
    client, state = api
    files = files_payload(samples, "01_text_report.pdf", "09_not_really_a.pdf") + \
        [("files", ("copy.pdf", (samples / "01_text_report.pdf").read_bytes(), "application/pdf"))]
    r = await client.post(f"{API}/documents", data={"parser": "pypdf"}, files=files)
    assert r.status_code == 202
    body = r.json()
    assert [a["filename"] for a in body["accepted"]] == ["01_text_report.pdf"]
    assert {x["code"] for x in body["rejected"]} == {"not_pdf", "duplicate_in_batch"}
    assert r.headers["location"] == body["status_url"]


async def test_encrypted_pdf_with_password_is_accepted_and_decrypted(api, samples, settings):
    client, state = api
    r = await upload(client, samples, "06_password_secret.pdf", password="wrong")
    assert r.json()["error"]["code"] == "wrong_password"
    r = await upload(client, samples, "06_password_secret.pdf", password="secret")
    assert r.status_code == 202
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{r.json()['accepted'][0]['job_id']}")).json()
    assert job["status"] == "completed" and "Redis Streams" in job["pages"][0]["content"]
    raw = await state.redis.hgetall(f"job:{job['job_id']}")
    assert "password" not in raw and "secret" not in raw.values()  # the password is never stored


async def test_idempotency_key_replays_response(api, samples):
    client, _ = api
    headers = {"Idempotency-Key": "client-req-0001"}
    r1 = await client.post(f"{API}/documents", data={"parser": "pypdf"}, headers=headers,
                           files=files_payload(samples, "01_text_report.pdf"))
    r2 = await client.post(f"{API}/documents", data={"parser": "pypdf"}, headers=headers,
                           files=files_payload(samples, "01_text_report.pdf"))
    assert r1.status_code == r2.status_code == 202
    assert r1.json()["batch_id"] == r2.json()["batch_id"]
    assert r2.headers.get("idempotent-replay") == "true"


async def test_queue_full_returns_429(api, samples, settings):
    client, _ = api
    settings.max_queue_depth = 1
    assert (await upload(client, samples, "01_text_report.pdf")).status_code == 202
    r = await upload(client, samples, "05_filled_form.pdf")
    assert r.status_code == 429 and r.headers["retry-after"] == "60"


# ── processing end to end ────────────────────────────────────────────────────
async def test_pypdf_pipeline_end_to_end(api, samples, settings):
    client, state = api
    r = await upload(client, samples, "01_text_report.pdf", "03_mixed_text_scan_blank.pdf", "05_filled_form.pdf")
    body = r.json()
    batch = (await client.get(body["status_url"])).json()
    assert batch["done"] is False and batch["counts"] == {"queued": 3}

    assert await run_worker(state, settings) == 3
    batch = (await client.get(body["status_url"])).json()
    assert batch["done"] is True and batch["counts"] == {"completed": 3}
    jobs = {j["filename"]: j for j in batch["jobs"]}
    assert jobs["01_text_report.pdf"]["summary_status"] == "ok" and jobs["01_text_report.pdf"]["summary"]

    mixed = (await client.get(f"{API}/jobs/{jobs['03_mixed_text_scan_blank.pdf']['job_id']}")).json()
    assert [p["kind"] for p in mixed["pages"]] == ["text", "image_only", "blank", "text"]
    assert [p["status"] for p in mixed["pages"]] == ["ok", "empty", "empty", "ok"]
    assert any("scanned" in w for w in mixed["warnings"])

    form = (await client.get(f"{API}/jobs/{jobs['05_filled_form.pdf']['job_id']}")).json()
    assert "Ada Lovelace" in form["pages"][0]["content"]


async def test_gemini_pipeline_chunks_long_document(api, samples, settings):
    client, state = api
    settings.chunk_max_pages = 8
    r = await upload(client, samples, "04_long_60_pages.pdf", parser="gemini")
    job_id = r.json()["accepted"][0]["job_id"]
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed" and job["pages_done"] == 60
    assert job["stats"]["llm"]["gemini"]["calls"] == 8
    assert job["pages"][0]["format"] == "markdown" and job["pages"][0]["content"].startswith("## Chapter 1")

    page = (await client.get(f"{API}/jobs/{job_id}/pages", params={"offset": 58, "limit": 10})).json()
    assert [p["page"] for p in page["pages"]] == [59, 60] and page["page_count"] == 60

    md = await client.get(f"{API}/jobs/{job_id}/download", params={"format": "md"})
    assert md.status_code == 200 and "## Page 60" in md.text
    assert 'filename="04_long_60_pages.md"' in md.headers["content-disposition"]
    js = (await client.get(f"{API}/jobs/{job_id}/download", params={"format": "json"})).json()
    assert len(js["pages"]) == 60


async def test_llm_outage_falls_back_and_summary_failure_is_isolated(api, samples, settings):
    client, state = api
    settings.mock_failure_rate = 1.0
    settings.llm_max_retries = 0
    r = await upload(client, samples, "01_text_report.pdf", parser="gemini")
    job_id = r.json()["accepted"][0]["job_id"]
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed"
    assert {p["status"] for p in job["pages"]} == {"fallback"}
    assert job["summary_status"] == "failed" and job["summary_error"]

    # Provider recovers: re-run just the summary.
    settings.mock_failure_rate = 0.0
    assert (await client.post(f"{API}/jobs/{job_id}/summary/retry")).status_code == 200
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed" and job["summary_status"] == "ok" and job["summary"]
    assert not any("summary could not be generated" in w for w in job["warnings"])


async def test_batch_not_done_while_summary_rerun_is_queued(api, samples, settings):
    client, state = api
    r = await upload(client, samples, "01_text_report.pdf")
    batch_id, job_id = r.json()["batch_id"], r.json()["accepted"][0]["job_id"]
    await run_worker(state, settings)
    assert (await client.get(f"{API}/batches/{batch_id}")).json()["done"] is True

    assert (await client.post(f"{API}/jobs/{job_id}/summary/retry")).status_code == 200
    # Status is still "completed" until a worker picks the message up; clients must keep listening.
    assert (await client.get(f"{API}/batches/{batch_id}")).json()["done"] is False
    await run_worker(state, settings)
    assert (await client.get(f"{API}/batches/{batch_id}")).json()["done"] is True


async def test_summary_rerun_crash_is_recorded_not_looped(api, samples, settings, monkeypatch):
    client, state = api
    r = await upload(client, samples, "01_text_report.pdf")
    job_id = r.json()["accepted"][0]["job_id"]
    await run_worker(state, settings)

    async def boom(*args, **kwargs):
        raise RuntimeError("storage exploded")

    monkeypatch.setattr(JobProcessor, "_summarize", boom)
    assert (await client.post(f"{API}/jobs/{job_id}/summary/retry")).status_code == 200
    assert await run_worker(state, settings) == 1
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed" and job["summary_status"] == "failed"
    assert "storage exploded" in job["summary_error"]
    assert (await state.queue.depth())["pending"] == 0  # acknowledged, will not be redelivered


async def test_scanned_only_document_skips_summary(api, samples, settings):
    client, state = api
    r = await upload(client, samples, "02_scanned_invoice.pdf", parser="gemini")
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{r.json()['accepted'][0]['job_id']}")).json()
    assert job["status"] == "completed" and job["summary_status"] == "skipped"
    assert "mock" in job["pages"][0]["note"]


# ── lifecycle operations ─────────────────────────────────────────────────────
async def test_cancel_queued_job(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    r = await client.post(f"{API}/jobs/{job_id}/cancel")
    assert r.status_code == 200 and r.json()["status"] == "cancelled"
    await run_worker(state, settings)  # worker sees the flag and just acknowledges
    assert (await client.get(f"{API}/jobs/{job_id}")).json()["status"] == "cancelled"
    assert (await state.queue.depth())["pending"] == 0
    assert (await client.post(f"{API}/jobs/{job_id}/cancel")).status_code == 409


async def test_retry_with_different_parser(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    assert (await client.post(f"{API}/jobs/{job_id}/retry")).status_code == 409  # still queued
    await run_worker(state, settings)
    r = await client.post(f"{API}/jobs/{job_id}/retry", json={"parser": "openai"})
    assert r.status_code == 200 and r.json()["status"] == "queued" and r.json()["parser"] == "openai"
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed" and job["pages"][0]["method"] == "gpt-5-mini"
    bad = await client.post(f"{API}/jobs/{job_id}/retry", json={"parser": "nope"})
    assert bad.status_code == 400


async def test_delete_job_then_410_and_unknown_404(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    await run_worker(state, settings)
    assert state.storage.path_for(job_id).exists()
    assert (await client.delete(f"{API}/jobs/{job_id}")).status_code == 204
    assert not state.storage.path_for(job_id).exists()
    r = await client.get(f"{API}/jobs/{job_id}")
    assert r.status_code == 410 and r.json()["error"]["code"] == "job_expired"
    assert (await client.get(f"{API}/jobs/{'f' * 32}")).status_code == 404
    assert (await client.get(f"{API}/jobs/not-a-valid-id")).status_code == 404
    assert (await client.get(f"{API}/batches/{'f' * 32}")).status_code == 404


async def test_job_deleted_while_queued_is_skipped_by_worker(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    await client.delete(f"{API}/jobs/{job_id}")
    assert await run_worker(state, settings) == 1
    assert not await state.repo.exists(job_id)  # not resurrected by worker writes
    assert (await state.queue.depth())["pending"] == 0


# ── worker failure semantics ─────────────────────────────────────────────────
async def test_missing_file_fails_permanently(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    state.storage.path_for(job_id).unlink()
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "failed" and job["error"]["code"] == "file_missing"


async def test_transient_failures_retry_then_dead_letter(api, samples, settings, monkeypatch):
    client, state = api
    settings.max_job_attempts = 2

    class Exploding:
        async def parse(self, ctx):
            raise RuntimeError("worker-level boom")

    monkeypatch.setattr("app.worker.processor.get_parser", lambda name: Exploding())
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]

    await run_worker(state, settings, max_messages=1)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "retrying" and job["attempts"] == 1 and "boom" in job["error"]["message"]
    assert (await state.queue.depth())["delayed"] == 1

    await asyncio.sleep(0.2)  # backoff (retry_base_delay_s=0.05)
    await run_worker(state, settings)
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "dead" and job["error"]["code"] == "retries_exhausted"
    depth = await state.queue.depth()
    assert depth["dlq"] == 1 and depth["pending"] == 0 and depth["delayed"] == 0


async def test_duplicate_delivery_is_processed_once(api, samples, settings):
    client, state = api
    job_id = (await upload(client, samples, "01_text_report.pdf")).json()["accepted"][0]["job_id"]
    await state.queue.enqueue(job_id)  # simulate a duplicate message
    assert await run_worker(state, settings) == 2
    job = (await client.get(f"{API}/jobs/{job_id}")).json()
    assert job["status"] == "completed" and job["attempts"] == 1
    assert (await state.queue.depth())["pending"] == 0


# ── live updates ─────────────────────────────────────────────────────────────
async def test_sse_stream_sends_snapshot_and_done(api, samples, settings):
    client, state = api
    batch_id = (await upload(client, samples, "01_text_report.pdf")).json()["batch_id"]
    await run_worker(state, settings)
    r = await client.get(f"{API}/batches/{batch_id}/events")
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/event-stream")
    events = [block for block in r.text.split("\n\n") if block.startswith("event:")]
    assert events[0].startswith("event: snapshot") and events[-1].startswith("event: done")
    snapshot = json.loads(events[0].split("data: ", 1)[1])
    assert snapshot["done"] and snapshot["jobs"][0]["summary"]


async def test_stats_endpoint(api, samples, settings):
    client, state = api
    await upload(client, samples, "01_text_report.pdf")
    stats = (await client.get(f"{API}/stats")).json()
    assert stats["queue"]["backlog"] == 1 and stats["providers"] == {"gemini": "mock", "openai": "mock"}
