# Async PDF Processing

Upload one or more PDFs, choose a parser, and get back the text of every page (Markdown where the parser supports it) plus a summary of each file. Processing is asynchronous: the API queues work on **Redis Streams**, a pool of workers does the parsing, and the browser receives live progress over **Server-Sent Events**.

| Parser | Output | Runs | Notes |
|---|---|---|---|
| **PyPDF** | plain text | locally, no API key | Scanned pages are automatically escalated to Gemini OCR (configurable) |
| **Google Gemini** (`gemini-3.1-flash-lite`) | Markdown | Gemini API | Reads scanned pages (OCR), tables, headings |
| **GPT-5 Mini** | Markdown | OpenAI API | Optional OCR parser |

Summaries are always written by Gemini.

> **Mock mode.** Without API keys, the Gemini and GPT-5 Mini parsers run against a deterministic local mock. It uses the same code paths, retry policy and fallbacks as the real clients, so the whole system works out of the box. Add a key to `.env` and that provider switches to the real API: no code changes. See [Switching from mocks to real APIs](#switching-from-mocks-to-real-apis).

---

## Quick start

```bash
cp .env.example .env          # optional: add GEMINI_API_KEY / OPENAI_API_KEY
docker compose up --build
```

- UI: <http://localhost:3000>
- API docs (OpenAPI): <http://localhost:8000/docs>
- curl walkthrough: `./scripts/demo.sh`
- Postman: import `docs/postman_collection.json`

Sample PDFs covering the edge cases are in [`samples/`](samples/) (regenerate with `make samples`). For real-world documents, try any public PDF, for example arXiv papers such as <https://arxiv.org/pdf/1706.03762>.

Scale workers horizontally at any time:

```bash
docker compose up -d --scale worker=4
```

---

## Architecture

> **More detail:**
> - [docs/DIAGRAMS.md](docs/DIAGRAMS.md): 18 diagrams covering deployment, use cases, queue topology, every fallback chain, crash recovery, logging and architectural decisions.
> - [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): the written design document.

```mermaid
flowchart LR
    UI["React UI<br/>(nginx)"] -->|"POST /documents<br/>GET /jobs, /batches"| API["FastAPI"]
    UI -. "SSE /batches/{id}/events" .-> API
    API -->|"validated PDF"| VOL[("Shared volume<br/>/data/uploads")]
    API -->|"XADD job"| R[("Redis 7<br/>Streams, results,<br/>Pub/Sub")]
    R -->|"XREADGROUP"| W["Workers ×N"]
    W --> VOL
    W -->|"parse"| P1["PyPDF<br/>(sandboxed)"]
    W -->|"parse / OCR"| P2["Gemini"]
    W -->|"parse / OCR"| P3["GPT-5 Mini"]
    W -->|"summary"| P2
    W -->|"results + events"| R
```

The API never parses anything itself: it validates the upload, stores the file under a server-generated name, enqueues a job and returns `202 Accepted` immediately. Workers do all slow work and can be scaled independently.

### Job lifecycle

```
queued ──► parsing ──► summarizing ──► completed
   │          │             │       └─► partial    (some pages unreadable by any method)
   │          └─────────────┴─────────► retrying ──► (back to queued with backoff) ──► dead (DLQ)
   │                                  ► failed     (permanent: bad file, missing file…)
   └──────────────────────────────────► cancelled
```

Each page carries its own outcome: `ok`, `fallback` (produced by a fallback method), `empty` (blank or no text layer) or `failed`, plus the `method` that produced it.

### Redis layout

| Key | Type | Purpose |
|---|---|---|
| `docs:jobs` | Stream, group `workers` | Work queue (`{job_id, action}`) |
| `docs:jobs:delayed` | Sorted set | Retries waiting for their backoff to expire |
| `docs:jobs:dlq` | Stream | Jobs that exhausted their retries |
| `job:{id}` | Hash | Status, parser, progress, attempts, error, warnings, stats |
| `job:{id}:pages` | Hash | One JSON `PageResult` per page (paginated reads) |
| `job:{id}:summary` | String | Summary Markdown |
| `job:{id}:lock` | String (NX+TTL) | Ensures one worker per job |
| `batch:{id}` | Set | Job IDs of one upload |
| `events:batch:{id}` | Pub/Sub | Live notifications for SSE |
| `ratelimit:{provider}` | Sorted set | Sliding-window RPM limiter shared by all workers |
| `idem:{key}` | String | Idempotent upload replay |

All job data expires after `RESULT_TTL_S` (default 24h). Small tombstones live longer so an expired ID answers **410 Gone** rather than 404.

### Delivery guarantees

- **At-least-once delivery.** A message stays pending until the worker has durably stored the outcome and calls `XACK`.
- **Crash recovery.** A crashed worker's message is taken over by another worker with `XAUTOCLAIM` after `VISIBILITY_TIMEOUT_S`. Long jobs keep their claim alive with a heartbeat that also refreshes the job lock. The lock TTL is shorter than the visibility timeout, so a reclaimed job never finds a stale lock.
- **Exactly-once processing in practice.** A per-job lock (`SET NX`) plus "already terminal?" checks turn duplicate deliveries into no-ops.
- **No infinite loops.** Attempts are counted *before* work starts, so even a file that crashes the worker outright ends `dead` after `MAX_JOB_ATTEMPTS`.
- **Graceful shutdown.** On SIGTERM a worker stops taking work and finishes in-flight jobs (up to `SHUTDOWN_GRACE_S`). Anything still running is left pending for another worker, without consuming an attempt.

---

## Fallbacks and edge cases

### PDF input

| Case | Behaviour |
|---|---|
| Not a PDF / renamed text file / empty file | Rejected at upload (`415 not_pdf`, `400 empty_file`) using magic bytes, not the extension |
| Oversized file, too many files, too many pages | `413 file_too_large`, `400 too_many_files`, `400 too_many_pages` |
| Whole request larger than the limit | `413` before the body is read |
| Same file twice in one upload | Second copy rejected (`duplicate_in_batch`) |
| Mixed valid and invalid files | **Partial accept**: valid files are queued, invalid ones listed with reasons |
| Corrupt / truncated structure | Repaired automatically with qpdf (pikepdf); rejected only if repair fails |
| Password-protected | `400 password_required` / `wrong_password`; re-upload with `password`. Used once to write a decrypted copy, never stored or logged |
| Owner-password (usage restrictions only) | Opened without a password; warning added |
| Hostile / pathological PDF (decompression bomb, deep nesting, endless loops) | All PDF parsing runs in a **sandboxed child process** with a hard timeout and memory cap. The bad file fails its own job; the worker survives |
| A few unreadable pages in a large file | Analysis degrades from 25-page ranges to single pages; only the broken pages are marked `failed` and the job ends `partial` |
| Scanned (image-only) pages | Detected per page. PyPDF: escalated to Gemini OCR (or marked `empty` with guidance). LLM parsers read them natively |
| Blank pages | Detected and skipped (no wasted API calls) |
| Filled AcroForm fields | Extracted from widget annotations (they are not in the text layer) and appended to the page |
| Embedded attachments / portfolios | Main document processed; warning added |
| Unicode, ligatures, control characters | NFKC normalisation; control characters and NULs stripped |
| Hostile filenames (`../../etc/passwd`, NULs, very long names) | Sanitised for display only; storage always uses `<job_id>.pdf` |

### LLM calls

| Case | Behaviour |
|---|---|
| Long documents | Adaptive chunks bounded by page count **and** real byte size (`CHUNK_MAX_PAGES`, `CHUNK_MAX_BYTES_MB`); a heavy scanned page becomes its own chunk |
| Chunk too large for an inline request | Sent through the Gemini Files API instead |
| Rate limit (429) | Retry after the provider's advised delay; a shared cooldown pauses **all** workers. A sliding-window limiter (`GEMINI_RPM`, `OPENAI_RPM`) keeps the whole fleet under the free-tier limit |
| Timeouts, 5xx, network errors | Exponential backoff with jitter (`LLM_MAX_RETRIES`) |
| Bad JSON, truncated output (`MAX_TOKENS`), wrong page count, safety block, empty text for a page that has text | Treated as *unusable output*: the chunk is split in half and retried, down to single pages |
| Still failing | Those pages fall back to PyPDF text, flagged `fallback` with the reason |
| Invalid API key / unknown model / quota exhausted | Detected as permanent: remaining chunks skip the API and go straight to the fallback, with a clear warning |
| Summary fails | Job still completes with its pages; `summary_status=failed`, retry with `POST /jobs/{id}/summary/retry` |
| Nothing to summarise (all scanned/blank) | `summary_status=skipped` with the reason |
| Document too long for one summary call | Map-reduce: section summaries merged into a final summary |

### System

| Case | Behaviour |
|---|---|
| Redis down | API answers `503` with `Retry-After`; readiness probe reports it; workers reconnect with backoff |
| Queue backlog above `MAX_QUEUE_DEPTH` | Upload answers `429` with `Retry-After` |
| Disk nearly full | Upload answers `507` |
| Client retries an upload after a network error | `Idempotency-Key` header replays the original response instead of creating duplicates |
| Job cancelled or deleted while running | Worker stops at the next checkpoint; deleted jobs are never resurrected by late writes |
| Uploaded file gone (volume wiped) | Job fails permanently with `file_missing` |
| Results expired | `410 Gone` (`job_expired` / `batch_expired`) |
| SSE connection drops / proxy blocks streaming | Client reconnects and receives a full snapshot; after repeated failures it polls instead |
| Orphaned files | Worker janitor deletes files whose jobs expired, plus abandoned partial uploads |
| Stale consumers from old containers | Removed from the consumer group on worker start |

---

## API

All errors use one envelope: `{"error": {"code", "message", "request_id", "details?"}}`. Every response carries `X-Request-ID`; send your own to correlate with server logs.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/v1/documents` | Upload PDFs (multipart `files`, `parser`, optional `password`, optional `Idempotency-Key` header). `202` with `batch_id`, accepted and rejected files |
| `GET` | `/api/v1/batches/{batch_id}` | Status and summaries for every file in an upload |
| `GET` | `/api/v1/batches/{batch_id}/events` | Server-Sent Events: `snapshot`, `job`, `done` |
| `GET` | `/api/v1/jobs/{job_id}` | Status, summary, warnings, stats and pages (`?include_pages=false` to omit) |
| `GET` | `/api/v1/jobs/{job_id}/pages?offset=&limit=` | Paginated page content |
| `GET` | `/api/v1/jobs/{job_id}/download?format=md\|txt\|json` | Download the full result |
| `POST` | `/api/v1/jobs/{job_id}/retry` | Re-process, optionally `{"parser": "..."}` |
| `POST` | `/api/v1/jobs/{job_id}/summary/retry` | Re-run only the summary |
| `POST` | `/api/v1/jobs/{job_id}/cancel` | Cancel a queued or running job |
| `DELETE` | `/api/v1/jobs/{job_id}` | Delete job, results and file |
| `GET` | `/api/v1/parsers` | Parsers and whether each is real, mock or disabled |
| `GET` | `/api/v1/config` | Upload limits (used by the UI) |
| `GET` | `/api/v1/stats` | Queue depth (lag, pending, delayed, DLQ), live workers, finished-job counts |
| `GET` | `/health/live`, `/health/ready` | Liveness; readiness checks Redis and storage |

```bash
# Upload two files with Gemini
curl -X POST localhost:8000/api/v1/documents \
  -F parser=gemini -F files=@samples/01_text_report.pdf -F files=@samples/04_long_60_pages.pdf

# Watch progress live
curl -N localhost:8000/api/v1/batches/<batch_id>/events

# Results
curl localhost:8000/api/v1/jobs/<job_id>
```

---

## Switching from mocks to real APIs

1. Get a free Gemini key from Google AI Studio (and optionally an OpenAI key).
2. Put them in `.env`:
   ```env
   GEMINI_API_KEY=your-key
   OPENAI_API_KEY=your-key        # optional
   GEMINI_RPM=15                  # set to your tier's requests/minute
   ```
3. `docker compose up -d` (recreates the containers with the new environment).

`GET /api/v1/parsers` now reports `"mode": "real"`. Each provider's mode can also be forced: `GEMINI_MODE=auto|real|mock|disabled`. With `real`, startup fails loudly if the key is missing instead of silently falling back to the mock.

The real clients are in `backend/app/llm/gemini.py` and `backend/app/llm/openai_provider.py`. Both send the PDF chunk natively, request a JSON schema (`{"pages": [{"page", "markdown"}]}`) so page alignment can be verified, and map every SDK error to retryable / rate-limited / permanent / unusable-output. Their parsing and error mapping are covered by offline tests that stub the SDKs (`tests/test_providers.py`).

To see the resilience features with the mock, set `MOCK_FAILURE_RATE=0.3` and `MOCK_RATE_LIMIT_RATE=0.2`. Retries, cooldowns, chunk splitting and PyPDF fallbacks then show up in the logs and in the UI's page strip.

---

## Logging and observability

- **Structured JSON logs** (`structlog`) to stdout: `docker compose logs -f api worker`.
- Every line logged while handling a request or job carries `request_id`, or `job_id`, `batch_id`, `msg_id` and `attempt`, so one grep traces a document from upload to summary:
  ```bash
  docker compose logs worker | grep <job_id>
  ```
- Logged events include `job_started`, `chunks_planned`, `llm_call_retry`, `rate_limit_cooldown`, `chunk_split`, `pages_fallback`, `job_retry_scheduled`, `reclaimed_stale_message`, `job_dead` and `job_completed` (with timings and per-page outcome counts).
- API keys and passwords are redacted; document content is never logged.
- Per-job `stats`: timings (analyse, parse, summary), LLM calls, chunk splits, fallback pages, page kinds and outcomes.
- `GET /api/v1/stats` for queue and worker health; Docker healthchecks on every service.

---

## Development without Docker

```bash
# Backend (Python 3.12+), needs Redis on localhost:6379
cd backend
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
STORAGE_DIR=../.data/uploads uvicorn app.main:app --reload --port 8000
STORAGE_DIR=../.data/uploads python -m app.worker.main      # in another terminal

# Frontend
cd frontend && npm install && npm run dev                  # http://localhost:5173, proxies /api to :8000
```

### Tests

```bash
cd backend && pytest -q          # needs redis-server on PATH (or TEST_REDIS_URL)
make test-docker                 # same suite inside the backend image
```

99 tests run against a real throwaway Redis (Streams, Lua and consumer-group semantics are not faked):

- **Unit:** text cleaning, filename sanitising, structured-output validation, chunk planning, Markdown heuristics, the PDF sandbox (timeout, crash, memory cap) and inspection of every sample.
- **Pipeline:** queue reclaim/touch/delayed retries/DLQ, the distributed rate limiter, and the chunk engine with fake providers (splitting, short-circuit on permanent errors, fallbacks, cancellation).
- **End to end:** every endpoint and validation path, idempotency, backpressure, SSE, cancel/retry/delete, worker retry-to-DLQ, duplicate delivery, and summary failure isolation.
- **Providers:** real Gemini/OpenAI clients with stubbed SDKs (request format, truncation, safety blocks, error mapping).

---

## Configuration

Everything is set through environment variables (see `.env.example` and `backend/app/core/config.py`, the single source of truth). The most useful ones:

| Variable | Default | Meaning |
|---|---|---|
| `GEMINI_API_KEY` / `OPENAI_API_KEY` | empty | Empty means mock mode (with `*_MODE=auto`) |
| `GEMINI_MODEL_ID` | `gemini-3.1-flash-lite` | |
| `GEMINI_RPM` / `OPENAI_RPM` | 15 / 30 | Fleet-wide requests per minute |
| `MAX_FILE_SIZE_MB` / `MAX_FILES_PER_UPLOAD` / `MAX_PAGES_PER_FILE` | 20 / 10 / 200 | Upload limits |
| `WORKER_CONCURRENCY` | 2 | Jobs per worker process |
| `CHUNK_MAX_PAGES` / `CHUNK_MAX_BYTES_MB` / `CHUNK_CONCURRENCY` | 8 / 15 / 2 | LLM chunking |
| `LLM_MAX_RETRIES` | 4 | Per-call retries before falling back |
| `MAX_JOB_ATTEMPTS` | 3 | Job-level attempts before the DLQ |
| `VISIBILITY_TIMEOUT_S` | 300 | Idle time before a pending job is reclaimed |
| `PARSE_TIMEOUT_S` / `PARSE_MEMORY_LIMIT_MB` | 120 / 1024 | PDF sandbox limits |
| `OCR_ESCALATION_ENABLED` | true | PyPDF sends scanned pages to Gemini |
| `RESULT_TTL_S` | 86400 | How long results are kept |

---

## Project structure

```
backend/
  app/
    main.py                 FastAPI app factory, middleware, routers
    core/                   config, structured logging, Redis keys, error taxonomy
    api/                    routes (documents, jobs, batches + SSE, meta), error envelope, request-ID middleware
    services/               storage, Streams queue, job repository, events, distributed rate limiter
    pdf/                    sandboxed PDF operations (inspect/repair/decrypt, analyse, split)
    parsers/                PyPDF parser, LLM parser, adaptive chunking + fallback engine
    llm/                    provider interface, Gemini, OpenAI, mock, retry policy, prompts, map-reduce summariser
    worker/                 worker process (slots, reclaim, promoter, janitor) and job processor
  tests/                    unit, pipeline, end-to-end and provider tests
  scripts/make_samples.py   generates the edge-case PDFs
frontend/                   React + TypeScript (Vite), served by nginx which also proxies /api
samples/                    generated sample PDFs
scripts/demo.sh             curl walkthrough
docs/postman_collection.json
docker-compose.yml
```

---

## Design decisions

- **One image for API and worker.** Different commands, identical dependencies; they cannot drift apart.
- **Files on a shared volume, not in Redis.** Keeps Redis memory for queue state and results; uploads stream to disk without being held in memory.
- **Pub/Sub only for notifications.** The job hash is the source of truth; SSE clients get a full snapshot on every (re)connect, so a missed message can never leave the UI stale.
- **Structured JSON output from the LLMs.** Page boundaries are verified, not trusted; misaligned output is split and retried instead of silently stored.
- **Pages over all-or-nothing.** A provider outage degrades individual pages to PyPDF text instead of failing the document.
- **Sandboxed PDF parsing.** The cost (~0.3s of process start-up per call, amortised over page ranges) is negligible next to LLM latency, and it turns hostile files into ordinary failed jobs.

### Known limitations

- No authentication: job and batch IDs are unguessable random UUIDs, and the history list lives in the browser's local storage.
- Results are not permanent (TTL), by design for a processing service.
- LLM Markdown quality on complex layouts is best effort; the system guarantees that failures are detected and labelled, not that the formatting is perfect.
- Duplicate uploads across different batches are processed again rather than served from a cache.
