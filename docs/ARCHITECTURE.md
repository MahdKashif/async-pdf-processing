# Architecture and Design Decisions

This document explains how the Async PDF Processing service is built and why. It covers:

- where each part of the code lives;
- how a document moves through the system;
- how the queue is stored in Redis;
- how each edge case is handled;
- how the system is tested.

For setup and the API reference, see [README.md](../README.md). For the diagrams (architecture, use cases, queue, fallback chains, crash recovery, logging), see [DIAGRAMS.md](DIAGRAMS.md). This document links to the code that implements each decision, so you can check every claim against the source.

---

## 1. The problem and our approach

Users upload one or more PDFs, choose a parser (PyPDF, Google Gemini or GPT-5 Mini), and get back the text of every page plus a summary of each document.

The work is slow and unreliable by nature:

- **PDFs are hostile input.** Files can be corrupt, encrypted, scanned, huge, or crafted to hang or exhaust a parser.
- **LLM APIs fail.** They hit rate limits, time out, return malformed or truncated output, and reject keys.
- **Processing takes time.** Seconds to minutes per document, much longer than an HTTP request should stay open.

Our approach rests on four principles:

1. **Accept fast, process asynchronously.** The API validates, stores, enqueues and returns `202 Accepted` immediately. Workers do all the slow work.
2. **Never lose a job, never loop forever.** At-least-once delivery, with crash recovery, bounded retries and a dead-letter queue.
3. **Degrade per page, not per document.** When a method fails for some pages, those pages fall back to another method and are labelled. The rest of the document is unaffected.
4. **Isolate everything dangerous.** PDF parsing runs in a killable, memory-capped child process. One bad file fails its own job and nothing else.

---

## 2. System overview

```
 Browser (React UI)
      │  POST /documents, GET /jobs, /batches     ▲ SSE /batches/{id}/events
      ▼                                            │
 nginx (frontend container, :3000) ── proxies /api ──► FastAPI (api container, :8000)
                                                        │        │
                               validated PDF → <job_id>.pdf      │ XADD / HSET / PUBLISH
                                                        ▼        ▼
                                          Shared volume    Redis 7 (AOF on)
                                          /data/uploads    Streams · Hashes · Pub/Sub · ZSETs
                                                        ▲        ▲
                                                        │        │ XREADGROUP / XACK
                                                   Worker containers (×N, each with M slots)
                                                        │
                                   ┌────────────────────┼────────────────────┐
                              PyPDF (sandboxed)     Gemini API          OpenAI API
                                                 (parse, OCR, summary)  (parse, OCR)
```

| Service | Image | Role |
|---|---|---|
| `redis` | `redis:7.4-alpine` | Queue, job state, results, events, rate limiting. AOF persistence (`appendfsync everysec`) and `noeviction`, so queued jobs survive a restart and are never silently evicted. |
| `api` | `backend` (stage `base`) | FastAPI with 2 uvicorn workers. Validates uploads, writes files, enqueues jobs, serves results and SSE. Never parses document content itself. |
| `worker` | same image, different command | `python -m app.worker.main`. 2 replicas by default, each with `WORKER_CONCURRENCY` slots. Scale with `--scale worker=N`. |
| `frontend` | `frontend` | React + TypeScript (Vite) build served by nginx, which also reverse-proxies `/api`, `/health`, `/docs`. |

Files go on a shared Docker volume (`uploads`) and state goes in Redis (`redis-data`).

---

## 3. What is where

```
async-pdf-processing-final/
├── docker-compose.yml        4 services, healthchecks, worker replicas, shared volumes
├── Makefile                  up/down/logs/scale/test/test-docker/lint/dev-* shortcuts
├── .env.example              every tunable with a safe default (copy to .env)
├── README.md                 quick start, API reference, configuration
├── docs/
│   ├── ARCHITECTURE.md       this document
│   └── postman_collection.json
├── scripts/demo.sh           curl walkthrough against a running stack
├── samples/                  11 generated edge-case PDFs (see §8)
├── frontend/
│   ├── nginx.conf            reverse proxy, SSE passthrough, cache headers
│   └── src/
│       ├── api.ts            typed API client and error type
│       ├── hooks.ts          useBatch (SSE + polling fallback), upload history
│       ├── App.tsx           layout and routing between upload and results
│       └── components/       UploadPanel (file picker, parser choice), JobSheet (pages, summary, actions)
└── backend/
    ├── Dockerfile            stage `base` (runtime) and stage `test` (adds redis-server + pytest)
    ├── app/
    │   ├── main.py           FastAPI app factory, lifespan, middleware, routers
    │   ├── models.py         Pydantic models and the JobStatus/PageStatus/PageKind enums
    │   ├── core/
    │   │   ├── config.py     single source of truth for configuration (env vars)
    │   │   ├── redis.py      connection pool with retry; `Keys` = every Redis key name
    │   │   ├── errors.py     error taxonomy (API errors, processing errors, LLM errors)
    │   │   └── logging.py    structlog JSON logging with context binding
    │   ├── api/
    │   │   ├── middleware.py request ID, access log, request-body size limit (pure ASGI)
    │   │   ├── errors.py     uniform error envelope; Redis down → 503 + Retry-After
    │   │   └── routes/       documents (upload), jobs, batches (+ SSE), meta (parsers, config, stats, health)
    │   ├── services/
    │   │   ├── queue.py      Redis Streams queue: enqueue, read, ack, reclaim, delayed retries, DLQ
    │   │   ├── jobs.py       job repository: job hash, pages, summary, batch set, lock, views
    │   │   ├── storage.py    streaming uploads to disk, free-space check, stale-file listing
    │   │   ├── events.py     Pub/Sub publish (best effort)
    │   │   └── ratelimit.py  distributed sliding-window rate limiter + shared cooldown
    │   ├── pdf/
    │   │   ├── sandbox.py    runs PDF operations in a spawned, killable, memory-capped process
    │   │   └── ops.py        inspect/repair/decrypt, per-page analysis, page splitting, text cleaning
    │   ├── parsers/
    │   │   ├── pypdf_parser.py  local text extraction + OCR escalation of scanned pages
    │   │   ├── llm_parser.py    Gemini / GPT-5 Mini parsers built on the chunk engine
    │   │   └── chunking.py      adaptive chunking, split-on-bad-output, per-page fallback chain
    │   ├── llm/
    │   │   ├── base.py       provider interface + strict structured-output validation
    │   │   ├── gemini.py     real Gemini client (inline or Files API) and error mapping
    │   │   ├── openai_provider.py  real OpenAI client and error mapping
    │   │   ├── mock.py       deterministic offline provider with failure injection
    │   │   ├── registry.py   chooses real / mock / disabled per provider from config
    │   │   ├── policy.py     retry with backoff + jitter, rate limiting, timeout guard
    │   │   ├── prompts.py    prompts and JSON schema
    │   │   └── summarizer.py single-call or map-reduce summarisation
    │   └── worker/
    │       ├── main.py       worker process: slots, promoter, janitor, liveness, graceful shutdown
    │       └── processor.py  handles one message end to end (lock, attempts, pipeline, outcome)
    ├── scripts/make_samples.py  generates the edge-case PDFs
    └── tests/                   unit, pipeline, end-to-end and provider tests (see §9)
```

---

## 4. Lifecycle of a document

### 4.1 Upload (API, synchronous)

Implemented in [`api/routes/documents.py`](../backend/app/api/routes/documents.py).

1. **Request-level checks.**
   - `RequestContextMiddleware` rejects bodies whose `Content-Length` exceeds `MAX_FILE_SIZE_MB × MAX_FILES_PER_UPLOAD + 1 MB` with `413` before anything is read.
   - The route then validates the parser name, the file count and the password length.
   - It also validates the `Idempotency-Key` if one is sent.
2. **Backpressure.**
   - If the queue backlog (undelivered + pending + delayed) is at or above `MAX_QUEUE_DEPTH`, the upload answers `429` with `Retry-After: 60`.
   - If free disk space is below `MIN_FREE_DISK_MB` plus the incoming size, it answers `507`.
3. **Per-file validation.** Each file is checked independently, which gives *partial accept*:
   1. Stream it to `uploads/tmp/<uuid>.upload` in 1 MB chunks, computing SHA-256 on the way. The upload aborts as soon as it passes the size limit, so a file is never held in memory.
   2. Reject empty files (`empty_file`) and files without `%PDF-` in their first 1 KB (`not_pdf`). Detection uses magic bytes, not the extension.
   3. Reject a second copy of the same file within this upload (`duplicate_in_batch`).
   4. Run `inspect_and_normalize` **in the sandbox**. It opens the file, repairs it with qpdf if the structure is broken, decrypts it with the optional password, counts pages and enforces `MAX_PAGES_PER_FILE`. It writes a *normalised* copy to `uploads/<job_id>.pdf`.
   5. Create the job hash, add the job to the batch set, `XADD` it to the stream and publish an event.
4. **Response.** `202 Accepted` with `batch_id`, the accepted files (`job_id`, `page_count`, warnings), the rejected files (code and message), `status_url` and `events_url`.
   - If no file was accepted, the request fails. A single rejected file gets its specific status (`413`, `415` or `400`); several give `400 no_valid_files` with details.
5. **Rollback.** If anything unexpected happens mid-request, the jobs and files already created for that request are deleted, so a failed request leaves no orphans.

Two design choices follow from normalising at upload time:

- **The password never reaches the queue.** It is used once, in the sandbox, to write a decrypted copy. It is never stored or logged.
- **Workers never see a broken or encrypted file.**

### 4.2 Processing (worker, asynchronous)

Implemented in [`worker/processor.py`](../backend/app/worker/processor.py).

```
XREADGROUP ──► job exists? ──no──► XACK (expired/deleted)
                  │yes
           cancel requested? ──yes──► CANCELLED, XACK
                  │no
        already terminal? ──yes──► XACK (duplicate delivery)
                  │no
        SET job:{id}:lock NX ──fail──► leave pending (another worker owns it)
                  │ok
        HINCRBY attempts  ──> attempts > MAX? ──► DEAD + DLQ, XACK
                  │
        PARSING ─► analyse pages (sandbox, 25-page ranges)
                ─► parser.parse()  (PyPDF / Gemini / GPT-5 Mini)
                ─► save pages
        SUMMARIZING ─► Gemini summary (map-reduce if long)
        COMPLETED / PARTIAL ─► XACK
```

The pipeline, step by step:

1. **Analyse.**
   - Text extraction and page classification run in the sandbox in ranges of 25 pages.
   - Each page is classified as `text`, `image_only` (a scan: little or no text, has images) or `blank`. AcroForm field values are extracted from widget annotations.
   - If a range fails, it is retried page by page with a shorter timeout, so only the truly broken pages are marked with an error.
   - If *every* page fails, the job fails permanently.
2. **Parse** with the chosen parser (§6).
3. **Save pages.** Each page is stored as one JSON `PageResult` in a hash, so reads can be paginated.
4. **Summarise** with Gemini. A failed summary does **not** fail the job: it ends with `summary_status=failed` and can be re-run alone.
5. **Finish.** The job ends `partial` if any page has status `failed`, otherwise `completed`. The final write includes the warnings and `stats` (timings, LLM calls, chunk splits, fallback pages, page kinds and outcomes).

Progress (`pages_done`) is written to the job hash on every change. Events are throttled to one every 0.5 s.

### 4.3 Live updates to the browser

Implemented in [`api/routes/batches.py`](../backend/app/api/routes/batches.py) and [`frontend/src/hooks.ts`](../frontend/src/hooks.ts).

- Workers `PUBLISH` each job change to `events:batch:{id}`.
- The SSE endpoint **subscribes first, then sends a full snapshot**, so no update can fall into the gap between the two.
- After the snapshot it streams `job` events. It re-sends a full snapshot every 30 s and a `: ping` comment every 15 s to keep proxies from closing an idle connection. It sends `done` when every job is terminal.
- Pub/Sub is fire-and-forget, so it is **only a notification channel**. The job hash is the source of truth, and every (re)connect starts from a snapshot, so a missed message can never leave the UI stale.
- The client loads the batch over plain HTTP first, for an instant first paint and clean 404/410 handling, then opens SSE. After 3 SSE failures it switches to polling every 3 s.
- nginx disables buffering for the events route and allows 1 h reads.

---

## 5. How the queue is stored

Implemented in [`services/queue.py`](../backend/app/services/queue.py). Every key name is defined in one place: `Keys` in [`core/redis.py`](../backend/app/core/redis.py).

### 5.1 Why Redis Streams

We needed durable delivery, consumer groups, acknowledgement and crash recovery, without running a second broker. Redis Streams provide all four:

- **Durable entries.** They survive restarts because AOF is enabled.
- **A consumer group (`workers`).** Each message goes to exactly one worker at a time.
- **A Pending Entries List (PEL).** A delivered but unacknowledged message stays recorded against the consumer that took it.
- **`XAUTOCLAIM`.** Another consumer can take over a message that has been idle too long.

Redis is already needed for job state, results, Pub/Sub and rate limiting, so a single dependency covers everything.

### 5.2 Key layout

| Key | Type | Contents | Lifetime |
|---|---|---|---|
| `docs:jobs` | Stream, group `workers` | `{job_id, action}`, where `action` is `process` or `summary` | Entry deleted on ACK; stream capped with `MAXLEN ~ 100000` |
| `docs:jobs:delayed` | Sorted set | `job_id` scored by due timestamp (retry backoff) | Until promoted |
| `docs:jobs:dlq` | Stream | `{job_id, reason, attempts, at}` | Capped at ~10 000 |
| `job:{id}` | Hash | status, parser, filename, size, page_count, pages_done, attempts, error_code/message, warnings (JSON), stats (JSON), summary_status, cancel_requested, timestamps | `RESULT_TTL_S`, refreshed on every write |
| `job:{id}:pages` | Hash | field = page number, value = `PageResult` JSON | `RESULT_TTL_S` |
| `job:{id}:summary` | String | Summary Markdown | `RESULT_TTL_S` |
| `job:{id}:lock` | String | Owner consumer name (`SET NX EX`) | 80% of the visibility timeout, refreshed by heartbeat |
| `batch:{id}` | Set | Job IDs of one upload | `RESULT_TTL_S` |
| `seen:job:{id}`, `seen:batch:{id}` | String | Tombstone | 7 × `RESULT_TTL_S`, so an expired ID returns 410, not 404 |
| `events:batch:{id}` | Pub/Sub channel | Job change notifications | n/a |
| `ratelimit:{provider}` | Sorted set | Request timestamps in the last 60 s | 60 s |
| `ratelimit:{provider}:cooldown` | String | Set on a 429; pauses every worker | Provider-advised delay (1–600 s) |
| `idem:{key}` | String | `pending`, then the original JSON response | 300 s while pending, then `IDEMPOTENCY_TTL_S` |
| `worker:{consumer}` | String | Number of busy slots (liveness) | 30 s, refreshed every 10 s |
| `stats:status` | Hash | Count of finished jobs per terminal status | Permanent |

### 5.3 Delivery guarantees, step by step

| Mechanism | How |
|---|---|
| **Enqueue** | `XADD docs:jobs MAXLEN ~ N * job_id … action …` |
| **Consume** | Each slot calls `XREADGROUP GROUP workers <host-pid> COUNT 1 BLOCK 5000 >`. If the group vanished (for example after `FLUSHALL`), it is recreated on `NOGROUP`. |
| **Acknowledge** | `XACK` and `XDEL` in one transaction, **only after** the outcome (result, failure, retry schedule or DLQ entry) is stored. |
| **Crash recovery** | Every `max(5 s, VISIBILITY_TIMEOUT_S / 4)`, a slot calls `XAUTOCLAIM` for messages idle longer than `VISIBILITY_TIMEOUT_S` (default 300 s) and processes them. |
| **Long jobs** | A heartbeat every `HEARTBEAT_INTERVAL_S` (30 s) refreshes the job lock and `XCLAIM`s its own message with `min_idle_time=0`, which resets the idle timer. The job is therefore never stolen while alive. |
| **No double processing** | A per-job lock (`SET job:{id}:lock owner NX EX ttl`). The lock TTL is 80% of the visibility timeout, so a lock left by a dead worker has always expired by the time its message is reclaimed. A worker that fails to get the lock leaves its copy **pending, not acked**: if the owner dies, that copy is the safety net. |
| **Duplicate delivery** | A `process` message for a job that is already terminal is simply acked. |
| **Bounded retries** | `attempts` is incremented **before** work starts. A file that crashes the worker outright still uses up attempts and ends `dead` after `MAX_JOB_ATTEMPTS` (3). |
| **Retry backoff** | A transient failure stores `retrying`, adds the job to `docs:jobs:delayed` with delay `min(300, 5 × 2^(attempt-1)) × jitter(0.8–1.2)`, then acks. A promoter loop in every worker moves due IDs back to the stream once a second, with a Lua script (`ZRANGEBYSCORE` → `ZREM` → `XADD`). The `ZREM == 1` check makes promotion atomic, so two workers never promote the same ID twice. |
| **Dead-letter queue** | After the last attempt: status `dead`, `error_code=retries_exhausted`, an entry in `docs:jobs:dlq`, then ack. |
| **Graceful shutdown** | On SIGTERM a worker stops reading and waits up to `SHUTDOWN_GRACE_S` for in-flight jobs. A job still running after that is cancelled: its attempt is **given back**, its status is reset to `queued`, and its message stays pending so another worker reclaims it. Docker's `stop_grace_period` is 60 s. |
| **Stale consumers** | On start, each worker removes consumers that have no pending messages and have been idle for over 1 h. These are left behind by old containers. |

Job writes go through a Lua script that **only updates an existing hash** (`EXISTS` check, then `HSET`/`HDEL`/`EXPIRE`). A late write from a worker can therefore never bring a deleted job back.

### 5.4 Job states

```
queued ──► parsing ──► summarizing ──► completed
   │          │             │       └─► partial     (some pages unreadable by any method)
   │          └─────────────┴─────────► retrying ──► queued (after backoff) ──► … ──► dead (DLQ)
   │                                  ► failed       (permanent: bad file, file missing…)
   └──────────────────────────────────► cancelled
```

Terminal states: `completed`, `partial`, `failed`, `dead`, `cancelled`.

Each page also has its own outcome:

- **`status`:** `ok`, `fallback`, `empty` or `failed`;
- **`kind`:** `text`, `image_only` or `blank`;
- **`method`:** what produced it, for example `pypdf`, `gemini-3.1-flash-lite`, `pypdf (fallback)` or `… OCR`;
- **`note`:** a human-readable explanation.

---

## 6. Parsers and the LLM pipeline

### 6.1 PyPDF

Implemented in [`parsers/pypdf_parser.py`](../backend/app/parsers/pypdf_parser.py).

- Runs locally, is fast and returns plain text from the sandboxed analysis.
- Pages with text become `ok`. Pages with an analysis error become `failed`. Blank pages become `empty`.
- **Scanned pages** (`image_only`) are escalated to Gemini OCR through the same chunk engine when `OCR_ESCALATION_ENABLED` is set.
  - Successful transcriptions become `fallback`, with a note.
  - If OCR is unavailable (disabled, or Gemini in mock mode), the pages are marked `empty` with guidance to use an LLM parser, and a job warning is added.

### 6.2 Gemini and GPT-5 Mini: the chunk engine

Implemented in [`parsers/chunking.py`](../backend/app/parsers/chunking.py).

1. **Plan chunks.** Consecutive pages are grouped into chunks of at most `CHUNK_MAX_PAGES` (8).
2. **Size chunks by real bytes.** Each chunk is split out as a standalone PDF (in the sandbox), then halved repeatedly until it is under `CHUNK_MAX_BYTES_MB` (15 MB). A heavy scanned page ends up alone, while 50 light text pages would fit in a few chunks.
3. **Send chunks concurrently**, bounded by `CHUNK_CONCURRENCY`, inside an `asyncio.TaskGroup`, so a cancellation or failure stops the sibling chunks.
4. **Validate output strictly.** Providers must return JSON matching `{"pages":[{"page":n,"markdown":"…"}]}`, and `parse_pages_json` checks that the page numbers are *exactly* `1..n`. These are all treated as `LLMOutputError` (unusable output):
   - bad JSON, a missing `pages` list, or a wrong page count;
   - a truncated response (`MAX_TOKENS` / `incomplete`);
   - a safety block;
   - input too large;
   - an empty answer for a page that has ≥ 200 characters of text.
5. **Split on unusable output.** The chunk is halved and each half retried, recursively, down to single pages.
6. **Fall back per page.** A single page that still fails, or any chunk whose provider is unavailable after retries, gets the PyPDF text for those pages (`status=fallback`, `method="pypdf (fallback)"`, with the reason in the note). If there is no PyPDF text either, the page is `failed`.
7. **Short-circuit permanent errors.** A permanent provider error (bad key, unknown model, exhausted quota) is recorded once and added as a job warning. All remaining chunks go straight to the fallback without calling the API.
8. **Preserve form fields.** Filled AcroForm values the model missed are appended to the page Markdown.

### 6.3 Call policy and rate limiting

Implemented in [`llm/policy.py`](../backend/app/llm/policy.py) and [`services/ratelimit.py`](../backend/app/services/ratelimit.py).

- **Retries.** Every LLM call goes through `call_with_retries`: up to `LLM_MAX_RETRIES` (4) retries with exponential backoff and ±20% jitter, never shorter than the provider's `retry_after`.
- **Hard timeout.** Each call has an outer `asyncio.wait_for` set slightly above the SDK timeout (`timeout × 1.25 + 5 s`), so a hung connection cannot block a slot forever.
- **Shared rate limit.** A **distributed sliding-window limiter** in Redis (a Lua script over a sorted set) keeps the *whole fleet* under `GEMINI_RPM` / `OPENAI_RPM`. The limits apply per API key, not per process, so N workers behave as one client.
- **Shared cooldown.** On a 429, a cooldown key pauses **every** worker for the provider-advised delay, so they don't each rediscover the limit.

Errors are mapped from each SDK in `gemini.py` and `openai_provider.py`:

| Provider response | Category | Effect |
|---|---|---|
| 429 | `LLMRateLimitError` | Shared cooldown, then retry |
| Timeout, network error, 5xx | `LLMRetryableError` | Backoff, then retry; fallback when retries run out |
| 401 / 403, 404 model, quota exhausted, other 4xx | `LLMPermanentError` | No retry; job warning; remaining chunks short-circuit to fallback |
| Bad JSON, truncation, safety block, wrong page count, input too large | `LLMOutputError` | Split the chunk; fallback at single-page level |

**Large chunks (Gemini).** A chunk above `INLINE_PDF_LIMIT_MB` (18 MB) is uploaded through the Gemini Files API instead of being sent inline. It is deleted afterwards.

### 6.4 Summaries

Implemented in [`llm/summarizer.py`](../backend/app/llm/summarizer.py).

Summaries are always written by Gemini, built from pages with status `ok` or `fallback`:

- **Too little text** (under 40 characters in total): `summary_status=skipped`, with the reason.
- **Fits in `SUMMARY_MAX_INPUT_CHARS`** (120 000): one call.
- **Longer documents: map-reduce.**
  1. Pack the pages into sections on page boundaries and summarise the sections in parallel.
  2. Merge the section summaries.
  3. If the merged text is still too long, repeat the merge level by level, up to 5 levels.

### 6.5 Mock mode

Implemented in [`llm/mock.py`](../backend/app/llm/mock.py) and [`llm/registry.py`](../backend/app/llm/registry.py).

Each provider has a mode, set with `GEMINI_MODE` / `OPENAI_MODE`:

| Mode | Behaviour |
|---|---|
| `auto` | Real client if a key is set, otherwise the mock |
| `real` | Real client; startup fails if the key is missing |
| `mock` | Always the mock |
| `disabled` | Parser not offered |

The mock implements the same interface (`parse_pdf`, `summarize`) and returns the same structured output as the real clients. It runs through the same retry, chunking and fallback code:

- Its Markdown comes from heuristics: headings, lists and re-joined paragraphs.
- Its summary is extractive.
- It can inject latency, failures and rate limits (`MOCK_LATENCY_MS`, `MOCK_FAILURE_RATE`, `MOCK_RATE_LIMIT_RATE`), so the resilience paths can be shown without any API key.

The mock cannot OCR images, and it says so in the page notes.

---

## 7. The PDF sandbox

Implemented in [`pdf/sandbox.py`](../backend/app/pdf/sandbox.py) and [`pdf/ops.py`](../backend/app/pdf/ops.py).

**Why.** PDF libraries can loop forever, recurse without limit or allocate gigabytes on hostile input: decompression bombs, reference cycles, broken xref tables. Running them in-process would let one file take down a worker or the API.

**How.** Every PDF operation runs in a fresh `multiprocessing` `spawn` child:

- **Hard timeout.** The parent waits on a pipe with `poll(timeout)`. On expiry the child is killed and the operation fails with `pdf_too_complex`.
- **Memory cap.** `RLIMIT_AS` = `PARSE_MEMORY_LIMIT_MB` (1024 MB) on Linux. A `MemoryError` or `RecursionError` in the child is reported as `pdf_too_complex`.
- **Crash isolation.** If the child dies (a segfault in a C extension, or the OOM killer), the parent sees `EOF` and reports the exit code. The worker survives.
- **Plain data only.** Results come back as plain picklable data. The parent receives before it joins, so a large payload cannot deadlock on the pipe buffer.

**Cost.** About 0.3 s of process start-up per call. This is amortised by analysing 25-page ranges and is negligible next to LLM latency.

---

## 8. How edge cases are handled

### 8.1 Input files

| Case | Detection | Behaviour | Code |
|---|---|---|---|
| Not a PDF / renamed file | No `%PDF-` in the first 1 KB | Rejected, `415 not_pdf` | `documents.py`, `ops.has_pdf_header` |
| Empty file | Size 0 | Rejected, `400 empty_file` | `documents.py` |
| File too large | Streaming size counter | Rejected, `413 file_too_large`; partial file deleted | `storage.save_upload` |
| Whole request too large | `Content-Length` | `413` before the body is read | `middleware.py` |
| Too many files / pages | Count / page tree | `400 too_many_files` / `too_many_pages` | `documents.py`, `ops.py` |
| No pages | Page count 0 | `no_pages` | `ops.py` |
| Same file twice in one upload | SHA-256 | Second copy rejected, `duplicate_in_batch` | `documents.py` |
| Mixed valid / invalid files | Per-file validation | Valid files queued; invalid ones listed with reasons | `documents.py` |
| Corrupt or truncated structure | pypdf fails to open | Repaired with qpdf (pikepdf), warning added; `pdf_unreadable` if repair fails | `ops.inspect_and_normalize` |
| User-password protected | `is_encrypted` / `PasswordError` | `password_required` or `wrong_password`; decrypted copy written when the password is right | `ops._decrypt_with_pikepdf` |
| Owner-password only (restrictions) | Opens with an empty password | Accepted without a password, warning added | `ops._decrypt_with_pikepdf` |
| Embedded attachments / portfolio | `reader.attachments` | Main document processed, warning added | `ops.py` |
| Hostile / pathological PDF | Timeout, memory cap, crash | That job fails (`pdf_too_complex`); the worker survives | `sandbox.py` |
| A few broken pages | Range analysis fails | Retried page by page; only broken pages `failed`; job ends `partial` | `processor._analyze` |
| Every page unreadable | All pages error | Job `failed` permanently | `processor._analyze` |
| Scanned pages | Little text + images | PyPDF: Gemini OCR or `empty` with guidance; LLM parsers read them natively | `ops.analyze_pages`, `pypdf_parser.py` |
| Blank pages | No text, no images | `empty`; no API call wasted | `ops.analyze_pages`, `chunking.py` |
| Filled form fields | Widget annotations | Extracted and appended to the page | `ops._form_fields`, `chunking._append_form_fields` |
| Ligatures, Unicode, control characters | n/a | NFKC normalisation; control characters and NULs stripped; whitespace tidied | `ops.clean_text` |
| Hostile filenames (`../../etc/passwd`, NULs, very long names) | n/a | Sanitised for display only; storage always uses `<job_id>.pdf` | `documents.sanitize_filename`, `storage.py` |

### 8.2 LLM calls

| Case | Behaviour |
|---|---|
| Long documents | Adaptive chunks bounded by page count **and** bytes |
| Chunk too large to send inline | Gemini Files API |
| Rate limit (429) | Shared cooldown for all workers, then retry; fleet-wide RPM limiter |
| Timeout / 5xx / network | Exponential backoff with jitter, then per-page fallback |
| Bad JSON, truncation, wrong page count, safety block, empty text for a text page | Chunk split in half, recursively; single-page fallback |
| Bad key / unknown model / quota exhausted | Detected as permanent; one warning; remaining chunks skip the API and fall back |
| Summary fails | Job still completes with its pages; `summary_status=failed`; re-run with `POST /jobs/{id}/summary/retry` |
| Nothing to summarise | `summary_status=skipped`, with the reason |
| Document too long for one summary | Map-reduce |

### 8.3 System and operations

| Case | Behaviour |
|---|---|
| Redis down | API returns `503` + `Retry-After: 5`; `/health/ready` reports it; workers reconnect with backoff; the Redis client itself retries connection errors (5 tries, exponential backoff) |
| Queue backlog too high | `429` + `Retry-After: 60` |
| Disk nearly full | `507` |
| Client retries an upload after a network error | `Idempotency-Key` replays the original response (`Idempotent-Replay: true`); a concurrent duplicate gets `409 idempotency_in_progress` |
| Worker crashes mid-job | Message reclaimed after the visibility timeout; the lock has already expired |
| Same message delivered twice | Per-job lock + terminal-status check |
| Job crashes the worker every time | Attempts counted before work → `dead` + DLQ |
| Cancel while queued or retrying | Cancelled immediately; removed from the delayed set |
| Cancel while running | `cancel_requested` flag; worker stops at the next checkpoint (between chunks and stages) |
| Delete while running | Data deleted; the worker's checks see the job is gone; the "update only if exists" Lua script prevents resurrection |
| Uploaded file gone | Permanent failure, `file_missing` |
| Results expired | `410 Gone` thanks to the tombstones (`job_expired` / `batch_expired`) |
| SSE dropped / proxy blocks streaming | Reconnect with a fresh snapshot; polling after 3 failures |
| API container recreated | nginx re-resolves `api` through Docker DNS every 10 s (no stale-IP 502s) |
| Orphaned files | Janitor (every `JANITOR_INTERVAL_S`) deletes files whose jobs expired, and partial uploads older than 1 h |
| Stale consumers | Removed from the group on worker start |
| Misconfiguration (`*_MODE=real` without a key; visibility timeout shorter than 3 heartbeats) | Startup fails loudly |

### 8.4 Sample files

[`samples/`](../samples) is generated by [`backend/scripts/make_samples.py`](../backend/scripts/make_samples.py) (`make samples`). There is one file per edge case:

| File | Exercises |
|---|---|
| `01_text_report.pdf` | Normal digital text |
| `02_scanned_invoice.pdf` | Image-only page (OCR path) |
| `03_mixed_text_scan_blank.pdf` | Page classification: text, scanned and blank pages in one file |
| `04_long_60_pages.pdf` | Chunking, progress, map-reduce summary |
| `05_filled_form.pdf` | AcroForm field extraction |
| `06_password_secret.pdf` | `password_required` / `wrong_password` / decryption |
| `07_owner_restricted.pdf` | Owner password only |
| `08_damaged_xref.pdf` | qpdf repair |
| `09_not_really_a.pdf` | Text file renamed to `.pdf` (`not_pdf`) |
| `10_truncated.pdf` | Truncated file |
| `11_empty.pdf` | Zero bytes (`empty_file`) |

---

## 9. How it is tested

### 9.1 Approach

- **Real Redis, no fakes.** Streams, consumer groups, `XAUTOCLAIM`, Lua scripts and Pub/Sub are exactly where subtle bugs live, so tests run against a throwaway `redis-server`. [`conftest.py`](../backend/tests/conftest.py) starts one on a free port per session, with persistence off. You can also set `TEST_REDIS_URL` to point at an existing instance, but its DB is flushed between tests.
- **Generated sample PDFs.** The `samples` fixture runs `make_samples.py` once per session into a temp directory. The tests always use known edge-case files and never depend on committed binaries.
- **Deterministic LLMs.** Tests force `GEMINI_MODE=mock` and `OPENAI_MODE=mock`, with `MOCK_LATENCY_MS=0`, a fixed seed and tiny backoffs. They need no network or keys and run fast. Provider *clients* are tested separately with stubbed SDKs.
- **Short timeouts.** Visibility timeout 30 s, heartbeat 5 s, retry base 0.05 s, 2 MB file limit and 5 files per upload, so retry, reclaim and limit paths run in seconds.
- **Isolated state.** Each test gets its own storage directory, and Redis is flushed before and after.

### 9.2 Test files

| File | Level | What it covers |
|---|---|---|
| [`test_unit.py`](../backend/tests/test_unit.py) | Unit | `clean_text`, `sanitize_filename` (traversal, NULs, truncation), `parse_pages_json` (fences, bare lists, split pages, misaligned output rejected), chunk planning, summary packing, Markdown heuristics, extractive summary; `inspect_and_normalize` on every sample (plain, repaired, rejected, password, owner-only, page limit); page classification; form fields; page splitting; **sandbox timeout, crash and memory cap** |
| [`test_pipeline.py`](../backend/tests/test_pipeline.py) | Component (real Redis) | Queue enqueue/read/ack; **reclaim from a dead consumer**; `touch` prevents reclaim; delayed retry and DLQ; recovery from a deleted group; rate limiter blocking and cooldown; chunk engine with a `FakeProvider`: max pages per chunk, **bad output splits down to single pages**, permanent error short-circuit, retries exhausted → fallback, scanned page fails when the LLM fails, empty output for a text page → fallback, clean cancellation |
| [`test_api.py`](../backend/tests/test_api.py) | End to end (API + worker in-process, real Redis) | Health and parsers; request-ID propagation; every upload validation (no files, unknown parser, too many files, each invalid sample with its status, oversize file, body limit before parsing, partial accept + duplicates, password decryption); idempotency replay; queue-full 429; **full PyPDF and Gemini pipelines**; LLM outage → fallback, with summary failure isolated; summary re-run not marked done early; summary re-run crash recorded, not looped; scanned-only document skips the summary; cancel, retry with another parser, delete → 410 / unknown → 404; deleted-while-queued skipped; missing file fails permanently; **transient failures retry then dead-letter**; **duplicate delivery processed once**; SSE snapshot and done; stats |
| [`test_providers.py`](../backend/tests/test_providers.py) | Unit, stubbed SDKs | Mode resolution; registry builds real providers when keys exist; Gemini sends the PDF inline with a JSON schema; `MAX_TOKENS` / safety → output error; wrong page count → output error; Gemini and OpenAI error mapping (429, 5xx, auth, model not found, quota, too large); OpenAI `input_file` request shape; incomplete response → output error |

The README counts 99 tests once parametrised cases are expanded.

### 9.3 Running the tests

```bash
cd backend && pytest -q            # needs redis-server on PATH, or TEST_REDIS_URL
make test-docker                   # builds the Dockerfile's `test` stage (adds redis-server) and runs the suite
make lint                          # ruff on the backend, tsc on the frontend
```

`make test-docker` needs nothing installed on the host except Docker, so it is the most reproducible option, including on Windows.

### 9.4 Manual and exploratory checks

- `scripts/demo.sh` walks through upload → SSE → results → download with curl.
- `docs/postman_collection.json` covers every endpoint.
- To show the resilience paths, set `MOCK_FAILURE_RATE=0.3` and `MOCK_RATE_LIMIT_RATE=0.2`. Retries, cooldowns, chunk splits and PyPDF fallbacks then show up in the logs and in the UI's page strip.
- To exercise reclaim and scaling, run `docker compose up -d --scale worker=4`, then kill a worker mid-job.

---

## 10. Observability

- **Structured JSON logs** via structlog. Every line carries `request_id` (API) or `job_id`, `batch_id`, `msg_id`, `attempt` (worker), so `docker compose logs worker | grep <job_id>` traces a document from upload to summary.
- **Key events:** `upload_accepted`, `job_started`, `chunks_planned`, `llm_call_retry`, `rate_limit_cooldown`, `chunk_split`, `pages_fallback`, `job_retry_scheduled`, `reclaimed_stale_message`, `job_dead`, `job_completed`.
- **No secrets or content in logs.** API keys and passwords are never logged, and neither is document content.
- **Request IDs.** `X-Request-ID` is returned on every response and accepted from clients for correlation.
- **`GET /api/v1/stats`** reports queue lag, pending, delayed and DLQ counts, live workers and finished-job counts.
- **Health checks:**
  - `/health/live` and `/health/ready` (Redis + storage);
  - the worker heartbeat file, which the Docker healthcheck requires to be under 60 s old;
  - the Redis `PING` healthcheck.

---

## 11. Key design decisions

| Decision | Why | Trade-off |
|---|---|---|
| Async API (`202` + queue) instead of synchronous parsing | Uploads return instantly; slow work is decoupled and scales independently | Clients need SSE or polling; more moving parts |
| Redis Streams instead of RabbitMQ / Celery / SQS | One dependency for queue, state, events and rate limits; consumer groups, PEL and `XAUTOCLAIM` give at-least-once delivery with recovery | We implement retry/backoff/DLQ ourselves (about 130 lines in `queue.py`) |
| One image for API and worker | Identical dependencies; they cannot drift apart | Slightly larger API image |
| Files on a shared volume, not in Redis | Redis memory reserved for state; uploads stream to disk | Workers and API must share a volume (one host, or a network FS in production) |
| Normalise (repair + decrypt) at upload time | Early, specific errors for the user; the password never leaves the request; workers see clean files | Upload latency includes one sandboxed inspection (bounded by `UPLOAD_INSPECT_TIMEOUT_S`) |
| Sandboxed PDF parsing in a child process | Hostile files fail their own job only | About 0.3 s per call |
| Per-page results and fallbacks | A provider outage degrades pages instead of failing the document | More states to model and show |
| Strict structured LLM output with page verification | Misaligned pages are detected and retried, never silently stored | More calls when a model misbehaves (splitting) |
| Distributed rate limiter + shared cooldown | Many workers stay under one key's RPM limit | Small Redis overhead per call |
| Pub/Sub only for notifications; snapshot on (re)connect | A missed message cannot leave the UI stale | Snapshots cost a little more than deltas |
| Attempts counted before work | Even worker-crashing files terminate in the DLQ | A shutdown must explicitly give the attempt back (done) |
| TTL on results with tombstones | Bounded storage; expired IDs answer 410, not a confusing 404 | Results are not permanent |
| Mock providers on the same interface | Runs end to end with no keys; tests are deterministic and offline | The mock cannot OCR images |

---

## 12. Known limitations

- **No authentication.** Job and batch IDs are unguessable random UUIDs (128-bit). The upload history lives in the browser's local storage.
- **Results are temporary** (`RESULT_TTL_S`, default 24 h). This is by design for a processing service.
- **Shared storage.** The shared volume assumes workers and API share storage. Multi-host deployment would need object storage (for example S3) in its place.
- **LLM Markdown quality on complex layouts is best effort.** The system guarantees that failures are detected and labelled, not that formatting is perfect.
- **No cross-batch caching.** Uploading the same file in a different batch processes it again (duplicates are only detected within one upload).
- **The memory cap needs Linux.** It uses `RLIMIT_AS`. Running the worker natively on Windows keeps the timeout and crash isolation but not the memory cap; Docker always runs Linux.
