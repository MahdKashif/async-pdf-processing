# Architecture Diagrams

Visual reference for the Async PDF Processing service. The diagrams are written in Mermaid, so GitHub renders them directly on the page.

The written explanation of every decision is in [ARCHITECTURE.md](ARCHITECTURE.md); setup and the API reference are in the [README](../README.md).

| # | Diagram | Answers |
|---|---|---|
| 1 | [System architecture](#1-system-architecture) | What are the parts and how do they talk? |
| 2 | [Deployment](#2-deployment-docker-compose) | What runs where, on which ports and volumes? |
| 3 | [Use cases](#3-use-cases) | Who uses the system and for what? |
| 4 | [Upload flow](#4-upload-flow) | What happens when a PDF is uploaded? |
| 5 | [Upload validation and fallbacks](#5-upload-validation-and-fallbacks) | How is a bad file caught, repaired or rejected? |
| 6 | [Queue topology](#6-queue-topology-redis-streams) | How is the queue stored and how do jobs move through it? |
| 7 | [Worker message handling](#7-worker-message-handling) | How does a worker guarantee no loss, no duplicates, no infinite loops? |
| 8 | [Job state machine](#8-job-state-machine) | Which states can a job be in? |
| 9 | [Processing pipeline](#9-processing-pipeline) | What does a worker do with one document? |
| 10 | [PyPDF parser and OCR escalation](#10-pypdf-parser-and-ocr-escalation) | How are scanned pages handled with PyPDF? |
| 11 | [LLM chunk engine fallback chain](#11-llm-chunk-engine-fallback-chain) | What happens when Gemini / GPT-5 Mini fails? |
| 12 | [LLM call policy](#12-llm-call-policy-retries-and-rate-limits) | How are retries, timeouts and rate limits handled? |
| 13 | [Summary fallbacks](#13-summary-generation-and-fallbacks) | How are summaries made, and what if they fail? |
| 14 | [Crash recovery](#14-crash-recovery-and-graceful-shutdown) | What if a worker dies or is stopped mid-job? |
| 15 | [Live updates](#15-live-updates-sse-with-polling-fallback) | How does the browser get progress, and what if streaming breaks? |
| 16 | [Logging and observability](#16-logging-and-observability) | How is a document traced end to end? |
| 17 | [Failure-mode map](#17-failure-mode-map) | Every failure, and where it is contained |
| 18 | [Architectural decisions](#18-architectural-decisions) | Why it is built this way |

**Colour key** (diagrams 5, 7 and 9 to 13):

| Colour | Meaning |
|---|---|
| 🟩 green | Success |
| 🟨 yellow | Fallback or degraded result |
| 🟥 red | Failure or rejection |
| 🟦 blue | Retry or wait |

---

## 1. System architecture

```mermaid
flowchart LR
    user(["User<br/>browser"])
    client(["API client<br/>curl / Postman / scripts"])

    subgraph fe["frontend container"]
        nginx["nginx<br/>static React app<br/>reverse proxy for /api"]
    end

    subgraph be["api container"]
        api["FastAPI<br/>validate, store, enqueue<br/>results + SSE"]
        sbx1["PDF sandbox<br/>child process<br/>inspect, repair, decrypt"]
    end

    subgraph wk["worker containers x N"]
        worker["Worker<br/>M job slots<br/>promoter, janitor, liveness"]
        sbx2["PDF sandbox<br/>child process<br/>analyse, split"]
        parsers["Parsers<br/>PyPDF / Gemini / GPT-5 Mini<br/>chunk engine + fallbacks"]
    end

    subgraph data["state"]
        redis[("Redis 7<br/>Streams, hashes,<br/>Pub/Sub, sorted sets")]
        vol[("Shared volume<br/>/data/uploads")]
    end

    subgraph ext["external LLM APIs"]
        gemini["Google Gemini<br/>parse, OCR, summary"]
        openai["OpenAI GPT-5 Mini<br/>parse, OCR"]
    end

    user -->|"HTTP :3000"| nginx
    nginx -->|"/api, /docs"| api
    client -->|"HTTP :8000"| api
    api --> sbx1
    api -->|"normalised PDF"| vol
    api -->|"job hash, XADD, PUBLISH"| redis
    redis -.->|"SSE events"| api
    redis -->|"XREADGROUP"| worker
    worker --> parsers
    parsers --> sbx2
    sbx2 --> vol
    parsers -->|"rate-limited calls"| gemini
    parsers -->|"rate-limited calls"| openai
    worker -->|"pages, summary, status,<br/>XACK, PUBLISH"| redis
```

The API never parses document content. It only validates, stores and enqueues. All slow or risky work runs in workers, and all PDF library code runs in a killable child process.

---

## 2. Deployment (Docker Compose)

```mermaid
flowchart TB
    browser(["Browser"]) -->|"localhost:3000"| fe
    tools(["curl / Postman"]) -->|"localhost:8000"| api

    subgraph host["Docker host - docker compose"]
        fe["frontend<br/>nginx:alpine<br/>port 3000 to 80<br/>healthcheck: /nginx-health"]
        api["api<br/>python:3.12-slim, uvicorn x2<br/>port 8000<br/>healthcheck: /health/ready"]
        w1["worker 1<br/>same image as api<br/>python -m app.worker.main<br/>healthcheck: heartbeat file"]
        w2["worker 2 ... N<br/>docker compose up --scale worker=N"]
        redis[("redis<br/>redis:7.4-alpine<br/>AOF on, noeviction<br/>healthcheck: PING")]
        uploads[("volume: uploads<br/>/data/uploads")]
        rdata[("volume: redis-data<br/>/data")]
    end

    fe -->|"proxy, re-resolves api via Docker DNS"| api
    api --> redis
    w1 --> redis
    w2 --> redis
    api --> uploads
    w1 --> uploads
    w2 --> uploads
    redis --> rdata
```

Start-up order is enforced by healthchecks: `redis` healthy → `api` and `worker` start → `api` healthy → `frontend` starts. Workers get a 60 s `stop_grace_period` to finish in-flight jobs.

---

## 3. Use cases

```mermaid
flowchart LR
    U(["End user<br/>web UI"])
    C(["Developer<br/>REST API"])
    O(["Operator"])

    subgraph sys["Async PDF Processing"]
        uc1(["Upload one or more PDFs"])
        uc2(["Choose parser:<br/>PyPDF / Gemini / GPT-5 Mini"])
        uc3(["Unlock password-protected PDF"])
        uc4(["Watch live progress"])
        uc5(["Read pages and summary"])
        uc6(["Download as Markdown / text / JSON"])
        uc7(["Re-process with another parser"])
        uc8(["Re-run only the summary"])
        uc9(["Cancel a running job"])
        uc10(["Delete a job and its file"])
        uc11(["Reopen a recent upload"])
        uc12(["Retry upload safely<br/>Idempotency-Key"])
        uc13(["Check health and queue stats"])
        uc14(["Scale workers"])
        uc15(["Switch mock / real LLM"])
        uc16(["Trace a job in logs"])
    end

    U --- uc1
    U --- uc2
    U --- uc3
    U --- uc4
    U --- uc5
    U --- uc6
    U --- uc7
    U --- uc8
    U --- uc9
    U --- uc10
    U --- uc11
    C --- uc1
    C --- uc4
    C --- uc5
    C --- uc6
    C --- uc12
    O --- uc13
    O --- uc14
    O --- uc15
    O --- uc16
```

| Use case | UI | API |
|---|---|---|
| Upload PDFs, choose parser, give password | Upload panel | `POST /api/v1/documents` |
| Watch live progress | Batch view, page strip | `GET /api/v1/batches/{id}/events` (SSE), `GET /api/v1/batches/{id}` |
| Read pages and summary | Job sheet | `GET /api/v1/jobs/{id}`, `GET /api/v1/jobs/{id}/pages` |
| Download results | "Download Markdown / JSON" | `GET /api/v1/jobs/{id}/download?format=md\|txt\|json` |
| Re-process with another parser | "Process again" | `POST /api/v1/jobs/{id}/retry` |
| Re-run the summary only | "Write summary again" | `POST /api/v1/jobs/{id}/summary/retry` |
| Cancel / delete | "Cancel" / "Delete" | `POST /api/v1/jobs/{id}/cancel`, `DELETE /api/v1/jobs/{id}` |
| Reopen a recent upload | "Recent uploads" (browser local storage) | `GET /api/v1/batches/{id}` |
| Safe upload retry | n/a | `Idempotency-Key` header |
| Health and queue stats | n/a | `/health/live`, `/health/ready`, `GET /api/v1/stats` |
| Scale, switch LLM mode, trace logs | n/a | `docker compose up --scale worker=N`, `.env`, `docker compose logs` |

---

## 4. Upload flow

```mermaid
sequenceDiagram
    autonumber
    actor User
    participant N as nginx
    participant A as FastAPI
    participant S as PDF sandbox
    participant V as Volume
    participant R as Redis

    User->>N: POST /api/v1/documents (files, parser, password?)
    N->>A: stream request body
    A->>A: middleware - Content-Length over limit gives 413
    A->>A: check parser, file count, Idempotency-Key
    A->>R: queue depth and free disk check
    alt backlog full or disk low
        A-->>User: 429 Retry-After 60 or 507
    end
    loop each file, independently
        A->>V: stream to tmp in 1 MB chunks, SHA-256, size cap
        A->>A: empty? magic bytes %PDF-? duplicate in batch?
        A->>S: inspect_and_normalize (timeout, memory cap)
        S->>V: write repaired / decrypted copy as job_id.pdf
        S-->>A: page count and warnings, or error code
        A->>R: HSET job hash, SADD batch, tombstones
        A->>R: XADD docs:jobs {job_id, action=process}
        A->>R: PUBLISH events:batch:id
    end
    A-->>User: 202 Accepted - batch_id, accepted[], rejected[], events_url
    Note over User,R: The password is used only inside the sandbox. It is never stored, queued or logged.
```

---

## 5. Upload validation and fallbacks

```mermaid
flowchart TD
    start(["File received"]) --> size{"Larger than<br/>MAX_FILE_SIZE_MB?"}
    size -->|"yes"| r1["Reject 413<br/>file_too_large"]
    size -->|"no"| empty{"0 bytes?"}
    empty -->|"yes"| r2["Reject 400<br/>empty_file"]
    empty -->|"no"| magic{"%PDF- in first 1 KB?"}
    magic -->|"no"| r3["Reject 415<br/>not_pdf"]
    magic -->|"yes"| dup{"Same SHA-256 already<br/>in this upload?"}
    dup -->|"yes"| r4["Reject<br/>duplicate_in_batch"]
    dup -->|"no"| open{"pypdf opens it?"}

    open -->|"yes, encrypted"| pw
    open -->|"yes, plain"| ok1["Copy as is"]
    open -->|"no, broken structure"| repair{"qpdf / pikepdf<br/>can repair?"}
    repair -->|"yes"| fix["Save repaired copy<br/>+ warning"]
    repair -->|"password error"| pw
    repair -->|"no"| r5["Reject<br/>pdf_unreadable"]

    pw{"Opens with empty<br/>user password?"} -->|"yes, owner-only"| own["Decrypted copy<br/>+ restrictions warning"]
    pw -->|"no"| given{"Password supplied?"}
    given -->|"no"| r6["Reject<br/>password_required"]
    given -->|"yes"| right{"Correct?"}
    right -->|"no"| r7["Reject<br/>wrong_password"]
    right -->|"yes"| dec["Decrypted copy"]

    ok1 --> pages
    fix --> pages
    own --> pages
    dec --> pages
    pages{"Page count"} -->|"0"| r8["Reject<br/>no_pages"]
    pages -->|"over MAX_PAGES_PER_FILE"| r9["Reject<br/>too_many_pages"]
    pages -->|"ok"| att{"Embedded<br/>attachments?"}
    att -->|"yes"| warn["Warning: only the main<br/>document is processed"]
    att -->|"no"| accept(["Accept: create job, enqueue"])
    warn --> accept

    sbx["Sandbox: timeout, crash or memory cap"] -.->|"any step above"| r10["Reject<br/>pdf_too_complex"]

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef warnc fill:#fff4cc,stroke:#b7950b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    class r1,r2,r3,r4,r5,r6,r7,r8,r9,r10 bad
    class fix,own,warn warnc
    class accept,ok1,dec good
```

**Partial accept:** each file goes through this flow independently. Valid files are queued even if others in the same upload are rejected. The request fails only when *no* file is accepted.

---

## 6. Queue topology (Redis Streams)

```mermaid
flowchart LR
    api["API<br/>upload / retry /<br/>summary retry"] -->|"XADD<br/>job_id, action"| stream

    subgraph redisq["Redis"]
        stream[["docs:jobs<br/>Stream, group: workers<br/>MAXLEN ~100000"]]
        pel[("Pending Entries List<br/>delivered, not yet acked")]
        delayed[("docs:jobs:delayed<br/>sorted set<br/>score = due time")]
        dlq[["docs:jobs:dlq<br/>Stream<br/>job_id, reason, attempts"]]
        lock[("job:id:lock<br/>SET NX EX")]
    end

    stream -->|"XREADGROUP ><br/>one message per slot"| pel
    pel -->|"delivered to"| w["Worker slot"]
    w -->|"heartbeat: XCLAIM idle=0<br/>+ refresh lock"| pel
    w -->|"success, permanent failure,<br/>cancel: XACK + XDEL"| done(["removed"])
    w -->|"transient failure:<br/>ZADD due = now + backoff,<br/>then XACK"| delayed
    delayed -->|"promoter every 1 s<br/>Lua: ZRANGEBYSCORE, ZREM, XADD"| stream
    w -->|"attempts exhausted:<br/>XADD dlq, then XACK"| dlq
    pel -->|"idle over VISIBILITY_TIMEOUT_S<br/>XAUTOCLAIM by another worker"| w2["Other worker slot"]
    w --- lock
    w2 --- lock
```

| Key | Type | Holds |
|---|---|---|
| `docs:jobs` | Stream + consumer group `workers` | Work items `{job_id, action}`, where `action` is `process` or `summary` |
| `docs:jobs:delayed` | Sorted set | Jobs waiting for their retry backoff |
| `docs:jobs:dlq` | Stream | Jobs that exhausted `MAX_JOB_ATTEMPTS` |
| `job:{id}` | Hash | Status, parser, progress, attempts, errors, warnings, stats |
| `job:{id}:pages` | Hash | One `PageResult` JSON per page |
| `job:{id}:summary` | String | Summary Markdown |
| `job:{id}:lock` | String | Owner of the job, with a TTL below the visibility timeout |
| `batch:{id}` | Set | Job IDs of one upload |
| `events:batch:{id}` | Pub/Sub | Live notifications |
| `ratelimit:{provider}` | Sorted set | Fleet-wide requests in the last 60 s |
| `idem:{key}` | String | Stored upload response for replay |
| `seen:job:{id}` | String | Tombstone, so expired IDs answer 410 |

---

## 7. Worker message handling

```mermaid
flowchart TD
    msg(["Message from XREADGROUP<br/>or XAUTOCLAIM"]) --> exists{"job:id exists?"}
    exists -->|"no - expired or deleted"| ack0["XACK, skip"]
    exists -->|"yes"| cancel{"cancel_requested?"}
    cancel -->|"yes"| c1["status = cancelled<br/>XACK"]
    cancel -->|"no"| term{"action = process<br/>and already terminal?"}
    term -->|"yes - duplicate delivery"| ack1["XACK, skip"]
    term -->|"no"| lock{"SET job:id:lock NX"}
    lock -->|"held by another worker"| leave["Leave pending, do NOT ack<br/>safety net if that worker dies"]
    lock -->|"acquired"| hb["Start heartbeat<br/>refresh lock + XCLAIM own message"]
    hb --> kind{"action"}
    kind -->|"summary"| sum["Re-run summary only<br/>never auto-retried"] --> ackS["XACK"]
    kind -->|"process"| inc["HINCRBY attempts<br/>BEFORE doing any work"]
    inc --> max{"attempts over<br/>MAX_JOB_ATTEMPTS?"}
    max -->|"yes"| dead["status = dead<br/>XADD dlq, XACK"]
    max -->|"no"| run["Run pipeline"]
    run -->|"ok"| okk["completed or partial<br/>XACK"]
    run -->|"JobCancelled"| can["cancelled, XACK"]
    run -->|"permanent error<br/>bad file, file missing"| fail["failed + error code<br/>XACK"]
    run -->|"transient error"| last{"last attempt?"}
    last -->|"yes"| dead
    last -->|"no"| retry["status = retrying<br/>ZADD delayed, backoff 5 s x 2^n<br/>jitter, max 300 s, then XACK"]
    run -->|"SIGTERM after grace period"| shut["give attempt back<br/>status = queued<br/>leave message pending"]

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    classDef wait fill:#dbeafe,stroke:#1f4e9c,color:#000
    class dead,fail bad
    class okk good
    class retry,leave,shut wait
```

How each guarantee is met:

| Guarantee | Mechanism |
|---|---|
| No lost jobs | A message is acked only after its outcome is stored |
| No duplicate processing | Per-job lock, plus a check for jobs that are already terminal |
| No infinite loops | Attempts are counted *before* work starts, so a worker-killing file still ends in the DLQ |
| Long jobs are not stolen | The heartbeat resets the message's idle time |

---

## 8. Job state machine

```mermaid
stateDiagram-v2
    [*] --> queued : upload accepted
    queued --> parsing : worker picks it up
    parsing --> summarizing : pages saved
    summarizing --> completed : all pages extracted
    summarizing --> partial : some pages failed by every method
    parsing --> retrying : transient error
    summarizing --> retrying : transient error
    retrying --> queued : backoff expires, promoter re-enqueues
    parsing --> dead : attempts exhausted, sent to DLQ
    summarizing --> dead : attempts exhausted, sent to DLQ
    parsing --> failed : permanent error
    queued --> cancelled : cancel
    retrying --> cancelled : cancel
    parsing --> cancelled : cancel seen at checkpoint
    summarizing --> cancelled : cancel seen at checkpoint
    parsing --> queued : graceful shutdown, attempt returned
    completed --> summarizing : summary retry
    partial --> summarizing : summary retry
    completed --> queued : process again
    partial --> queued : process again
    failed --> queued : process again
    dead --> queued : process again
    cancelled --> queued : process again
    completed --> [*]
    partial --> [*]
    failed --> [*]
    dead --> [*]
    cancelled --> [*]
```

**Page-level outcomes** sit inside each job:

| Status | Meaning |
|---|---|
| `ok` | Extracted by the chosen method |
| `fallback` | Produced by a fallback method, with the reason in its note |
| `empty` | Blank page, or a scan with no OCR available |
| `failed` | Unreadable by any method |

**Summary status** is tracked separately: `pending`, `ok`, `failed` or `skipped`.

---

## 9. Processing pipeline

```mermaid
sequenceDiagram
    autonumber
    participant W as Worker slot
    participant R as Redis
    participant S as PDF sandbox
    participant P as Parser
    participant L as LLM API
    participant G as Gemini summary

    W->>R: status = parsing, publish event
    W->>W: file exists on volume? else fail file_missing
    loop pages in ranges of 25
        W->>S: analyze_pages(range) - text, kind, images, form fields
        alt range crashes or times out
            W->>S: retry each page alone with a shorter timeout
            Note right of S: only truly broken pages are marked with an error
        end
    end
    W->>R: check cancel flag
    W->>P: parse(context)
    alt PyPDF
        P->>P: use extracted text per page
        opt scanned pages and OCR escalation on
            P->>L: Gemini OCR via the chunk engine
        end
    else Gemini or GPT-5 Mini
        P->>S: split into chunks of at most 8 pages and 15 MB
        P->>L: send chunks concurrently, validate JSON
        Note right of L: split, retry and fall back per page (diagram 11)
    end
    P-->>W: one PageResult per page
    W->>R: HSET job:id:pages, status = summarizing
    W->>G: summarize (map-reduce if long)
    alt summary fails
        Note right of G: job still completes, summary_status = failed
    end
    W->>R: status = completed or partial, warnings, stats
    W->>R: XACK, release lock, publish event
```

---

## 10. PyPDF parser and OCR escalation

```mermaid
flowchart TD
    p(["Page from sandboxed analysis"]) --> hasText{"Has text?"}
    hasText -->|"yes"| ok["ok<br/>method: pypdf"]
    hasText -->|"no"| err{"Analysis error?"}
    err -->|"yes"| f["failed<br/>note: could not read page"]
    err -->|"no"| kind{"Kind"}
    kind -->|"blank"| e1["empty<br/>Blank page"]
    kind -->|"image_only - scanned"| esc{"OCR escalation on<br/>and Gemini available?"}
    esc -->|"no"| e2["empty<br/>Use Gemini or GPT-5 Mini for OCR<br/>+ job warning"]
    esc -->|"yes"| ocr["Gemini OCR<br/>via chunk engine"]
    ocr -->|"text returned"| fb["fallback<br/>transcribed with Gemini OCR"]
    ocr -->|"mock mode or failure"| e3["empty<br/>+ job warning with hint"]

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef warnc fill:#fff4cc,stroke:#b7950b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    class f bad
    class fb,e2,e3 warnc
    class ok good
```

---

## 11. LLM chunk engine fallback chain

Used by the Gemini and GPT-5 Mini parsers, and by PyPDF's OCR escalation.

```mermaid
flowchart TD
    plan(["Pages to parse"]) --> group["Group consecutive pages<br/>at most CHUNK_MAX_PAGES = 8"]
    group --> bytes{"Chunk bytes over<br/>CHUNK_MAX_BYTES_MB = 15?"}
    bytes -->|"yes, and more than 1 page"| halve["Halve the chunk"] --> bytes
    bytes -->|"no"| perm{"Permanent provider error<br/>already seen in this job?"}
    perm -->|"yes"| fbk
    perm -->|"no"| call["Call LLM with retry policy<br/>diagram 12"]

    call -->|"valid JSON, page numbers 1..n match"| check{"Empty markdown for a page<br/>with 200 or more chars of text?"}
    check -->|"no"| okp["ok<br/>+ missing form fields appended"]
    check -->|"yes, multi-page chunk"| split
    check -->|"yes, single page"| fbk

    call -->|"LLMOutputError<br/>bad JSON, truncated, safety block,<br/>wrong page count, too large"| multi{"More than 1 page?"}
    multi -->|"yes"| split["Split chunk in half<br/>retry each half"] --> call
    multi -->|"no"| fbk

    call -->|"LLMPermanentError<br/>bad key, unknown model, no quota"| mark["Record error once<br/>+ job warning<br/>short-circuit the rest"] --> fbk
    call -->|"retries exhausted<br/>timeout, 5xx, network, 429"| fbk

    fbk{"PyPDF text<br/>exists for the page?"} -->|"yes"| fallback["fallback<br/>method: pypdf (fallback)<br/>note: reason"]
    fbk -->|"no"| failp["failed<br/>or empty for OCR escalation"]

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef warnc fill:#fff4cc,stroke:#b7950b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    classDef wait fill:#dbeafe,stroke:#1f4e9c,color:#000
    class failp bad
    class fallback,mark warnc
    class okp good
    class split,halve wait
```

The result is that a provider outage degrades individual pages to PyPDF text instead of failing the whole document. If any page ends `failed`, the job ends `partial`.

---

## 12. LLM call policy (retries and rate limits)

```mermaid
flowchart TD
    s(["LLM call"]) --> acq{"Rate limiter<br/>Redis Lua, shared by all workers"}
    acq -->|"cooldown key set<br/>after a 429"| waitc["Wait out the cooldown"] --> acq
    acq -->|"60 s window full<br/>GEMINI_RPM / OPENAI_RPM"| waitw["Wait until the oldest<br/>request leaves the window"] --> acq
    acq -->|"slot free"| send["Send request<br/>outer timeout = SDK timeout x 1.25 + 5 s"]
    send -->|"success"| ok(["Return result"])
    send -->|"429"| cool["Set shared cooldown<br/>provider retry_after, 1 to 600 s"] --> retry
    send -->|"timeout, 5xx, network"| retry{"attempt within<br/>LLM_MAX_RETRIES = 4?"}
    retry -->|"yes"| back["Sleep max(retry_after, 2 s x 2^n)<br/>capped at 60 s, jitter 0.8 to 1.2"] --> acq
    retry -->|"no"| give(["Raise retryable error<br/>caller falls back"])
    send -->|"401/403, 404 model, quota exhausted"| perm(["Raise permanent error<br/>no retry"])
    send -->|"bad or truncated output"| out(["Raise output error<br/>caller splits the chunk"])

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    classDef wait fill:#dbeafe,stroke:#1f4e9c,color:#000
    class perm,give bad
    class ok good
    class waitc,waitw,back,cool wait
```

---

## 13. Summary generation and fallbacks

```mermaid
flowchart TD
    s(["Pages saved"]) --> dis{"GEMINI_MODE = disabled?"}
    dis -->|"yes"| skip1["summary_status = skipped"]
    dis -->|"no"| txt["Collect ok and fallback pages"]
    txt --> enough{"Under 40 characters<br/>of text in total?"}
    enough -->|"yes - scans, blanks"| skip2["summary_status = skipped<br/>reason given"]
    enough -->|"no"| fits{"Fits in<br/>SUMMARY_MAX_INPUT_CHARS<br/>120 000?"}
    fits -->|"yes"| one["One summary call"]
    fits -->|"no"| map["Map: pack pages into sections<br/>summarise sections in parallel"]
    map --> red{"Section summaries fit?"}
    red -->|"no, up to 5 levels"| map2["Pack and summarise again"] --> red
    red -->|"yes"| comb["Reduce: combine into<br/>the final summary"]
    one --> res{"Succeeded?"}
    comb --> res
    res -->|"yes"| ok["summary_status = ok"]
    res -->|"no"| fail["summary_status = failed<br/>job still completes with its pages<br/>user can re-run the summary"]

    classDef bad fill:#fde2e1,stroke:#c0392b,color:#000
    classDef warnc fill:#fff4cc,stroke:#b7950b,color:#000
    classDef good fill:#dff5e1,stroke:#1e8449,color:#000
    class fail bad
    class skip1,skip2 warnc
    class ok good
```

---

## 14. Crash recovery and graceful shutdown

```mermaid
sequenceDiagram
    autonumber
    participant W1 as Worker 1
    participant R as Redis
    participant W2 as Worker 2

    W1->>R: XREADGROUP gets job X
    W1->>R: SET job:X:lock NX (TTL = 80 percent of visibility timeout)
    W1->>R: HINCRBY attempts
    loop every 30 s while alive
        W1->>R: refresh lock + XCLAIM own message (idle reset)
    end
    Note over W1: Worker 1 crashes - no ack, heartbeat stops
    Note over R: the lock expires first, then the message becomes idle
    W2->>R: XAUTOCLAIM messages idle over 300 s
    R-->>W2: job X
    W2->>R: SET job:X:lock NX succeeds
    W2->>R: HINCRBY attempts, run the pipeline
    W2->>R: store the outcome, then XACK
    Note over W1,W2: If job X crashes every worker, attempts reach the maximum and it goes to the DLQ.

    rect rgb(235, 245, 255)
    Note over W1,R: Graceful shutdown (SIGTERM)
    W1->>W1: stop reading new messages
    W1->>W1: wait up to SHUTDOWN_GRACE_S for in-flight jobs
    W1->>R: unfinished job: attempts minus 1, status = queued, no ack
    W1->>R: release lock, delete worker key
    W2->>R: later reclaims the pending message
    end
```

---

## 15. Live updates (SSE with polling fallback)

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser
    participant N as nginx
    participant A as FastAPI
    participant R as Redis

    B->>A: GET /batches/id (first paint, clean 404 / 410)
    B->>N: EventSource /batches/id/events
    N->>A: proxy, buffering off, 1 h read timeout
    A->>R: SUBSCRIBE events:batch:id (before the snapshot, so nothing is missed)
    A->>R: read every job hash
    A-->>B: event snapshot (full state)
    loop until every job is terminal
        R-->>A: PUBLISH from a worker
        A-->>B: event job
        A-->>B: ping comment every 15 s, full snapshot every 30 s
    end
    A-->>B: event done
    B->>A: GET /jobs/id for full pages of finished jobs

    alt stream drops
        B->>A: EventSource reconnects and gets a fresh snapshot
    else 3 consecutive failures or proxy blocks streaming
        loop every 3 s until done
            B->>A: GET /batches/id
        end
    end
```

Pub/Sub is fire-and-forget, so it is only used for notifications. The job hash is the source of truth, and every (re)connect starts with a full snapshot.

---

## 16. Logging and observability

```mermaid
flowchart LR
    subgraph sources["Where logs come from"]
        mw["HTTP middleware<br/>request_id, method, path,<br/>status, duration_ms"]
        up["Upload route<br/>upload_accepted, file_rejected"]
        proc["Job processor<br/>job_started, job_completed,<br/>job_retry_scheduled, job_dead,<br/>job_failed_permanently, job_cancelled"]
        chunk["Chunk engine<br/>chunks_planned, chunk_split,<br/>pages_fallback, llm_permanent_error"]
        pol["Call policy<br/>llm_call_retry, llm_call_gave_up,<br/>rate_limit_cooldown"]
        wk["Worker loop<br/>reclaimed_stale_message,<br/>retries_promoted, janitor_removed_files,<br/>job_interrupted_by_shutdown"]
    end

    ctx["structlog context binding<br/>request_id for API lines<br/>job_id, batch_id, msg_id, attempt<br/>for worker lines"]
    out["JSON lines to stdout<br/>no keys, passwords or<br/>document content"]
    dc["docker compose logs<br/>grep job_id traces upload<br/>to summary across containers"]

    mw --> ctx
    up --> ctx
    proc --> ctx
    chunk --> ctx
    pol --> ctx
    wk --> ctx
    ctx --> out --> dc

    subgraph metrics["Metrics and health"]
        st["GET /api/v1/stats<br/>lag, pending, delayed, DLQ,<br/>live workers, finished counts"]
        js["Per-job stats<br/>timings, LLM calls, splits,<br/>fallback pages, page kinds"]
        hl["/health/live, /health/ready<br/>Redis + storage"]
        hc["Docker healthchecks<br/>api ready, worker heartbeat file,<br/>redis PING, nginx"]
    end

    req["X-Request-ID header<br/>returned on every response,<br/>accepted from clients"] --- mw
```

To trace one document from upload to summary across containers:

```bash
docker compose logs api worker | grep <job_id>
```

---

## 17. Failure-mode map

Where each failure is detected, and how far its effect reaches.

```mermaid
flowchart TB
    subgraph req["Contained to the request"]
        a1["Oversized body - 413 before reading"]
        a2["Queue full - 429 Retry-After"]
        a3["Disk low - 507"]
        a4["Redis down - 503 Retry-After"]
        a5["Duplicate retry - Idempotency-Key replay"]
    end
    subgraph file["Contained to one file"]
        b1["Not a PDF, empty, too big, too many pages"]
        b2["Wrong or missing password"]
        b3["Corrupt and unrepairable"]
        b4["Hostile PDF - sandbox kill"]
    end
    subgraph job["Contained to one job"]
        c1["Transient error - retry with backoff"]
        c2["Crashes every time - DLQ"]
        c3["File missing - failed"]
        c4["Cancel / delete - stops at checkpoint"]
    end
    subgraph page["Contained to one page"]
        d1["Unreadable page - failed, job partial"]
        d2["LLM outage or bad output - PyPDF fallback"]
        d3["Scan without OCR - empty with guidance"]
    end
    subgraph feature["Contained to one feature"]
        e1["Summary fails - pages kept, re-run later"]
        e2["SSE blocked - polling"]
        e3["Pub/Sub message lost - next snapshot"]
    end
    subgraph fleet["Handled fleet-wide"]
        f1["Rate limit - shared cooldown"]
        f2["Worker crash - XAUTOCLAIM by another"]
        f3["Bad API key - short-circuit to fallback"]
        f4["Orphaned files - janitor"]
    end
```

---

## 18. Architectural decisions

```mermaid
flowchart LR
    goal(["Goals: responsive uploads,<br/>never lose a job, survive bad PDFs<br/>and flaky LLMs, scale out"])

    goal --> d1["Async 202 + queue"]
    goal --> d2["Redis Streams"]
    goal --> d3["Sandboxed PDF parsing"]
    goal --> d4["Per-page fallbacks"]
    goal --> d5["Strict structured LLM output"]
    goal --> d6["Distributed rate limiter"]
    goal --> d7["SSE + snapshot + polling"]
    goal --> d8["Mock providers, same interface"]

    d1 --> o1["Fast uploads,<br/>independent worker scaling"]
    d2 --> o2["At-least-once delivery,<br/>one dependency"]
    d3 --> o3["A bad file fails only its own job"]
    d4 --> o4["Outages degrade pages,<br/>not documents"]
    d5 --> o5["Misaligned pages detected,<br/>never stored silently"]
    d6 --> o6["N workers act as one API client"]
    d7 --> o7["UI never stale,<br/>works behind strict proxies"]
    d8 --> o8["Runs and tests with no keys"]
```

| # | Decision | Alternatives considered | Why this one | Trade-off |
|---|---|---|---|---|
| 1 | **Async API** (`202` + queue + workers) | Parse inside the request | Uploads return in milliseconds; slow work scales separately; no HTTP timeouts on big files | Clients need SSE or polling |
| 2 | **Redis Streams** as the queue | RabbitMQ, Celery, SQS, Redis lists | Consumer groups, Pending Entries List and `XAUTOCLAIM` give at-least-once delivery with crash recovery. Redis is already needed for state, events and rate limits, so this is one dependency instead of two. | Retry, backoff and DLQ are implemented in our code |
| 3 | **Same image for API and worker** | Separate images | Dependencies can never drift apart | Slightly larger API image |
| 4 | **Files on a shared volume**, state in Redis | PDFs stored in Redis | Redis memory stays for state; uploads stream to disk | Multi-host deployment needs object storage |
| 5 | **Repair and decrypt at upload** | Do it in the worker | Users get specific errors immediately; the password never leaves the request; workers only see clean files | Upload latency includes one sandboxed inspection |
| 6 | **PDF work in a killable child process** | In-process parsing | Timeouts, memory caps and crash isolation: one hostile file fails only its own job | About 0.3 s start-up per call (amortised in 25-page ranges) |
| 7 | **Per-page results and fallbacks** | All-or-nothing per document | A provider outage degrades some pages instead of failing the document | More states to model and show |
| 8 | **Strict JSON output with page-number checks** | Free-text Markdown | Misaligned or truncated output is detected and retried, never stored silently | Extra calls when a model misbehaves |
| 9 | **Adaptive chunking** by page count *and* bytes | Fixed page count | A heavy scan gets its own chunk; light text pages are batched | Extra sandboxed split calls |
| 10 | **Distributed sliding-window rate limiter + shared cooldown** | Per-process limits | Rate limits apply per API key, so the whole fleet must respect them together | Small Redis overhead per call |
| 11 | **Attempts counted before work** | Count on failure | Even a file that kills the worker ends in the DLQ | Shutdown must give the attempt back (done) |
| 12 | **Lock TTL shorter than the visibility timeout** | Independent timeouts | A reclaimed job always finds the lock free | Configuration validated at startup (visibility timeout must be at least 3 heartbeats) |
| 13 | **Pub/Sub for notifications only, snapshot on (re)connect** | Event sourcing over Pub/Sub | A lost message can never leave the UI stale | Snapshots are larger than deltas |
| 14 | **TTL on results, with tombstones** | Keep results forever | Bounded storage; expired IDs answer `410 Gone`, not a confusing `404` | Results are temporary by design |
| 15 | **Mock LLM providers on the same interface** | Feature flags / skip LLM paths | The full system and the test suite run with no keys and no network | The mock cannot OCR images |
| 16 | **Structured JSON logs with bound context** | Plain text logs | One `grep job_id` traces a document across containers | Less readable raw (use `LOG_FORMAT=console` locally) |
