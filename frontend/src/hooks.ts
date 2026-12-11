import { useCallback, useEffect, useRef, useState } from "react";
import { api, ApiError, BatchView, JobView, TERMINAL } from "./api";

export type Connection = "connecting" | "live" | "polling" | "idle";

/**
 * Tracks one batch. Live updates come over Server-Sent Events; if the stream
 * fails repeatedly (proxy, network) it falls back to polling. Every (re)connect
 * starts from a full server snapshot, so a missed event can't leave stale state.
 * Full results (pages) are fetched per job once it reaches a terminal status.
 */
export function useBatch(batchId: string | null) {
  const [batch, setBatch] = useState<BatchView | null>(null);
  const [details, setDetails] = useState<Record<string, JobView>>({});
  const [connection, setConnection] = useState<Connection>("idle");
  const [error, setError] = useState<ApiError | null>(null);
  const [session, setSession] = useState(0); // bump to resume streaming after a retry
  const fetched = useRef<Map<string, number>>(new Map()); // job_id -> updated_at already fetched

  const loadDetail = useCallback(async (job: JobView, force = false) => {
    if (!force && fetched.current.get(job.job_id) === job.updated_at) return;
    fetched.current.set(job.job_id, job.updated_at);
    try {
      const full = await api.job(job.job_id);
      setDetails((d) => ({ ...d, [full.job_id]: full }));
    } catch (e) {
      if (e instanceof ApiError && (e.status === 404 || e.status === 410)) {
        setDetails((d) => {
          const { [job.job_id]: _, ...rest } = d;
          return rest;
        });
      }
    }
  }, []);

  const applySnapshot = useCallback((view: BatchView) => {
    setBatch(view);
    view.jobs.filter((j) => TERMINAL.has(j.status)).forEach((j) => void loadDetail(j));
  }, [loadDetail]);

  useEffect(() => {
    if (!batchId) return;
    let closed = false;
    let source: EventSource | null = null;
    let pollTimer: number | undefined;
    let failures = 0;

    const stop = () => {
      closed = true;
      source?.close();
      window.clearTimeout(pollTimer);
    };

    const poll = async () => {
      if (closed) return;
      setConnection("polling");
      try {
        const view = await api.batch(batchId);
        applySnapshot(view);
        if (view.done) {
          setConnection("idle");
          return;
        }
      } catch (e) {
        if (e instanceof ApiError && (e.status === 404 || e.status === 410)) {
          setError(e);
          setConnection("idle");
          return;
        }
      }
      pollTimer = window.setTimeout(poll, 3000);
    };

    const connect = () => {
      if (closed) return;
      if (typeof EventSource === "undefined") return void poll();
      setConnection("connecting");
      source = new EventSource(api.eventsUrl(batchId));
      source.addEventListener("open", () => setConnection("live"));
      source.addEventListener("snapshot", (e) => {
        failures = 0;
        setConnection("live");
        applySnapshot(JSON.parse((e as MessageEvent).data));
      });
      source.addEventListener("job", (e) => {
        const job: JobView = JSON.parse((e as MessageEvent).data).job;
        setBatch((b) => (b ? { ...b, jobs: b.jobs.map((j) => (j.job_id === job.job_id ? { ...j, ...job, summary: j.summary } : j)) } : b));
        if (TERMINAL.has(job.status)) void loadDetail(job, true);
      });
      source.addEventListener("done", () => {
        source?.close();
        setConnection("idle");
      });
      source.onerror = () => {
        failures += 1;
        // EventSource retries by itself; give up on it after a few failures and poll instead.
        if (source?.readyState === EventSource.CLOSED || failures >= 3) {
          source?.close();
          void poll();
        }
      };
    };

    setError(null);
    // Load once over plain HTTP first: gives 404/410 handling and an instant first paint.
    api.batch(batchId)
      .then((view) => {
        if (closed) return;
        applySnapshot(view);
        if (!view.done) connect();
      })
      .catch((e) => {
        if (closed) return;
        if (e instanceof ApiError && (e.status === 404 || e.status === 410)) setError(e);
        else void poll();
      });

    return stop;
  }, [batchId, session, applySnapshot, loadDetail]);

  useEffect(() => {
    setBatch(null);
    setDetails({});
    fetched.current.clear();
  }, [batchId]);

  const resume = useCallback(() => setSession((s) => s + 1), []);
  const dropJob = useCallback((jobId: string) => {
    setBatch((b) => (b ? { ...b, jobs: b.jobs.filter((j) => j.job_id !== jobId), total: b.total - 1 } : b));
  }, []);

  return { batch, details, connection, error, resume, dropJob };
}

// ── upload history (this browser only) ───────────────────────────────────────
export interface HistoryEntry {
  batch_id: string;
  created: number;
  parser: string;
  files: string[];
}

const HISTORY_KEY = "docproc.history.v1";

function readHistory(): HistoryEntry[] {
  try {
    const raw = window.localStorage.getItem(HISTORY_KEY);
    const parsed = raw ? JSON.parse(raw) : [];
    return Array.isArray(parsed) ? parsed.slice(0, 25) : [];
  } catch {
    return [];
  }
}

export function useHistory() {
  const [entries, setEntries] = useState<HistoryEntry[]>(readHistory);
  const save = (next: HistoryEntry[]) => {
    setEntries(next);
    try {
      window.localStorage.setItem(HISTORY_KEY, JSON.stringify(next));
    } catch {
      /* storage unavailable (private mode): history just isn't kept */
    }
  };
  return {
    entries,
    add: (entry: HistoryEntry) => save([entry, ...entries.filter((e) => e.batch_id !== entry.batch_id)].slice(0, 25)),
    remove: (batchId: string) => save(entries.filter((e) => e.batch_id !== batchId)),
  };
}
