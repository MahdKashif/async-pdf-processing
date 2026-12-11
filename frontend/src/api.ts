// Typed client for the backend API. Every error is normalised to ApiError
// carrying the server's {code, message, request_id} envelope.

export type ParserName = "pypdf" | "gemini" | "openai";
export type JobStatus =
  | "queued" | "parsing" | "summarizing" | "retrying"
  | "completed" | "partial" | "failed" | "dead" | "cancelled";
export type PageStatus = "ok" | "fallback" | "empty" | "failed";
export type PageKind = "text" | "image_only" | "blank";
export type SummaryStatus = "pending" | "ok" | "skipped" | "failed";

export const TERMINAL: ReadonlySet<JobStatus> = new Set([
  "completed", "partial", "failed", "dead", "cancelled",
]);

export interface ParserInfo {
  name: ParserName;
  label: string;
  available: boolean;
  mode: "real" | "mock" | "builtin" | "disabled";
  output_format: "text" | "markdown";
  description: string;
}

export interface ClientConfig {
  max_file_size_mb: number;
  max_files_per_upload: number;
  max_pages_per_file: number;
  result_ttl_hours: number;
}

export interface PageResult {
  page: number;
  content: string;
  format: "text" | "markdown";
  kind: PageKind;
  status: PageStatus;
  method: string;
  char_count: number;
  note: string | null;
}

export interface JobView {
  job_id: string;
  batch_id: string;
  filename: string;
  parser: ParserName;
  status: JobStatus;
  size_bytes: number;
  page_count: number;
  pages_done: number;
  attempts: number;
  created_at: number;
  updated_at: number;
  started_at: number | null;
  finished_at: number | null;
  error: { code: string; message: string } | null;
  warnings: string[];
  summary_status: SummaryStatus;
  summary: string | null;
  summary_error: string | null;
  stats: Record<string, unknown>;
  pages: PageResult[] | null;
}

export interface BatchView {
  batch_id: string;
  total: number;
  counts: Record<string, number>;
  done: boolean;
  jobs: JobView[];
}

export interface UploadResponse {
  batch_id: string;
  parser: ParserName;
  accepted: { job_id: string; filename: string; size_bytes: number; page_count: number; warnings: string[] }[];
  rejected: { filename: string; code: string; message: string }[];
  status_url: string;
  events_url: string;
}

export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
    public requestId?: string,
    public details?: unknown,
  ) {
    super(message);
  }
}

const BASE = "/api/v1";

async function toApiError(res: Response): Promise<ApiError> {
  try {
    const body = await res.json();
    const e = body?.error;
    if (e) return new ApiError(res.status, e.code, e.message, e.request_id, e.details);
  } catch {
    /* non-JSON body (proxy error page etc.) */
  }
  const fallback = res.status === 502 || res.status === 504
    ? "The server is not reachable right now. Check that the API is running."
    : `Request failed with status ${res.status}.`;
  return new ApiError(res.status, "http_error", fallback);
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    res = await fetch(BASE + path, init);
  } catch {
    throw new ApiError(0, "network_error", "Could not reach the server. Check your connection.");
  }
  if (!res.ok) throw await toApiError(res);
  if (res.status === 204) return undefined as T;
  return res.json() as Promise<T>;
}

export const api = {
  parsers: () => request<ParserInfo[]>("/parsers"),
  config: () => request<ClientConfig>("/config"),
  batch: (id: string) => request<BatchView>(`/batches/${id}`),
  job: (id: string) => request<JobView>(`/jobs/${id}`),
  retry: (id: string, parser?: ParserName) =>
    request<JobView>(`/jobs/${id}/retry`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(parser ? { parser } : {}),
    }),
  retrySummary: (id: string) => request<JobView>(`/jobs/${id}/summary/retry`, { method: "POST" }),
  cancel: (id: string) => request<JobView>(`/jobs/${id}/cancel`, { method: "POST" }),
  remove: (id: string) => request<void>(`/jobs/${id}`, { method: "DELETE" }),
  downloadUrl: (id: string, format: "md" | "json") => `${BASE}/jobs/${id}/download?format=${format}`,
  eventsUrl: (batchId: string) => `${BASE}/batches/${batchId}/events`,

  /** Upload with progress (fetch has no upload progress events, so XHR). */
  upload(
    files: File[],
    parser: ParserName,
    password: string,
    onProgress: (fraction: number) => void,
  ): Promise<UploadResponse> {
    return new Promise((resolve, reject) => {
      const form = new FormData();
      form.append("parser", parser);
      if (password) form.append("password", password);
      files.forEach((f) => form.append("files", f, f.name));

      const xhr = new XMLHttpRequest();
      xhr.open("POST", `${BASE}/documents`);
      // Same key for automatic resends of this exact submission; the server replays instead of duplicating.
      xhr.setRequestHeader("Idempotency-Key", crypto.randomUUID());
      xhr.upload.onprogress = (e) => e.lengthComputable && onProgress(e.loaded / e.total);
      xhr.onerror = () => reject(new ApiError(0, "network_error", "The upload was interrupted. Try again."));
      xhr.ontimeout = () => reject(new ApiError(0, "timeout", "The upload timed out. Try again."));
      xhr.onload = () => {
        let body: any = null;
        try {
          body = JSON.parse(xhr.responseText);
        } catch {
          /* ignore */
        }
        if (xhr.status >= 200 && xhr.status < 300 && body) return resolve(body as UploadResponse);
        const e = body?.error;
        reject(e
          ? new ApiError(xhr.status, e.code, e.message, e.request_id, e.details)
          : new ApiError(xhr.status, "http_error", `Upload failed with status ${xhr.status}.`));
      };
      xhr.send(form);
    });
  },
};
