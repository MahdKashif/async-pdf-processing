import { useEffect, useState } from "react";
import ReactMarkdown from "react-markdown";
import remarkGfm from "remark-gfm";
import { api, ApiError, JobView, PageResult, ParserInfo, ParserName, TERMINAL } from "../api";
import { formatBytes, formatDuration, PAGE_STATUS_TEXT, PARSER_LABEL, STATUS_TEXT } from "../format";

interface Props {
  job: JobView;            // live status (from the batch stream)
  detail?: JobView;        // full result with pages, once finished
  parsers: ParserInfo[];
  onChanged: () => void;   // resume live updates after an action
  onDeleted: (jobId: string) => void;
}

const ACTIVE = new Set(["queued", "parsing", "summarizing", "retrying"]);

function Markdown({ children }: { children: string }) {
  // react-markdown never renders raw HTML from the content, so model output can't inject markup.
  return (
    <ReactMarkdown remarkPlugins={[remarkGfm]}
      components={{ a: ({ node: _n, ...props }) => <a {...props} target="_blank" rel="noopener noreferrer" /> }}>
      {children}
    </ReactMarkdown>
  );
}

function PageStrip({ pages, total, done, current, onSelect }: {
  pages: PageResult[] | null; total: number; done: number; current: number; onSelect: (n: number) => void;
}) {
  const slots = Array.from({ length: total }, (_, i) => pages?.[i] ?? null);
  return (
    <div className="strip" role="tablist" aria-label="Pages">
      {slots.map((page, i) => {
        const n = i + 1;
        const state = page ? page.status : n <= done ? "processed" : "waiting";
        const label = page ? `Page ${n}: ${PAGE_STATUS_TEXT[page.status]}` : `Page ${n}: ${n <= done ? "processed" : "waiting"}`;
        return (
          <button
            key={n}
            type="button"
            role="tab"
            aria-selected={current === n}
            aria-label={label}
            title={label}
            disabled={!page}
            className={`sheet-mini is-${state}${current === n ? " is-current" : ""}`}
            onClick={() => onSelect(n)}
          >
            <span aria-hidden="true">{total <= 60 ? n : ""}</span>
          </button>
        );
      })}
    </div>
  );
}

function PageReader({ page, total, onSelect }: { page: PageResult; total: number; onSelect: (n: number) => void }) {
  return (
    <section className="reader" aria-label={`Page ${page.page}`}>
      <header className="reader-head">
        <h4>Page {page.page} <span className="of">of {total}</span></h4>
        <span className={`page-status is-${page.status}`}>{PAGE_STATUS_TEXT[page.status]}</span>
        <span className="reader-method">via {page.method}</span>
        <span className="reader-nav">
          <button type="button" className="icon-button" disabled={page.page <= 1}
            onClick={() => onSelect(page.page - 1)} aria-label="Previous page">‹</button>
          <button type="button" className="icon-button" disabled={page.page >= total}
            onClick={() => onSelect(page.page + 1)} aria-label="Next page">›</button>
        </span>
      </header>
      {page.note && <p className={`page-note is-${page.status}`}>{page.note}</p>}
      {page.content ? (
        page.format === "markdown"
          ? <div className="doc-text"><Markdown>{page.content}</Markdown></div>
          : <pre className="doc-text doc-plain">{page.content}</pre>
      ) : (
        <p className="empty-page">Nothing to show for this page.</p>
      )}
    </section>
  );
}

export function JobSheet({ job, detail, parsers, onChanged, onDeleted }: Props) {
  const view = detail && detail.updated_at >= job.updated_at ? { ...job, ...detail } : { ...job, pages: detail?.pages ?? null };
  const [current, setCurrent] = useState(1);
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [retryParser, setRetryParser] = useState<ParserName>(job.parser);

  const pages = view.pages;
  const finished = TERMINAL.has(view.status);
  const progress = view.page_count ? Math.min(1, view.pages_done / view.page_count) : 0;
  const elapsed = view.started_at ? ((view.finished_at ?? Date.now() / 1000) - view.started_at) : null;
  const currentPage = pages?.[current - 1];

  useEffect(() => {
    if (pages && current > pages.length) setCurrent(1);
  }, [pages, current]);

  const act = async (fn: () => Promise<unknown>, after?: () => void) => {
    setBusy(true);
    setActionError(null);
    try {
      await fn();
      (after ?? onChanged)();
    } catch (e) {
      setActionError(e instanceof ApiError ? e.message : "The action failed. Try again.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <article className={`paper status-${view.status}`} aria-labelledby={`title-${view.job_id}`}>
      <header className="paper-head">
        <h3 id={`title-${view.job_id}`} title={view.filename}>{view.filename}</h3>
        <p className="paper-meta">
          {formatBytes(view.size_bytes)}, {view.page_count} {view.page_count === 1 ? "page" : "pages"}, {PARSER_LABEL[view.parser]}
        </p>
        <p className={`job-status is-${view.status}`} aria-live="polite">
          <span className="status-mark" aria-hidden="true" />
          {STATUS_TEXT[view.status]}
          {ACTIVE.has(view.status) && view.status === "parsing" && view.page_count > 0 &&
            `, ${view.pages_done} of ${view.page_count} pages`}
          {finished && elapsed !== null && view.status !== "cancelled" && <span className="took"> in {formatDuration(elapsed)}</span>}
        </p>
      </header>

      {ACTIVE.has(view.status) && (
        <div className="progress" role="progressbar" aria-label="Pages processed"
          aria-valuemin={0} aria-valuemax={view.page_count} aria-valuenow={view.pages_done}>
          <span style={{ transform: `scaleX(${view.status === "summarizing" ? 1 : progress})` }} />
        </div>
      )}

      {view.error && (view.status === "failed" || view.status === "dead" || view.status === "retrying") && (
        <p className={`notice ${view.status === "retrying" ? "is-warning" : "is-error"}`}>{view.error.message}</p>
      )}
      {view.warnings.length > 0 && (
        <ul className="warnings">
          {view.warnings.map((w) => <li key={w}>{w}</li>)}
        </ul>
      )}

      {view.page_count > 0 && view.status !== "failed" && (
        <PageStrip pages={pages} total={view.page_count} done={view.pages_done} current={current} onSelect={setCurrent} />
      )}

      {(view.status === "completed" || view.status === "partial") && (
        <div className="results">
          <section className="summary" aria-label="Summary">
            <h4>Summary</h4>
            {view.summary_status === "ok" && view.summary && <div className="doc-text"><Markdown>{view.summary}</Markdown></div>}
            {view.summary_status === "pending" && <p className="muted">Writing summary…</p>}
            {view.summary_status === "skipped" && <p className="muted">{view.summary_error ?? "No summary for this document."}</p>}
            {view.summary_status === "failed" && (
              <>
                <p className="notice is-error">The summary could not be written: {view.summary_error}</p>
                <button type="button" className="button-quiet" disabled={busy}
                  onClick={() => act(() => api.retrySummary(view.job_id))}>Write summary again</button>
              </>
            )}
          </section>
          {currentPage
            ? <PageReader page={currentPage} total={view.page_count} onSelect={setCurrent} />
            : <p className="muted reader">Loading pages…</p>}
        </div>
      )}

      <footer className="paper-actions">
        {ACTIVE.has(view.status) && (
          <button type="button" className="button-quiet" disabled={busy}
            onClick={() => act(() => api.cancel(view.job_id))}>Cancel</button>
        )}
        {finished && (
          <span className="retry-group">
            <label className="sr-only" htmlFor={`rp-${view.job_id}`}>Parser for reprocessing</label>
            <select id={`rp-${view.job_id}`} value={retryParser} onChange={(e) => setRetryParser(e.target.value as ParserName)}>
              {parsers.filter((p) => p.available).map((p) => <option key={p.name} value={p.name}>{PARSER_LABEL[p.name]}</option>)}
            </select>
            <button type="button" className="button-quiet" disabled={busy}
              onClick={() => act(() => api.retry(view.job_id, retryParser))}>Process again</button>
          </span>
        )}
        {(view.status === "completed" || view.status === "partial") && (
          <>
            <a className="button-quiet" href={api.downloadUrl(view.job_id, "md")}>Download Markdown</a>
            <a className="button-quiet" href={api.downloadUrl(view.job_id, "json")}>Download JSON</a>
          </>
        )}
        <button type="button" className="button-quiet is-danger" disabled={busy}
          onClick={() => {
            if (window.confirm(`Delete ${view.filename} and its results?`)) {
              void act(() => api.remove(view.job_id), () => onDeleted(view.job_id));
            }
          }}>Delete</button>
        {actionError && <p className="form-error" role="alert">{actionError}</p>}
      </footer>
    </article>
  );
}
