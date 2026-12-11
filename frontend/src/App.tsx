import { useEffect, useState } from "react";
import { api, ClientConfig, ParserInfo, UploadResponse } from "./api";
import { JobSheet } from "./components/JobSheet";
import { UploadPanel } from "./components/UploadPanel";
import { timeAgo, PARSER_LABEL } from "./format";
import { useBatch, useHistory } from "./hooks";

const FALLBACK_PARSERS: ParserInfo[] = [
  { name: "pypdf", label: "PyPDF", available: true, mode: "builtin", output_format: "text",
    description: "Fast local text extraction." },
];

function batchFromUrl(): string | null {
  const id = new URLSearchParams(window.location.search).get("batch");
  return id && /^[0-9a-f]{32}$/.test(id) ? id : null;
}

export default function App() {
  const [parsers, setParsers] = useState<ParserInfo[]>(FALLBACK_PARSERS);
  const [config, setConfig] = useState<ClientConfig | null>(null);
  const [serverDown, setServerDown] = useState(false);
  const history = useHistory();
  const [batchId, setBatchId] = useState<string | null>(() => batchFromUrl() ?? history.entries[0]?.batch_id ?? null);
  const { batch, details, connection, error, resume, dropJob } = useBatch(batchId);

  useEffect(() => {
    Promise.all([api.parsers(), api.config()])
      .then(([p, c]) => {
        setParsers(p);
        setConfig(c);
        setServerDown(false);
      })
      .catch(() => setServerDown(true));
  }, []);

  useEffect(() => {
    const url = new URL(window.location.href);
    if (batchId) url.searchParams.set("batch", batchId);
    else url.searchParams.delete("batch");
    window.history.replaceState(null, "", url);
  }, [batchId]);

  useEffect(() => {
    if (error && batchId) history.remove(batchId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [error]);

  const onUploaded = (res: UploadResponse) => {
    history.add({ batch_id: res.batch_id, created: Date.now() / 1000, parser: res.parser,
      files: res.accepted.map((a) => a.filename) });
    setBatchId(res.batch_id);
  };

  return (
    <div className="desk">
      <aside className="rail">
        <header className="brand">
          <h1>PDF Reader Desk</h1>
          <p>Upload PDFs, get the text of every page and a summary of each file.</p>
        </header>

        {serverDown && (
          <p className="notice is-error" role="alert">
            The server isn’t responding. Uploads will work once the API is running.
          </p>
        )}

        <UploadPanel parsers={parsers} config={config} onUploaded={onUploaded} />

        {history.entries.length > 0 && (
          <nav className="history" aria-label="Recent uploads">
            <h2>Recent uploads</h2>
            <ul>
              {history.entries.map((h) => (
                <li key={h.batch_id}>
                  <button type="button" className={h.batch_id === batchId ? "is-active" : ""}
                    aria-current={h.batch_id === batchId ? "true" : undefined}
                    onClick={() => setBatchId(h.batch_id)}>
                    <span className="history-files">{h.files.join(", ") || "Upload"}</span>
                    <span className="history-meta">{PARSER_LABEL[h.parser] ?? h.parser}, {timeAgo(h.created)}</span>
                  </button>
                </li>
              ))}
            </ul>
            {config && <p className="hint">Results are kept for {config.result_ttl_hours} hours.</p>}
          </nav>
        )}
      </aside>

      <main className="workspace" aria-live="polite" aria-busy={connection === "connecting"}>
        {!batchId && (
          <div className="empty-desk">
            <h2>Nothing on the desk yet</h2>
            <p>Add one or more PDFs on the left. Each file appears here as it is processed, page by page.</p>
          </div>
        )}

        {batchId && error && (
          <div className="empty-desk">
            <h2>{error.status === 410 ? "These results have expired" : "Upload not found"}</h2>
            <p>{error.message} Upload the files again to process them.</p>
            <button type="button" className="button-quiet" onClick={() => setBatchId(null)}>Clear</button>
          </div>
        )}

        {batchId && !error && !batch && <p className="muted loading">Loading…</p>}

        {batch && !error && (
          <>
            <header className="workspace-head">
              <h2>{batch.total} {batch.total === 1 ? "file" : "files"}</h2>
              <p className="muted">
                {batch.done ? "All finished." : `${batch.jobs.filter((j) => ["completed", "partial", "failed", "dead", "cancelled"].includes(j.status)).length} of ${batch.total} finished.`}
                {connection === "polling" && " Live updates unavailable, checking every few seconds."}
              </p>
            </header>
            {batch.jobs.length === 0 && <p className="muted">All files in this upload were deleted.</p>}
            {batch.jobs.map((job) => (
              <JobSheet key={job.job_id} job={job} detail={details[job.job_id]} parsers={parsers}
                onChanged={resume} onDeleted={dropJob} />
            ))}
          </>
        )}
      </main>
    </div>
  );
}
