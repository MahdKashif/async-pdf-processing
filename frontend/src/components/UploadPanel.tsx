import { DragEvent, FormEvent, useId, useRef, useState } from "react";
import { api, ApiError, ClientConfig, ParserInfo, ParserName, UploadResponse } from "../api";
import { formatBytes } from "../format";

interface Props {
  parsers: ParserInfo[];
  config: ClientConfig | null;
  onUploaded: (res: UploadResponse) => void;
}

interface Picked {
  file: File;
  problem: string | null;
}

const MODE_NOTE: Record<string, string> = {
  mock: "Demo mode: no API key set, output is simulated locally.",
  disabled: "Not enabled on this server.",
};

export function UploadPanel({ parsers, config, onUploaded }: Props) {
  const [picked, setPicked] = useState<Picked[]>([]);
  const [parser, setParser] = useState<ParserName>("pypdf");
  const [password, setPassword] = useState("");
  const [showPassword, setShowPassword] = useState(false);
  const [dragging, setDragging] = useState(false);
  const [progress, setProgress] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [rejected, setRejected] = useState<UploadResponse["rejected"]>([]);
  const inputRef = useRef<HTMLInputElement>(null);
  const passwordId = useId();

  const maxFiles = config?.max_files_per_upload ?? 10;
  const maxBytes = (config?.max_file_size_mb ?? 20) * 1024 * 1024;

  const check = (file: File, all: File[]): string | null => {
    const looksPdf = file.type === "application/pdf" || file.name.toLowerCase().endsWith(".pdf");
    if (!looksPdf) return "Not a PDF file.";
    if (file.size === 0) return "The file is empty.";
    if (file.size > maxBytes) return `Larger than ${config?.max_file_size_mb ?? 20} MB.`;
    const twin = all.find((f) => f !== file && f.name === file.name && f.size === file.size);
    if (twin && all.indexOf(twin) < all.indexOf(file)) return "Already added.";
    return null;
  };

  const addFiles = (incoming: FileList | File[]) => {
    const files = [...picked.map((p) => p.file), ...Array.from(incoming)];
    setPicked(files.map((file) => ({ file, problem: check(file, files) })));
    setError(null);
    setRejected([]);
  };

  const removeAt = (index: number) => {
    const files = picked.map((p) => p.file).filter((_, i) => i !== index);
    setPicked(files.map((file) => ({ file, problem: check(file, files) })));
  };

  const valid = picked.filter((p) => !p.problem).map((p) => p.file);
  const tooMany = valid.length > maxFiles;
  const selected = parsers.find((p) => p.name === parser);
  const canSubmit = valid.length > 0 && !tooMany && progress === null && selected?.available !== false;

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    if (!canSubmit) return;
    setError(null);
    setRejected([]);
    setProgress(0);
    try {
      const res = await api.upload(valid, parser, password, setProgress);
      setRejected(res.rejected);
      setPicked([]);
      setPassword("");
      onUploaded(res);
    } catch (err) {
      if (err instanceof ApiError) {
        const details = Array.isArray(err.details) ? (err.details as UploadResponse["rejected"]) : [];
        if (details.length) setRejected(details);
        setError(details.length > 1 ? "None of the files could be accepted." : err.message);
      } else {
        setError("The upload failed. Try again.");
      }
    } finally {
      setProgress(null);
    }
  };

  const onDrop = (e: DragEvent) => {
    e.preventDefault();
    setDragging(false);
    if (e.dataTransfer.files.length) addFiles(e.dataTransfer.files);
  };

  return (
    <form className="upload" onSubmit={submit} aria-labelledby="upload-title">
      <h2 id="upload-title">New upload</h2>

      <div
        className={`dropzone${dragging ? " is-dragging" : ""}`}
        onDragOver={(e) => {
          e.preventDefault();
          setDragging(true);
        }}
        onDragLeave={() => setDragging(false)}
        onDrop={onDrop}
      >
        <p>Drop PDFs here</p>
        <button type="button" className="button-quiet" onClick={() => inputRef.current?.click()}>
          Choose files
        </button>
        <input
          ref={inputRef}
          type="file"
          accept="application/pdf,.pdf"
          multiple
          hidden
          onChange={(e) => {
            if (e.target.files) addFiles(e.target.files);
            e.target.value = "";
          }}
        />
        <p className="hint">
          Up to {maxFiles} files, {config?.max_file_size_mb ?? 20} MB and {config?.max_pages_per_file ?? 200} pages each.
        </p>
      </div>

      {picked.length > 0 && (
        <ul className="picked" aria-label="Files to upload">
          {picked.map((p, i) => (
            <li key={`${p.file.name}-${i}`} className={p.problem ? "has-problem" : ""}>
              <span className="picked-name" title={p.file.name}>{p.file.name}</span>
              <span className="picked-meta">{p.problem ?? formatBytes(p.file.size)}</span>
              <button type="button" className="icon-button" onClick={() => removeAt(i)}
                aria-label={`Remove ${p.file.name}`}>×</button>
            </li>
          ))}
        </ul>
      )}
      {tooMany && <p className="form-error">Remove {valid.length - maxFiles} file(s): the limit is {maxFiles} per upload.</p>}

      <fieldset className="parsers">
        <legend>Extract text with</legend>
        {parsers.map((p) => (
          <label key={p.name} className={`parser${p.available ? "" : " is-disabled"}`}>
            <input
              type="radio"
              name="parser"
              value={p.name}
              checked={parser === p.name}
              disabled={!p.available}
              onChange={() => setParser(p.name)}
            />
            <span className="parser-body">
              <span className="parser-label">{p.label}</span>
              <span className="parser-desc">{p.description}</span>
              {MODE_NOTE[p.mode] && <span className="parser-mode">{MODE_NOTE[p.mode]}</span>}
            </span>
          </label>
        ))}
      </fieldset>

      {showPassword ? (
        <div className="password">
          <label htmlFor={passwordId}>PDF password</label>
          <input id={passwordId} type="password" autoComplete="off" value={password}
            onChange={(e) => setPassword(e.target.value)} placeholder="Used once to open the file, never stored" />
        </div>
      ) : (
        <button type="button" className="link-button" onClick={() => setShowPassword(true)}>
          Files are password-protected?
        </button>
      )}

      <button type="submit" className="button-primary" disabled={!canSubmit}>
        {progress === null
          ? `Process ${valid.length || ""} ${valid.length === 1 ? "file" : "files"}`.replace("  ", " ")
          : progress < 1 ? `Uploading ${Math.round(progress * 100)}%` : "Checking files…"}
      </button>

      <div aria-live="polite">
        {error && <p className="form-error">{error}</p>}
        {rejected.length > 0 && (
          <ul className="rejected">
            {rejected.map((r) => (
              <li key={r.filename + r.code}><strong>{r.filename}</strong>: {r.message}</li>
            ))}
          </ul>
        )}
      </div>
    </form>
  );
}
