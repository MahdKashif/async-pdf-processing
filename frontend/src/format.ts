import type { JobStatus, PageStatus } from "./api";

export function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(0)} KB`;
  return `${(bytes / 1024 / 1024).toFixed(1)} MB`;
}

export function formatDuration(seconds: number): string {
  if (seconds < 1) return "under a second";
  if (seconds < 60) return `${Math.round(seconds)}s`;
  return `${Math.floor(seconds / 60)}m ${Math.round(seconds % 60)}s`;
}

export function timeAgo(epochSeconds: number): string {
  const diff = Date.now() / 1000 - epochSeconds;
  if (diff < 60) return "just now";
  if (diff < 3600) return `${Math.floor(diff / 60)} min ago`;
  if (diff < 86400) return `${Math.floor(diff / 3600)} h ago`;
  return new Date(epochSeconds * 1000).toLocaleDateString();
}

export const STATUS_TEXT: Record<JobStatus, string> = {
  queued: "Waiting in queue",
  parsing: "Reading pages",
  summarizing: "Writing summary",
  retrying: "Retrying after an error",
  completed: "Done",
  partial: "Done, some pages unreadable",
  failed: "Failed",
  dead: "Stopped after repeated errors",
  cancelled: "Cancelled",
};

export const PAGE_STATUS_TEXT: Record<PageStatus, string> = {
  ok: "Extracted",
  fallback: "Extracted with a fallback method",
  empty: "No text on this page",
  failed: "Could not be read",
};

export const PARSER_LABEL: Record<string, string> = {
  pypdf: "PyPDF",
  gemini: "Gemini",
  openai: "GPT-5 Mini",
};
