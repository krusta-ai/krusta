// Pure helpers for the Traces screens: span attributes (OpenTelemetry GenAI conventions),
// list filters and statistics, and the waterfall's tree and time axis.

import type { Page, SpanRecord, SpanStatus, TraceSummary } from "../api/types";
import { durationMs, formatDuration, type WaterfallRow } from "./trace";

/** Attribute keys the Studio reads (RFC 0004, Tracing). */
export const ATTR = {
  operation: "gen_ai.operation.name",
  provider: "gen_ai.provider.name",
  model: "gen_ai.request.model",
  inputTokens: "gen_ai.usage.input_tokens",
  outputTokens: "gen_ai.usage.output_tokens",
  agent: "gen_ai.agent.name",
  toolName: "gen_ai.tool.name",
  toolCallId: "gen_ai.tool.call.id",
  conversation: "gen_ai.conversation.id",
  runId: "krusta.run.id",
} as const;

/** A string attribute of a span, or `undefined` when absent or not a string. */
export function attrString(span: SpanRecord, key: string): string | undefined {
  const value = span.attributes?.[key];
  return typeof value === "string" && value !== "" ? value : undefined;
}

/** A numeric attribute of a span, or `undefined` when absent or not a finite number. */
export function attrNumber(span: SpanRecord, key: string): number | undefined {
  const value = span.attributes?.[key];
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

/** Token counts. */
export interface TokenUsage {
  input: number;
  output: number;
}

/** A span's token usage, when it reports any (`gen_ai.usage.*`). */
export function spanUsage(span: SpanRecord): TokenUsage | undefined {
  const input = attrNumber(span, ATTR.inputTokens);
  const output = attrNumber(span, ATTR.outputTokens);
  if (input === undefined && output === undefined) return undefined;
  return { input: input ?? 0, output: output ?? 0 };
}

function sum(usages: (TokenUsage | undefined)[]): TokenUsage | undefined {
  const present = usages.filter((u) => u !== undefined);
  if (present.length === 0) return undefined;
  return present.reduce((a, b) => ({ input: a.input + b.input, output: a.output + b.output }));
}

/**
 * Total token usage of a trace: the sum over model spans. The root agent span repeats the
 * run's total, so it is used only when no model span reports usage.
 */
export function traceUsage(spans: readonly SpanRecord[]): TokenUsage | undefined {
  const models = sum(spans.filter((s) => s.kind === "model").map(spanUsage));
  if (models) return models;
  const ids = new Set(spans.map((s) => s.span_id));
  return sum(spans.filter((s) => !s.parent_span_id || !ids.has(s.parent_span_id)).map(spanUsage));
}

/** The status values a trace or span can have. */
export type StatusType = SpanStatus["type"];

/** Every status value, in display order. */
export const STATUS_TYPES: readonly StatusType[] = ["ok", "error", "unset"];

/** Client-side filters of the trace list. */
export interface TraceFilter {
  /** Keep only these statuses; empty keeps all. */
  statuses: ReadonlySet<StatusType>;
  /** Case-insensitive text matched against the name and the trace id. */
  query: string;
}

/** Applies the client-side filters to loaded traces. */
export function filterTraces(rows: readonly TraceSummary[], filter: TraceFilter): TraceSummary[] {
  const q = filter.query.trim().toLowerCase();
  return rows.filter(
    (t) =>
      (filter.statuses.size === 0 || filter.statuses.has(t.status.type)) &&
      (q === "" || t.name.toLowerCase().includes(q) || t.trace_id.toLowerCase().includes(q)),
  );
}

/** Nearest-rank percentile (`p` in 0..=100) of `values`, or `undefined` when empty. */
export function percentile(values: readonly number[], p: number): number | undefined {
  if (values.length === 0) return undefined;
  const sorted = [...values].sort((a, b) => a - b);
  const rank = Math.min(sorted.length, Math.max(1, Math.ceil((p / 100) * sorted.length)));
  return sorted[rank - 1];
}

/** Summary numbers of a set of traces. */
export interface TraceStats {
  count: number;
  /** Fraction of traces with status `error`, 0..=1; `undefined` when there are none. */
  errorRate: number | undefined;
  p50Ms: number | undefined;
  p95Ms: number | undefined;
}

/** Count, error rate and duration percentiles of `rows`. */
export function traceStats(rows: readonly TraceSummary[]): TraceStats {
  const durations = rows.map((t) => durationMs(t.start_time_unix_nano, t.end_time_unix_nano));
  const errors = rows.filter((t) => t.status.type === "error").length;
  return {
    count: rows.length,
    errorRate: rows.length === 0 ? undefined : errors / rows.length,
    p50Ms: percentile(durations, 50),
    p95Ms: percentile(durations, 95),
  };
}

/** `now`, `12 s ago`, `5 min ago`, `3 h ago`, `2 d ago`. */
export function relativeTime(ms: number, nowMs: number): string {
  const seconds = Math.floor((nowMs - ms) / 1000);
  if (seconds < 5) return "now";
  if (seconds < 60) return `${seconds} s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes} min ago`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours} h ago`;
  return `${Math.floor(hours / 24)} d ago`;
}

/** Earliest start and latest end of `spans`, as nanosecond strings. */
export function traceBounds(spans: readonly SpanRecord[]): { start: string; end: string } | undefined {
  const [first, ...rest] = spans;
  if (!first) return undefined;
  let start = first.start_time_unix_nano;
  let end = first.end_time_unix_nano;
  for (const s of rest) {
    if (BigInt(s.start_time_unix_nano) < BigInt(start)) start = s.start_time_unix_nano;
    if (BigInt(s.end_time_unix_nano) > BigInt(end)) end = s.end_time_unix_nano;
  }
  return { start, end };
}

/** Labels of the waterfall's time axis: `count + 1` evenly spaced ticks from 0 to `totalMs`. */
export function axisTicks(totalMs: number, count = 4): string[] {
  return Array.from({ length: count + 1 }, (_, i) => (i === 0 ? "0" : formatDuration((totalMs * i) / count)));
}

/** Ids of the spans in `rows` that have at least one child in `rows`. */
export function parentIds(rows: readonly WaterfallRow[]): Set<string> {
  const ids = new Set(rows.map((r) => r.span.span_id));
  return new Set(
    rows.map((r) => r.span.parent_span_id).filter((p): p is string => typeof p === "string" && ids.has(p)),
  );
}

/** The waterfall rows left once the descendants of `collapsed` spans are hidden. */
export function visibleRows(rows: readonly WaterfallRow[], collapsed: ReadonlySet<string>): WaterfallRow[] {
  const out: WaterfallRow[] = [];
  let hideBelow: number | undefined;
  for (const row of rows) {
    if (hideBelow !== undefined) {
      if (row.depth > hideBelow) continue;
      hideBelow = undefined;
    }
    out.push(row);
    if (collapsed.has(row.span.span_id)) hideBelow = row.depth;
  }
  return out;
}

/** The ids before and after `id` in `ids`, if any. */
export function adjacent(ids: readonly string[], id: string): { previous?: string; next?: string } {
  const i = ids.indexOf(id);
  if (i < 0) return {};
  const previous = ids[i - 1];
  const next = ids[i + 1];
  return { ...(previous === undefined ? {} : { previous }), ...(next === undefined ? {} : { next }) };
}

/**
 * Neighbours of `traceId` in the first cached trace list that holds it. Each entry of
 * `lists` is the data of a cached infinite query (`{ pages: Page<TraceSummary>[] }`);
 * anything else (an unloaded query, or another cache shape) is skipped.
 */
export function listNeighbours(lists: readonly unknown[], traceId: string): { previous?: string; next?: string } {
  for (const data of lists) {
    if (typeof data !== "object" || data === null || !("pages" in data) || !Array.isArray(data.pages)) continue;
    const pages = data.pages as Page<TraceSummary>[];
    const ids = pages.flatMap((p) => p.items.map((t) => t.trace_id));
    if (ids.includes(traceId)) return adjacent(ids, traceId);
  }
  return {};
}

/**
 * The root of some spans of a trace, in any order: the earliest without a parent, else the
 * earliest (the store's rule, RFC 0013).
 */
export function rootSpan(spans: SpanRecord[]): SpanRecord | undefined {
  const byStart = [...spans].sort((a, b) =>
    BigInt(a.start_time_unix_nano) < BigInt(b.start_time_unix_nano) ? -1 : 1,
  );
  return byStart.find((s) => !s.parent_span_id) ?? byStart[0];
}
