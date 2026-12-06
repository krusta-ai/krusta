import type { SpanRecord } from "../api/types";

const NANOS_PER_MS = 1_000_000n;

/** Milliseconds between two nanosecond strings. BigInt keeps precision past 2^53. */
export function durationMs(start: string, end: string): number {
  const nanos = BigInt(end) - BigInt(start);
  return Number(nanos / 1000n) / 1000;
}

/** Milliseconds since the Unix epoch, for `Date`. */
export function nanosToMs(nanos: string): number {
  return Number(BigInt(nanos) / NANOS_PER_MS);
}

/** Short human duration: `840 µs`, `12.3 ms`, `4.20 s`, `2m 05s`. */
export function formatDuration(ms: number): string {
  if (Math.round(ms * 1000) < 1000) return `${Math.round(ms * 1000)} µs`;
  if (ms < 10) return `${ms.toFixed(1)} ms`;
  if (Math.round(ms) < 1000) return `${Math.round(ms)} ms`;
  const s = ms / 1000;
  if (Number(s.toFixed(2)) < 60) return `${s.toFixed(2)} s`;
  // Round once, then split, so the seconds field never reads 60.
  const total = Math.round(s);
  return `${Math.floor(total / 60)}m ${String(total % 60).padStart(2, "0")}s`;
}

/** A span placed in the waterfall. */
export interface WaterfallRow {
  span: SpanRecord;
  depth: number;
  /** Start offset from the trace start, in percent of the trace duration. */
  offset: number;
  /** Width in percent of the trace duration (never below 0.5 so it stays visible). */
  width: number;
  duration_ms: number;
}

/**
 * Orders spans depth-first (children after their parent, siblings by start time) and
 * places them on a shared time axis. Spans whose parent is missing are treated as roots.
 */
export function buildWaterfall(spans: readonly SpanRecord[]): WaterfallRow[] {
  if (spans.length === 0) return [];
  const ids = new Set(spans.map((s) => s.span_id));
  const children = new Map<string | undefined, SpanRecord[]>();
  for (const span of spans) {
    const parent = span.parent_span_id && ids.has(span.parent_span_id) ? span.parent_span_id : undefined;
    children.set(parent, [...(children.get(parent) ?? []), span]);
  }
  const byStart = (a: SpanRecord, b: SpanRecord) => {
    const d = BigInt(a.start_time_unix_nano) - BigInt(b.start_time_unix_nano);
    return d < 0n ? -1 : d > 0n ? 1 : 0;
  };

  const start = spans.map((s) => BigInt(s.start_time_unix_nano)).reduce((a, b) => (b < a ? b : a));
  const end = spans.map((s) => BigInt(s.end_time_unix_nano)).reduce((a, b) => (b > a ? b : a));
  const total = Number(end - start) || 1;
  const percent = (nanos: bigint) => (Number(nanos) / total) * 100;

  const rows: WaterfallRow[] = [];
  const visit = (parent: string | undefined, depth: number) => {
    for (const span of [...(children.get(parent) ?? [])].sort(byStart)) {
      const s = BigInt(span.start_time_unix_nano);
      const e = BigInt(span.end_time_unix_nano);
      rows.push({
        span,
        depth,
        offset: percent(s - start),
        width: Math.max(percent(e - s), 0.5),
        duration_ms: durationMs(span.start_time_unix_nano, span.end_time_unix_nano),
      });
      visit(span.span_id, depth + 1);
    }
  };
  visit(undefined, 0);
  return rows;
}
