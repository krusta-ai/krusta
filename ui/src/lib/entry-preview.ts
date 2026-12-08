// The preview of an annotation queue entry's trace (RFC 0017): its root, times and span
// count, and the names of its spans. A tenant owner reviews traces of every user's runs,
// but the trace routes show a trace only to its runs' owner (`GET /v1/traces/{id}` and
// `POST /v1/traces/query`); the span query does not filter by owner. So the preview takes
// the trace summary when it gets one, and otherwise builds it from the spans.

import type { Page, SpanRecord, SpanStatus, TraceSummary } from "../api/types";

/** Spans per span query page (the server's `MAX_PAGE_SIZE`). */
const SPAN_PAGE = 1000;
/** Most span pages read for a preview: the store's `MAX_TRACE_SPANS` (10 000). */
const MAX_SPAN_PAGES = 10;

/** What the preview shows of a trace. */
export interface TraceHeader {
  name: string;
  status: SpanStatus;
  start: string;
  end: string;
  spanCount: number;
  /** More spans exist than were read: the count is a minimum, the root may be missing. */
  more: boolean;
}

/** An entry's preview: `header` is `undefined` when the trace is not stored. */
export interface EntryPreview {
  header: TraceHeader | undefined;
  /** Span names by span id, for scores about one span. */
  names: Map<string, string>;
}

/**
 * The header of a trace from its spans, in any order: the root is the earliest span
 * without a parent, else the earliest span; on a tie the first listed stays (the store's
 * rule, RFC 0013). `undefined` without spans.
 */
export function headerFromSpans(spans: SpanRecord[], more: boolean): TraceHeader | undefined {
  let root: SpanRecord | undefined;
  let start: bigint | undefined;
  let end: bigint | undefined;
  const earlier = (a: SpanRecord, b: SpanRecord | undefined) =>
    b === undefined || BigInt(a.start_time_unix_nano) < BigInt(b.start_time_unix_nano);
  let earliest: SpanRecord | undefined;
  for (const s of spans) {
    if (!s.parent_span_id && earlier(s, root)) root = s;
    if (earlier(s, earliest)) earliest = s;
    const a = BigInt(s.start_time_unix_nano);
    const b = BigInt(s.end_time_unix_nano);
    if (start === undefined || a < start) start = a;
    if (end === undefined || b > end) end = b;
  }
  const top = root ?? earliest;
  if (top === undefined || start === undefined || end === undefined) return undefined;
  return { name: top.name, status: top.status, start: String(start), end: String(end), spanCount: spans.length, more };
}

/** The header of a trace summary. */
function headerFromSummary(t: TraceSummary): TraceHeader {
  return {
    name: t.name,
    status: t.status,
    start: t.start_time_unix_nano,
    end: t.end_time_unix_nano,
    spanCount: t.span_count,
    more: false,
  };
}

/**
 * Loads an entry's preview with `findTrace` (the summary, when the caller owns the
 * trace's runs) and `listSpans` (the span query). With a summary, one page of spans gives
 * the names; without one, the spans are read page by page, up to the store's cap.
 */
export async function loadEntryPreview(
  findTrace: () => Promise<TraceSummary | undefined>,
  listSpans: (cursor: string | undefined, limit: number) => Promise<Page<SpanRecord>>,
): Promise<EntryPreview> {
  const summary = await findTrace();
  const spans: SpanRecord[] = [];
  let cursor: string | undefined;
  let more = false;
  for (let page = 0; page < (summary ? 1 : MAX_SPAN_PAGES); page++) {
    const next = await listSpans(cursor, SPAN_PAGE);
    spans.push(...next.items);
    cursor = next.next_cursor ?? undefined;
    more = cursor !== undefined;
    if (!more) break;
  }
  const names = new Map(spans.map((s) => [s.span_id, s.name]));
  return { header: summary ? headerFromSummary(summary) : headerFromSpans(spans, more), names };
}
