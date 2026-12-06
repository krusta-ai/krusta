import { useQuery } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { useState } from "react";
import { getTrace } from "../api/client";
import type { SpanRecord } from "../api/types";
import { ErrorNotice, Json, SpanBadge } from "../components/common";
import { buildWaterfall, durationMs, formatDuration } from "../lib/trace";

/** One trace: span waterfall and the selected span's details. */
export function TracePage() {
  const { traceId } = useParams({ from: "/traces/$traceId" });
  const trace = useQuery({ queryKey: ["trace", traceId], queryFn: ({ signal }) => getTrace(traceId, signal) });
  const [selected, setSelected] = useState<string | null>(null);
  const rows = trace.data ? buildWaterfall(trace.data.spans) : [];
  const span = rows.find((r) => r.span.span_id === selected)?.span ?? rows[0]?.span;
  const total = rows[0] ? formatDuration(totalMs(rows.map((r) => r.span))) : "";

  return (
    <section className="page">
      <header className="page-header">
        <p className="crumbs">
          <Link to="/traces">Traces</Link> /
        </p>
        <h1>{rows[0]?.span.name ?? "Trace"}</h1>
        <p className="muted">
          <code>{traceId}</code>
          {total && ` · ${rows.length} spans · ${total}`}
        </p>
      </header>
      {trace.isPending && <p className="muted">Loading trace…</p>}
      {trace.isError && <ErrorNotice error={trace.error} />}
      {rows.length > 0 && (
        <div className="trace-layout">
          <ol className="waterfall" aria-label="Spans">
            {rows.map((row) => (
              <li key={row.span.span_id}>
                <button
                  type="button"
                  className={`span-row${row.span.span_id === span?.span_id ? " selected" : ""}`}
                  onClick={() => {
                    setSelected(row.span.span_id);
                  }}
                >
                  <span className="span-name" style={{ paddingLeft: `${row.depth * 14}px` }}>
                    <span className={`kind kind-${row.span.kind}`}>{row.span.kind}</span>
                    {row.span.name}
                  </span>
                  <span className="span-bar-track">
                    <span
                      className={`span-bar${row.span.status.type === "error" ? " error" : ""}`}
                      style={{ left: `${row.offset}%`, width: `${row.width}%` }}
                    />
                  </span>
                  <span className="span-duration">{formatDuration(row.duration_ms)}</span>
                </button>
              </li>
            ))}
          </ol>
          {span && <SpanDetail span={span} />}
        </div>
      )}
    </section>
  );
}

function totalMs(spans: SpanRecord[]): number {
  const start = spans.map((s) => s.start_time_unix_nano).reduce((a, b) => (BigInt(b) < BigInt(a) ? b : a));
  const end = spans.map((s) => s.end_time_unix_nano).reduce((a, b) => (BigInt(b) > BigInt(a) ? b : a));
  return durationMs(start, end);
}

function SpanDetail({ span }: { span: SpanRecord }) {
  return (
    <aside className="span-detail" aria-label="Span details">
      <h2>{span.name}</h2>
      <dl>
        <dt>Kind</dt>
        <dd>{span.kind}</dd>
        <dt>Status</dt>
        <dd>
          <SpanBadge status={span.status} />
          {span.status.type === "error" && <span className="error-text"> {span.status.message}</span>}
        </dd>
        <dt>Duration</dt>
        <dd>{formatDuration(durationMs(span.start_time_unix_nano, span.end_time_unix_nano))}</dd>
        <dt>Span id</dt>
        <dd>
          <code>{span.span_id}</code>
        </dd>
      </dl>
      <h3>Attributes</h3>
      <Json value={span.attributes ?? {}} />
    </aside>
  );
}
