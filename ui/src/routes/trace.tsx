import { useQuery, useQueryClient, type InfiniteData } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { ChevronLeft, ChevronRight, Copy, Play } from "lucide-react";
import { useState } from "react";
import { getTrace } from "@/api/client";
import type { Page, TraceSummary } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { CrumbSep, PageBody, PageTitle, TopBar } from "@/components/page";
import { formatCount, StatCard, statusText } from "@/components/traces/parts";
import { SpanPanel } from "@/components/traces/span-panel";
import { Waterfall } from "@/components/traces/waterfall";
import { Button } from "@/components/ui/button";
import { buildWaterfall, durationMs, formatDuration, nanosToMs } from "@/lib/trace";
import { adjacent, ATTR, attrString, traceBounds, traceUsage } from "@/lib/traces";

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

/** Trace ids of the first cached trace list that holds `traceId`, in list order. */
function useListNeighbours(traceId: string) {
  const client = useQueryClient();
  const lists = client.getQueriesData<InfiniteData<Page<TraceSummary>>>({ queryKey: ["traces"] });
  for (const [, data] of lists) {
    const ids = data?.pages.flatMap((p) => p.items.map((t) => t.trace_id)) ?? [];
    if (ids.includes(traceId)) return adjacent(ids, traceId);
  }
  return {};
}

/** One trace: span waterfall and the selected span's details. */
export function TracePage() {
  const { traceId } = useParams({ from: "/traces/$traceId" });
  const trace = useQuery({ queryKey: ["trace", traceId], queryFn: ({ signal }) => getTrace(traceId, signal) });
  const [selected, setSelected] = useState<string | null>(null);
  const [copied, setCopied] = useState(false);
  const { previous, next } = useListNeighbours(traceId);

  const spans = trace.data?.spans ?? [];
  const rows = buildWaterfall(spans);
  const root = rows[0]?.span;
  const span = rows.find((r) => r.span.span_id === selected)?.span ?? root;
  const bounds = traceBounds(spans);
  const totalMs = bounds ? durationMs(bounds.start, bounds.end) : 0;
  const usage = traceUsage(spans);
  const tools = spans.filter((s) => s.kind === "tool").length;
  const agent = spans.map((s) => attrString(s, ATTR.agent)).find((a) => a !== undefined);
  const runId = spans.map((s) => attrString(s, ATTR.runId)).find((r) => r !== undefined);
  const title = root?.name ?? "Trace";

  const copy = () => {
    if (!trace.data) return;
    void navigator.clipboard.writeText(JSON.stringify(trace.data, null, 2)).then(() => {
      setCopied(true);
      window.setTimeout(() => {
        setCopied(false);
      }, 1500);
    });
  };

  return (
    <>
      <TopBar
        crumbs={
          <>
            <Link to="/traces" className="hover:text-foreground">
              Traces
            </Link>
            <CrumbSep />
            <span className="truncate">{title}</span>
          </>
        }
      >
        <NeighbourLink id={previous} label="Previous trace" icon="previous" />
        <NeighbourLink id={next} label="Next trace" icon="next" />
        <Button onClick={copy} disabled={!trace.data}>
          <Copy aria-hidden />
          {copied ? "Copied" : "Copy JSON"}
        </Button>
        {agent && (
          <Button variant="primary" asChild>
            <Link to="/agents/$agentId" params={{ agentId: agent }}>
              <Play aria-hidden />
              Open in playground
            </Link>
          </Button>
        )}
      </TopBar>
      <PageBody>
        <PageTitle
          title={title}
          subtitle={
            <>
              <span className="font-mono text-xs">{traceId}</span>
              {agent && ` · ${agent}`}
              {runId && (
                <>
                  {" · "}
                  <span className="font-mono text-xs">{runId}</span>
                </>
              )}
              {bounds && ` · ${timeFormat.format(nanosToMs(bounds.start))}`}
            </>
          }
        />
        {trace.isPending && <p className="text-subtle">Loading trace…</p>}
        {trace.isError && <ErrorNotice error={trace.error} />}
        {root && span && bounds && (
          <>
            <div className="grid grid-cols-[repeat(auto-fill,minmax(160px,1fr))] gap-3">
              <StatCard label="Duration" value={formatDuration(totalMs)} />
              <StatCard label="Spans" value={spans.length} />
              <StatCard label="Tokens" value={usage ? formatCount(usage.input + usage.output) : "—"}>
                {usage && (
                  <span className="font-mono text-xs text-subtle">
                    {formatCount(usage.input)} in / {formatCount(usage.output)} out
                  </span>
                )}
              </StatCard>
              <StatCard label="Tool calls" value={tools} />
              <StatCard label="Status" value={<span className={statusText(root.status)}>{root.status.type}</span>} />
            </div>
            <div className="flex flex-wrap items-start gap-4">
              <Waterfall rows={rows} totalMs={totalMs} selected={span.span_id} onSelect={setSelected} />
              <SpanPanel span={span} traceStart={bounds.start} />
            </div>
          </>
        )}
      </PageBody>
    </>
  );
}

function NeighbourLink({ id, label, icon }: { id: string | undefined; label: string; icon: "previous" | "next" }) {
  const Icon = icon === "previous" ? ChevronLeft : ChevronRight;
  if (id === undefined) {
    return (
      <Button variant="ghost" size="icon" aria-label={label} disabled>
        <Icon aria-hidden />
      </Button>
    );
  }
  return (
    <Button variant="ghost" size="icon" asChild>
      <Link to="/traces/$traceId" params={{ traceId: id }} aria-label={label}>
        <Icon aria-hidden />
      </Link>
    </Button>
  );
}
