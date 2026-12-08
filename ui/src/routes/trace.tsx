import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { ChevronLeft, ChevronRight, Copy, Play } from "lucide-react";
import { useState } from "react";
import { getTrace } from "@/api/client";
import { TRACE_LIST_KEY } from "@/api/queries";
import { ErrorNotice } from "@/components/common";
import { CrumbSep, PageBody, PageTitle, TopBar } from "@/components/page";
import { formatCount, StatCard, statusText } from "@/components/traces/parts";
import { TraceScores } from "@/components/traces/scores";
import { SpanPanel } from "@/components/traces/span-panel";
import { Waterfall } from "@/components/traces/waterfall";
import { Button } from "@/components/ui/button";
import { copyText } from "@/lib/clipboard";
import { buildWaterfall, durationMs, formatDuration, nanosToMs } from "@/lib/trace";
import { ATTR, attrString, listNeighbours, traceBounds, traceUsage } from "@/lib/traces";

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

/** Previous and next trace ids around `traceId` in a cached trace list, if any. */
function useListNeighbours(traceId: string) {
  const client = useQueryClient();
  const lists = client.getQueriesData({ queryKey: TRACE_LIST_KEY });
  return listNeighbours(
    lists.map(([, data]) => data),
    traceId,
  );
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
    void copyText(JSON.stringify(trace.data, null, 2)).then((ok) => {
      if (!ok) return;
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
            <div id="trace-waterfall" className="flex scroll-mt-4 flex-wrap items-start gap-4">
              <Waterfall rows={rows} totalMs={totalMs} selected={span.span_id} onSelect={setSelected} />
              <SpanPanel span={span} traceStart={bounds.start} />
            </div>
            <TraceScores
              traceId={traceId}
              spanNames={new Map(spans.map((s) => [s.span_id, s.name]))}
              onSelectSpan={(id) => {
                setSelected(id);
                document.getElementById("trace-waterfall")?.scrollIntoView({ behavior: "smooth", block: "start" });
              }}
            />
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
