import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { Bot, Filter, Search } from "lucide-react";
import { useState } from "react";
import { listAgents, listTraces } from "@/api/client";
import { TRACE_LIST_KEY } from "@/api/queries";
import type { TraceSummary } from "@/api/types";
import { ErrorNotice, SpanBadge } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { AddFilterMenu, FilterPill } from "@/components/traces/filters";
import { StatCard, statusBar } from "@/components/traces/parts";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { fillPage } from "@/lib/paging";
import { durationMs, formatDuration, nanosToMs } from "@/lib/trace";
import { filterTraces, relativeTime, STATUS_TYPES, traceStats, type StatusType } from "@/lib/traces";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";

const PAGE_SIZE = 50;

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[46px] border-t border-border px-3 whitespace-nowrap";
const num = "text-right font-mono text-xs text-muted-foreground";

/** Traces from the local store, newest first. */
export function TraceListPage() {
  const { agent } = useSearch({ from: "/traces" });
  const navigate = useNavigate({ from: "/traces" });
  const [query, setQuery] = useState("");
  const [statuses, setStatuses] = useState<ReadonlySet<StatusType>>(new Set());
  const now = useNow(15_000);

  const traces = useInfiniteQuery({
    queryKey: [...TRACE_LIST_KEY, agent ?? null],
    // The server can return short or empty pages while more traces exist: fill each one.
    queryFn: ({ pageParam, signal }) =>
      fillPage((cursor, limit) => listTraces({ limit, cursor, agent_id: agent }, signal), PAGE_SIZE, pageParam),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    // Refetching an infinite query refetches every loaded page: only poll the first one.
    refetchInterval: (q) => ((q.state.data?.pages.length ?? 0) > 1 ? false : 5_000),
  });
  const agents = useQuery({ queryKey: ["agents"], queryFn: ({ signal }) => listAgents(signal) });

  const loaded = traces.data?.pages.flatMap((p) => p.items) ?? [];
  const rows = filterTraces(loaded, { statuses, query });
  const stats = traceStats(rows);
  const live = (traces.data?.pages.length ?? 0) <= 1;
  const filtered = statuses.size > 0 || query.trim() !== "";
  const maxMs = Math.max(1, ...rows.map((t) => durationMs(t.start_time_unix_nano, t.end_time_unix_nano)));

  const setAgent = (next: string | undefined) => {
    void navigate({ search: next === undefined ? {} : { agent: next } });
  };
  const toggleStatus = (status: StatusType) => {
    setStatuses((prev) => {
      const next = new Set(prev);
      if (!next.delete(status)) next.add(status);
      return next;
    });
  };

  return (
    <>
      <TopBar crumbs={<span>Traces</span>}>
        {live ? (
          <Badge tone="ok" dot live>
            Live
          </Badge>
        ) : (
          <Badge tone="muted" dot>
            Paused
          </Badge>
        )}
        <label className="relative inline-flex flex-[0_1_260px] items-center">
          <Search className="pointer-events-none absolute left-2.5 size-3.5 text-subtle" aria-hidden />
          <span className="sr-only">Search name or trace id</span>
          <input
            type="search"
            placeholder="Search name or trace id"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
            }}
            className="h-8 w-full rounded-lg border border-input bg-surface pr-2.5 pl-8 text-[13px] text-foreground placeholder:text-subtle focus:border-ring focus:outline-none"
          />
        </label>
      </TopBar>
      <PageBody>
        <PageTitle
          title="Traces"
          subtitle={
            live
              ? "Every run from the local store. New ones show up live."
              : "Every run from the local store. Live updates pause while more than one page is loaded."
          }
        />

        <div className="grid grid-cols-[repeat(auto-fill,minmax(200px,1fr))] gap-3">
          <StatCard
            label={filtered ? "Matching traces" : traces.hasNextPage ? "Traces loaded" : "Traces"}
            value={`${stats.count}${traces.hasNextPage ? "+" : ""}`}
          />
          <StatCard
            label="Error rate"
            value={stats.errorRate === undefined ? "—" : `${(stats.errorRate * 100).toFixed(1)}%`}
          />
          <StatCard label="p50 duration" value={stats.p50Ms === undefined ? "—" : formatDuration(stats.p50Ms)} />
          <StatCard label="p95 duration" value={stats.p95Ms === undefined ? "—" : formatDuration(stats.p95Ms)} />
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {agent && (
            <FilterPill
              icon={Bot}
              field="Agent"
              operator="is"
              value={agent}
              onRemove={() => {
                setAgent(undefined);
              }}
            />
          )}
          {statuses.size > 0 && (
            <FilterPill
              icon={Filter}
              field="Status"
              operator="is any of"
              value={STATUS_TYPES.filter((s) => statuses.has(s)).join(", ")}
              onRemove={() => {
                setStatuses(new Set());
              }}
            />
          )}
          <AddFilterMenu
            agents={agents.data?.items.map((a) => a.id) ?? []}
            agent={agent}
            onAgent={setAgent}
            statuses={statuses}
            onToggleStatus={toggleStatus}
          />
          {(agent !== undefined || statuses.size > 0) && (
            <Button
              variant="ghost"
              onClick={() => {
                setStatuses(new Set());
                setAgent(undefined);
              }}
            >
              Clear
            </Button>
          )}
        </div>

        {traces.isError && <ErrorNotice error={traces.error} />}
        {traces.isPending && <p className="text-subtle">Loading traces…</p>}
        {traces.isSuccess && loaded.length === 0 && (
          <EmptyState title="No traces yet.">
            Chat with an agent in the{" "}
            <Link to="/playground" className="text-ember-soft hover:text-[#ffb380]">
              playground
            </Link>{" "}
            and its run shows up here.
          </EmptyState>
        )}
        {loaded.length > 0 && (
          <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[820px] border-collapse">
                <thead>
                  <tr className="bg-[#121214]">
                    <th className={cn(th, "text-left")}>Status</th>
                    <th className={cn(th, "text-left")}>Name</th>
                    <th className={cn(th, "text-left")}>Agent</th>
                    <th className={cn(th, "text-right")}>Spans</th>
                    <th className={cn(th, "text-right")}>Duration</th>
                    <th className={cn(th, "text-right")}>Started</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((t) => (
                    <TraceRow key={t.trace_id} trace={t} maxMs={maxMs} now={now} />
                  ))}
                  {rows.length === 0 && (
                    <tr>
                      <td colSpan={6} className={cn(td, "h-20 text-center text-subtle")}>
                        No loaded trace matches these filters.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
            <div className="flex flex-wrap items-center gap-3 border-t border-border px-3 py-2.5 text-xs text-subtle">
              <span>
                {filtered ? `${rows.length} of ${loaded.length} loaded traces` : `${loaded.length} traces`}
              </span>
              <span className="grow" />
              {traces.hasNextPage ? (
                <Button
                  size="sm"
                  disabled={traces.isFetchingNextPage}
                  onClick={() => void traces.fetchNextPage()}
                >
                  {traces.isFetchingNextPage ? "Loading…" : "Load more"}
                </Button>
              ) : (
                <span>End of list</span>
              )}
            </div>
          </div>
        )}
      </PageBody>
    </>
  );
}

function TraceRow({ trace: t, maxMs, now }: { trace: TraceSummary; maxMs: number; now: number }) {
  const ms = durationMs(t.start_time_unix_nano, t.end_time_unix_nano);
  const started = nanosToMs(t.start_time_unix_nano);
  return (
    <tr className="hover:bg-[#141417]">
      <td className={td}>
        <SpanBadge status={t.status} />
      </td>
      <td className={td}>
        <Link
          to="/traces/$traceId"
          params={{ traceId: t.trace_id }}
          className="font-medium text-foreground hover:text-ember-soft"
        >
          {t.name}
        </Link>
        <span className="ml-1.5 font-mono text-[11px] text-subtle">{t.trace_id.slice(0, 12)}</span>
      </td>
      <td className={cn(td, "text-muted-foreground")}>{t.agent_id ?? <span className="text-faint">—</span>}</td>
      <td className={cn(td, num)}>{t.span_count}</td>
      <td className={td}>
        <div className="flex items-center justify-end gap-2">
          <span className="relative h-1 w-20 rounded-sm bg-accent">
            <span
              className={cn("absolute inset-y-0 left-0 rounded-sm", statusBar(t.status))}
              style={{ width: `${Math.max((ms / maxMs) * 100, 2)}%` }}
            />
          </span>
          <span className="w-[60px] text-right font-mono text-xs">{formatDuration(ms)}</span>
        </div>
      </td>
      <td className={cn(td, "text-right text-subtle")} title={timeFormat.format(started)}>
        {relativeTime(started, now)}
      </td>
    </tr>
  );
}
