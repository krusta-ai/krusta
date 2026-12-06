import { useInfiniteQuery } from "@tanstack/react-query";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { listTraces } from "../api/client";
import { ErrorNotice, SpanBadge } from "../components/common";
import { durationMs, formatDuration, nanosToMs } from "../lib/trace";

const PAGE_SIZE = 50;

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});

/** Traces from the local store, newest first. */
export function TraceListPage() {
  const { agent } = useSearch({ from: "/traces" });
  const navigate = useNavigate();
  const traces = useInfiniteQuery({
    queryKey: ["traces", agent ?? null],
    queryFn: ({ pageParam, signal }) => listTraces({ limit: PAGE_SIZE, cursor: pageParam, agent_id: agent }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    refetchInterval: 5_000,
  });
  const rows = traces.data?.pages.flatMap((p) => p.items) ?? [];

  return (
    <section className="page">
      <header className="page-header row between">
        <div>
          <h1>Traces</h1>
          <p className="muted">
            {agent ? (
              <>
                Agent <code>{agent}</code> ·{" "}
                <Link to="/traces" className="link">
                  show all
                </Link>
              </>
            ) : (
              "Every run, model call and tool call, from the local store."
            )}
          </p>
        </div>
      </header>
      {traces.isError && <ErrorNotice error={traces.error} />}
      {traces.isPending && <p className="muted">Loading traces…</p>}
      {traces.isSuccess && rows.length === 0 && (
        <div className="empty">
          <p>No traces yet.</p>
          <p className="muted">
            Chat with an agent in the <Link to="/agents" className="link">playground</Link> and its run shows up here.
          </p>
        </div>
      )}
      {rows.length > 0 && (
        <table className="table">
          <thead>
            <tr>
              <th>Name</th>
              <th>Agent</th>
              <th>Status</th>
              <th className="num">Spans</th>
              <th className="num">Duration</th>
              <th>Started</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((t) => (
              <tr
                key={t.trace_id}
                className="clickable"
                onClick={() => {
                  void navigate({ to: "/traces/$traceId", params: { traceId: t.trace_id } });
                }}
              >
                <td>
                  <Link to="/traces/$traceId" params={{ traceId: t.trace_id }} className="link">
                    {t.name}
                  </Link>
                </td>
                <td>{t.agent_id ? <code>{t.agent_id}</code> : <span className="muted">—</span>}</td>
                <td>
                  <SpanBadge status={t.status} />
                </td>
                <td className="num">{t.span_count}</td>
                <td className="num">{formatDuration(durationMs(t.start_time_unix_nano, t.end_time_unix_nano))}</td>
                <td className="muted">{timeFormat.format(nanosToMs(t.start_time_unix_nano))}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {traces.hasNextPage && (
        <button
          type="button"
          className="button"
          disabled={traces.isFetchingNextPage}
          onClick={() => void traces.fetchNextPage()}
        >
          {traces.isFetchingNextPage ? "Loading…" : "Load more"}
        </button>
      )}
    </section>
  );
}
