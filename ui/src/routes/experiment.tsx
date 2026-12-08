import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { Link, useParams } from "@tanstack/react-router";
import { ChevronDown, ChevronRight, GitCompare, Square } from "lucide-react";
import { Fragment, useState } from "react";
import {
  cancelExperiment,
  deleteExperiment,
  getExperiment,
  listExperimentItems,
} from "@/api/client";
import { EXPERIMENTS_KEY } from "@/api/queries";
import type { Experiment, ItemResult, ScoreDirection } from "@/api/types";
import { ErrorNotice, Json } from "@/components/common";
import {
  ExperimentBadge,
  ItemScoreCell,
  MeanChip,
} from "@/components/experiments/parts";
import {
  CrumbSep,
  EmptyState,
  PageBody,
  PageTitle,
  TopBar,
} from "@/components/page";
import { StoreError } from "@/components/store-error";
import { StatCard } from "@/components/traces/parts";
import { Badge } from "@/components/ui/badge";
import { DeleteRecord } from "@/components/delete-record";
import { Button } from "@/components/ui/button";
import {
  isTerminal,
  itemScore,
  itemsPoll,
  pollsAfter,
  progress,
  targetLabel,
} from "@/lib/experiments";
import { formatDuration } from "@/lib/trace";
import { cn } from "@/lib/utils";

const PAGE_SIZE = 100;
const POLL_MS = 2_000;

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[42px] border-t border-border px-3";

/** One experiment: its summary, scores and item results, live while it runs. */
export function ExperimentPage() {
  const { experimentId } = useParams({ from: "/experiments/$experimentId" });
  const experiment = useQuery({
    queryKey: [...EXPERIMENTS_KEY, "get", experimentId],
    queryFn: ({ signal }) => getExperiment(experimentId, signal),
    // A passing failure keeps polling; an experiment deleted elsewhere is not polled into 404s.
    refetchInterval: (q) =>
      pollsAfter(q.state.error) &&
      q.state.data &&
      !isTerminal(q.state.data.status)
        ? POLL_MS
        : false,
  });
  const running =
    experiment.data !== undefined && !isTerminal(experiment.data.status);
  const items = useInfiniteQuery({
    queryKey: [...EXPERIMENTS_KEY, "items", experimentId],
    queryFn: async ({ pageParam, signal }) => {
      // When the page was asked for (see `itemsPoll`).
      const askedAt = Date.now();
      return {
        ...(await listExperimentItems(
          experimentId,
          { limit: PAGE_SIZE, cursor: pageParam },
          signal,
        )),
        askedAt,
      };
    },
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    enabled: experiment.data !== undefined && pollsAfter(experiment.error),
    refetchInterval: (q) =>
      pollsAfter(q.state.error) &&
      itemsPoll(
        experiment.data?.status,
        experiment.dataUpdatedAt,
        // A refetch asks for the first page first: its time is the refetch's.
        q.state.data?.pages[0]?.askedAt ?? 0,
        q.state.data?.pages.length ?? 0,
        POLL_MS,
      ),
  });
  const results = items.data?.pages.flatMap((p) => p.items) ?? [];
  const name = experiment.data?.name ?? experimentId;
  // A passing refetch failure keeps the last answer on screen, with the error above it;
  // one that will not change (deleted, no store, not the owner) replaces it.
  const loaded = pollsAfter(experiment.error) ? experiment.data : undefined;

  return (
    <>
      <TopBar
        crumbs={
          <>
            <Link to="/experiments" className="hover:text-foreground">
              Experiments
            </Link>
            <CrumbSep />
            <span className="truncate">{name}</span>
          </>
        }
      >
        {loaded !== undefined && <Actions experiment={loaded} />}
      </TopBar>
      <PageBody>
        {experiment.isPending && (
          <p className="text-subtle">Loading experiment…</p>
        )}
        {experiment.isError &&
          (loaded === undefined ? (
            <StoreError error={experiment.error} noun="experiment" />
          ) : (
            <ErrorNotice error={experiment.error} />
          ))}
        {loaded !== undefined && (
          <Summary experiment={loaded} directions={directions(results)} />
        )}
        {loaded !== undefined && (
          <>
            {items.isPending && <p className="text-subtle">Loading results…</p>}
            {/* One blip fails both polls: the experiment's error box above says it. */}
            {items.isError && !experiment.isError && (
              <ErrorNotice error={items.error} />
            )}
            {items.isSuccess && results.length === 0 && (
              <EmptyState
                title={
                  running
                    ? "No item has finished yet."
                    : "This experiment has no item results."
                }
              >
                {running ? "Results show up here as items finish." : undefined}
              </EmptyState>
            )}
            {results.length > 0 && (
              <ResultTable experiment={loaded} results={results} />
            )}
            {items.hasNextPage && (
              <Button
                className="self-center"
                disabled={items.isFetchingNextPage}
                onClick={() => {
                  void items.fetchNextPage();
                }}
              >
                {items.isFetchingNextPage ? "Loading…" : "Load more"}
              </Button>
            )}
          </>
        )}
      </PageBody>
    </>
  );
}

/** The direction of each scorer, from the first value it gave on these results. */
function directions(results: ItemResult[]): Map<string, ScoreDirection> {
  const out = new Map<string, ScoreDirection>();
  for (const r of results) {
    for (const s of r.scores ?? [])
      if (s.type === "scored" && !out.has(s.scorer))
        out.set(s.scorer, s.direction);
  }
  return out;
}

function Summary({
  experiment: e,
  directions,
}: {
  experiment: Experiment;
  directions: Map<string, ScoreDirection>;
}) {
  const { done, total, failed } = progress(e.summary);
  const usage = e.summary?.usage;
  const tokensIn = usage?.input_tokens ?? 0;
  const tokensOut = usage?.output_tokens ?? 0;
  const scores = Object.entries(e.summary?.scores ?? {});
  return (
    <>
      <PageTitle
        title={
          <span className="flex flex-wrap items-center gap-2.5">
            {e.name}
            <ExperimentBadge
              status={e.status}
              cancelling={e.cancel_requested === true}
            />
          </span>
        }
        subtitle={
          <>
            {targetLabel(e.target)} on{" "}
            <Link
              to="/datasets/$datasetId"
              params={{ datasetId: e.dataset_id }}
              search={{ version: e.dataset_version }}
              className="font-mono text-xs text-ember-soft hover:text-[#ffb380]"
            >
              {e.dataset_id} v{e.dataset_version}
            </Link>
          </>
        }
      >
        <Button variant="secondary" asChild>
          <Link
            to="/experiments"
            search={{ dataset: e.dataset_id, pick: e.id }}
          >
            <GitCompare aria-hidden />
            Compare with…
          </Link>
        </Button>
      </PageTitle>
      {e.status === "failed" && e.error && (
        <ErrorNotice error={new Error(`${e.error.code}: ${e.error.message}`)} />
      )}
      <div className="grid grid-cols-[repeat(auto-fill,minmax(180px,1fr))] gap-3">
        <StatCard label="Items done" value={`${done} / ${total}`}>
          {failed > 0 && (
            <span className="text-xs text-error">{failed} failed</span>
          )}
        </StatCard>
        <StatCard
          label="Duration"
          value={
            e.summary?.duration_ms === undefined
              ? "—"
              : formatDuration(e.summary.duration_ms)
          }
        />
        <StatCard
          label="Tokens"
          value={
            usage === undefined ? "—" : (tokensIn + tokensOut).toLocaleString()
          }
        >
          {usage !== undefined && (
            <span className="text-xs text-subtle">
              {tokensIn.toLocaleString()} in · {tokensOut.toLocaleString()} out
            </span>
          )}
        </StatCard>
      </div>
      {scores.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="mr-1 text-xs text-subtle">Mean score</span>
          {scores.map(([scorer, aggregate]) => (
            <MeanChip
              key={scorer}
              scorer={scorer}
              aggregate={aggregate}
              direction={directions.get(scorer)}
            />
          ))}
        </div>
      )}
    </>
  );
}

const ITEM_TONE: Record<string, "ok" | "error" | "muted"> = {
  completed: "ok",
  failed: "error",
};

/** The item results, one column per scorer; a row opens to its output and failure. */
function ResultTable({
  experiment,
  results,
}: {
  experiment: Experiment;
  results: ItemResult[];
}) {
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  // The experiment's scorers, then any other an item narrowed to.
  const scorers = [
    ...new Set([
      ...experiment.scorers,
      ...results.flatMap((r) =>
        (r.scores ?? []).flatMap((s) =>
          s.type === "unknown" ? [] : [s.scorer],
        ),
      ),
    ]),
  ];
  const columns = 5 + scorers.length;
  return (
    <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
      <div className="overflow-x-auto">
        <table className="w-full min-w-[760px] border-collapse">
          <thead>
            <tr className="bg-[#121214]">
              <th className={cn(th, "text-left")}>Item</th>
              <th className={cn(th, "text-left")}>Status</th>
              {scorers.map((s) => (
                <th key={s} className={cn(th, "text-right")}>
                  {s}
                </th>
              ))}
              <th className={cn(th, "text-right")}>Attempts</th>
              <th className={cn(th, "text-right")}>Duration</th>
              <th className={cn(th, "text-right")}>Trace</th>
            </tr>
          </thead>
          <tbody>
            {results.map((r) => {
              const expanded = open.has(r.item_id);
              return (
                <Fragment key={r.item_id}>
                  <tr className="hover:bg-accent/50">
                    <td className={td}>
                      <button
                        type="button"
                        aria-expanded={expanded}
                        aria-label={`${expanded ? "Hide" : "Show"} result of item ${r.item_id}`}
                        onClick={() => {
                          setOpen((prev) => {
                            const next = new Set(prev);
                            if (!next.delete(r.item_id)) next.add(r.item_id);
                            return next;
                          });
                        }}
                        className="flex items-center gap-1.5 text-left font-mono text-xs hover:text-ember-soft"
                      >
                        {expanded ? (
                          <ChevronDown
                            className="size-3.5 shrink-0"
                            aria-hidden
                          />
                        ) : (
                          <ChevronRight
                            className="size-3.5 shrink-0"
                            aria-hidden
                          />
                        )}
                        <span className="max-w-[260px] truncate">
                          {r.item_id}
                        </span>
                      </button>
                    </td>
                    <td className={td}>
                      <Badge tone={ITEM_TONE[r.status] ?? "muted"} dot>
                        {r.status}
                      </Badge>
                    </td>
                    {scorers.map((s) => (
                      <td key={s} className={cn(td, "text-right text-xs")}>
                        <ItemScoreCell score={itemScore(r, s)} />
                      </td>
                    ))}
                    <td
                      className={cn(
                        td,
                        "text-right font-mono text-xs text-muted-foreground",
                      )}
                    >
                      {r.attempts}
                    </td>
                    <td
                      className={cn(
                        td,
                        "text-right font-mono text-xs text-muted-foreground",
                      )}
                    >
                      {formatDuration(r.duration_ms)}
                    </td>
                    <td className={cn(td, "text-right text-xs")}>
                      {r.trace_id ? (
                        <Link
                          to="/traces/$traceId"
                          params={{ traceId: r.trace_id }}
                          className="text-ember-soft hover:text-[#ffb380]"
                        >
                          Open
                        </Link>
                      ) : (
                        <span className="text-faint">—</span>
                      )}
                    </td>
                  </tr>
                  {expanded && (
                    <tr>
                      <td
                        colSpan={columns}
                        className="border-t border-border bg-background/40 px-3 py-3"
                      >
                        <ResultDetail result={r} />
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function ResultDetail({ result: r }: { result: ItemResult }) {
  const notes = (r.scores ?? []).flatMap((s) =>
    s.type === "scored" && (s.reason || s.label)
      ? [`${s.scorer}: ${[s.label, s.reason].filter(Boolean).join(", ")}`]
      : s.type === "not_scorable"
        ? [`${s.scorer}: not scorable (${s.reason})`]
        : [],
  );
  return (
    <div className="grid gap-3 md:grid-cols-2">
      {r.failure && (
        <div className="flex flex-col gap-1 md:col-span-2">
          <span className="text-xs text-subtle">
            Failure ({r.failure.kind.type}
            {r.failure.kind.code ? `: ${r.failure.kind.code}` : ""})
          </span>
          <p className="text-error">{r.failure.message}</p>
        </div>
      )}
      {r.output !== undefined && r.output !== null && (
        <div className="flex min-w-0 flex-col gap-1">
          <span className="text-xs text-subtle">Output</span>
          <Json value={r.output} />
        </div>
      )}
      {notes.length > 0 && (
        <div className="flex min-w-0 flex-col gap-1">
          <span className="text-xs text-subtle">Scorer notes</span>
          <ul className="flex flex-col gap-1 text-[13px] text-soft">
            {notes.map((n) => (
              <li key={n}>{n}</li>
            ))}
          </ul>
        </div>
      )}
      {r.output == null && notes.length === 0 && !r.failure && (
        <p className="text-subtle">
          No output was kept for this item (the experiment stores scores only).
        </p>
      )}
    </div>
  );
}

/** Cancel while it runs; delete with an inline confirmation. */
function Actions({ experiment: e }: { experiment: Experiment }) {
  const queryClient = useQueryClient();
  const cancel = useMutation({
    mutationFn: () => cancelExperiment(e.id),
    onSuccess: (updated) => {
      queryClient.setQueryData([...EXPERIMENTS_KEY, "get", e.id], updated);
    },
  });
  // Delete is also offered while it runs: the server deletes one whose server stopped,
  // and answers a conflict (shown) while it really runs.
  return (
    <DeleteRecord
      id={e.id}
      queryKey={EXPERIMENTS_KEY}
      listPath="/experiments"
      question="Delete this experiment, its results and scores?"
      remove={() => deleteExperiment(e.id)}
    >
      {cancel.isError && (
        <span className="text-xs text-error">{cancel.error.message}</span>
      )}
      {!isTerminal(e.status) && (
        <Button
          variant="ghost"
          disabled={e.cancel_requested === true || cancel.isPending}
          onClick={() => {
            cancel.mutate();
          }}
        >
          <Square aria-hidden />
          {e.cancel_requested === true ? "Cancelling…" : "Cancel"}
        </Button>
      )}
    </DeleteRecord>
  );
}
