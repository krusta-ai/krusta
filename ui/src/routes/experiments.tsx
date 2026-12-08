import { useInfiniteQuery } from "@tanstack/react-query";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { Database, GitCompare } from "lucide-react";
import { useState } from "react";
import { listExperiments } from "@/api/client";
import { EXPERIMENTS_KEY } from "@/api/queries";
import type { Experiment } from "@/api/types";
import { ExperimentBadge, MeanChip } from "@/components/experiments/parts";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { StoreError } from "@/components/store-error";
import { FilterPill } from "@/components/traces/filters";
import { Button } from "@/components/ui/button";
import { isTerminal, MAX_COMPARED, progress, targetLabel } from "@/lib/experiments";
import { relativeTime } from "@/lib/traces";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[50px] border-t border-border px-3";

/** Experiments of the tenant, newest first; pick some to compare. */
export function ExperimentsPage() {
  const { dataset, pick } = useSearch({ from: "/experiments" });
  // Keyed by the filter: picks made under another dataset never carry over.
  return <ExperimentsView key={dataset ?? ""} dataset={dataset} pick={pick} />;
}

function ExperimentsView({ dataset, pick }: { dataset: string | undefined; pick: string | undefined }) {
  const navigate = useNavigate({ from: "/experiments" });
  const now = useNow(15_000);
  // Picked for comparison, in the order picked: the first is the baseline. `pick` (from
  // an experiment's "Compare with…") starts as the baseline.
  const [chosen, setChosen] = useState<string[]>(pick === undefined ? [] : [pick]);
  const experiments = useInfiniteQuery({
    queryKey: [...EXPERIMENTS_KEY, "list", dataset ?? null],
    queryFn: ({ pageParam, signal }) => listExperiments({ dataset_id: dataset, limit: 50, cursor: pageParam }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    // Poll while something runs, and only with one page loaded (a refetch reloads them all).
    refetchInterval: (q) => {
      const pages = q.state.data?.pages ?? [];
      return pages.length === 1 && pages[0]?.items.some((e) => !isTerminal(e.status)) ? 3_000 : false;
    },
  });
  const rows = experiments.data?.pages.flatMap((p) => p.items) ?? [];
  // Only picks among the loaded rows count (a `pick` from the URL may not be one yet; it
  // is kept, and counts once its page loads).
  const picked = chosen.filter((id) => rows.some((e) => e.id === id));
  const toggle = (id: string) => {
    setChosen((prev) => (prev.includes(id) ? prev.filter((p) => p !== id) : [...prev, id]));
  };
  // The server compares experiments of one dataset only.
  const pickedDataset = rows.find((e) => e.id === picked[0])?.dataset_id;
  const [baseline, ...others] = picked;

  return (
    <>
      <TopBar crumbs={<span>Experiments</span>}>
        {picked.length > 0 && (
          <span className="text-xs text-subtle">
            {picked.length} picked{picked.length === 1 ? ": pick another to compare" : ""}
          </span>
        )}
        {baseline !== undefined && others.length > 0 && (
          <Button variant="primary" asChild>
            <Link to="/experiments/compare" search={{ baseline, with: others.join(",") }}>
              <GitCompare aria-hidden />
              Compare
            </Link>
          </Button>
        )}
      </TopBar>
      <PageBody>
        <PageTitle
          title="Experiments"
          subtitle="Runs of a target (an agent, a workflow, ...) over a dataset version, scored item by item. Pick two or more of one dataset to compare them; the first picked is the baseline."
        />
        {dataset !== undefined && (
          <div className="flex flex-wrap items-center gap-2">
            <FilterPill
              icon={Database}
              field="Dataset"
              operator="is"
              value={dataset}
              onRemove={() => {
                void navigate({ search: {} });
              }}
            />
          </div>
        )}
        {experiments.isPending && <p className="text-subtle">Loading experiments…</p>}
        {experiments.isError && <StoreError error={experiments.error} noun="experiment" />}
        {experiments.isSuccess && rows.length === 0 && (
          <EmptyState title="No experiments yet.">
            Run one from your code with <code className="font-mono">Experiment::builder</code> or{" "}
            <code className="font-mono">POST /v1/experiments</code>; it shows up here while it runs.
          </EmptyState>
        )}
        {rows.length > 0 && (
          <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[900px] border-collapse">
                <thead>
                  <tr className="bg-[#121214]">
                    <th className={cn(th, "w-10")}>
                      <span className="sr-only">Compare</span>
                    </th>
                    <th className={cn(th, "text-left")}>Name</th>
                    <th className={cn(th, "text-left")}>Status</th>
                    <th className={cn(th, "text-left")}>Dataset</th>
                    <th className={cn(th, "text-right")}>Items</th>
                    <th className={cn(th, "text-left")}>Scores</th>
                    <th className={cn(th, "text-right")}>Created</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((e) => (
                    <ExperimentRow
                      key={e.id}
                      experiment={e}
                      now={now}
                      order={picked.indexOf(e.id)}
                      // Another dataset, or already a baseline and the most others a comparison takes.
                      disabled={
                        !picked.includes(e.id) &&
                        ((pickedDataset !== undefined && e.dataset_id !== pickedDataset) ||
                          picked.length > MAX_COMPARED)
                      }
                      onToggle={() => {
                        toggle(e.id);
                      }}
                    />
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
        {experiments.hasNextPage && (
          <Button
            className="self-center"
            disabled={experiments.isFetchingNextPage}
            onClick={() => {
              void experiments.fetchNextPage();
            }}
          >
            {experiments.isFetchingNextPage ? "Loading…" : "Load more"}
          </Button>
        )}
      </PageBody>
    </>
  );
}

function ExperimentRow({
  experiment: e,
  now,
  order,
  disabled,
  onToggle,
}: {
  experiment: Experiment;
  now: number;
  /** Position among the picked experiments, -1 when not picked. */
  order: number;
  disabled: boolean;
  onToggle: () => void;
}) {
  const { done, total, failed } = progress(e.summary);
  const scores = Object.entries(e.summary?.scores ?? {});
  return (
    <tr className={cn("hover:bg-accent/50", order >= 0 && "bg-accent/40")}>
      <td className={cn(td, "text-center")}>
        <input
          type="checkbox"
          checked={order >= 0}
          disabled={disabled}
          onChange={onToggle}
          aria-label={`Compare ${e.name}`}
          title={disabled ? "Only experiments of the same dataset compare" : undefined}
          className="size-3.5 accent-[var(--color-ember)]"
        />
      </td>
      <td className={td}>
        <div className="flex items-center gap-2">
          <Link
            to="/experiments/$experimentId"
            params={{ experimentId: e.id }}
            className="font-medium hover:text-ember-soft"
          >
            {e.name}
          </Link>
          {order === 0 && <span className="text-[11px] text-ember-soft">baseline</span>}
        </div>
        <div className="truncate text-xs text-subtle">{targetLabel(e.target)}</div>
      </td>
      <td className={td}>
        <ExperimentBadge status={e.status} cancelling={e.cancel_requested === true} />
      </td>
      <td className={cn(td, "font-mono text-xs")}>
        <Link to="/datasets/$datasetId" params={{ datasetId: e.dataset_id }} className="hover:text-ember-soft">
          {e.dataset_id}
        </Link>
        <span className="text-subtle"> v{e.dataset_version}</span>
      </td>
      <td className={cn(td, "text-right font-mono text-xs whitespace-nowrap")}>
        {done}/{total}
        {failed > 0 && <span className="text-error"> · {failed} failed</span>}
      </td>
      <td className={td}>
        <div className="flex flex-wrap gap-1">
          {scores.length === 0 ? (
            <span className="text-faint">—</span>
          ) : (
            scores.map(([scorer, aggregate]) => <MeanChip key={scorer} scorer={scorer} aggregate={aggregate} />)
          )}
        </div>
      </td>
      <td className={cn(td, "text-right text-xs whitespace-nowrap text-muted-foreground")}>
        {relativeTime(e.created_at, now)}
      </td>
    </tr>
  );
}
