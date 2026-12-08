import { useInfiniteQuery } from "@tanstack/react-query";
import { Link, useNavigate, useSearch } from "@tanstack/react-router";
import { useState } from "react";
import { compareExperiments } from "@/api/client";
import { EXPERIMENTS_KEY } from "@/api/queries";
import type { Experiment, ExperimentComparison, ItemResult, ScorerComparison } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { ExperimentBadge, ItemScoreCell } from "@/components/experiments/parts";
import { CrumbSep, EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { StoreError } from "@/components/store-error";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/input";
import {
  change,
  changeTone,
  comparedIds,
  formatDelta,
  isTerminal,
  itemScore,
  targetLabel,
  type Change,
} from "@/lib/experiments";
import { formatScore } from "@/lib/scores";
import { cn } from "@/lib/utils";

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[42px] border-t border-border px-3";

const CHANGE_CLASS = {
  ok: "bg-ok/10",
  error: "bg-error/12",
  muted: "",
} as const;

/** A baseline experiment and up to nine others of its dataset, scorer by scorer and item by item. */
export function ExperimentComparePage() {
  const search = useSearch({ from: "/experiments/compare" });
  const navigate = useNavigate({ from: "/experiments/compare" });
  const ids = comparedIds(search);
  const [scorer, setScorer] = useState<string | undefined>(undefined);
  const [onlyChanged, setOnlyChanged] = useState(false);

  const comparison = useInfiniteQuery({
    queryKey: [...EXPERIMENTS_KEY, "compare", "baseline" in ids ? ids.baseline : null, "others" in ids ? ids.others : []],
    queryFn: ({ pageParam, signal }) => {
      if (!("baseline" in ids)) throw new Error(ids.error);
      return compareExperiments({ baseline: ids.baseline, experiments: ids.others, cursor: pageParam }, signal);
    },
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.items.next_cursor ?? undefined,
    enabled: "baseline" in ids,
  });
  const first: ExperimentComparison | undefined = comparison.data?.pages[0];
  const experiments = first?.experiments ?? [];
  const scorers = first?.scorers ?? [];
  const shown = scorers.find((s) => s.scorer === scorer) ?? scorers[0];
  const rows = comparison.data?.pages.flatMap((p) => p.items.items) ?? [];
  const changes = (results: (ItemResult | null)[]): Change[] =>
    results.map((r) => {
      if (shown === undefined) return "none";
      const base = itemScore(results[0], shown.scorer);
      const own = itemScore(r, shown.scorer);
      return change(
        base.type === "value" ? base.value : undefined,
        own.type === "value" ? own.value : undefined,
        shown.direction,
      );
    });
  const visible = onlyChanged
    ? rows.filter((row) => changes(row.results).some((c) => c === "improved" || c === "regressed"))
    : rows;

  const setBaseline = (id: string) => {
    if (!("baseline" in ids)) return;
    const all = [ids.baseline, ...ids.others];
    void navigate({ search: { baseline: id, with: all.filter((x) => x !== id).join(",") } });
  };

  return (
    <>
      <TopBar
        crumbs={
          <>
            <Link to="/experiments" className="hover:text-foreground">
              Experiments
            </Link>
            <CrumbSep />
            <span>Compare</span>
          </>
        }
      />
      <PageBody>
        <PageTitle
          title="Compare experiments"
          subtitle="Each experiment against the baseline, item by item: an item missing from an experiment shows a dash. Green is better than the baseline, red is worse."
        />
        {"error" in ids && (
          <EmptyState title={ids.error}>
            Pick experiments of one dataset on the{" "}
            <Link to="/experiments" className="text-ember-soft hover:text-[#ffb380]">
              experiments page
            </Link>
            .
          </EmptyState>
        )}
        {comparison.isPending && "baseline" in ids && <p className="text-subtle">Comparing…</p>}
        {comparison.isError && !comparison.isFetchNextPageError && (
          <StoreError error={comparison.error} noun="experiment" />
        )}
        {first !== undefined && (
          <>
            <ExperimentHeader experiments={experiments} onBaseline={setBaseline} />
            {experiments.some((e) => !isTerminal(e.status)) && (
              <div className="flex flex-wrap items-center gap-3 text-subtle">
                Some experiments are still running: this shows their results so far.
                <Button
                  size="sm"
                  disabled={comparison.isFetching}
                  onClick={() => {
                    void comparison.refetch();
                  }}
                >
                  {comparison.isFetching ? "Refreshing…" : "Refresh"}
                </Button>
              </div>
            )}
            {scorers.length === 0 ? (
              <EmptyState title="No scorer to compare.">Only the baseline&apos;s scorers are compared.</EmptyState>
            ) : (
              <ScorerTable experiments={experiments} scorers={scorers} />
            )}
            {scorers.length > 0 && shown !== undefined && (
              <>
                <div className="flex flex-wrap items-center gap-3">
                  <label className="flex items-center gap-2">
                    <span className="text-xs text-subtle">Items by</span>
                    <Select
                      className="w-auto"
                      value={shown.scorer}
                      onChange={(e) => {
                        setScorer(e.target.value);
                      }}
                    >
                      {scorers.map((s) => (
                        <option key={s.scorer} value={s.scorer}>
                          {s.scorer}
                        </option>
                      ))}
                    </Select>
                  </label>
                  <label className="flex items-center gap-2 text-[13px]">
                    <input
                      type="checkbox"
                      checked={onlyChanged}
                      onChange={(e) => {
                        setOnlyChanged(e.target.checked);
                      }}
                      className="size-3.5 accent-[var(--color-ember)]"
                    />
                    Only items that improved or regressed
                  </label>
                </div>
                <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
                  <div className="overflow-x-auto">
                    <table className="w-full min-w-[640px] border-collapse">
                      <thead>
                        <tr className="bg-[#121214]">
                          <th className={cn(th, "text-left")}>Item</th>
                          {experiments.map((e, i) => (
                            <th key={e.id} className={cn(th, "max-w-[180px] truncate text-right")} title={e.name}>
                              {e.name}
                              {i === 0 && <span className="ml-1 text-ember-soft">(baseline)</span>}
                            </th>
                          ))}
                        </tr>
                      </thead>
                      <tbody>
                        {visible.map((row) => {
                          const rowChanges = changes(row.results);
                          return (
                            <tr key={row.item_id} className="hover:bg-accent/50">
                              <td className={cn(td, "max-w-[280px] truncate font-mono text-xs")}>{row.item_id}</td>
                              {row.results.map((r, i) => (
                                <td
                                  key={experiments[i]?.id ?? i}
                                  className={cn(td, "text-right text-xs", CHANGE_CLASS[changeTone(rowChanges[i] ?? "none")])}
                                >
                                  <ResultCell result={r} scorer={shown.scorer} />
                                  {(rowChanges[i] === "improved" || rowChanges[i] === "regressed") && i > 0 && (
                                    <span className="sr-only"> ({rowChanges[i]} from the baseline)</span>
                                  )}
                                </td>
                              ))}
                            </tr>
                          );
                        })}
                        {visible.length === 0 && (
                          <tr>
                            <td colSpan={experiments.length + 1} className={cn(td, "h-16 text-center text-subtle")}>
                              {onlyChanged ? "No loaded item changed on this scorer." : "No items."}
                            </td>
                          </tr>
                        )}
                      </tbody>
                    </table>
                  </div>
                </div>
                {comparison.hasNextPage && (
                  <Button
                    className="self-center"
                    disabled={comparison.isFetchingNextPage}
                    onClick={() => {
                      void comparison.fetchNextPage();
                    }}
                  >
                    {comparison.isFetchingNextPage ? "Loading…" : "Load more items"}
                  </Button>
                )}
              </>
            )}
            {comparison.isFetchNextPageError && <ErrorNotice error={comparison.error} />}
          </>
        )}
      </PageBody>
    </>
  );
}

/** One result's cell: the scorer's value, or the item's status when it did not complete. */
function ResultCell({ result, scorer }: { result: ItemResult | null; scorer: string }) {
  if (result === null) return <span className="text-faint" title="No result in this experiment">—</span>;
  if (result.status !== "completed") {
    return (
      <span className={result.status === "failed" ? "text-error" : "text-subtle"} title={result.failure?.message}>
        {result.status}
      </span>
    );
  }
  return <ItemScoreCell score={itemScore(result, scorer)} />;
}

function ExperimentHeader({ experiments, onBaseline }: { experiments: Experiment[]; onBaseline: (id: string) => void }) {
  return (
    <ol className="grid grid-cols-[repeat(auto-fill,minmax(220px,1fr))] gap-3">
      {experiments.map((e, i) => (
        <li key={e.id} className={cn("rounded-xl border bg-card p-3", i === 0 ? "border-ember/50" : "border-border")}>
          <div className="flex items-start justify-between gap-2">
            <Link
              to="/experiments/$experimentId"
              params={{ experimentId: e.id }}
              className="min-w-0 truncate font-medium hover:text-ember-soft"
              title={e.name}
            >
              {e.name}
            </Link>
            <ExperimentBadge status={e.status} />
          </div>
          <div className="mt-1 truncate text-xs text-subtle">{targetLabel(e.target)}</div>
          <div className="mt-2 text-xs">
            {i === 0 ? (
              <span className="text-ember-soft">Baseline</span>
            ) : (
              <button
                type="button"
                aria-label={`Make ${e.name} the baseline`}
                onClick={() => {
                  onBaseline(e.id);
                }}
                className="text-subtle hover:text-foreground"
              >
                Make baseline
              </button>
            )}
          </div>
        </li>
      ))}
    </ol>
  );
}

/** Per scorer: each experiment's mean, its difference from the baseline, and item counts. */
function ScorerTable({ experiments, scorers }: { experiments: Experiment[]; scorers: ScorerComparison[] }) {
  return (
    <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
      <div className="overflow-x-auto">
        <table className="w-full min-w-[640px] border-collapse">
          <thead>
            <tr className="bg-[#121214]">
              <th className={cn(th, "text-left")}>Scorer</th>
              {experiments.map((e, i) => (
                <th key={e.id} className={cn(th, "max-w-[200px] truncate text-right")} title={e.name}>
                  {e.name}
                  {i === 0 && <span className="ml-1 text-ember-soft">(baseline)</span>}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {scorers.map((s) => (
              <tr key={s.scorer}>
                <td className={td}>
                  <div className="font-mono text-xs">{s.scorer}</div>
                  <div className="text-[11px] text-subtle">
                    {s.direction === "lower_is_better"
                      ? "lower is better"
                      : s.direction === "higher_is_better"
                        ? "higher is better"
                        : "direction unknown"}
                  </div>
                </td>
                {experiments.map((e, i) => (
                  <td key={e.id} className={cn(td, "text-right")}>
                    <ScorerCell comparison={s} index={i} />
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function ScorerCell({ comparison: s, index }: { comparison: ScorerComparison; index: number }) {
  const aggregate = s.aggregates[index];
  if (aggregate == null) return <span className="text-xs text-faint">not used</span>;
  const mean = aggregate.mean;
  const delta = s.mean_delta[index];
  const tone =
    delta == null || index === 0 || s.direction === "unknown"
      ? "muted"
      : changeTone(change(0, delta, s.direction));
  return (
    <div className="flex flex-col items-end gap-0.5">
      <span className="font-mono text-[13px]">
        {mean == null ? "—" : formatScore(mean)}
        {index > 0 && delta != null && (
          <span className={cn("ml-1.5 text-xs", tone === "ok" ? "text-ok" : tone === "error" ? "text-error" : "text-subtle")}>
            {formatDelta(delta)}
          </span>
        )}
      </span>
      {index > 0 && (
        <span
          className="text-[11px] text-subtle"
          title={`${s.improved[index] ?? 0} improved, ${s.regressed[index] ?? 0} regressed, ${s.unchanged[index] ?? 0} unchanged`}
        >
          <span className="sr-only">
            {s.improved[index] ?? 0} improved, {s.regressed[index] ?? 0} regressed, {s.unchanged[index] ?? 0} unchanged
          </span>
          <span aria-hidden>
          <span className="text-ok">{s.improved[index] ?? 0}↑</span> <span className="text-error">{s.regressed[index] ?? 0}↓</span>{" "}
          {s.unchanged[index] ?? 0}=
          </span>
        </span>
      )}
    </div>
  );
}
