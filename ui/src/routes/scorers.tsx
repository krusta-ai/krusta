import { useQuery } from "@tanstack/react-query";
import { useNavigate, useSearch } from "@tanstack/react-router";
import { listScorers, scoreStats } from "@/api/client";
import type { ScoreDirection, ScorerKind } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { StoreError } from "@/components/store-error";
import { Badge } from "@/components/ui/badge";
import { Select } from "@/components/ui/input";
import {
  foldStats,
  RANGES,
  type ScorerRow,
  type ScorerStats,
  sparkline,
  STATS_SOURCES,
  type StatsRange,
  type StatsSource,
  type StatsWindow,
  scorerRows,
  statsPoll,
  statsQueries,
  statsWindow,
} from "@/lib/scorer-stats";
import { formatScore, valueTone } from "@/lib/scores";
import { cn } from "@/lib/utils";

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "border-t border-border px-3 py-2.5";

/** How often the stats refresh while the page is open. */
const REFRESH_MS = 30_000;

const SOURCE_LABELS: Record<StatsSource, string> = {
  online: "Online (sampled traffic)",
  experiment: "Experiments",
  feedback: "Feedback",
  annotation: "Annotation queues",
  all: "All sources",
};

const KIND_LABELS: Partial<Record<ScorerKind, string>> = { code: "code", judge: "LLM judge", human: "human" };

const DIRECTION_LABELS: Partial<Record<ScoreDirection, string>> = {
  higher_is_better: "higher is better",
  lower_is_better: "lower is better",
};

/** The scorers the server registered, with what they scored lately (RFC 0017). */
export function ScorersPage() {
  const search = useSearch({ from: "/scorers" });
  const source = search.source ?? "online";
  const range = search.range ?? "24h";
  const navigate = useNavigate({ from: "/scorers" });
  const setFilter = (next: { source?: StatsSource; range?: StatsRange }) => {
    const merged = { source, range, ...next };
    void navigate({
      search: {
        ...(merged.source === "online" ? {} : { source: merged.source }),
        ...(merged.range === "24h" ? {} : { range: merged.range }),
      },
    });
  };

  const scorers = useQuery({ queryKey: ["scorers"], queryFn: ({ signal }) => listScorers(signal) });
  const stats = useQuery({
    queryKey: ["scores", "stats", source, range],
    queryFn: async ({ signal }) => {
      // Both queries share one window, so the totals and the sparklines agree.
      const window = statsWindow(range, Date.now());
      const { totals, series } = statsQueries(source, window);
      const [t, s] = await Promise.all([scoreStats(totals, signal), scoreStats(series, signal)]);
      return { window, byScorer: foldStats(t, s, window), truncated: t.truncated === true };
    },
    // Polls while the page is open, unless the server will keep refusing (no score store,
    // or the caller is not the tenant owner).
    refetchInterval: (q) => statsPoll(q.state.error, REFRESH_MS),
  });

  const rows = scorerRows(scorers.data?.items ?? [], stats.data?.byScorer ?? new Map<string, ScorerStats>());

  return (
    <>
      <TopBar crumbs={<span>Scorers</span>}>
        <label className="flex items-center gap-2">
          <span className="text-xs text-subtle">Source</span>
          <Select
            className="w-auto"
            value={source}
            onChange={(e) => {
              setFilter({ source: STATS_SOURCES.find((s) => s === e.target.value) ?? "online" });
            }}
          >
            {STATS_SOURCES.map((s) => (
              <option key={s} value={s}>
                {SOURCE_LABELS[s]}
              </option>
            ))}
          </Select>
        </label>
        <label className="flex items-center gap-2">
          <span className="text-xs text-subtle">Range</span>
          <Select
            className="w-auto"
            value={range}
            onChange={(e) => {
              const value = e.target.value;
              setFilter({ range: value === "7d" || value === "30d" ? value : "24h" });
            }}
          >
            {(Object.keys(RANGES) as StatsRange[]).map((r) => (
              <option key={r} value={r}>
                {RANGES[r].label}
              </option>
            ))}
          </Select>
        </label>
      </TopBar>
      <PageBody>
        <PageTitle
          title="Scorers"
          subtitle="The scorers this server registered, with the scores they gave lately: online scorers on sampled production runs by default, or experiments, feedback and reviews. Refreshes every 30 seconds."
        />
        {scorers.isPending && <p className="text-subtle">Loading scorers…</p>}
        {scorers.isError && <ErrorNotice error={scorers.error} />}
        {stats.isError && <StoreError error={stats.error} noun="score" />}
        {stats.data?.truncated === true && (
          <p className="text-xs text-subtle">
            More than 100 scorers gave scores in this range: only the 100 with the most scores have numbers.
          </p>
        )}
        {scorers.isSuccess && rows.length === 0 && stats.isSuccess && (
          <EmptyState title="No scorers yet.">
            Register one with <code className="font-mono">ServerBuilder::scorer</code>, or attach online scorers to
            an agent with <code className="font-mono">Agent::builder().online_scorer(…)</code>; they show up here
            with their scores.
          </EmptyState>
        )}
        {rows.length > 0 && (
          <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[860px] border-collapse">
                <thead>
                  <tr className="bg-[#121214]">
                    <th className={cn(th, "text-left")}>Scorer</th>
                    <th className={cn(th, "text-left")}>Kind</th>
                    <th className={cn(th, "text-right")}>Scores</th>
                    <th className={cn(th, "text-right")}>Mean</th>
                    <th className={cn(th, "text-left")}>
                      Mean per {RANGES[range].bucketMs === 3_600_000 ? "hour" : "day"}
                    </th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((row) => (
                    <ScorerLine
                      key={row.name}
                      row={row}
                      window={stats.data?.window}
                      loading={stats.isPending}
                      failed={stats.isError}
                      truncated={stats.data?.truncated === true}
                    />
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
      </PageBody>
    </>
  );
}

function ScorerLine({
  row,
  window,
  loading,
  failed,
  truncated,
}: {
  row: ScorerRow;
  window: StatsWindow | undefined;
  loading: boolean;
  failed: boolean;
  /** The server left scorers out: one without stats may have scores after all. */
  truncated: boolean;
}) {
  const { name, info, stats } = row;
  // A scorer only seen in the scores (feedback, review fields) has no known direction.
  const direction = info?.direction;
  const placeholder = loading ? "…" : failed ? "" : "—";
  // Without stats, a scorer has no scores in the range, unless the answer was cut off.
  const unknown = loading || failed || truncated;
  return (
    <tr>
      <td className={td}>
        <div className="font-mono text-[13px] text-foreground">{name}</div>
        <div className="mt-0.5 max-w-[46ch] text-xs text-subtle">
          {info === undefined ? "Not registered on this server (feedback name, review field, …)." : info.description}
        </div>
      </td>
      <td className={td}>
        <div className="flex flex-col items-start gap-1">
          {info !== undefined && <Badge tone="muted">{KIND_LABELS[info.kind] ?? info.kind}</Badge>}
          {direction !== undefined && (
            <span className="text-xs text-subtle">{DIRECTION_LABELS[direction] ?? "higher is better"}</span>
          )}
        </div>
      </td>
      <td className={cn(td, "text-right font-mono text-[13px]")}>
        {stats !== undefined ? (
          stats.count.toLocaleString()
        ) : unknown ? (
          <span className="text-faint">{placeholder}</span>
        ) : (
          "0"
        )}
      </td>
      <td className={cn(td, "text-right")}>
        {stats?.mean == null ? (
          <span className="text-faint">{placeholder}</span>
        ) : (
          <Badge tone={direction === undefined ? "muted" : valueTone(stats.mean, direction)}>
            {formatScore(stats.mean)}
          </Badge>
        )}
      </td>
      <td className={td}>
        {stats !== undefined && window !== undefined && stats.count > 0 ? (
          <Sparkline name={name} stats={stats} window={window} />
        ) : (
          <span className="text-xs text-faint">
            {loading || failed
              ? ""
              : stats === undefined && truncated
                ? "not among the 100 most scored"
                : "no scores in this range"}
          </span>
        )}
      </td>
    </tr>
  );
}

const SPARK_W = 160;
const SPARK_H = 28;
const PAD = 3;

// Buckets are aligned in UTC (at multiples of their width since the epoch), so they are
// labelled in UTC: a local label would name the wrong day west of UTC.
const hourFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  timeZone: "UTC",
});
const dayFormat = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", timeZone: "UTC" });

/** Mean per bucket, 0 at the bottom and 1 at the top; hover a bucket for its numbers. */
function Sparkline({ name, stats, window }: { name: string; stats: ScorerStats; window: StatsWindow }) {
  const { paths, dots } = sparkline(
    stats.buckets.map((b) => b.mean),
    SPARK_W - 2 * PAD,
    SPARK_H - 2 * PAD,
  );
  const format = window.bucketMs < 86_400_000 ? hourFormat : dayFormat;
  // One hover target per bucket, centred on its point.
  const n = stats.buckets.length;
  const step = n > 1 ? (SPARK_W - 2 * PAD) / (n - 1) : SPARK_W;
  return (
    <svg
      width={SPARK_W}
      height={SPARK_H}
      viewBox={`0 0 ${SPARK_W} ${SPARK_H}`}
      role="img"
      aria-label={trendLabel(name, stats)}
      className="overflow-visible"
    >
      <line x1={0} x2={SPARK_W} y1={SPARK_H - PAD} y2={SPARK_H - PAD} className="stroke-border" strokeWidth={1} />
      <g transform={`translate(${PAD} ${PAD})`}>
        {paths.map((d) => (
          <path
            key={d}
            d={d}
            fill="none"
            className="stroke-ember"
            strokeWidth={2}
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        ))}
        {dots.map(([x, y]) => (
          <circle key={`${x},${y}`} cx={x} cy={y} r={2.5} className="fill-ember" />
        ))}
      </g>
      {stats.buckets.map((b, i) => (
        <rect
          key={b.start}
          x={n > 1 ? PAD + i * step - step / 2 : 0}
          y={0}
          width={step}
          height={SPARK_H}
          fill="transparent"
          className="hover:fill-white/5"
        >
          <title>
            {format.format(b.start)} UTC:{" "}
            {b.mean == null ? "no scores" : `mean ${formatScore(b.mean)} over ${b.count.toLocaleString()}`}
          </title>
        </rect>
      ))}
    </svg>
  );
}

/** What the sparkline shows, for screen readers: the buckets with scores and their means. */
function trendLabel(name: string, stats: ScorerStats): string {
  const means = stats.buckets.flatMap((b) => (b.mean == null ? [] : [b.mean]));
  const last = means.at(-1);
  if (last === undefined) return `${name}: no scores in this range`;
  return `${name}: ${means.length} of ${stats.buckets.length} buckets with scores; mean from ${formatScore(Math.min(...means))} to ${formatScore(Math.max(...means))}, latest ${formatScore(last)}`;
}
