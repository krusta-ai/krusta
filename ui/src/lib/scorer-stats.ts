// The Scorers page (RFC 0017, online scoring): each registered scorer with how many
// scores it gave and their mean over a recent window, overall and per bucket.

import { formatScore } from "./scores";
import { storeProblem } from "./store-problem";
import type { AggregateResult, ScoreAggregateQuery, ScoreSourceKind, ScorerInfo } from "../api/types";

/** Which scores the page counts: one source kind, or all of them. */
export type StatsSource = ScoreSourceKind | "all";

/** The sources offered, the default first. */
export const STATS_SOURCES: readonly StatsSource[] = ["online", "experiment", "feedback", "annotation", "all"];

/** How far back the page looks. */
export type StatsRange = "24h" | "7d" | "30d";

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

/** Each range's length and bucket width, in milliseconds. */
export const RANGES: Record<StatsRange, { spanMs: number; bucketMs: number; label: string }> = {
  "24h": { spanMs: DAY, bucketMs: HOUR, label: "Last 24 hours" },
  "7d": { spanMs: 7 * DAY, bucketMs: DAY, label: "Last 7 days" },
  "30d": { spanMs: 30 * DAY, bucketMs: DAY, label: "Last 30 days" },
};

/**
 * Groups asked for. The server returns at most 10 000 rows per query, and a range has at
 * most 31 buckets, so 100 scorers per bucket always fit.
 */
const MAX_SCORERS = 100;

/** Reads the page's search: `source` and `range`, each left out at its default. */
export function scorersSearch(search: Record<string, unknown>): { source?: StatsSource; range?: StatsRange } {
  const out: { source?: StatsSource; range?: StatsRange } = {};
  const source = STATS_SOURCES.find((s) => s === search.source);
  if (source !== undefined && source !== "online") out.source = source;
  if (search.range === "7d" || search.range === "30d") out.range = search.range;
  return out;
}

/**
 * How often to poll the stats after `error` (`null` after a success): every `ms`, unless
 * the server will keep refusing (no score store, or the caller is not the tenant owner).
 */
export function statsPoll(error: unknown, ms: number): number | false {
  if (error === null) return ms;
  const problem = storeProblem(error);
  return problem === "no_store" || problem === "not_owner" ? false : ms;
}

/** The window the page asks about: `[from, to)`, with its bucket width. */
export interface StatsWindow {
  from: number;
  to: number;
  bucketMs: number;
}

/** The window of `range` that ends at `now`. */
export function statsWindow(range: StatsRange, now: number): StatsWindow {
  const { spanMs, bucketMs } = RANGES[range];
  return { from: Math.max(0, now - spanMs), to: now, bucketMs };
}

/**
 * The two queries of the page, over the same window: totals per scorer (count and mean),
 * and the same per bucket for the sparklines.
 */
export function statsQueries(
  source: StatsSource,
  window: StatsWindow,
): { totals: ScoreAggregateQuery; series: ScoreAggregateQuery } {
  const filter: ScoreAggregateQuery["filter"] =
    source === "all" ? { from: window.from, to: window.to } : { from: window.from, to: window.to, source };
  const totals: ScoreAggregateQuery = {
    filter,
    group_by: [{ type: "scorer" }],
    measures: [{ type: "count" }, { type: "value", agg: { type: "avg" } }],
    limit: MAX_SCORERS,
  };
  return { totals, series: { ...totals, bucket_ms: window.bucketMs } };
}

/**
 * The starts of the buckets the window touches, oldest first. The server aligns buckets
 * at multiples of their width since the Unix epoch, so the first and last may be partial.
 */
export function bucketStarts(window: StatsWindow): number[] {
  const { from, to, bucketMs } = window;
  if (to <= from) return [];
  const first = Math.floor(from / bucketMs) * bucketMs;
  const last = Math.floor((to - 1) / bucketMs) * bucketMs;
  return Array.from({ length: (last - first) / bucketMs + 1 }, (_, i) => first + i * bucketMs);
}

/** Count and mean of some scores; `mean` is `null` when there are none. */
interface Measure {
  count: number;
  mean: number | null;
}

/** One scorer's scores over the window: in total, and per bucket (every bucket listed). */
export interface ScorerStats extends Measure {
  buckets: (Measure & { start: number })[];
}

const EMPTY: Measure = { count: 0, mean: null };

/** The count and mean of a row's `[count, avg]` values. */
function measure(values: (number | null)[]): Measure {
  return { count: values[0] ?? 0, mean: values[1] ?? null };
}

/** The scorer a row is about: its first group value, when it is a name. */
function scorerOf(group: AggregateResult["rows"][number]["group"]): string | undefined {
  const name = group[0];
  return typeof name === "string" ? name : undefined;
}

/**
 * Folds the answers of `statsQueries` into stats per scorer, with every bucket of the
 * window filled (a bucket without scores has a count of 0 and no mean).
 */
export function foldStats(
  totals: AggregateResult,
  series: AggregateResult,
  window: StatsWindow,
): Map<string, ScorerStats> {
  const perBucket = new Map<string, Map<number, Measure>>();
  for (const row of series.rows) {
    const scorer = scorerOf(row.group);
    if (scorer === undefined || row.bucket_start_ms == null) continue;
    const buckets = perBucket.get(scorer) ?? new Map<number, Measure>();
    buckets.set(row.bucket_start_ms, measure(row.values));
    perBucket.set(scorer, buckets);
  }
  const starts = bucketStarts(window);
  const out = new Map<string, ScorerStats>();
  for (const row of totals.rows) {
    const scorer = scorerOf(row.group);
    if (scorer === undefined) continue;
    const buckets = perBucket.get(scorer);
    out.set(scorer, {
      ...measure(row.values),
      buckets: starts.map((start) => ({ start, ...(buckets?.get(start) ?? EMPTY) })),
    });
  }
  return out;
}

// Buckets are aligned in UTC (at multiples of their width since the epoch), so they are
// labelled in UTC: a local label would name the wrong day west of UTC.
const hourFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
  timeZone: "UTC",
});
const dayFormat = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", timeZone: "UTC" });

/** A bucket's start and numbers, in UTC: `Dec 8 UTC: mean 0.75 over 16`. */
export function bucketText(bucket: Measure & { start: number }, bucketMs: number): string {
  const format = bucketMs < DAY ? hourFormat : dayFormat;
  const numbers =
    bucket.mean === null ? "no scores" : `mean ${formatScore(bucket.mean)} over ${bucket.count.toLocaleString()}`;
  return `${format.format(bucket.start)} UTC: ${numbers}`;
}

/** One row of the page: a scorer, registered (`info`) or only seen in the scores. */
export interface ScorerRow {
  name: string;
  info: ScorerInfo | undefined;
  stats: ScorerStats | undefined;
}

/**
 * The page's rows: the registered scorers in the server's order, then names that only
 * appear in the scores (feedback names, review fields, scorers of an earlier deployment),
 * the most scored first.
 */
export function scorerRows(scorers: readonly ScorerInfo[], stats: ReadonlyMap<string, ScorerStats>): ScorerRow[] {
  const registered = new Set(scorers.map((s) => s.name));
  const others = Array.from(stats)
    .filter(([name]) => !registered.has(name))
    .sort(([a, x], [b, y]) => y.count - x.count || a.localeCompare(b))
    .map(([name, s]): ScorerRow => ({ name, info: undefined, stats: s }));
  return [...scorers.map((info): ScorerRow => ({ name: info.name, info, stats: stats.get(info.name) })), ...others];
}

/**
 * A sparkline of bucket means on a `width` × `height` box, values 0 (bottom) to 1 (top):
 * one SVG path per run of buckets with a mean, and a dot for a bucket whose neighbours
 * have none (a lone point draws no line).
 */
export function sparkline(
  means: readonly (number | null)[],
  width: number,
  height: number,
): { paths: string[]; dots: [number, number][] } {
  const step = means.length > 1 ? width / (means.length - 1) : 0;
  const point = (i: number, v: number): [number, number] => [
    round(means.length > 1 ? i * step : width / 2),
    round(height - Math.min(1, Math.max(0, v)) * height),
  ];
  const paths: string[] = [];
  const dots: [number, number][] = [];
  let run: [number, number][] = [];
  const flush = () => {
    if (run.length === 1 && run[0] !== undefined) dots.push(run[0]);
    if (run.length > 1) paths.push(run.map(([x, y], i) => `${i === 0 ? "M" : "L"}${x} ${y}`).join(" "));
    run = [];
  };
  means.forEach((v, i) => {
    if (v === null) flush();
    else run.push(point(i, v));
  });
  flush();
  return { paths, dots };
}

function round(n: number): number {
  return Math.round(n * 10) / 10;
}
