// Helpers for score records (RFC 0017) shown in the Studio.

import type { ScoreRecord, ScoreSource } from "../api/types";

/** Where a score came from, as shown: the four known sources, or `other`. */
export type SourceKind = "experiment" | "online" | "feedback" | "annotation" | "other";

/** The kind of a score source; a source added by a newer server is `other`. */
export function sourceKind(source: ScoreSource): SourceKind {
  switch (source.type) {
    case "experiment":
    case "online":
    case "feedback":
    case "annotation":
      return source.type;
    default:
      return "other";
  }
}

/** Whether a person gave the score (feedback or a review), not a machine. */
export function isHuman(record: ScoreRecord): boolean {
  const kind = sourceKind(record.source);
  return kind === "feedback" || kind === "annotation";
}

/**
 * How good a score is, from 0 (bad) to 1 (good), whatever its direction: a value of 0.2
 * is good when lower is better.
 */
export function goodness(record: ScoreRecord): number {
  const value = Math.min(1, Math.max(0, record.score.value));
  return record.score.direction === "lower_is_better" ? 1 - value : value;
}

/** A tone for a score: `ok` from 0.7 good, `error` below 0.4, `warn` between. */
export function scoreTone(record: ScoreRecord): "ok" | "warn" | "error" {
  const good = goodness(record);
  return good >= 0.7 ? "ok" : good < 0.4 ? "error" : "warn";
}

/** A score value for display: `0.83`, `1`, `0`. */
export function formatScore(value: number): string {
  return Number.isInteger(value) ? String(value) : value.toFixed(2);
}

/** The span a score is about, when it names one. */
export function scoreSpan(record: ScoreRecord): string | undefined {
  const target = record.target as { type: string; span_id?: unknown };
  return target.type === "trace" && typeof target.span_id === "string" ? target.span_id : undefined;
}

/** Average value of each scorer among `records`, best known first by name. */
export function averages(records: ScoreRecord[]): { scorer: string; count: number; mean: number }[] {
  const sums = new Map<string, { count: number; sum: number }>();
  for (const r of records) {
    const entry = sums.get(r.score.scorer) ?? { count: 0, sum: 0 };
    entry.count += 1;
    entry.sum += r.score.value;
    sums.set(r.score.scorer, entry);
  }
  return [...sums.entries()]
    .map(([scorer, { count, sum }]) => ({ scorer, count, mean: sum / count }))
    .sort((a, b) => (a.scorer < b.scorer ? -1 : a.scorer > b.scorer ? 1 : 0));
}
