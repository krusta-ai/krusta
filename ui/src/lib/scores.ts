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
  return valueGoodness(record.score.value, record.score.direction);
}

/** `goodness` of a bare value in `direction`. */
function valueGoodness(value: number, direction: string): number {
  const clamped = Math.min(1, Math.max(0, value));
  return direction === "lower_is_better" ? 1 - clamped : clamped;
}

/** A tone for a value: `ok` from 0.7 good, `error` below 0.4, `warn` between. */
export function valueTone(value: number, direction: string): "ok" | "warn" | "error" {
  const good = valueGoodness(value, direction);
  return good >= 0.7 ? "ok" : good < 0.4 ? "error" : "warn";
}

/** A tone for a score (see `valueTone`). */
export function scoreTone(record: ScoreRecord): "ok" | "warn" | "error" {
  return valueTone(record.score.value, record.score.direction);
}

/** A score value for display, to two decimals at most: `0.83`, `1`, `0.5`. */
export function formatScore(value: number): string {
  return String(Number(value.toFixed(2)));
}

/** The span a score is about, when it names one. */
export function scoreSpan(record: ScoreRecord): string | undefined {
  const target = record.target as { type: string; span_id?: unknown };
  return target.type === "trace" && typeof target.span_id === "string" ? target.span_id : undefined;
}

/** Average of one scorer: its mean value and how good that mean is (see `goodness`). */
export interface ScorerAverage {
  scorer: string;
  count: number;
  mean: number;
  tone: "ok" | "warn" | "error";
  lowerIsBetter: boolean;
}

/** Average value of each scorer among `records`, sorted by scorer name. */
export function averages(records: ScoreRecord[]): ScorerAverage[] {
  const groups = new Map<string, ScoreRecord[]>();
  for (const r of records) groups.set(r.score.scorer, [...(groups.get(r.score.scorer) ?? []), r]);
  return [...groups.entries()]
    .flatMap(([scorer, group]) => {
      // The direction of the newest record stands for the scorer's.
      const first = group[0];
      if (first === undefined) return [];
      const mean = group.reduce((sum, r) => sum + r.score.value, 0) / group.length;
      const meanRecord = { ...first, score: { ...first.score, value: mean } };
      return {
        scorer,
        count: group.length,
        mean,
        tone: scoreTone(meanRecord),
        lowerIsBetter: first.score.direction === "lower_is_better",
      };
    })
    .sort((a, b) => (a.scorer < b.scorer ? -1 : a.scorer > b.scorer ? 1 : 0));
}
