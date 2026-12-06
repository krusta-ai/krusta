import type { TraceSummary } from "@/api/types";
import { durationMs, nanosToMs } from "@/lib/trace";
import { percentile } from "@/lib/traces";

const DAY_MS = 86_400_000;

/** Numbers about an agent, from the traces the server returned for it. */
export interface AgentStats {
  /** Traces looked at. */
  count: number;
  /** Share of those traces whose root span failed, 0 to 1. `null` without traces. */
  errorRate: number | null;
  /** Median trace duration in milliseconds. `null` without traces. */
  p50Ms: number | null;
  /**
   * Traces started on each of the last `days` days, oldest first (today last). `null` for
   * days before the oldest trace of a full sample: the sample does not reach them, so
   * their count is unknown.
   */
  perDay: (number | null)[];
}

/**
 * Count, error rate, median duration and daily activity of `traces`, the agent's latest
 * traces. `sampleLimit` is how many the server was asked for: a sample that size may have
 * cut off older traces.
 */
export function agentStats(
  traces: readonly TraceSummary[],
  nowMs: number,
  sampleLimit: number,
  days = 7,
): AgentStats {
  const perDay: (number | null)[] = Array.from({ length: days }, () => 0);
  const startOfToday = new Date(nowMs).setHours(0, 0, 0, 0);
  const dayIndex = (t: TraceSummary) =>
    days - 1 - Math.max(0, Math.ceil((startOfToday - nanosToMs(t.start_time_unix_nano)) / DAY_MS));
  for (const t of traces) {
    const index = dayIndex(t);
    if (index >= 0 && index < days) perDay[index] = (perDay[index] ?? 0) + 1;
  }
  if (traces.length >= sampleLimit) {
    const oldest = Math.min(...traces.map(dayIndex));
    for (let i = 0; i < Math.min(oldest, days); i++) perDay[i] = null;
  }
  if (traces.length === 0) return { count: 0, errorRate: null, p50Ms: null, perDay };
  const errors = traces.filter((t) => t.status.type === "error").length;
  const durations = traces.map((t) => durationMs(t.start_time_unix_nano, t.end_time_unix_nano));
  return { count: traces.length, errorRate: errors / traces.length, p50Ms: percentile(durations, 50) ?? null, perDay };
}

/** `0%`, `2.6%`, `100%`. */
export function formatPercent(rate: number): string {
  const percent = rate * 100;
  return `${percent === 0 || percent >= 10 ? Math.round(percent) : percent.toFixed(1)}%`;
}
