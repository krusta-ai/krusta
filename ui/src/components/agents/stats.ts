import type { TraceSummary } from "@/api/types";
import { durationMs, nanosToMs } from "@/lib/trace";

const DAY_MS = 86_400_000;

/** Numbers about an agent, from the traces the server returned for it. */
export interface AgentStats {
  /** Traces looked at. */
  count: number;
  /** Share of those traces whose root span failed, 0 to 1. `null` without traces. */
  errorRate: number | null;
  /** Median trace duration in milliseconds. `null` without traces. */
  p50Ms: number | null;
  /** Traces started on each of the last `days` days, oldest first (today last). */
  perDay: number[];
}

/** Count, error rate, median duration and daily activity of `traces`. */
export function agentStats(traces: readonly TraceSummary[], nowMs: number, days = 7): AgentStats {
  const perDay = Array.from({ length: days }, () => 0);
  const startOfToday = new Date(nowMs).setHours(0, 0, 0, 0);
  for (const t of traces) {
    const ago = Math.ceil((startOfToday - nanosToMs(t.start_time_unix_nano)) / DAY_MS);
    const index = days - 1 - Math.max(0, ago);
    if (index >= 0 && index < days) perDay[index] = (perDay[index] ?? 0) + 1;
  }
  if (traces.length === 0) return { count: 0, errorRate: null, p50Ms: null, perDay };
  const errors = traces.filter((t) => t.status.type === "error").length;
  const durations = traces.map((t) => durationMs(t.start_time_unix_nano, t.end_time_unix_nano)).sort((a, b) => a - b);
  const mid = Math.floor(durations.length / 2);
  const p50Ms =
    durations.length % 2 === 1 ? (durations[mid] ?? 0) : ((durations[mid - 1] ?? 0) + (durations[mid] ?? 0)) / 2;
  return { count: traces.length, errorRate: errors / traces.length, p50Ms, perDay };
}

/** `0%`, `2.6%`, `100%`. */
export function formatPercent(rate: number): string {
  const percent = rate * 100;
  return `${percent === 0 || percent >= 10 ? Math.round(percent) : percent.toFixed(1)}%`;
}
