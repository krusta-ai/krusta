import { describe, expect, it } from "vitest";
import type { TraceSummary } from "@/api/types";
import { agentStats, formatPercent } from "./stats";

const NOW = new Date(2026, 11, 6, 15, 0, 0).getTime();

function trace(startMs: number, ms: number, error = false): TraceSummary {
  const start = BigInt(startMs) * 1_000_000n;
  return {
    trace_id: String(startMs),
    name: "run",
    start_time_unix_nano: String(start),
    end_time_unix_nano: String(start + BigInt(ms) * 1_000_000n),
    status: error ? { type: "error", message: "boom" } : { type: "ok" },
    span_count: 1,
  };
}

describe("agentStats", () => {
  it("is empty without traces", () => {
    expect(agentStats([], NOW, false)).toEqual({ count: 0, errorRate: null, p50Ms: null, perDay: [0, 0, 0, 0, 0, 0, 0] });
  });

  it("computes the error rate and the median (nearest rank, as the trace list)", () => {
    const stats = agentStats([trace(NOW - 1000, 100), trace(NOW - 2000, 300, true), trace(NOW - 3000, 200)], NOW, false);
    expect(stats.count).toBe(3);
    expect(stats.errorRate).toBeCloseTo(1 / 3);
    expect(stats.p50Ms).toBe(200);
    expect(agentStats([trace(NOW, 100), trace(NOW, 300)], NOW, false).p50Ms).toBe(100);
  });

  it("buckets traces per calendar day, today last", () => {
    const today = new Date(2026, 11, 6, 0, 30).getTime();
    const yesterday = new Date(2026, 11, 5, 23, 30).getTime();
    const old = new Date(2026, 10, 1).getTime();
    const stats = agentStats([trace(today, 1), trace(today, 1), trace(yesterday, 1), trace(old, 1)], NOW, false);
    expect(stats.perDay).toEqual([0, 0, 0, 0, 0, 1, 2]);
  });

  it("leaves days a cut-off sample does not reach unknown", () => {
    const today = new Date(2026, 11, 6, 9).getTime();
    const twoDaysAgo = new Date(2026, 11, 4, 9).getTime();
    const traces = [trace(today, 1), trace(twoDaysAgo, 1)];
    expect(agentStats(traces, NOW, true).perDay).toEqual([null, null, null, null, 1, 0, 1]);
    // A sample the server did not cut off holds every trace: older days are really empty.
    expect(agentStats(traces, NOW, false).perDay).toEqual([0, 0, 0, 0, 1, 0, 1]);
  });
});

describe("formatPercent", () => {
  it.each([
    [0, "0%"],
    [0.026, "2.6%"],
    [0.5, "50%"],
    [1, "100%"],
  ])("%d → %s", (rate, label) => {
    expect(formatPercent(rate)).toBe(label);
  });
});
