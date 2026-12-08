import { describe, expect, it } from "vitest";
import type { SpanRecord, TraceSummary } from "../api/types";
import { buildWaterfall } from "./trace";
import {
  adjacent,
  attrNumber,
  attrString,
  axisTicks,
  filterTraces,
  listNeighbours,
  parentIds,
  percentile,
  relativeTime,
  rootSpan,
  spanUsage,
  traceBounds,
  traceStats,
  traceUsage,
  visibleRows,
} from "./traces";

const BASE = 1_733_000_000_000_000_000n;
const nanos = (ms: number) => String(BASE + BigInt(ms) * 1_000_000n);

function span(
  id: string,
  parent: string | null,
  startMs: number,
  endMs: number,
  extra: Partial<SpanRecord> = {},
): SpanRecord {
  return {
    trace_id: "t".repeat(32),
    span_id: id,
    parent_span_id: parent,
    name: id,
    kind: "custom",
    start_time_unix_nano: nanos(startMs),
    end_time_unix_nano: nanos(endMs),
    status: { type: "ok" },
    ...extra,
  };
}

function summary(id: string, name: string, status: TraceSummary["status"], ms: number): TraceSummary {
  return {
    trace_id: id,
    name,
    start_time_unix_nano: nanos(0),
    end_time_unix_nano: nanos(ms),
    status,
    span_count: 1,
  };
}

describe("attributes", () => {
  it("reads typed values and ignores the wrong type", () => {
    const s = span("a", null, 0, 1, { attributes: { m: "gpt", n: 3, e: "", bad: "3" } });
    expect(attrString(s, "m")).toBe("gpt");
    expect(attrString(s, "e")).toBeUndefined();
    expect(attrString(s, "n")).toBeUndefined();
    expect(attrNumber(s, "n")).toBe(3);
    expect(attrNumber(s, "bad")).toBeUndefined();
    expect(attrNumber(span("b", null, 0, 1), "n")).toBeUndefined();
  });
});

describe("usage", () => {
  const usage = (input: number, output: number) => ({
    "gen_ai.usage.input_tokens": input,
    "gen_ai.usage.output_tokens": output,
  });

  it("reads one span's usage", () => {
    expect(spanUsage(span("a", null, 0, 1, { attributes: usage(10, 2) }))).toEqual({ input: 10, output: 2 });
    expect(spanUsage(span("a", null, 0, 1, { attributes: {} }))).toBeUndefined();
  });

  it("sums model spans without double counting the root", () => {
    const spans = [
      span("root", null, 0, 10, { kind: "agent", attributes: usage(30, 5) }),
      span("m1", "root", 0, 5, { kind: "model", attributes: usage(10, 2) }),
      span("m2", "root", 5, 10, { kind: "model", attributes: usage(20, 3) }),
    ];
    expect(traceUsage(spans)).toEqual({ input: 30, output: 5 });
  });

  it("falls back to the root span, then to nothing", () => {
    expect(traceUsage([span("root", null, 0, 10, { attributes: usage(7, 1) }), span("m", "root", 0, 5)])).toEqual({
      input: 7,
      output: 1,
    });
    expect(traceUsage([span("root", null, 0, 10)])).toBeUndefined();
  });
});

describe("filterTraces", () => {
  const rows = [
    summary("aaaa", "invoke_agent weather", { type: "ok" }, 10),
    summary("bbbb", "invoke_agent support", { type: "error", message: "x" }, 10),
    summary("cccc", "workflow refund", { type: "unset" }, 10),
  ];

  it("keeps everything with no filter", () => {
    expect(filterTraces(rows, { statuses: new Set(), query: " " })).toHaveLength(3);
  });

  it("filters by status and by name or id", () => {
    expect(filterTraces(rows, { statuses: new Set(["error", "unset"]), query: "" }).map((t) => t.trace_id)).toEqual([
      "bbbb",
      "cccc",
    ]);
    expect(filterTraces(rows, { statuses: new Set(), query: "WEATHER" }).map((t) => t.trace_id)).toEqual(["aaaa"]);
    expect(filterTraces(rows, { statuses: new Set(), query: "ccc" }).map((t) => t.trace_id)).toEqual(["cccc"]);
  });
});

describe("statistics", () => {
  it("computes nearest-rank percentiles", () => {
    expect(percentile([], 50)).toBeUndefined();
    expect(percentile([5, 1, 3, 2, 4], 50)).toBe(3);
    expect(percentile([5, 1, 3, 2, 4], 95)).toBe(5);
    expect(percentile([7], 0)).toBe(7);
  });

  it("summarizes traces", () => {
    const stats = traceStats([
      summary("a", "a", { type: "ok" }, 100),
      summary("b", "b", { type: "error", message: "x" }, 300),
      summary("c", "c", { type: "ok" }, 200),
      summary("d", "d", { type: "ok" }, 400),
    ]);
    expect(stats).toEqual({ count: 4, errorRate: 0.25, p50Ms: 200, p95Ms: 400 });
    expect(traceStats([]).errorRate).toBeUndefined();
  });
});

describe("relativeTime", () => {
  it("picks a unit", () => {
    const now = 1_000_000_000;
    expect(relativeTime(now - 2_000, now)).toBe("now");
    expect(relativeTime(now - 12_000, now)).toBe("12 s ago");
    expect(relativeTime(now - 5 * 60_000, now)).toBe("5 min ago");
    expect(relativeTime(now - 3 * 3_600_000, now)).toBe("3 h ago");
    expect(relativeTime(now - 50 * 3_600_000, now)).toBe("2 d ago");
  });
});

describe("waterfall helpers", () => {
  const rows = buildWaterfall([
    span("root", null, 0, 100),
    span("model", "root", 0, 50),
    span("inner", "model", 10, 20),
    span("tool", "root", 50, 75),
    span("orphan", "gone", 90, 100),
  ]);

  it("finds the bounds of a trace", () => {
    expect(traceBounds(rows.map((r) => r.span))).toEqual({ start: nanos(0), end: nanos(100) });
    expect(traceBounds([])).toBeUndefined();
  });

  it("finds parents", () => {
    expect([...parentIds(rows)].sort()).toEqual(["model", "root"]);
  });

  it("hides the descendants of collapsed spans", () => {
    const ids = (c: string[]) => visibleRows(rows, new Set(c)).map((r) => r.span.span_id);
    expect(ids([])).toEqual(["root", "model", "inner", "tool", "orphan"]);
    expect(ids(["model"])).toEqual(["root", "model", "tool", "orphan"]);
    expect(ids(["root"])).toEqual(["root", "orphan"]);
  });

  it("labels the time axis", () => {
    expect(axisTicks(2000)).toEqual(["0", "500 ms", "1.00 s", "1.50 s", "2.00 s"]);
  });
});

describe("adjacent", () => {
  it("finds neighbours", () => {
    expect(adjacent(["a", "b", "c"], "b")).toEqual({ previous: "a", next: "c" });
    expect(adjacent(["a", "b"], "a")).toEqual({ next: "b" });
    expect(adjacent(["a"], "z")).toEqual({});
  });
});

describe("listNeighbours", () => {
  const summary = (id: string): TraceSummary => ({
    trace_id: id,
    name: "run",
    start_time_unix_nano: "0",
    end_time_unix_nano: "0",
    status: { type: "ok" },
    span_count: 1,
  });
  const page = (...ids: string[]) => ({ items: ids.map(summary) });

  it("skips caches that are not infinite lists", () => {
    // A plain page (agent card stats, playground lookup) and an unloaded query.
    const lists = [page("a", "b"), undefined, null, { pages: "x" }, { pages: [page("a", "b"), page("c")] }];
    expect(listNeighbours(lists, "b")).toEqual({ previous: "a", next: "c" });
  });

  it("is empty when no list holds the trace", () => {
    expect(listNeighbours([{ pages: [page("a")] }], "z")).toEqual({});
  });
});

describe("rootSpan", () => {
  it("finds the earliest span without a parent, in any order", () => {
    expect(rootSpan([span("c", "a", 5, 6), span("a", null, 1, 9), span("b", null, 3, 4)])?.span_id).toBe("a");
    expect(rootSpan([span("y", "x", 4, 5), span("z", "x", 2, 3)])?.span_id).toBe("z");
    expect(rootSpan([])).toBeUndefined();
  });
});
