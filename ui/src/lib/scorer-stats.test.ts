import { describe, expect, it } from "vitest";
import { ApiError } from "../api/client";
import type { ScorerInfo } from "../api/types";
import {
  bucketStarts,
  bucketText,
  foldStats,
  scorerRows,
  scorersSearch,
  sparkline,
  statsPoll,
  statsQueries,
  statsWindow,
  type ScorerStats,
} from "./scorer-stats";

const HOUR = 3_600_000;

describe("scorersSearch", () => {
  it("keeps known values and leaves defaults out", () => {
    expect(scorersSearch({ source: "feedback", range: "7d" })).toEqual({ source: "feedback", range: "7d" });
    expect(scorersSearch({ source: "online", range: "24h" })).toEqual({});
    expect(scorersSearch({ source: "bogus", range: 7 })).toEqual({});
    expect(scorersSearch({ source: "all" })).toEqual({ source: "all" });
  });
});

describe("statsQueries", () => {
  it("filters by source unless all, and buckets only the series", () => {
    const window = statsWindow("24h", 100 * HOUR);
    expect(window).toEqual({ from: 76 * HOUR, to: 100 * HOUR, bucketMs: HOUR });
    const { totals, series } = statsQueries("online", window);
    expect(totals).toEqual({
      filter: { from: 76 * HOUR, to: 100 * HOUR, source: "online" },
      group_by: [{ type: "scorer" }],
      measures: [{ type: "count" }, { type: "value", agg: { type: "avg" } }],
      limit: 100,
    });
    expect(series).toEqual({ ...totals, bucket_ms: HOUR });
    expect(statsQueries("all", window).totals.filter).toEqual({ from: 76 * HOUR, to: 100 * HOUR });
  });

  it("never starts before the epoch", () => {
    expect(statsWindow("30d", HOUR).from).toBe(0);
  });
});

describe("bucketStarts", () => {
  it("lists the aligned buckets the window touches", () => {
    expect(bucketStarts({ from: HOUR / 2, to: 2 * HOUR, bucketMs: HOUR })).toEqual([0, HOUR]);
    expect(bucketStarts({ from: HOUR / 2, to: 2 * HOUR + 1, bucketMs: HOUR })).toEqual([0, HOUR, 2 * HOUR]);
    expect(bucketStarts({ from: 5, to: 5, bucketMs: HOUR })).toEqual([]);
  });

  it("gives 25 hourly buckets for an unaligned day", () => {
    expect(bucketStarts(statsWindow("24h", 100 * HOUR + 1))).toHaveLength(25);
  });
});

describe("foldStats", () => {
  const window = { from: 0, to: 3 * HOUR, bucketMs: HOUR };

  it("fills every bucket of every scorer", () => {
    const stats = foldStats(
      {
        rows: [
          { group: ["relevance"], values: [3, 0.5] },
          { group: ["toxicity"], values: [1, 0] },
        ],
      },
      {
        rows: [
          { bucket_start_ms: 0, group: ["relevance"], values: [2, 0.25] },
          { bucket_start_ms: 2 * HOUR, group: ["relevance"], values: [1, 1] },
          { bucket_start_ms: HOUR, group: ["toxicity"], values: [1, 0] },
        ],
      },
      window,
    );
    expect(stats.get("relevance")).toEqual({
      count: 3,
      mean: 0.5,
      buckets: [
        { start: 0, count: 2, mean: 0.25 },
        { start: HOUR, count: 0, mean: null },
        { start: 2 * HOUR, count: 1, mean: 1 },
      ],
    });
    expect(stats.get("toxicity")?.buckets.map((b) => b.count)).toEqual([0, 1, 0]);
  });

  it("skips rows without a scorer name and reads missing values as none", () => {
    const stats = foldStats(
      { rows: [{ group: [null], values: [4, 1] }, { group: ["x"], values: [null, null] }] },
      { rows: [{ group: ["x"], values: [1, 1] }] },
      window,
    );
    expect([...stats.keys()]).toEqual(["x"]);
    expect(stats.get("x")).toMatchObject({ count: 0, mean: null });
    expect(stats.get("x")?.buckets.every((b) => b.count === 0)).toBe(true);
  });
});

describe("scorerRows", () => {
  const info = (name: string): ScorerInfo => ({ name, kind: "code", direction: "higher_is_better", description: "" });
  const stat = (count: number): ScorerStats => ({ count, mean: 1, buckets: [] });

  it("lists registered scorers in order, then the others by count", () => {
    const rows = scorerRows(
      [info("b"), info("a")],
      new Map([
        ["a", stat(1)],
        ["thumbs", stat(2)],
        ["clarity", stat(5)],
        ["aa", stat(2)],
      ]),
    );
    expect(rows.map((r) => [r.name, r.info !== undefined, r.stats?.count])).toEqual([
      ["b", true, undefined],
      ["a", true, 1],
      ["clarity", false, 5],
      ["aa", false, 2],
      ["thumbs", false, 2],
    ]);
  });
});

describe("sparkline", () => {
  it("draws runs as paths and lone points as dots", () => {
    expect(sparkline([0, 1, null, 0.5, null, 0.25, 0.75], 60, 20)).toEqual({
      paths: ["M0 20 L10 0", "M50 15 L60 5"],
      dots: [[30, 10]],
    });
  });

  it("centres a single bucket and clamps values", () => {
    expect(sparkline([2], 60, 20)).toEqual({ paths: [], dots: [[30, 0]] });
    expect(sparkline([], 60, 20)).toEqual({ paths: [], dots: [] });
  });
});

describe("statsPoll", () => {
  it("stops on errors that will not go away, and keeps polling otherwise", () => {
    expect(statsPoll(null, 30)).toBe(30);
    expect(statsPoll(new ApiError(403, { code: "forbidden", message: "m" } as never, "f"), 30)).toBe(false);
    expect(statsPoll(new ApiError(501, { code: "unsupported", message: "m" } as never, "f"), 30)).toBe(false);
    expect(statsPoll(new ApiError(503, { code: "unavailable", message: "m" } as never, "f"), 30)).toBe(30);
    expect(statsPoll(new TypeError("network"), 30)).toBe(30);
  });
});

describe("bucketText", () => {
  it("names the UTC day of a daily bucket, whatever the local time zone", () => {
    const start = Date.UTC(2026, 11, 8);
    const text = bucketText({ start, count: 16, mean: 0.75 }, 24 * HOUR);
    const day = text.split(" UTC")[0];
    expect(day).toMatch(/8/);
    expect(day).not.toMatch(/7/);
    expect(text).toMatch(/ UTC: mean 0\.75 over 16$/);
    expect(bucketText({ start, count: 0, mean: null }, 24 * HOUR)).toMatch(/ UTC: no scores$/);
  });

  it("gives hourly buckets their UTC hour", () => {
    const text = bucketText({ start: Date.UTC(2026, 11, 8, 23), count: 1, mean: 1 }, HOUR);
    expect(text.split(" UTC")[0]).toMatch(/23/);
  });
});
