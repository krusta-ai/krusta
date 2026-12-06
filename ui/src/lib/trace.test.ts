import { describe, expect, it } from "vitest";
import type { SpanRecord } from "../api/types";
import { buildWaterfall, durationMs, formatDuration } from "./trace";

const BASE = 1_733_000_000_000_000_000n;
function span(id: string, parent: string | null, startMs: number, endMs: number): SpanRecord {
  return {
    trace_id: "t".repeat(32),
    span_id: id,
    parent_span_id: parent,
    name: id,
    kind: "custom",
    start_time_unix_nano: String(BASE + BigInt(startMs) * 1_000_000n),
    end_time_unix_nano: String(BASE + BigInt(endMs) * 1_000_000n),
    status: { type: "ok" },
    attributes: {},
  };
}

describe("durationMs", () => {
  it("keeps nanosecond precision above 2^53", () => {
    expect(durationMs("1733000000000000001", "1733000000001500001")).toBe(1.5);
  });
});

describe("formatDuration", () => {
  it("picks a unit", () => {
    expect(formatDuration(0.25)).toBe("250 µs");
    expect(formatDuration(4.25)).toBe("4.3 ms");
    expect(formatDuration(320)).toBe("320 ms");
    expect(formatDuration(4200)).toBe("4.20 s");
    expect(formatDuration(125_000)).toBe("2m 05s");
  });

  it("never rounds into an impossible value at unit boundaries", () => {
    expect(formatDuration(0.9996)).toBe("1.0 ms");
    expect(formatDuration(9.97)).toBe("10.0 ms");
    expect(formatDuration(999.6)).toBe("1.00 s");
    expect(formatDuration(59_996)).toBe("1m 00s");
    expect(formatDuration(119_600)).toBe("2m 00s");
  });
});

describe("buildWaterfall", () => {
  it("orders children after parents and places them on the time axis", () => {
    const rows = buildWaterfall([
      span("tool", "root", 50, 75),
      span("model", "root", 0, 50),
      span("root", null, 0, 100),
      span("orphan", "gone", 90, 100),
    ]);
    expect(rows.map((r) => [r.span.span_id, r.depth])).toEqual([
      ["root", 0],
      ["model", 1],
      ["tool", 1],
      ["orphan", 0],
    ]);
    const tool = rows[2];
    expect(tool?.offset).toBe(50);
    expect(tool?.width).toBe(25);
    expect(tool?.duration_ms).toBe(25);
  });

  it("returns nothing for no spans", () => {
    expect(buildWaterfall([])).toEqual([]);
  });
});
