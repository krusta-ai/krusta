import { describe, expect, it } from "vitest";
import type { ScoreRecord } from "../api/types";
import { averages, formatScore, goodness, isHuman, scoreSpan, scoreTone, sourceKind } from "./scores";

function record(scorer: string, value: number, extra: Partial<ScoreRecord> = {}): ScoreRecord {
  return {
    tenant_id: "local",
    id: `sc_${scorer}_${value}`,
    target: { type: "trace", trace_id: "0".repeat(32) },
    source: { type: "online" },
    score: { scorer, value, direction: "higher_is_better", kind: "code" },
    created_at: 1,
    updated_at: 1,
    ...extra,
  };
}

describe("scores", () => {
  it("names known sources and folds newer ones into other", () => {
    expect(sourceKind({ type: "annotation", queue_id: "aq_1" })).toBe("annotation");
    expect(sourceKind({ type: "imported" })).toBe("other");
    expect(isHuman(record("thumbs", 1, { source: { type: "feedback" } }))).toBe(true);
    expect(isHuman(record("relevance", 1))).toBe(false);
  });

  it("reads goodness through the direction", () => {
    const low = record("toxicity", 0.2, {
      score: { scorer: "toxicity", value: 0.2, direction: "lower_is_better", kind: "judge" },
    });
    expect(goodness(low)).toBeCloseTo(0.8);
    expect(scoreTone(low)).toBe("ok");
    expect(scoreTone(record("relevance", 0.5))).toBe("warn");
    expect(scoreTone(record("relevance", 0.1))).toBe("error");
  });

  it("formats values and finds the span", () => {
    expect(formatScore(1)).toBe("1");
    expect(formatScore(0.8333)).toBe("0.83");
    const onSpan = record("thumbs", 1, { target: { type: "trace", trace_id: "0".repeat(32), span_id: "a".repeat(16) } });
    expect(scoreSpan(onSpan)).toBe("a".repeat(16));
    expect(scoreSpan(record("thumbs", 1, { target: { type: "run", run_id: "run_1" } }))).toBeUndefined();
  });

  it("averages each scorer, sorted by name", () => {
    const rows = averages([record("thumbs", 1), record("relevance", 0.5), record("thumbs", 0)]);
    expect(rows).toEqual([
      { scorer: "relevance", count: 1, mean: 0.5 },
      { scorer: "thumbs", count: 2, mean: 0.5 },
    ]);
  });
});
