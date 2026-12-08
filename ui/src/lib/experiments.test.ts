import { describe, expect, it } from "vitest";
import { ApiError } from "../api/client";
import type { ItemResult } from "../api/types";
import {
  change,
  changeTone,
  comparedIds,
  compareSearch,
  experimentsSearch,
  formatDelta,
  isTerminal,
  itemScore,
  itemsPoll,
  MAX_COMPARED,
  pickBlock,
  pollsAfter,
  progress,
  targetLabel,
} from "./experiments";

const result = (scores: NonNullable<ItemResult["scores"]>): ItemResult => ({
  experiment_id: "exp_1",
  item_id: "dsi_1",
  item_version: 1,
  status: "completed",
  attempts: 1,
  duration_ms: 10,
  scores,
});

describe("experiments", () => {
  it("labels targets and statuses", () => {
    expect(targetLabel({ type: "agent", agent_id: "echo" })).toBe("agent echo");
    expect(targetLabel({ type: "workflow", workflow_id: "triage" })).toBe("workflow triage");
    expect(targetLabel({ type: "custom", name: "my fn" })).toBe("my fn");
    expect(targetLabel({ type: "unknown" })).toBe("unknown");
    expect(isTerminal("running")).toBe(false);
    expect(isTerminal("cancelled")).toBe(true);
    expect(isTerminal("pending")).toBe(false);
    expect(isTerminal("archived" as never)).toBe(true);
  });

  it("counts progress", () => {
    expect(progress({ total: 10, completed: 5, failed: 2, cancelled: 1 })).toEqual({ done: 8, total: 10, failed: 2 });
    expect(progress(undefined)).toEqual({ done: 0, total: 0, failed: 0 });
  });

  it("finds a scorer's outcome on an item", () => {
    const r = result([
      { type: "scored", scorer: "exact", value: 1, direction: "higher_is_better", kind: "code" },
      { type: "not_scorable", scorer: "faith", reason: "no context" },
      { type: "unknown" },
    ]);
    expect(itemScore(r, "exact")).toMatchObject({ type: "value", value: 1 });
    expect(itemScore(r, "faith")).toEqual({ type: "not_scorable", reason: "no context" });
    expect(itemScore(r, "other")).toEqual({ type: "none" });
    expect(itemScore(null, "exact")).toEqual({ type: "none" });
  });

  it("compares values with the baseline like the server", () => {
    expect(change(0.5, 0.8, "higher_is_better")).toBe("improved");
    expect(change(0.5, 0.8, "lower_is_better")).toBe("regressed");
    expect(change(0.5, 0.5 + 1e-12, "higher_is_better")).toBe("unchanged");
    expect(change(0.5, 0.5, "unknown")).toBe("unchanged");
    expect(change(undefined, 0.8, "higher_is_better")).toBe("none");
    expect(change(0.5, 0.8, "unknown")).toBe("none");
    expect(changeTone("improved")).toBe("ok");
    expect(changeTone("regressed")).toBe("error");
    expect(changeTone("none")).toBe("muted");
  });

  it("polls item results until they were fetched after the end", () => {
    expect(itemsPoll("running", 100, 90, 1, 2000)).toBe(2000);
    expect(itemsPoll("running", 100, 90, 2, 2000)).toBe(false);
    // Ended at 100 (seen then); the items were fetched before: once more, even with pages.
    expect(itemsPoll("completed", 100, 90, 3, 2000)).toBe(2000);
    expect(itemsPoll("completed", 100, 101, 1, 2000)).toBe(false);
    // Asked at 95, answered after the end was seen at 100: still one more.
    expect(itemsPoll("completed", 100, 95, 1, 2000)).toBe(2000);
    expect(itemsPoll(undefined, 0, 0, 0, 2000)).toBe(false);
  });

  it("formats deltas", () => {
    expect(formatDelta(0.123)).toBe("+0.12");
    expect(formatDelta(-0.5)).toBe("−0.5");
    expect(formatDelta(0.001)).toBe("0");
  });

  it("reads the compared ids", () => {
    expect(comparedIds({ baseline: "a", with: "b, c,b,a," })).toEqual({ baseline: "a", others: ["b", "c"] });
    expect(comparedIds({ with: "b" })).toHaveProperty("error");
    expect(comparedIds({ baseline: "a", with: "a" })).toHaveProperty("error");
    expect(comparedIds({ baseline: "a", with: "1,2,3,4,5,6,7,8,9,10" })).toHaveProperty("error");
    expect(compareSearch({ baseline: "a", with: 3 })).toEqual({ baseline: "a" });
    expect(experimentsSearch({ dataset: "ds_1", pick: "", other: 1 })).toEqual({ dataset: "ds_1" });
  });
});

describe("pickBlock", () => {
  const e = (id: string, dataset = "ds_1") => ({ id, dataset_id: dataset });

  it("says why an experiment cannot be picked", () => {
    expect(pickBlock(e("a"), [], undefined)).toBeNull();
    expect(pickBlock(e("a", "ds_2"), ["b"], "ds_1")).toBe("other_dataset");
    const full = Array.from({ length: MAX_COMPARED + 1 }, (_, i) => `x${String(i)}`);
    expect(pickBlock(e("a"), full, "ds_1")).toBe("limit");
    expect(pickBlock(e("a"), full.slice(1), "ds_1")).toBeNull();
    // A picked one can always be unpicked.
    expect(pickBlock(e("x0", "ds_2"), full, "ds_1")).toBeNull();
  });
});

describe("pollsAfter", () => {
  const err = (status: number, code: string) => new ApiError(status, { code, message: "m" } as never, "f");

  it("keeps polling after a passing failure only", () => {
    expect(pollsAfter(null)).toBe(true);
    expect(pollsAfter(new TypeError("network"))).toBe(true);
    expect(pollsAfter(err(503, "unavailable"))).toBe(true);
    expect(pollsAfter(err(0, "network"))).toBe(true);
    expect(pollsAfter(err(404, "not_found"))).toBe(false);
    expect(pollsAfter(err(403, "policy_denied"))).toBe(false);
    expect(pollsAfter(err(501, "unsupported"))).toBe(false);
  });
});
