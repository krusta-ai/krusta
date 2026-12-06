import { describe, expect, it } from "vitest";
import type { RunInfo } from "../api/types";
import { decideAll, formatWaiting, pendingToolCalls, selectRun, shownRun, failSent, clearSent, afterDecided } from "./approvals";
import type { SentDecision } from "./approvals";

function info(suspension: RunInfo["suspension"]): RunInfo {
  return {
    run: { id: "r1", target: { type: "agent", agent_id: "a" }, status: "suspended", created_at: 0, updated_at: 0 },
    ...(suspension ? { suspension } : {}),
  };
}

describe("pendingToolCalls", () => {
  it("reads the calls of a tool approval", () => {
    const calls = [{ call_id: "c1", name: "get_weather", arguments: { city: "Lisbon" } }];
    expect(pendingToolCalls(info({ reason: "tool_approval", payload: { type: "tool_approval", calls } }))).toEqual(
      calls,
    );
  });

  it("returns null for other reasons and malformed payloads", () => {
    expect(pendingToolCalls(info(undefined))).toBeNull();
    expect(pendingToolCalls(info({ reason: "human_input", payload: { calls: [] } }))).toBeNull();
    expect(pendingToolCalls(info({ reason: "tool_approval" }))).toBeNull();
    expect(pendingToolCalls(info({ reason: "tool_approval", payload: { calls: "x" } }))).toBeNull();
  });

  it("returns null when any call lacks an id or a name", () => {
    const payload = { calls: [{ call_id: "c1", name: "t", arguments: null }, { name: "t" }, 3] };
    expect(pendingToolCalls(info({ reason: "tool_approval", payload }))).toBeNull();
    const oneBad = { calls: [{ call_id: "c1", name: "t" }, { call_id: 2, name: "u" }] };
    expect(pendingToolCalls(info({ reason: "tool_approval", payload: oneBad }))).toBeNull();
  });

  it("returns null for an empty list of calls", () => {
    expect(pendingToolCalls(info({ reason: "tool_approval", payload: { calls: [] } }))).toBeNull();
  });
});

describe("decideAll", () => {
  const calls = [
    { call_id: "c1", name: "a", arguments: {} },
    { call_id: "c2", name: "b", arguments: {} },
  ];

  it("makes one decision per call", () => {
    expect(decideAll(calls, true, "  ")).toEqual([
      { call_id: "c1", approved: true },
      { call_id: "c2", approved: true },
    ]);
  });

  it("adds the trimmed note", () => {
    expect(decideAll(calls, false, " too much ")[1]).toEqual({ call_id: "c2", approved: false, note: "too much" });
  });
});

describe("formatWaiting", () => {
  it.each([
    [0, "now"],
    [59_000, "now"],
    [6 * 60_000, "6 min"],
    [3 * 3_600_000 + 5, "3 h"],
    [50 * 3_600_000, "2 d"],
    [-10_000, "now"],
  ])("%d ms → %s", (elapsed, label) => {
    expect(formatWaiting(1_000_000_000, 1_000_000_000 + elapsed)).toBe(label);
  });
});

describe("selectRun", () => {
  const run = (id: string): RunInfo => ({
    run: { id, target: { type: "agent", agent_id: "a" }, status: "suspended", created_at: 0, updated_at: 0 },
  });

  it("starts on the first run, or nothing", () => {
    expect(selectRun([run("a"), run("b")], null)).toEqual({ type: "run", info: run("a") });
    expect(selectRun([], null)).toEqual({ type: "none" });
  });

  it("keeps the pinned run when a new one arrives on top", () => {
    expect(selectRun([run("new"), run("a")], "a")).toEqual({ type: "run", info: run("a") });
  });

  it("says when the pinned run is gone instead of showing another", () => {
    expect(selectRun([run("b")], "a")).toEqual({ type: "gone", runId: "a" });
    expect(selectRun([], "a")).toEqual({ type: "gone", runId: "a" });
  });
});

describe("shownRun", () => {
  const sentInfo = info({ reason: "tool_approval" });
  const pending: SentDecision = { type: "pending", info: sentInfo };

  it("keeps showing a run whose decision is being sent after it left the list", () => {
    expect(shownRun(selectRun([], "r1"), pending)).toBe(sentInfo);
  });

  it("stops showing a gone run once its request failed", () => {
    expect(shownRun(selectRun([], "r1"), { type: "failed", info: sentInfo, error: new Error("409") })).toBeNull();
  });

  it("reports a run that left the list for another reason as gone", () => {
    expect(shownRun(selectRun([], "r1"), null)).toBeNull();
    expect(shownRun(selectRun([], "r2"), pending)).toBeNull();
  });

  it("prefers the fresh row while the run is still listed", () => {
    const fresh = info({ reason: "tool_approval", payload: { type: "tool_approval", calls: [] } });
    expect(shownRun(selectRun([fresh], "r1"), pending)).toBe(fresh);
  });
});

describe("callbacks for one run", () => {
  const forRun = (id: string): SentDecision => ({ type: "pending", info: { ...info(null), run: { ...info(null).run, id } } });
  const err = new Error("refused");

  it("marks the run's own pending request as failed", () => {
    expect(failSent(forRun("a"), "a", err)).toMatchObject({ type: "failed", error: err });
  });

  it("leaves a request for another run alone", () => {
    const b = forRun("b");
    expect(failSent(b, "a", err)).toBe(b);
    expect(clearSent(b, "a")).toBe(b);
    expect(clearSent(forRun("a"), "a")).toBeNull();
  });

  it("keeps the run the person picked after a late answer", () => {
    expect(afterDecided("b", "a")).toBe("b");
    expect(afterDecided("a", "a")).toBeNull();
  });
});
