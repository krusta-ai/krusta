import type { PendingToolCall, RunInfo, ToolDecision } from "../api/types";

/** The tool calls a run waits on, or `null` when it is not suspended for a tool approval. */
export function pendingToolCalls(info: RunInfo): PendingToolCall[] | null {
  const suspension = info.suspension;
  if (suspension?.reason !== "tool_approval") return null;
  const payload = suspension.payload;
  if (typeof payload !== "object" || payload === null || !("calls" in payload)) return null;
  const calls: unknown = payload.calls;
  // A malformed entry means the Studio does not understand this payload: show it as a
  // generic suspension rather than ask for a decision on part of the calls.
  if (!Array.isArray(calls) || calls.length === 0 || !calls.every(isPendingToolCall)) return null;
  return calls;
}

function isPendingToolCall(value: unknown): value is PendingToolCall {
  return (
    typeof value === "object" &&
    value !== null &&
    "call_id" in value &&
    typeof value.call_id === "string" &&
    "name" in value &&
    typeof value.name === "string"
  );
}

/** One decision per pending call, all approved or all rejected, with the same optional note. */
export function decideAll(calls: readonly PendingToolCall[], approved: boolean, note: string): ToolDecision[] {
  const trimmed = note.trim();
  return calls.map((c) =>
    trimmed === "" ? { call_id: c.call_id, approved } : { call_id: c.call_id, approved, note: trimmed },
  );
}

/** Short "time since" label: `now`, `6 min`, `3 h`, `2 d`. */
export function formatWaiting(sinceMs: number, nowMs: number): string {
  const minutes = Math.floor(Math.max(0, nowMs - sinceMs) / 60_000);
  if (minutes < 1) return "now";
  if (minutes < 60) return `${minutes} min`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours} h`;
  return `${Math.floor(hours / 24)} d`;
}

/** What the Approvals detail pane shows. */
export type RunSelection =
  | { type: "run"; info: RunInfo }
  /** The pinned run is not waiting anymore (decided elsewhere, cancelled, expired). */
  | { type: "gone"; runId: string }
  | { type: "none" };

/**
 * The run the detail pane shows: the pinned one, never another run silently. With nothing
 * pinned yet (`null`), the first waiting run; the caller pins it so that runs arriving
 * later at the top of the list do not take its place.
 */
export function selectRun(items: readonly RunInfo[], pinnedId: string | null): RunSelection {
  if (pinnedId === null) {
    const first = items[0];
    return first ? { type: "run", info: first } : { type: "none" };
  }
  const info = items.find((i) => i.run.id === pinnedId);
  return info ? { type: "run", info } : { type: "gone", runId: pinnedId };
}

/** A decision or cancel sent from the Studio for one run, and where it stands. */
export type SentDecision = { type: "pending"; info: RunInfo } | { type: "failed"; info: RunInfo; error: Error };

/**
 * The run to show in the detail pane. A run whose decision is being sent from here stays
 * shown while it is pinned, even after it left the waiting list: the server drops a run
 * from the list while it handles a resume or cancel, so a poll can land before the answer
 * does. Once the request failed, a run that left the list is no longer shown as one that
 * can be decided. `null` means the pinned run left the list.
 */
export function shownRun(selection: RunSelection, sent: SentDecision | null): RunInfo | null {
  if (selection.type === "run") return selection.info;
  if (selection.type === "gone" && sent?.type === "pending" && sent.info.run.id === selection.runId) {
    return sent.info;
  }
  return null;
}

/** `sent` after the request for `runId` failed; unchanged if `sent` is for another run. */
export function failSent(sent: SentDecision | null, runId: string, error: Error): SentDecision | null {
  return sent?.info.run.id === runId ? { type: "failed", info: sent.info, error } : sent;
}

/** `sent` with any entry for `runId` dropped; an entry for another run is kept. */
export function clearSent(sent: SentDecision | null, runId: string): SentDecision | null {
  return sent?.info.run.id === runId ? null : sent;
}

/**
 * The pinned run after the decision for `runId` was accepted: unpinned (so the run now at
 * the top shows) only if it is still the one pinned. A late answer never moves the person
 * away from a run they picked since.
 */
export function afterDecided(pinnedId: string | null, runId: string): string | null {
  return pinnedId === runId ? null : pinnedId;
}
