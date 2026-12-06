import type { PendingToolCall, RunInfo, ToolDecision } from "../api/types";

/** The tool calls a run waits on, or `null` when it is not suspended for a tool approval. */
export function pendingToolCalls(info: RunInfo): PendingToolCall[] | null {
  const suspension = info.suspension;
  if (suspension?.reason !== "tool_approval") return null;
  const payload = suspension.payload;
  if (typeof payload !== "object" || payload === null || !("calls" in payload)) return null;
  const calls: unknown = payload.calls;
  if (!Array.isArray(calls)) return null;
  return calls.filter(isPendingToolCall);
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
