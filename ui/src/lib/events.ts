import type { EventEnvelope, RunEvent } from "../api/types";

/**
 * An event type this version of the Studio does not know (for example events added by
 * a newer server). It is shown as raw JSON instead of breaking the stream view.
 */
interface UnknownEvent {
  type: "unknown";
  run_id: string;
  seq: number;
  original_type: string;
  raw: Record<string, unknown>;
}

/** What the Studio reads from a run stream. */
export type StreamEvent = EventEnvelope | UnknownEvent;

const KNOWN_TYPES: ReadonlySet<string> = new Set<RunEvent["type"]>([
  "run_started",
  "text_delta",
  "reasoning_delta",
  "tool_call",
  "tool_result",
  "usage",
  "message",
  "suspended",
  "run_finished",
]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * Parses the `data` of one SSE message. Returns `undefined` when it is not an event
 * envelope at all (no `run_id`, `seq` or `type`).
 */
export function parseEnvelope(data: string): StreamEvent | undefined {
  let value: unknown;
  try {
    value = JSON.parse(data);
  } catch {
    return undefined;
  }
  if (!isRecord(value)) return undefined;
  const { type, run_id, seq } = value;
  if (typeof type !== "string" || typeof run_id !== "string" || typeof seq !== "number") {
    return undefined;
  }
  if (KNOWN_TYPES.has(type)) return value as unknown as EventEnvelope;
  return { type: "unknown", run_id, seq, original_type: type, raw: value };
}
