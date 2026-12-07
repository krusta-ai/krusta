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

// A `Record` keyed by every event type: a type added to `RunEvent` fails to compile until
// it is listed here, so it is never shown as unknown by mistake.
const KNOWN: Readonly<Record<RunEvent["type"], true>> = {
  run_started: true,
  text_delta: true,
  reasoning_delta: true,
  tool_call: true,
  tool_result: true,
  usage: true,
  message: true,
  suspended: true,
  run_finished: true,
  step_started: true,
  step_retracted: true,
  agent_version_changed: true,
  trace_started: true,
};

const KNOWN_TYPES: ReadonlySet<string> = new Set(Object.keys(KNOWN));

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
