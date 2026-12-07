import type { ErrorBody, RunStatus, Usage } from "../api/types";
import type { StreamEvent } from "./events";

/** One piece of an assistant turn, in the order it streamed in. */
export type AssistantPart =
  | { type: "text"; text: string }
  | { type: "reasoning"; text: string }
  | {
      type: "tool";
      call_id: string;
      name: string;
      arguments: unknown;
      result?: { output: unknown; is_error: boolean };
    }
  | { type: "suspended"; reason: string; payload: unknown }
  | { type: "event"; event_type: string; raw: unknown };

/** An assistant turn built from a run's event stream. */
export interface AssistantTurn {
  role: "assistant";
  run_id: string | undefined;
  /** `streaming` until `run_finished` arrives. */
  status: RunStatus | "streaming";
  parts: AssistantPart[];
  usage: Usage | undefined;
  error: ErrorBody | undefined;
  /** Highest `seq` applied, to drop duplicates after a reconnect. */
  last_seq: number;
}

/** A user turn as typed in the playground. */
interface UserTurn {
  role: "user";
  text: string;
}

export type ChatTurn = UserTurn | AssistantTurn;

/** A new, empty assistant turn waiting for its first event. */
export function emptyAssistantTurn(): AssistantTurn {
  return {
    role: "assistant",
    run_id: undefined,
    status: "streaming",
    parts: [],
    usage: undefined,
    error: undefined,
    last_seq: -1,
  };
}

/** Appends streamed text to the last part when it has the same type. */
function appendText(parts: AssistantPart[], type: "text" | "reasoning", text: string): AssistantPart[] {
  const last = parts.at(-1);
  if (last?.type === type) return [...parts.slice(0, -1), { type, text: last.text + text }];
  return [...parts, { type, text }];
}

/** Returns the turn with one event applied. Pure: the input is not changed. */
export function applyEvent(turn: AssistantTurn, event: StreamEvent): AssistantTurn {
  if (event.seq <= turn.last_seq) return turn;
  const next: AssistantTurn = { ...turn, run_id: event.run_id, last_seq: event.seq };
  switch (event.type) {
    case "run_started":
      return { ...next, status: "running" };
    case "text_delta":
    case "reasoning_delta":
      return {
        ...next,
        parts: appendText(turn.parts, event.type === "text_delta" ? "text" : "reasoning", event.text),
      };
    case "tool_call":
      return {
        ...next,
        parts: [
          ...turn.parts,
          { type: "tool", call_id: event.call_id, name: event.name, arguments: event.arguments },
        ],
      };
    case "tool_result":
      return {
        ...next,
        parts: turn.parts.map((part) =>
          part.type === "tool" && part.call_id === event.call_id
            ? { ...part, result: { output: event.output, is_error: event.is_error ?? false } }
            : part,
        ),
      };
    case "usage":
      // Per-call usage: keep a running total so cancelled runs still show what they used.
      return {
        ...next,
        usage: {
          input_tokens: (turn.usage?.input_tokens ?? 0) + (event.usage.input_tokens ?? 0),
          output_tokens: (turn.usage?.output_tokens ?? 0) + (event.usage.output_tokens ?? 0),
        },
      };
    case "message":
      // The complete message, sent after the deltas that built it: already shown.
      return next;
    case "trace_started":
      // The run's trace (RFC 0017): read from the run record, nothing to show here.
      return next;
    case "step_started":
    case "step_retracted":
    case "agent_version_changed":
      // Journal steps and agent versions (RFC 0012). Not sent until runs resume from a
      // journal; then a retracted step drops what its attempt showed.
      return next;
    case "suspended":
      return {
        ...next,
        status: "suspended",
        parts: [...turn.parts, { type: "suspended", reason: event.reason, payload: event.payload ?? null }],
      };
    case "run_finished":
      return { ...next, status: event.status, usage: event.usage, error: event.error ?? undefined };
    case "unknown":
      return { ...next, parts: [...turn.parts, { type: "event", event_type: event.original_type, raw: event.raw }] };
  }
}
