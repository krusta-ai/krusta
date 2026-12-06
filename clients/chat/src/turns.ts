/**
 * The chat transcript as a list of turns, built from stored messages and from run events.
 *
 * Everything here is pure: functions return new values and never change their input, so
 * framework adapters can compare turns by reference.
 *
 * @module
 */

import type { ErrorBody, EventEnvelope, Message, RunStatus } from "@krusta/client";
import { type ToolCallRequest, toolCallFromPayload } from "./approval.js";

export type { ToolCallRequest } from "./approval.js";

/** Token usage of a run, as sent by the server. */
export type Usage = Extract<EventEnvelope, { type: "run_finished" }>["usage"];

/** A tool call the model asked for, and its result once the tool ran. */
export interface ToolCallPart {
  type: "tool_call";
  /** Id that matches the call with its result. */
  callId: string;
  /** Name of the tool. */
  name: string;
  /** Arguments, as JSON. */
  arguments: unknown;
  /** Set when the result arrived. */
  result?: { output: unknown; isError: boolean };
}

/** The run stopped and waits to be resumed, for example for a tool approval. */
export interface SuspendedPart {
  type: "suspended";
  /** Why, for display. */
  reason: string;
  /** Data sent by the server with the suspension. */
  payload: unknown;
  /** The tool call to approve, when the payload describes one. */
  toolCall?: ToolCallRequest;
  /** What the user answered, once they did. */
  decision?: "approved" | "rejected";
}

/** One piece of an assistant turn, in the order it streamed in. */
export type ChatPart =
  | { type: "text"; text: string }
  | { type: "reasoning"; text: string }
  | ToolCallPart
  | SuspendedPart;

/** A message written by the user. */
export interface UserTurn {
  /** Stable key for rendering lists. */
  id: string;
  role: "user";
  /** The text the user sent. */
  text: string;
}

/** Status of an assistant turn: `streaming` until the run reports its own status. */
export type TurnStatus = "streaming" | RunStatus;

/** What the agent answered in one run (or in stored history). */
export interface AssistantTurn {
  /** Stable key for rendering lists. */
  id: string;
  role: "assistant";
  /** The run that produced it; absent for history loaded from messages. */
  runId?: string;
  /** Status of the run. */
  status: TurnStatus;
  /** Content in stream order. */
  parts: ChatPart[];
  /** Token usage, set when the run finishes. */
  usage?: Usage;
  /** Why the run failed, when it did. */
  error?: ErrorBody;
  /** Highest `seq` applied: older or repeated events are ignored. */
  lastSeq: number;
}

/** One turn of the transcript. */
export type ChatTurn = UserTurn | AssistantTurn;

/** A new assistant turn waiting for the first event of its run. */
export function emptyAssistantTurn(id: string, runId?: string): AssistantTurn {
  return { id, role: "assistant", runId, status: "streaming", parts: [], lastSeq: -1 };
}

/** Appends streamed text to the last part when it has the same type. */
function appendText(parts: ChatPart[], type: "text" | "reasoning", text: string): ChatPart[] {
  const last = parts.at(-1);
  if (last?.type === type) return [...parts.slice(0, -1), { type, text: last.text + text }];
  return [...parts, { type, text }];
}

/** Attaches a tool result to the call with the same id. */
function attachResult(parts: ChatPart[], callId: string, output: unknown, isError: boolean): ChatPart[] {
  return parts.map((part) =>
    part.type === "tool_call" && part.callId === callId ? { ...part, result: { output, isError } } : part,
  );
}

/**
 * Returns the turn with one event applied. Events with a `seq` already applied are
 * ignored, so replaying a stream (after a reconnect or a page reload) is safe. Event
 * types this version does not know are skipped.
 */
export function applyEvent(turn: AssistantTurn, event: EventEnvelope): AssistantTurn {
  if (event.seq <= turn.lastSeq) return turn;
  const next: AssistantTurn = { ...turn, runId: event.run_id, lastSeq: event.seq };
  switch (event.type) {
    case "run_started":
      return { ...next, status: "running" };
    case "text_delta":
      return { ...next, parts: appendText(turn.parts, "text", event.text) };
    case "reasoning_delta":
      return { ...next, parts: appendText(turn.parts, "reasoning", event.text) };
    case "tool_call":
      return {
        ...next,
        status: "running",
        parts: [...turn.parts, { type: "tool_call", callId: event.call_id, name: event.name, arguments: event.arguments }],
      };
    case "tool_result":
      return { ...next, parts: attachResult(turn.parts, event.call_id, event.output, event.is_error ?? false) };
    case "suspended": {
      const toolCall = toolCallFromPayload(event.payload);
      const part: SuspendedPart = { type: "suspended", reason: event.reason, payload: event.payload ?? null };
      return { ...next, status: "suspended", parts: [...turn.parts, toolCall ? { ...part, toolCall } : part] };
    }
    case "run_finished":
      return { ...next, status: event.status, usage: event.usage, error: event.error ?? undefined };
    case "usage":
      return { ...next, usage: event.usage };
    case "message":
      // The complete message, sent after the deltas that built it: already shown.
      return next;
    default:
      // Open enum: event types added by newer servers are skipped.
      return next;
  }
}

/** Records the user's answer on the last suspension of the turn that waits for it. */
export function decide(turn: AssistantTurn, decision: "approved" | "rejected"): AssistantTurn {
  const index = turn.parts.findLastIndex((part) => part.type === "suspended" && part.decision === undefined);
  if (index === -1) return turn;
  const parts = turn.parts.map((part, i) => (i === index && part.type === "suspended" ? { ...part, decision } : part));
  return { ...turn, status: "running", parts };
}

/** The text of a message: its text parts joined. */
function textOf(message: Message): string {
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("");
}

/**
 * Builds turns from stored messages (`GET /v1/threads/{id}/messages`), for example the
 * history an Inertia page receives as a prop. User messages become user turns; assistant
 * messages and the tool results that follow them are merged into assistant turns. System
 * messages are not shown.
 */
export function turnsFromMessages(messages: readonly Message[]): ChatTurn[] {
  const turns: ChatTurn[] = [];
  for (const message of messages) {
    const last = turns.at(-1);
    switch (message.role) {
      case "user":
        turns.push({ id: message.id, role: "user", text: textOf(message) });
        break;
      case "assistant": {
        const parts: ChatPart[] = [];
        for (const part of message.content) {
          if (part.type === "text" || part.type === "reasoning") {
            parts.push({ type: part.type, text: part.text });
          } else if (part.type === "tool_call") {
            parts.push({ type: "tool_call", callId: part.call_id, name: part.name, arguments: part.arguments });
          }
        }
        if (last?.role === "assistant" && last.runId === undefined) {
          turns[turns.length - 1] = { ...last, parts: [...last.parts, ...parts] };
        } else {
          turns.push({ id: message.id, role: "assistant", status: "completed", parts, lastSeq: -1 });
        }
        break;
      }
      case "tool":
        if (last?.role === "assistant") {
          let parts = last.parts;
          for (const part of message.content) {
            if (part.type === "tool_result") {
              parts = attachResult(parts, part.call_id, part.output, part.is_error ?? false);
            }
          }
          turns[turns.length - 1] = { ...last, parts };
        }
        break;
      case "system":
        break;
    }
  }
  return turns;
}
