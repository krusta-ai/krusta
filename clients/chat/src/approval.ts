/**
 * The tool approval protocol, in one place: how a suspension names the tool call it waits
 * on, and what the answer sent to `POST /v1/runs/{run_id}/resume` looks like.
 *
 * The API leaves both payloads free-form until tool approval is specified in the core;
 * the shapes here follow the example of `ResumeRunRequest` (`{"approved": true}`).
 *
 * @module
 */

/** The call a suspended run waits on, when the suspension is a tool approval. */
export interface ToolCallRequest {
  /** Id of the call. */
  callId: string;
  /** Name of the tool. */
  name: string;
  /** Arguments, as JSON. */
  arguments: unknown;
}

/**
 * Reads the tool call out of a suspension payload: either the call itself
 * (`{call_id, name, arguments}`) or wrapped in `tool_call`. Anything else returns
 * `undefined` and the suspension is shown with its reason only.
 */
export function toolCallFromPayload(payload: unknown): ToolCallRequest | undefined {
  if (!isObject(payload)) return undefined;
  const call = isObject(payload.tool_call) ? payload.tool_call : payload;
  if (typeof call.call_id !== "string" || typeof call.name !== "string") return undefined;
  return { callId: call.call_id, name: call.name, arguments: call.arguments ?? null };
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The resume payload for the user's answer: `{approved}`, plus `reason` when given. */
export function approvalPayload(approved: boolean, reason?: string): Record<string, unknown> {
  return reason === undefined ? { approved } : { approved, reason };
}
