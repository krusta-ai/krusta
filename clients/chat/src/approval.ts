/**
 * The tool approval protocol, in one place: how a suspension names the tool call it waits
 * on, and what the answer sent to `POST /v1/runs/{run_id}/resume` looks like.
 *
 * Both shapes are specified in the core: the payload of a `tool_approval` suspension is a
 * `ToolApprovalRequest` (`{"calls": [{call_id, name, arguments}]}`), and the answer is a
 * `ToolApprovalResponse` (`{"approved": true}` decides every pending call). See
 * `spec/schemas/ToolApprovalRequest.schema.json` and `ToolApprovalResponse.schema.json`.
 *
 * @module
 */

/** A call a suspended run waits on, when the suspension is a tool approval. */
export interface ToolCallRequest {
  /** Id of the call. */
  callId: string;
  /** Name of the tool. */
  name: string;
  /** Arguments, as JSON. */
  arguments: unknown;
}

/**
 * Reads the pending calls out of a suspension payload (`{"calls": [...]}`), in call order.
 * Entries without a string `call_id` and `name` are skipped. A payload that is not a tool
 * approval returns an empty list, and the suspension is shown with its reason only.
 */
export function toolCallsFromPayload(payload: unknown): ToolCallRequest[] {
  if (!isObject(payload) || !Array.isArray(payload.calls)) return [];
  return payload.calls.flatMap((call: unknown) =>
    isObject(call) && typeof call.call_id === "string" && typeof call.name === "string"
      ? [{ callId: call.call_id, name: call.name, arguments: call.arguments ?? null }]
      : [],
  );
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * The resume payload for the user's answer: `{approved}`, plus `reason` when given. It
 * decides every pending call at once.
 */
export function approvalPayload(approved: boolean, reason?: string): Record<string, unknown> {
  return reason === undefined ? { approved } : { approved, reason };
}
