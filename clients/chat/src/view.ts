/**
 * Helpers shared by the React, Vue and Svelte components: labels and value formatting.
 *
 * @module
 */

import type { ToolCallPart } from "./turns.js";

/** Texts shown by the components. Pass a partial object to translate or rename them. */
export interface ChatLabels {
  /** Placeholder and accessible name of the message box. */
  placeholder: string;
  /** Send button. */
  send: string;
  /** Stop button, shown while the answer streams. */
  stop: string;
  /** Title of the approval box. */
  approvalTitle: string;
  /** Approve button. */
  approve: string;
  /** Reject button. */
  reject: string;
  /** Summary of a reasoning block. */
  reasoning: string;
  /** Prefix of a tool call summary. */
  toolCall: string;
  /** Heading of a tool result. */
  toolResult: string;
  /** Shown on an answered suspension that was approved. */
  approved: string;
  /** Shown on an answered suspension that was rejected. */
  rejected: string;
  /** Shown on a turn whose run was cancelled. */
  cancelled: string;
}

/** The default (English) labels. */
export const defaultLabels: ChatLabels = {
  placeholder: "Write a message",
  send: "Send",
  stop: "Stop",
  approvalTitle: "Approval needed",
  approve: "Approve",
  reject: "Reject",
  reasoning: "Reasoning",
  toolCall: "Tool",
  toolResult: "Result",
  approved: "Approved",
  rejected: "Rejected",
  cancelled: "Cancelled",
};

/** Merges `labels` over {@link defaultLabels}. */
export function resolveLabels(labels?: Partial<ChatLabels>): ChatLabels {
  return { ...defaultLabels, ...labels };
}

/**
 * Formats a JSON value (tool arguments, outputs, suspension payloads) for display as text.
 * Strings are shown as they are; anything that cannot be serialized falls back to `String`.
 */
export function formatJson(value: unknown): string {
  if (typeof value === "string") return value;
  try {
    return JSON.stringify(value, null, 2) ?? String(value);
  } catch {
    return String(value);
  }
}

/** State of a tool call for styling: `pending`, `done` or `error`. */
export function toolState(part: ToolCallPart): "pending" | "done" | "error" {
  if (part.result === undefined) return "pending";
  return part.result.isError ? "error" : "done";
}
