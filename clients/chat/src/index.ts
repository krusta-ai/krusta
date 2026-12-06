/**
 * Chat components for Krusta agents: a framework-free controller, and React, Vue and
 * Svelte bindings in `@krusta/chat/react`, `@krusta/chat/vue` and `@krusta/chat/svelte`.
 *
 * The controller talks to the Krusta HTTP API v1 through `@krusta/client`: it streams the
 * agent's answer over Server-Sent Events (resumed transparently when the connection
 * drops), and approves or rejects the tool calls a run suspends on.
 *
 * ```ts
 * import { createKrustaClient } from "@krusta/client";
 * import { createChat } from "@krusta/chat";
 *
 * const chat = createChat({
 *   client: createKrustaClient({ baseUrl: "/krusta" }),
 *   agentId: "support",
 *   threadId: "thread-1",
 *   resourceId: "user-1",
 * });
 * chat.subscribe(() => console.log(chat.getState().status));
 * await chat.send("Hi!");
 * if (chat.getState().status === "awaiting_approval") await chat.approve();
 * ```
 *
 * @module
 */

export { createChat } from "./chat.js";
export type { Chat, ChatOptions, ChatState, ChatStatus, PendingApproval, RunStorage } from "./chat.js";
export { approvalPayload, toolCallsFromPayload } from "./approval.js";
export { applyEvent, decide, emptyAssistantTurn, turnsFromMessages } from "./turns.js";
export { xsrfFetch } from "./xsrf.js";
export type { XsrfFetchOptions } from "./xsrf.js";
export type {
  AssistantTurn,
  ChatPart,
  ChatTurn,
  SuspendedPart,
  ToolCallPart,
  ToolCallRequest,
  TurnStatus,
  Usage,
  UserTurn,
} from "./turns.js";
export { defaultLabels, formatJson, resolveLabels, toolState } from "./view.js";
export type { ChatLabels } from "./view.js";
