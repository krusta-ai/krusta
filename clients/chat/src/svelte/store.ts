/**
 * Svelte bindings: {@link chatStore}, a Svelte store over a chat, and the `KrustaChat`
 * component (`@krusta/chat/svelte/KrustaChat.svelte`, also exported from
 * `@krusta/chat/svelte`).
 *
 * ```svelte
 * <script lang="ts">
 *   import { createKrustaClient } from "@krusta/client";
 *   import { KrustaChat } from "@krusta/chat/svelte";
 *
 *   // An Inertia page: the controller passes the thread and its history as props.
 *   let { threadId, userId, messages } = $props();
 *   const client = createKrustaClient({ baseUrl: "/krusta" });
 * </script>
 *
 * {#key threadId}
 *   <KrustaChat {client} agentId="support" {threadId} resourceId={userId} initialMessages={messages} />
 * {/key}
 * ```
 *
 * @module
 */

import { type Chat, type ChatOptions, type ChatState, createChat } from "../chat.js";

/** A Svelte store of the chat's state (`$store`), with the chat's actions. */
export interface ChatStore {
  /** Svelte store contract: calls `run` now and after every change. */
  subscribe(run: (state: ChatState) => void): () => void;
  /** Sends a user message. */
  send: Chat["send"];
  /** Approves the pending tool call. */
  approve: Chat["approve"];
  /** Rejects the pending tool call. */
  reject: Chat["reject"];
  /** Stops the run in progress. */
  stop: Chat["stop"];
  /** Reattaches to the run remembered in `storage` (call it in `onMount`). */
  restore: Chat["restore"];
  /** Closes the stream without cancelling the run (call it on destroy). */
  detach: Chat["detach"];
  /** The underlying controller. */
  chat: Chat;
}

/**
 * Creates a chat as a Svelte store. It follows the store contract, so it needs no Svelte
 * import and works with `$store` in Svelte 4 and 5.
 */
export function chatStore(options: ChatOptions): ChatStore {
  const chat = createChat(options);
  return {
    subscribe(run) {
      run(chat.getState());
      return chat.subscribe(() => run(chat.getState()));
    },
    send: chat.send,
    approve: chat.approve,
    reject: chat.reject,
    stop: chat.stop,
    restore: chat.restore,
    detach: chat.detach,
    chat,
  };
}
