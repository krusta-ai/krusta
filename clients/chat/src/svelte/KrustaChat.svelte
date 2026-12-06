<!--
  A complete chat: transcript, tool approval and message box. It ships without styles:
  target the `krusta-chat__*` classes and the `data-*` attributes. Content is always
  rendered as text, never as HTML. Props: the chat options (see `ChatOptions`) plus
  `labels` to replace texts.
-->
<script lang="ts">
  import { onDestroy, onMount } from "svelte";
  import type { ChatOptions } from "../chat.js";
  import { type ChatLabels, formatJson, resolveLabels, toolState } from "../view.js";
  import { chatStore } from "./store.js";

  let { labels: labelOverrides, ...options }: ChatOptions & { labels?: Partial<ChatLabels> } = $props();

  // Options are read once: wrap the component in `{#key}` to start a new chat.
  // svelte-ignore state_referenced_locally
  const chat = chatStore(options);
  const labels = $derived(resolveLabels(labelOverrides));
  let draft = $state("");

  onMount(() => void chat.restore());
  onDestroy(() => chat.detach());

  function submit(event?: Event) {
    event?.preventDefault();
    if ($chat.status !== "ready" || draft.trim() === "") return;
    const text = draft;
    draft = "";
    void chat.send(text);
  }

  function onkeydown(event: KeyboardEvent) {
    if (event.key === "Enter" && !event.shiftKey && !event.isComposing) submit(event);
  }
</script>

<div class="krusta-chat" data-status={$chat.status}>
  <ol class="krusta-chat__turns" role="log" aria-live="polite">
    {#each $chat.turns as turn (turn.id)}
      {#if turn.role === "user"}
        <li class="krusta-chat__turn" data-role="user">
          <p class="krusta-chat__text">{turn.text}</p>
        </li>
      {:else}
        <li class="krusta-chat__turn" data-role="assistant" data-status={turn.status}>
          {#each turn.parts as part, index (index)}
            {#if part.type === "text"}
              <p class="krusta-chat__text">{part.text}</p>
            {:else if part.type === "reasoning"}
              <details class="krusta-chat__reasoning">
                <summary>{labels.reasoning}</summary>
                <p>{part.text}</p>
              </details>
            {:else if part.type === "tool_call"}
              <details class="krusta-chat__tool" data-state={toolState(part)}>
                <summary>{labels.toolCall} <code>{part.name}</code></summary>
                <pre class="krusta-chat__arguments">{formatJson(part.arguments)}</pre>
                {#if part.result !== undefined}
                  <p class="krusta-chat__result-title">{labels.toolResult}</p>
                  <pre class="krusta-chat__result">{formatJson(part.result.output)}</pre>
                {/if}
              </details>
            {:else if part.type === "suspended"}
              <p class="krusta-chat__suspended" data-decision={part.decision ?? "pending"}>
                {part.reason}{part.decision === undefined
                  ? ""
                  : ` (${part.decision === "approved" ? labels.approved : labels.rejected})`}
              </p>
            {/if}
          {/each}
          {#if turn.status === "cancelled"}
            <p class="krusta-chat__notice">{labels.cancelled}</p>
          {/if}
          {#if turn.error !== undefined}
            <p class="krusta-chat__error" role="alert">{turn.error.message}</p>
          {/if}
        </li>
      {/if}
    {/each}
  </ol>
  {#if $chat.pendingApproval !== undefined}
    <section class="krusta-chat__approval" aria-label={labels.approvalTitle}>
      <p class="krusta-chat__approval-title">{labels.approvalTitle}</p>
      <p class="krusta-chat__approval-reason">{$chat.pendingApproval.reason}</p>
      {#if $chat.pendingApproval.toolCall !== undefined}
        <code class="krusta-chat__approval-tool">{$chat.pendingApproval.toolCall.name}</code>
        <pre class="krusta-chat__arguments">{formatJson($chat.pendingApproval.toolCall.arguments)}</pre>
      {/if}
      <button type="button" class="krusta-chat__approve" onclick={() => void chat.approve()}>{labels.approve}</button>
      <button type="button" class="krusta-chat__reject" onclick={() => void chat.reject()}>{labels.reject}</button>
    </section>
  {/if}
  {#if $chat.error !== undefined}
    <p class="krusta-chat__error" role="alert">{$chat.error.message}</p>
  {/if}
  <form class="krusta-chat__composer" onsubmit={submit}>
    <textarea
      name="message"
      aria-label={labels.placeholder}
      placeholder={labels.placeholder}
      rows="2"
      bind:value={draft}
      {onkeydown}
    ></textarea>
    {#if $chat.status === "streaming"}
      <button type="button" class="krusta-chat__stop" onclick={() => void chat.stop()}>{labels.stop}</button>
    {:else}
      <button type="submit" class="krusta-chat__send" disabled={$chat.status !== "ready" || draft.trim() === ""}>
        {labels.send}
      </button>
    {/if}
  </form>
</div>
