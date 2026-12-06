# @krusta/chat

Chat components for Krusta agents, for React, Vue and Svelte: the agent's answer streams in
over Server-Sent Events, and tool calls that need a human wait for an Approve or Reject
click. Made for Inertia pages, and usable in any app that can reach the Krusta HTTP API v1.

It talks to the API through [`@krusta/client`](../ts) and needs nothing else on the server:
`POST /v1/agents/{agent_id}/runs` (streamed), `GET /v1/runs/{run_id}/events`,
`POST /v1/runs/{run_id}/resume` and `POST /v1/runs/{run_id}/cancel`.

```sh
npm install @krusta/chat @krusta/client
```

## React

```tsx
import { createKrustaClient } from "@krusta/client";
import { xsrfFetch } from "@krusta/chat";
import { KrustaChat } from "@krusta/chat/react";

// "/krusta" is where the app mounts the Krusta routes. Same-origin requests send the
// session cookie, and `xsrfFetch` adds the `X-XSRF-TOKEN` header Laravel expects on POSTs.
// For a bearer token, pass `token` instead.
const client = createKrustaClient({ baseUrl: "/krusta", fetch: xsrfFetch() });

// An Inertia page: the controller passes the thread, the user and the history as props.
export default function Support({ threadId, userId, messages }) {
  return (
    <KrustaChat
      key={threadId}
      client={client}
      agentId="support"
      threadId={threadId}
      resourceId={userId}
      initialMessages={messages}
      storage={window.sessionStorage}
    />
  );
}
```

To build your own markup, use the hook: `const { turns, status, pendingApproval, error, send,
approve, reject, stop } = useChat(options)`.

## Vue

```vue
<script setup lang="ts">
import { createKrustaClient, type Message } from "@krusta/client";
import { KrustaChat } from "@krusta/chat/vue";

const props = defineProps<{ threadId: string; userId: string; messages: Message[] }>();
const client = createKrustaClient({ baseUrl: "/krusta" });
</script>

<template>
  <KrustaChat :key="props.threadId" :client="client" agent-id="support" :thread-id="props.threadId"
    :resource-id="props.userId" :initial-messages="props.messages" />
</template>
```

The composable is `useChat(options)`; its `state` is a ref.

## Svelte

Svelte 5. The component is shipped as source and compiled by your app's Svelte toolchain.

```svelte
<script lang="ts">
  import { createKrustaClient } from "@krusta/client";
  import { KrustaChat } from "@krusta/chat/svelte";

  let { threadId, userId, messages } = $props();
  const client = createKrustaClient({ baseUrl: "/krusta" });
</script>

{#key threadId}
  <KrustaChat {client} agentId="support" {threadId} resourceId={userId} initialMessages={messages} />
{/key}
```

`chatStore(options)` is the same chat as a Svelte store (`$store`) with its actions. Import it
from `@krusta/chat/svelte/store` where no Svelte compiler runs (plain Node, other bundlers):
`@krusta/chat/svelte` also exports the `.svelte` component.

## Options

| Option | |
| --- | --- |
| `client` | A `KrustaClient`. |
| `agentId` | The agent that answers. |
| `threadId` | Conversation to continue; created on the first message when it does not exist (needs `resourceId`). Without it, a chat with a `resourceId` uses a random thread for its lifetime, and a chat with neither keeps no memory between messages. Pass it to keep the conversation (and reattach) across page loads. |
| `resourceId` | Resource of the thread (whose memory the conversation feeds), for example the user id. Scoped by the caller: two users may pass the same id and still never see each other's threads. |
| `initialMessages` | History to show first (`GET /v1/threads/{id}/messages`). |
| `storage` | `sessionStorage` or `localStorage`: remembers the run in progress so a reloaded page reattaches to it. Needs `threadId` (or `storageKey`). |
| `storageKey` | Key in `storage`; defaults to `krusta-chat:<agentId>:<threadId>`. |
| `labels` | Component texts to replace, for example to translate them. |

Options are read once. Give the component a `key` (Svelte: `{#key}`) to start a new chat
when they change.

## Auth

- Session cookie (Laravel `web` routes): `fetch: xsrfFetch()` reads the `XSRF-TOKEN` cookie
  and sends it as `X-XSRF-TOKEN` on same-origin `POST`s (names configurable). Never sent to
  other origins.
- Bearer token: `createKrustaClient({ baseUrl, token })`. Do not ship long-lived secrets
  to the browser; prefer the session.

## Streaming, reconnects and reloads

A dropped connection is resumed by `@krusta/client` with `Last-Event-ID`, without gaps or
duplicates. With `storage`, the run id is kept until the run finishes, and a component that
mounts again (after a reload or an Inertia visit) replays the run's events and continues it.
Unmounting closes the stream but never cancels the run; the Stop button does (also before
the first event arrives: the run is cancelled as soon as its id is known). A run that ended
while the page was away is not replayed when `initialMessages` is given, since its messages
are in that history.

A suspended run is reattached only from the `storage` it was remembered in. To approve runs
started on another device, list them with `client.listRuns({ status: "suspended", agentId })`
and call `chat.restore(runId)`.

## Tool approval

When a run suspends, the chat shows an approval box with the suspension's `reason`. When the
payload is a tool approval request (`{"calls": [{call_id, name, arguments}]}`, the
`ToolApprovalRequest` schema in `spec/schemas/`), the name and arguments of every pending
call are shown too, in call order. Approve and Reject call `POST /v1/runs/{run_id}/resume`
with `{"approved": true}` or `{"approved": false}` (plus `reason` when `reject(reason)` is
given one), which decides every pending call at once, then stream the rest of the run. The
payload shapes live in one module (`approvalPayload`, `toolCallsFromPayload`).

## Styling

The components ship without CSS. Style the `krusta-chat__*` classes and the attributes
`data-status` (on the root and on assistant turns), `data-role` (`user`, `assistant`),
`data-state` (tool calls: `pending`, `done`, `error`) and `data-decision` (suspensions).
Model output is always rendered as text, never as HTML.

## Framework-free

```ts
import { createChat } from "@krusta/chat";

const chat = createChat({ client, agentId: "support" });
const unsubscribe = chat.subscribe(() => render(chat.getState()));
await chat.send("Hi!");
```

## Development

```sh
(cd ../ts && npm ci && npm run build)  # the local @krusta/client
npm ci
npm run build      # tsc -> dist/, plus the Svelte component
npm test           # typecheck, unit and component tests (React, Vue, Svelte on happy-dom)
npm run test:e2e   # against the dev server (`cargo run -p krusta-server --example dev_server`)
```
