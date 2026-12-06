---
name: building-krusta-agents
description: Builds and changes the app's Krusta agents, their tools and model, the chat page and the Krusta API routes. Use when adding an agent or a tool, changing instructions or the model, touching src/agents/, the chat page, or anything under /krusta.
---

# Building Krusta Agents

Krusta runs the app's AI agents inside this Laravel Rust app. Laravel serves the routes,
logs users in and owns the database; Krusta runs the agents and keeps their conversations.

## Where things live

| What | Where |
| --- | --- |
| Agents, the `Krusta` service and the model choice | `src/agents/mod.rs` |
| The `echo` model (no API key) | `src/agents/echo.rs` |
| The assistant's tools | `src/agents/tools.rs` |
| `KRUSTA_MODEL` setting | `src/config/krusta.rs`, `.env` |
| Krusta API routes (`/krusta/v1/...`) | `src/routes/web.rs`, `krusta_laravel::routes::<User>` |
| The chat page | `src/http/handlers/chat.rs`, `resources/js/pages/Chat.tsx` |
| Who the caller is (caller id `user:<id>`, the owner; not the resource) | `impl KrustaUser for User` in `src/models/user.rs` |
| Threads, messages and runs | tables `krusta_*`, created by `laravel migrate` |

## Rules

- A user's conversations live under their own resource, `users.krusta_resource`: a random
  UUID set when the user is created. A resource id is scoped by its owner, so each user only
  sees their own threads of it. App code that lists a resource's threads from the store
  keeps paging past other users' threads (see `latest_thread` in the chat handler).
- Build agents only in the `krusta` service factory. It runs on first use, so `laravel migrate`
  and other commands never need model credentials.
- Every Krusta call made from app code (`krusta.run(...)`) passes the caller from
  `krusta_laravel::caller(&auth)`, never a context built by hand: that is how a user sees
  only their own threads and runs.
- Code that reads `krusta.server().state().store()` directly checks ownership itself: compare
  the thread's or run's `owner` with the caller, as `latest_thread` in
  `src/http/handlers/chat.rs` does. Resource ids are not secret.
- Keep the API in the `web` group behind `Authenticate`. Writes need the CSRF token; the chat
  page sends it with `xsrfFetch()` from `@krusta/chat`.
- Return `krusta::Result` in agent code and convert to Laravel errors with
  `krusta_laravel::to_laravel_error` in handlers, so a missing thread is a `404`, not a `500`.

## Background runs

`krusta.dispatch(&agent, request, caller)` stores a `pending` run and queues the
`krusta.run_agent` job; a worker (`laravel queue:work`) runs it on the same database. Use it
for work nobody waits for; the chat page streams instead (a queued run cannot be streamed).
Dispatch after a database transaction, never inside one: a rollback discards the job and
leaves the run `pending`. `tests/queue.rs` shows how to test it
with the `database` queue and `queue:work --stop-when-empty`. A queued run cannot be resumed,
so dispatch only agents whose tools need no approval: a call that needs one leaves the run
`suspended`, and it can never be resumed.

## Adding a tool

Write an `async fn` with `#[tool]`; its doc comment is what the model reads. Then add it with
`.tool(...)` in `assistant` in `src/agents/mod.rs`:

```rust
use krusta::prelude::*;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct OrderInput {
    /// The order number, for example "A-1001".
    number: String,
}

#[derive(serde::Serialize, schemars::JsonSchema)]
struct Status {
    status: String,
}

/// Looks up the status of one of the user's orders.
#[tool]
async fn order_status(_ctx: &ToolContext, input: OrderInput) -> krusta::Result<Status> {
    Ok(Status { status: format!("{} is on its way", input.number) })
}

// In `assistant`: Agent::builder(ASSISTANT).tool(OrderStatus) ...
```

A tool that acts for the user (sends, pays, deletes) should wait for their approval: add
`.require_approval("<tool name>")` next to `.tool(...)`, as `assistant` does for
`send_feedback`. The run then stops with status `suspended`, the chat page shows Approve and
Reject, and the answer resumes the run (`POST /krusta/v1/runs/{id}/resume` with
`{"payload": {"approved": true}}`). A declined call reaches the model as an error with the
reason. Suspended runs live in the memory of the process: a restart drops them.

To try a tool with the `echo` model, send `/<tool name> <JSON arguments>`.

## Changing the model

Set `KRUSTA_MODEL` in `.env` to `<provider>/<model>` (`anthropic`, `openai`, `gemini` or
`ollama`) and the provider's key (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, ...). `echo` repeats
the user's message: keep it for tests, which must never call a paid model.

## Testing

- Feature tests (`tests/chat.rs`) post to `/krusta/v1/agents/assistant/runs` with
  `acting_as(&user)` and the `sec-fetch-site: same-origin` header (the CSRF check), and read
  the chat page with `assert_inertia()`. `src/testing.rs` sets `KRUSTA_MODEL=echo`. A message
  `/<tool> <JSON>` makes `echo` call that tool; `tests/chat.rs` approves and declines
  `send_feedback` that way.
- Browser tests (`e2e/`, Playwright) run the real app: `npm run build`, then
  `npm run test:e2e`.

## Reference

- Krusta's design for this integration: RFC 0007 in the Krusta repository
  (`docs/rfcs/0007-laravel-rust.md`).
- The chat components: the README of `@krusta/chat` in `node_modules/@krusta/chat/README.md`.
