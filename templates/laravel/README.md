# Krusta starter kit for Laravel Rust

A [Laravel Rust](https://laravel.com/rust/docs) app with an AI agent: users sign up, log in
and chat with the agent. The answer streams in as it is written, and every conversation is
kept in the app's own database.

It is the Laravel Rust React starter with [Krusta](https://krusta.ai) added:

- `krusta-laravel` mounts the Krusta HTTP API v1 under `/krusta`, behind the app's own login.
  Each user is a separate Krusta caller and sees only their own conversations.
- One agent, `assistant`, in `src/agents/mod.rs`. It answers with the model in `KRUSTA_MODEL`.
- `LaravelStore` keeps threads, messages and runs in the app's database (SQLite locally,
  Postgres in production), in tables that `laravel migrate` creates.
- The chat page (`resources/js/pages/Chat.tsx`) uses `@krusta/chat`.
- `AGENTS.md` and `.agents/skills/` for coding agents, with a skill for building Krusta agents.

## Requirements

Rust 1.99 or later, Node.js 22.18 or later, and optionally the
[Laravel CLI](https://laravel.com/rust/docs/installation) (without it, run
`cargo run -- <command>` in place of `laravel <command>`).

## Getting started

```sh
cp .env.example .env
laravel key:generate
npm install
laravel migrate --seed
laravel dev
```

Open http://127.0.0.1:8000 and log in as `test@example.com` with the password `password`
(created by the seeder), or sign up.

`KRUSTA_MODEL=echo` repeats your message and needs no API key. A message that starts with `/` and
a tool's name, such as `/send_feedback {"message": "Nice app"}`, makes it call that tool. The
assistant's one tool, `send_feedback`, waits until you approve the call on the chat page. For
real answers, set a model and its key in `.env`:

```sh
KRUSTA_MODEL=anthropic/claude-sonnet-5-5
ANTHROPIC_API_KEY=...
```

The providers are `anthropic`, `openai`, `gemini` and `ollama`.

## Background runs

The chat streams its runs from the web process. For work nobody waits for, queue the run
instead; a queue worker runs it:

```rust
use krusta::api::{CreateRunRequest, InputMessage};
use krusta::id::{AgentId, ResourceId};
use krusta_laravel::{caller, to_laravel_error};

// In a handler that takes `user: Authenticated<User>`, `auth: Auth<User>` and
// `krusta: Inject<Krusta>`:
let me = caller(&auth).await.map_err(to_laravel_error)?.ok_or_else(|| laravel::abort(401))?;
let request = CreateRunRequest {
    messages: vec![InputMessage::user("Summarize my week")],
    thread_id: None,
    // The user's own resource, as on the chat page.
    resource_id: Some(ResourceId::try_from(user.krusta_resource.to_string()).map_err(to_laravel_error)?),
};
let agent = AgentId::try_from(ASSISTANT).map_err(to_laravel_error)?;
let run_id = krusta.dispatch(&agent, request, me).await.map_err(to_laravel_error)?;
```

The run is stored as `pending` in the app's database, and the `krusta.run_agent` job carries
only its id. Its owner reads it with `GET /krusta/v1/runs/{run_id}` and the thread's
messages. `laravel dev` already starts a worker (`laravel queue:work`); in production run one
next to the web process, on the same database. Call `dispatch` after a database transaction,
not inside one: if the transaction rolls back, the job is discarded but the run stays
`pending`. A queued run can take up to 10 minutes,
so give workers a stop timeout above 20 minutes.

## Deploying

[DEPLOY.md](DEPLOY.md) puts the app online on Laravel Cloud, with Postgres and a managed queue.

## Inside the Krusta repository

The kit depends on this checkout of Krusta (`path` dependencies in `Cargo.toml` and `file:`
dependencies in `package.json`). Build the two client packages before `npm install`:

```sh
(cd ../../clients/ts && npm ci && npm run build)
(cd ../../clients/chat && npm ci && npm run build)
```

In an app of your own, replace them with the published versions.

## Tests

```sh
cargo test                        # feature tests and a queued run, on an in-memory SQLite database
npm run build && npm run test:e2e # the browser tests, with Playwright
```

The browser tests serve the app from `storage/app/e2e.sqlite` with the `echo` model, log in,
chat, approve and reject a tool call, and reload the page.

## License

The app skeleton comes from [Laravel Rust](https://github.com/laravel/rust) under the MIT
license in `LICENSE.md`. The Krusta parts are under the license of the Krusta repository.
