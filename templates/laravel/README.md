# Krusta starter kit for Laravel Rust

A [Laravel Rust](https://laravel.com/rust/docs) app with an AI agent: users sign up, log in
and chat with the agent. The answer streams in as it is written, and every conversation is
kept in the app's own database.

It is the Laravel Rust React starter with [Krusta](https://krusta.ai) added:

- `krusta-laravel` mounts the Krusta HTTP API v1 under `/krusta`, behind the app's own login.
  Each user is a separate Krusta caller and sees only their own conversations.
- One agent, `assistant`, in `src/agents/mod.rs`. It answers with the model in `KRUSTA_MODEL`.
- `LaravelStore` keeps threads, messages and runs in the app's SQLite database, in tables
  that `laravel migrate` creates.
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

`KRUSTA_MODEL=echo` repeats your message and needs no API key. For real answers, set a model
and its key in `.env`:

```sh
KRUSTA_MODEL=anthropic/claude-sonnet-5-5
ANTHROPIC_API_KEY=...
```

The providers are `anthropic`, `openai`, `gemini` and `ollama`.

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
cargo test                        # feature tests, on an in-memory SQLite database
npm run build && npm run test:e2e # the browser tests, with Playwright
```

The browser tests serve the app from `storage/app/e2e.sqlite` with the `echo` model, log in,
chat and reload the page.

## License

The app skeleton comes from [Laravel Rust](https://github.com/laravel/rust) under the MIT
license in `LICENSE.md`. The Krusta parts are under the license of the Krusta repository.
