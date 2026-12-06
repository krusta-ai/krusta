# Deploying to Laravel Cloud

This guide puts the starter kit online on [Laravel Cloud](https://laravel.com/cloud): the app
on Serverless Postgres, the agent's model key as a secret, and a managed queue for runs that
`Krusta::dispatch` queues. Cloud's own
[Laravel Rust deploy guide](https://laravel.com/cloud/docs/deploy-guides/laravel-rust) covers
the parts that are the same for every Laravel Rust app.

## 1. Give the app a repository of its own

Cloud builds the `Cargo.toml` at the root of a repository, so copy this directory into a new
Git repository. Inside the Krusta repository the kit uses the checkout around it; outside, it
needs the Krusta crates and packages from elsewhere.

Rust: in `Cargo.toml`, replace each `path` with the Krusta repository, pinned to a commit:

```toml
krusta = { git = "https://github.com/krusta-ai/krusta", rev = "<commit>", default-features = false, features = ["agent", "macros", "rig", "server"] }
krusta-laravel = { git = "https://github.com/krusta-ai/krusta", rev = "<commit>", features = ["postgres", "sqlite"] }
```

JavaScript: until `@krusta/client` and `@krusta/chat` are on npm, pack them from that commit
and commit the two archives in `vendor/`:

```sh
# In a checkout of the Krusta repository, at <commit>. Client first: chat builds against it.
(cd clients/ts && npm ci && npm run build && npm pack --pack-destination /path/to/your-app/vendor)
(cd clients/chat && npm ci && npm run build && npm pack --pack-destination /path/to/your-app/vendor)

# In your app:
npm pkg set dependencies.@krusta/client=file:vendor/krusta-client-0.0.0.tgz
npm pkg set dependencies.@krusta/chat=file:vendor/krusta-chat-0.0.0.tgz
npm install
```

Once Krusta is published, use the released versions instead, pinned exactly while they are
pre-releases (`krusta = "=0.1.0-alpha.N"`, the same for `krusta-laravel`, and
`npm install @krusta/client @krusta/chat`).

In your copy, delete the README's "Inside the Krusta repository" section: it describes the
`path` setup you just replaced.

Build once (`cargo build`, `npm run build`) and commit `Cargo.lock` and `package-lock.json`:
Cloud installs from them, and caches downloaded crates and compiled dependencies between
builds of the same environment.

To rename the app, change `name` in `[package]`; Cloud names the binary after it. This guide
uses the kit's name, `krusta-laravel-starter`.

## 2. Create the environment

In Cloud, create an application from your repository. Cloud detects Laravel Rust from the
`laravel-rust` dependency and fills in the build commands:

```sh
npm ci --audit false
npm run build

cargo build --release
```

A clean release build of the kit took about five minutes on a four-core machine when this guide
was written, inside Cloud's 15-minute limit for build commands.

Attach a **Serverless Postgres** database. Cloud sets `DATABASE_URL`, and the kit already has
the Cargo features Cloud checks for: `database-postgres` (and `postgres` on `krusta-laravel`,
for the Krusta tables) and `sqs` for managed queues. SQLite stays for local development; its
file would not survive a deploy or be shared between instances.

Cloud uncomments the migration deploy command when you attach the database. It runs once per
deploy and creates the app's tables and Krusta's (`krusta_threads`, `krusta_messages`,
`krusta_runs`, ...):

```sh
/var/www/bin/krusta-laravel-starter migrate --force
```

Point the startup and readiness health checks at `/up`.

## 3. Set the environment variables

Cloud sets `APP_KEY`, `APP_ENV=production`, `APP_DEBUG=false`, `APP_URL` and
`DATABASE_URL`. Add these in the environment's settings:

| Variable | Value | Why |
| --- | --- | --- |
| `KRUSTA_MODEL` | for example `anthropic/claude-sonnet-5-5` | The model the agent answers with. Without it the kit falls back to `echo`, which only repeats the user. |
| `ANTHROPIC_API_KEY` (or `OPENAI_API_KEY`, ...) | the provider's key | Read when the agent is first built, by a request or a queued run; `migrate` does not need it. |
| `SESSION_DRIVER` | `database` | Without it sessions live in a cookie; in the database every instance shares them and a logout ends them everywhere. |
| `CACHE_STORE` | `database` | The login and sign-up limits are counted in the cache: shared, they hold across instances. |

Do not set `DB_CONNECTION`: without it, `DATABASE_URL` defines the default connection.

## 4. Add a managed queue for queued runs

The chat page streams its runs from the web instance and needs no queue. Runs that your code
queues with `Krusta::dispatch` need one.

Add a **Managed queue** and choose the **Pro** compute class (Growth plan and above; a Pro
queue keeps at least one worker running, billed while it runs). A Krusta run may take up to 10
minutes (`krusta_laravel::RUN_TIMEOUT`), longer than the 90 seconds Flex workers allow, and a
worker should get more than twice the job's timeout to stop (Pro gives an hour), so a run that
times out on shutdown still records its failure. Cloud sets `QUEUE_CONNECTION=cloud`, and
failed jobs show in its Queues dashboard. A run that fails there is also stored as `failed`,
so its owner sees it through the API.

To run workers on your own compute instead, leave `QUEUE_CONNECTION` unset (the `database`
queue) and add a queue worker background process to a worker cluster that stays awake.

## 5. Deploy and check

Deploy, open the environment's URL, sign up and send a message. The answer streams in, and
reloading the page shows the conversation, read back from Postgres.

## What to know in production

- **Live runs belong to one instance.** A run started from the chat lives in the memory of the
  instance that serves it, which keeps its events for the stream. A reconnecting browser that
  reaches another instance cannot resume the stream, and a run still streaming when its
  instance stops (a deploy, scaling down) is lost; the user sends the message again. Until
  Krusta shares live runs between instances, run the App cluster on one replica if that
  matters, and raise `SERVER_SHUTDOWN_TIMEOUT` (20 seconds by default) so most answers finish
  before an instance stops, while keeping it below the time Cloud waits before it kills one.
- **Scale to zero:** queued runs keep going while the app sleeps, because a Pro managed queue
  runs on its own compute and keeps at least one worker running.
- **Logs** stream to Cloud's Logs page (`LOG_CHANNEL` is set by Cloud). `LOG_LEVEL` defaults
  to `info`.
