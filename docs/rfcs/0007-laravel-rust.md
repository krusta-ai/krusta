# RFC 0007: Laravel Rust integration (`krusta-laravel`)

- Status: Proposed
- Phase: 2
- Issues: #46, #47, #48, #49, #50, #51, #52

## Summary

`krusta-laravel` adds Krusta agents to a [Laravel Rust](https://laravel.com/rust/docs) app
(crate `laravel-rust`, Axum 0.8 + Tokio + SQLx 0.9). It ships a service provider, a route
function that mounts the Krusta HTTP API v1 inside the app's own router, a `Krusta` service
that app code injects with `Inject<Krusta>`, a `Store` on the app's database connection with
migrations that `laravel migrate` runs, and a queued job that runs agents on the app's queue
workers. The Inertia chat components and the starter kit build on these pieces and on the
existing HTTP API; they need no new wire types.

## Motivation

Laravel Rust apps already have routing, a service container, auth, a database, queues and
OpenTelemetry. A Krusta integration should reuse each of them instead of starting a second
HTTP server, a second connection pool or a second worker fleet. The design follows Laravel
Rust's own extension model (its "Package development" guide): a `ServiceProvider` with
`config`, `register` and `boot`, services resolved lazily from the container, routes
registered by the app in its route files, and migrations embedded in the package.

What Laravel Rust gives us, as of `laravel-rust` 0.2 (beta, MIT, MSRV 1.99):

| Laravel Rust | Used for |
|---|---|
| `ServiceProvider` (`config`, `register`, `boot`), `Registrar`, `Container` | Register migrations; check setup at boot. |
| `Registrar::singleton`, `#[singleton]`, `Inject<T>` | The `Krusta` service, injected in handlers, jobs and commands. |
| `laravel::routing::Router` (`any`, `prefix`, `middleware`, `group`, `{*path}`) | Mount the Krusta API under a prefix chosen by the app. |
| Handlers take any Axum extractor and return any `IntoResponse`; `Request::into_http` | Forward a request to Krusta's `axum::Router` with `tower::ServiceExt::oneshot`. |
| Auth middleware (`Authenticate`, `Authenticate::via::<G>()`), `laravel::auth::user_id` | Who the caller is; Krusta reads the result, it does not authenticate again. |
| `Timeout` route middleware (default 30 s, `503`) | Raised on the run routes (see Routes). |
| `laravel::db` (`AnyConnection`, `Driver`, SQLx re-export), `migrations!` | `LaravelStore` and its tables. |
| `#[derive(Queueable)]`, `#[job]`, `dispatch()`, `failed` hook | `RunAgent` job on database, Redis, SQS or Laravel Cloud queues. |
| OpenTelemetry (`opentelemetry` feature), W3C `traceparent` | Krusta's `tracing` spans land in the app's trace. |

## Design (complete types)

### Crate and features

```text
app ──► krusta-laravel ──► krusta-server ──► krusta-core
              │                 ▲
              └── laravel-rust ─┘ (axum 0.8, tower 0.5: same major versions as krusta-server)
```

`krusta-laravel` lives in `crates/krusta-laravel`, behind the `laravel` feature of the
`krusta` facade (AGENTS.md rule 21). It has its own `rust-version = "1.99"`, like
`krusta-model-rig` has its own MSRV; the workspace MSRV job (1.89) does not build it, the
stable quality job does.

| Feature | Default | Adds |
|---|---|---|
| `store` | yes | `LaravelStore` and the package migrations. |
| `queue` | yes | The `RunAgent` job and `Krusta::dispatch`. |

The app picks the database driver on `laravel-rust` (`database-postgres`,
`database-sqlite`, `database-mysql`); Cargo unifies features, so `krusta-laravel` never
enables a driver itself.

### Service provider

```rust
/// Registers Krusta in a Laravel Rust app.
///
/// `register` adds the package migrations (feature `store`). The `RunAgent` job registers
/// itself (Laravel Rust collects `#[job]` impls at link time), so the provider has no job
/// list. `boot` checks that a [`Krusta`] service is registered without building it: console
/// commands such as `laravel migrate` boot the app too, and building agents there would
/// need model credentials in CI and deploy steps. Apps that want agents built at startup
/// resolve `Krusta` in a `booted` callback.
///
/// ```ignore
/// // src/app.rs
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(krusta_laravel::KrustaServiceProvider);
///     })
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct KrustaServiceProvider;

impl laravel::foundation::ServiceProvider for KrustaServiceProvider {
    fn register(&self, app: &mut laravel::container::Registrar);
    async fn boot(&self, app: &laravel::container::Container) -> laravel::Result<()>;
}
```

No `config` hook: Krusta reads nothing from `.env` that the app's own service factory
cannot read itself (model API keys, agent settings). Migrations follow the package guide:
`laravel::db::migrations!(fn migrations = "database/migrations")`, added with
`app.migrations().add(migrations())`, and a `build.rs` with
`cargo::rerun-if-changed=database/migrations`.

### The `Krusta` service

The app builds its agents in a service factory, where it can read config and resolve other
services. `Krusta::new` takes the server **builder** and installs [`LaravelAuth`] itself, so
an app cannot forget it and leave the API open to every logged-in user (with no
authenticator, RFC 0006 makes every caller share one owner).

```rust
/// Krusta inside a Laravel Rust app: the configured server, its agents and its store.
///
/// Register one as a singleton in `src/app.rs`; inject it with `Inject<Krusta>`.
///
/// ```ignore
/// app.singleton(async |app| {
///     let builder = Server::builder()
///         .agent(Arc::new(support_agent(app.config())?))
///         .store(Arc::new(LaravelStore::default_connection()?));
///     Ok(Krusta::new(builder)?)
/// });
/// ```
#[derive(Clone)]
pub struct Krusta { /* server: krusta_server::Server */ }

impl std::fmt::Debug for Krusta { /* agent ids only */ }

impl Krusta {
    /// Builds the server with [`LaravelAuth`] as its authenticator. An authenticator set on
    /// `builder` is replaced. Fails like `ServerBuilder::build` (duplicate agent ids, ...).
    pub fn new(builder: krusta_server::ServerBuilder) -> krusta_core::Result<Self>;

    /// The wrapped server (its state, run manager and store).
    pub fn server(&self) -> &krusta_server::Server;

    /// The agent with this id, if any.
    pub fn agent(&self, id: &AgentId) -> Option<Arc<dyn AgentRunner>>;

    /// Starts a run in this process, owned by `caller`, and waits until its current segment
    /// ends (finished or suspended). The run is live in this process like one started over
    /// HTTP: listed, streamed, resumed and cancelled through the API by its owner.
    ///
    /// A controller that calls this inside a request is bound by the route's `Timeout`
    /// (30 s by default in Laravel Rust); raise it on that route for long runs, or use
    /// [`Krusta::dispatch`].
    pub async fn run(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> krusta_core::Result<RunResult>;

    /// Validates `request` (agent exists, messages not empty, thread and resource
    /// consistent), stores a `pending` run owned by `caller`, queues a [`RunAgent`] job on
    /// the app's default queue connection and returns the run id. Feature `queue`.
    ///
    /// Invalid input fails here, before anything is queued.
    pub async fn dispatch(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> krusta_core::Result<RunId>;
}
```

### Routes (issue #48)

The app mounts the API in its own route file, with its own prefix, group and middleware.
Laravel Rust identifies routes by handler, so the handler is `pub`.

```rust
/// Registers the Krusta HTTP API v1 on `route`: `/v1` and `/v1/{*path}`, every method.
///
/// Run creation and resume answer after the run's segment ends when the client does not
/// ask for SSE, so these routes get `Timeout::after(RUN_TIMEOUT)` instead of Laravel's
/// 30 s default. Mount it behind authentication: without it every request is rejected by
/// [`LaravelAuth`] with `401`.
///
/// ```ignore
/// // src/routes/web.rs
/// route.prefix("/krusta").middleware(Authenticate).group(krusta_laravel::routes);
/// ```
pub fn routes(route: &mut laravel::routing::Router);

/// Request timeout for the routes that can wait for a run segment: 10 minutes.
pub const RUN_TIMEOUT: std::time::Duration;

/// Forwards one request to Krusta's router. Registered by [`routes`].
pub async fn forward(
    krusta: Inject<Krusta>,
    request: laravel::http::Request,
) -> axum::response::Response;
```

`forward`:

1. Reads the caller with `laravel::auth::user_id`. `Err` (no session guard registered, or
   resolving the user failed) answers `401` with Krusta's error envelope; `Ok(None)` adds
   nothing.
2. Rewrites the URI: strips the route's static prefix (taken from the matched route
   pattern, for example `/krusta` from `/krusta/v1/{*path}`) from the **raw** request path,
   keeping the query. The decoded `{*path}` value is not used, because it turns `%2F` and
   `%3F` back into `/` and `?`.
3. Inserts a `LaravelCaller` extension (below), converts with `Request::into_http` and
   calls Krusta's router with `oneshot`. Responses, SSE streams and the error envelope pass
   through unchanged.

Which group to mount in is the app's choice:

- `web` (the starter kit): session cookie, CSRF on writes (`X-XSRF-TOKEN`, which Inertia
  and `@laravel/stream-*` already send), `Authenticate` redirects or answers 401.
- `api`: stateless; protect it with `Authenticate::via::<G>()` and a `RequestGuard`, for
  `krusta-client` and other servers.

Laravel's per-route `Timeout` stops when the handler returns, so SSE streams keep
streaming. Its default 2 MB body limit is above Krusta's request sizes.

### Auth bridge

Laravel authenticates; Krusta trusts the result through a request extension, which
clients cannot set.

```rust
/// The Laravel user of a forwarded request. Only [`forward`] creates one (private field).
#[derive(Debug, Clone)]
pub struct LaravelCaller { /* user_id: String */ }

/// Authenticator installed by [`Krusta::new`]: lets in requests that carry a
/// [`LaravelCaller`], as that user, and rejects the rest with `unauthorized`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LaravelAuth;

#[async_trait]
impl krusta_server::Authenticator for LaravelAuth {
    /// Always `unauthorized`: headers alone never identify a Laravel user.
    async fn authenticate(&self, headers: &http::HeaderMap) -> Result<RequestContext>;
    /// `RequestContext::user(caller.user_id)` when the extension is present.
    async fn authenticate_parts(&self, parts: &http::request::Parts) -> Result<RequestContext>;
}
```

The user id is `laravel::auth::user_id`'s JSON value as a string (`5` for a number,
`0199…` unquoted for a string id). It does not carry the user type: phase 2 supports one
user type per app (the session guard's). An app whose `RequestGuard` returns another type
(`ApiClient` 5 next to `User` 5) must give those ids a distinct form itself.

`authenticate_parts` is a new provided method on `krusta_server::Authenticator` (see
"Changes to other crates and RFCs").

### Store on the app's database (issue #49)

```rust
/// `Store` on a Laravel Rust database connection (PostgreSQL, MySQL, MariaDB or SQLite),
/// sharing the app's pool. Tables come from the package migrations.
#[derive(Clone)]
pub struct LaravelStore { /* connection: laravel::db::AnyConnection */ }

impl std::fmt::Debug for LaravelStore { /* driver and connection name */ }

impl LaravelStore {
    /// On the app's default connection. Must run inside a booted Laravel app.
    pub fn default_connection() -> krusta_core::Result<Self>;
    /// On the named connection from `src/config/database.rs`.
    pub fn connection(name: &str) -> krusta_core::Result<Self>;
}

impl ThreadStore for LaravelStore { /* ... */ }
impl RunStore for LaravelStore { /* ... */ }
impl Store for LaravelStore {}
```

- Tables `krusta_threads`, `krusta_messages`, `krusta_runs`, `krusta_checkpoints`. On
  PostgreSQL the columns and types match `krusta-postgres` (`JSONB` payloads), so an app can
  switch between the two stores on the same database; the migrations use
  `CREATE TABLE IF NOT EXISTS`. On MySQL/MariaDB payloads are `JSON` and ids are
  `VARCHAR(255)` (MySQL cannot index a `TEXT` primary key); on SQLite payloads are `TEXT`,
  like `krusta-sqlite`. Timestamps are integer milliseconds everywhere.
- SQL is written per `laravel::db::Driver` where dialects differ (upserts, keyset
  pagination). Queries use bound parameters only.

### Background runs on the app's queues (issue #50)

```rust
/// Queued job that runs one stored, `pending` run on a Laravel queue worker.
///
/// Carries plain data only (Laravel serializes jobs to JSON). The worker resolves
/// `Krusta` from the container and starts the stored run with `RunManager`.
#[derive(Debug, Clone, laravel::queue::Queueable)]
pub struct RunAgent {
    /// The run that `Krusta::dispatch` stored as `pending`.
    pub run_id: RunId,
    /// The agent to run.
    pub agent_id: AgentId,
    /// The request validated by `dispatch`.
    pub request: CreateRunRequest,
    /// Who started the run.
    pub caller: QueuedCaller,
}

/// The serializable part of a `RequestContext`: `user_id` and `tenant_id`. `values` is
/// not queued, because job payloads are stored in the jobs table, Redis or SQS.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct QueuedCaller {
    /// Authenticated user, when known.
    pub user_id: Option<String>,
    /// Tenant, when known.
    pub tenant_id: Option<String>,
}

#[laravel::queue::job(name = "krusta.run_agent", timeout = 10.minutes())] // same as RUN_TIMEOUT
impl RunAgent {
    async fn handle(self, krusta: Inject<Krusta>) -> laravel::Result<()>;
    /// Marks the run `failed` (job error, timeout or exhausted tries).
    async fn failed(self, error: &laravel::Error) -> laravel::Result<()>;
}
```

- The job name is fixed (`krusta.run_agent`): the default name is the Rust type path, and
  payloads already queued would stop resolving if it moved.
- `handle` starts the stored run and waits for its segment to end. If the job is cancelled
  (timeout, worker shutdown) the run is cancelled with it, so no detached task outlives its
  job; `failed` then records the run as failed. A worker that dies abruptly leaves the run
  `running`; Laravel retries nothing (tries: 1, a model call is not idempotent), and
  sweeping such runs is an open question.
- What works for a queued run in phase 2: `GET /v1/runs/{id}` (owner-checked once the
  owner is stored, see below) and the thread's messages. It is not live in the web process,
  so `GET /v1/runs` does not list it, there is no SSE, and `cancel` and `resume` answer
  `conflict`. A queued run that suspends (tool approval) stays suspended; resuming it from a
  `ResumeRun` job is phase 4 (durable workflows). The chat (#51) therefore starts runs with
  `POST /v1/agents/{id}/runs`, not with `dispatch`.
- Krusta's `Queue` trait is **not** implemented on Laravel queues. Laravel Rust lets a
  package add a queue `Driver`, but not get the driver of a configured connection, and its
  workers own reservation and heartbeats. A `Queue` adapter would need either private API
  or a second jobs table that duplicates `krusta-postgres`. Issue #50's acceptance criterion
  changes from "Queue conformance suite passes" to "a dispatched run finishes on a queue
  worker and is stored; a failing or timed-out one is stored as failed".

### Errors

`krusta_core::Error` implements `std::error::Error`, so `?` in a Laravel handler, job or
`boot` already converts it through Laravel's blanket conversion, as a `500`. Controllers
that want the right status use:

```rust
/// Converts a Krusta error to a Laravel error with the status of its code
/// (`ErrorCode::http_status`: 400, 401, 404, 409, 429, 501, ...). The message is kept.
pub fn to_laravel_error(error: krusta_core::Error) -> laravel::Error;
```

A `From` impl is not possible: both types are foreign to `krusta-laravel` (Rust's orphan
rule), and Laravel's blanket `From<E: Into<anyhow::Error>>` already covers the type.

### Traces

Laravel Rust exports `tracing` spans over OTLP when its `opentelemetry` feature is on, and
continues an incoming `traceparent`. `forward` runs inside the request's span, so Krusta's
`tracing` spans for the run nest under it with no extra code. Exporting Krusta's own
`SpanRecord`s into the same trace is part of Observe (phase 3).

### Inertia chat (issue #51)

Package `@krusta/chat` in `clients/chat`: a framework-free core plus `@krusta/chat/react`,
`/vue` and `/svelte`, with `@krusta/client` (the generated TypeScript client in
`clients/ts`) as a peer dependency. The Inertia page passes `agentId`, `threadId`,
`resourceId` and optionally the thread history as props, and the prefix the app mounted
the routes under (for example `/krusta`) as the base URL. Components: message list, input,
streaming from `GET /v1/runs/{id}/events` (SSE, resumed with `Last-Event-ID`) and
approve/reject buttons for a suspended run (`POST /v1/runs/{id}/resume`). With the `web`
group they send the session cookie and the `X-XSRF-TOKEN` header through a custom `fetch`;
with the `api` group they send a bearer token. The resume payload for a tool approval is
defined by #19 (tool approval, phase 1); until it lands the components keep that shape in
one adapter. They add no wire types; anything they need that the API lacks goes through
RFC 0006.

### Starter kit (issue #52)

A Laravel Rust app (React starter) with `krusta-laravel`, one agent, the chat page, the
store on the app database, a queue worker, `AGENTS.md` and agent skills in the Laravel Rust
layout (`.agents/skills/`), and a Laravel Cloud deploy guide. It is the exit gate of
phase 2.

### Tests

- Store: `krusta_testkit::store::run_all` inside a Laravel test app
  (`Application::configure().for_testing(..)`, `#[laravel::test]`), on SQLite with one
  shared connection (an in-memory pool would give each connection its own database), and
  on PostgreSQL when `KRUSTA_TEST_POSTGRES_URL` is set.
- Routes: prefix stripped from the raw path (an encoded `%2F` survives); an SSE run
  streams event by event through the `web` group; a mount without `Authenticate` answers
  `401`; a client-sent header cannot set the caller; `POST` in the `web` group without a
  CSRF token answers `419`; a non-streaming run longer than 30 s completes.
- Queue (`sync` and `database` connections): a dispatched run completes and is stored;
  invalid input fails in `dispatch` with nothing queued; a failing and a timed-out run are
  stored as `failed`.

## Changes to other crates and RFCs

Each is additive and lands in its own PR, with its own RFC update, before the
`krusta-laravel` code that needs it:

| Change | Where | Needed by |
|---|---|---|
| `Authenticator::authenticate_parts(&Parts)`, provided, default `authenticate(&parts.headers)`; the server calls it instead of `authenticate` | `krusta-server`, RFC 0006 | Auth bridge (#48) |
| `RunManager::start_stored(run_id, agent, request, caller)`: starts a run already stored as `pending` | `krusta-server`, RFC 0006 | `RunAgent` (#50) |
| A pure `RunManager::validate(agent, &request)` (or equivalent) used by both `start` and `dispatch` | `krusta-server`, RFC 0006 | `Krusta::dispatch` (#50) |
| The run owner (`user_id`, `tenant_id`) stored with the run, and checked when a run is read from the store (closes the RFC 0006 open question) | `krusta-core` (`Run`, optional field), `krusta-server`, stores, RFC 0006 | Queued runs (#50) |

The `krusta-server` changes wait for the open `krusta-server` fixes to merge.

## Dependencies

Each needs approval in the PR that adds it (AGENTS.md rule 5).

| Crate | Where | Why |
|---|---|---|
| `laravel-rust` (MIT, `default-features = false`, `database`) | `krusta-laravel` | The framework we integrate with; nothing else provides its provider, container, routing, DB and queue APIs. |
| `axum`, `tower`, `async-trait`, `serde`, `http` (already in the workspace) | `krusta-laravel` | Forwarding to Krusta's router, the `Authenticator` impl, the job payload. |

`laravel-rust` is pre-1.0 and says minor releases may break APIs; `krusta-laravel` pins
`0.2` and follows its upgrade guide. Two notes for the PR that adds it:

- SQLite is linked by both `rusqlite` (`libsqlite3-sys ^0.39`) and `sqlx-sqlite`
  (`libsqlite3-sys >=0.30.1, <0.41`). They unify today; a bump of either past the other's
  range breaks the workspace build, because only one crate may link `sqlite3`.
- `tower-http` appears twice (0.6 in the workspace, 0.7 in `laravel-rust`); `deny.toml`
  only warns on duplicates.

## Alternatives considered

- **Run `krusta-server` on its own port next to the app.** Rejected: two servers, two auth
  systems, CORS between them, and no `Inject<Krusta>` in app code.
- **Re-register every Krusta route as a Laravel route.** Rejected: duplicates the HTTP API
  and drifts from `spec/openapi/v1.yaml`. Forwarding keeps one implementation.
- **A global Tower layer that intercepts `/krusta/*`.** Rejected: it runs before routing,
  so the app could not put Krusta behind its own groups and middleware.
- **Provider-owned prefix and middleware set from `.env`.** Rejected: Laravel Rust apps
  choose groups and middleware in route files; a route function fits that and needs no
  config surface.
- **`Krusta::new(server)` taking a built server.** Rejected: an app that forgot
  `.auth(..)` would open every run and thread to every logged-in user.
- **Implement `Queue` on Laravel queues.** Rejected for now (see issue #50 above).
- **Laravel durable workflows (`#[workflow]`) for suspended runs.** Not now: mapping a
  Krusta suspension onto a Laravel workflow wait is a candidate for phase 4, together with
  resuming queued runs.

## Open questions

- `tenant_id` from Laravel (team, organization): a hook on `LaravelAuth`, or apps wrap it
  in their own `Authenticator` (which must override `authenticate_parts`, not only
  `authenticate`).
- Several user types in one app (session users and API clients with overlapping ids).
- Sweeping runs left `running` by a worker that died, and live events for queued runs
  before phase 6 (Laravel broadcasting is an option).
- Serving the Studio inside the app (under the same prefix, behind the app's auth).
- Where the starter kit lives: a directory in this repository or its own repository.
- MySQL/MariaDB in CI: the store supports them through `Driver`, but CI runs SQLite and
  PostgreSQL only at first.
