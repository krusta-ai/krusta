# RFC 0007: Laravel Rust integration (`krusta-laravel`)

- Status: Accepted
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
| `ServiceProvider` (`config`, `register`, `boot`), `Registrar`, `Container` | Register the package migrations. |
| `Registrar::singleton`, `#[singleton]`, `Inject<T>` | The `Krusta` service, injected in handlers, jobs and commands. |
| `laravel::routing::Router` (`any`, `prefix`, `middleware`, `group`, `{*path}`) | Mount the Krusta API under a prefix chosen by the app. |
| Handlers take any Axum extractor and return any `IntoResponse`; `Request::into_http` | Forward a request to Krusta's `axum::Router` with `tower::ServiceExt::oneshot`. |
| Auth middleware (`Authenticate`, `Authenticate::via::<G>()`), `Auth<U>::id()` | Who the caller is; Krusta reads the result, it does not authenticate again. |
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
`krusta-model-rig` has its own MSRV. The MSRV job (`cargo xtask msrv`) builds it, and the
`laravel` feature of `krusta`, with 1.99; the stable quality job builds it too.

| Feature | Default | Adds |
|---|---|---|
| `queue` | yes | The `RunAgent` job and `Krusta::dispatch` (needs no database feature of `laravel-rust`). |
| `postgres`, `mysql`, `sqlite` | no | `LaravelStore` and the package migrations, on `laravel-rust`'s `database-postgres`, `database-mysql` or `database-sqlite`. |

`laravel-rust` refuses to build with `database` and no driver (`compile_error!`), so the
dependency does not turn `database` on: each driver feature is
`["laravel-rust/database-<driver>"]`, and `LaravelStore` and the migrations compile only
when one is on. Default features build without a database. The app turns on the feature
matching its own `laravel-rust` driver. The `krusta` facade's `laravel` feature enables
none (apps pick one on `krusta-laravel`); CI uses `--all-features` and docs.rs builds with
`[package.metadata.docs.rs] features = ["sqlite"]`.

### Service provider

```rust
/// Registers Krusta in a Laravel Rust app.
///
/// `register` adds the package migrations (with a driver feature). The `RunAgent` job registers
/// itself (Laravel Rust collects `#[job]` impls at link time), so the provider has no job
/// list. The provider does not build [`Krusta`] at boot: console commands such as
/// `laravel migrate` boot the app too, and building agents there would need model
/// credentials in CI and deploy steps. A missing registration surfaces as the container's
/// "not registered" error on first use; apps that want agents built at startup resolve
/// `Krusta` in a `booted` callback.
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
}
```

No `config` hook: Krusta reads nothing from `.env` that the app's own service factory
cannot read itself (model API keys, agent settings). Migrations follow the package guide:
`laravel::db::migrations!(fn migrations = "database/migrations")`, added with
`app.migrations().add(migrations())`, and a `build.rs` with
`cargo::rerun-if-changed=database/migrations`.

### The `Krusta` service

The app builds its agents in a service factory, where it can read config and resolve other
services. `Krusta::new` takes the server **builder** and installs [`LaravelAuth`] itself,
so an app cannot forget it and leave the API open to every logged-in user (with no
authenticator, every caller has no principal and shares the ownerless data under RFC 0006,
so every logged-in user would see every thread). With `LaravelAuth` each Laravel user is a
distinct owner (see "Ownership"). It also calls `ServerBuilder::require_store()`, so `new`
fails when the app set no store: web and worker processes must share one (`LaravelStore`
or another durable store), which the default `MemoryStore` is not.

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
    /// `caller` must hold a user principal (from [`caller`]): a run without an owner is
    /// visible to no API caller under `LaravelAuth`, so an empty context is
    /// `invalid_input`. Its tenant passes the server's `TenancyMode` check like an API
    /// caller, applied by `RunManager` (RFC 0006 and RFC 0011): `unauthorized` for a
    /// tenant the mode does not serve (any but `default` in `Single`, `default` in
    /// `Multi`), so no run lands where the API cannot show it. The same holds for
    /// [`Krusta::dispatch`].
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
    /// consistent and owned by `caller`), stores a queued-run record and a `pending` run owned by
    /// `caller`, queues a [`RunAgent`] job that carries only ids on the app's default queue
    /// connection, and returns the run id. Feature `queue`.
    ///
    /// Invalid input fails here, before anything is queued. If the queue push fails, the
    /// run is stored as `failed` and the error returned.
    pub async fn dispatch(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> krusta_core::Result<RunId>;
}

/// The caller of a Laravel request as Krusta sees it: a `RequestContext` whose `caller` is
/// `Caller::new(Some(Principal::User { user_id }), scope)`, with the `UserId`
/// `"<U::KIND>:<id>"`, where `id` is `Auth<U>::id()` serialized with `serde_json` (without
/// quotes for string ids), and `scope` is `Scope::tenant(tenant)` (no project), where
/// `tenant` is the `Some` value of `user.tenant()` as a `TenantId`, or `Scope::local()`
/// when it is `None` (what `RequestContext::for_user` builds). An id that fails `UserId`,
/// or a tenant that fails `TenantId`, is `invalid_input`, like an invalid `KIND`. `None`
/// for a guest. [`forward`] uses it too, so a run started from a controller is visible to
/// the same user through the API.
pub async fn caller<U: KrustaUser>(
    auth: &laravel::auth::Auth<U>,
) -> krusta_core::Result<Option<RequestContext>>;

/// A Laravel user type that can call Krusta. `KIND` namespaces its ids, so a `User` 5 and
/// an `ApiClient` 5 are different callers (`user_id` is `"<KIND>:<id>"`, for example
/// `"user:5"`).
pub trait KrustaUser: Authenticatable {
    /// Short, stable, lowercase name: `[a-z][a-z0-9_]*` (`caller` answers
    /// `invalid_input` otherwise). Changing it orphans the caller's threads and runs.
    const KIND: &'static str;

    /// The tenant this user acts in (RFC 0011): the relation that is the tenant, such as
    /// the current team, as a `TenantId` string, validated once by `caller` (a plain,
    /// infallible read, so the app writes one line). Provided: `None`, the `default`
    /// tenant, so a single-tenant app writes nothing. Read from the loaded user, so it is
    /// a field of the user (`current_team_id`), not a query. Krusta trusts it as given: it
    /// must name a tenant the user belongs to (the app checks membership when the user
    /// switches teams, leaves one or is removed from one). `Some` needs the server in
    /// `TenancyMode::Multi`; in `Single` that user is answered `401`.
    fn tenant(&self) -> Option<String> {
        None
    }
}
```

### Routes (issue #48)

The app mounts the API in its own route file, with its own prefix, group and middleware.
Laravel Rust identifies routes by handler, so the handler is `pub`.

```rust
/// Registers the Krusta HTTP API v1 on `route` for users of type `U` (the app's
/// `KrustaUser` user): `POST /v1/agents/{agent_id}/runs` and
/// `POST /v1/runs/{run_id}/resume` with `Timeout::after(RUN_TIMEOUT)`, because without SSE
/// they answer when the run's segment ends; then `/v1` and `/v1/{*path}` on every method
/// with Laravel's default timeout. Mount it behind authentication: without it every
/// request is rejected by [`LaravelAuth`] with `401`. The prefix must be static (no route
/// parameters).
///
/// ```ignore
/// // src/routes/web.rs
/// route.prefix("/krusta").middleware(Authenticate).group(krusta_laravel::routes::<User>);
/// ```
pub fn routes<U: KrustaUser>(route: &mut laravel::routing::Router);

/// Request timeout for the routes that can wait for a run segment: 10 minutes.
pub const RUN_TIMEOUT: std::time::Duration;

/// Forwards one request to Krusta's router. Registered by [`routes`].
pub async fn forward<U: KrustaUser>(
    krusta: Inject<Krusta>,
    auth: laravel::auth::Auth<U>,
    request: laravel::http::Request,
) -> axum::response::Response;
```

`forward`:

1. Reads the caller with [`caller`]. `Err` (resolving the user failed, for example the
   database is down) is answered as Laravel's own error (`500`); `Ok(None)` adds nothing,
   so `LaravelAuth` answers `401`.
2. Rewrites the URI: the prefix is the matched route pattern (`CurrentRoute::uri()`)
   without the suffix `routes` registered (`/v1/{*path}`, `/v1`, ...), for example `/krusta`
   from `/krusta/v1/{*path}`; it is stripped from the **raw** request path, keeping the
   query. The decoded `{*path}` value is not used, because it turns `%2F` and
   `%3F` back into `/` and `?`.
3. Inserts a `LaravelCaller` extension (below), converts with `Request::into_http` and
   calls Krusta's router with `oneshot`. Responses, SSE streams and the error envelope pass
   through unchanged.

Which group to mount in is the app's choice:

- `web` (the starter kit): session cookie, CSRF on writes (`X-XSRF-TOKEN`, which Inertia
  and `@laravel/stream-*` already send), `Authenticate` redirects or answers 401.
- `api`: stateless; protect it with `Authenticate::via::<G>()` and a `RequestGuard`, for
  `krusta-client` and other servers.

`forward::<U>` handles several routes, so `route(forward::<U>)` URL generation is not
available; apps link with the prefix they chose. `/v1/health` is forwarded but sits behind the app's auth; probes use the app's `/up`.
Not mounted: custom
`ServerBuilder::routes` outside `/v1`. Other methods on the two explicit run routes get
Laravel's `405`, not Krusta's error envelope.

Laravel's per-route `Timeout` stops when the handler returns, so SSE streams keep
streaming. Its default 2 MB body limit is above Krusta's request sizes.

### Auth bridge

Laravel authenticates; Krusta trusts the result through a request extension, which
clients cannot set.

```rust
/// The Laravel user of a forwarded request. Only [`forward`] creates one (private field).
#[derive(Debug, Clone)]
pub struct LaravelCaller { /* context: RequestContext */ }

/// Authenticator installed by [`Krusta::new`]: lets in requests that carry a
/// [`LaravelCaller`], as that user, and rejects the rest with `unauthorized`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LaravelAuth;

#[async_trait]
impl krusta_server::Authenticator for LaravelAuth {
    /// Always `unauthorized`: headers alone never identify a Laravel user.
    async fn authenticate(&self, headers: &http::HeaderMap) -> Result<RequestContext>;
    /// The extension's `RequestContext` when present.
    async fn authenticate_parts(&self, parts: &http::request::Parts) -> Result<RequestContext>;
}
```

The bridge is generic over the app's user type `U: KrustaUser` and reads the user through
the public `Auth<U>` extractor (`U::Id: Serialize`), which loads it once per request: the
id and the tenant come from the same user. Tenancy is one line in the app:

```rust
impl krusta_laravel::KrustaUser for User {
    const KIND: &'static str = "user";
    fn tenant(&self) -> Option<String> {
        self.current_team_id.map(|team| format!("team:{team}"))
    }
}
```

A tenant other than `default` also needs the server in multi-tenant mode: the builder the
app passes to `Krusta::new` sets `.tenancy(TenancyMode::Multi)` (RFC 0006 and RFC 0011).
In that mode a user whose `tenant()` is `None` is answered `401`, so a user without a team
gets a personal one (as Jetstream does) or is kept out by the app. A user switching teams
then sees the other team's threads and runs on the next request, since every key carries
the tenant. An app whose tenant needs a query loads it into the user (its own
`UserProvider`, or `RequestGuard` in the `api` group, whose lookup joins the team), so
`tenant()` stays a plain read and `caller`, `forward` and the API agree; wrapping
`LaravelAuth` in another `Authenticator` would change the API only, not runs started
from controllers or the queue.

One mount serves one user type; an app with another user type (API clients) implements
`KrustaUser` for it with another `KIND` and mounts the routes a second time, in the `api`
group, with that type. In the `api` group the mount needs `Authenticate::via::<G>()`:
without a guard Laravel fails the `Auth<U>` extraction itself (a `500`) before `forward`
runs.

### Ownership

RFC 0006 ("Ownership") already scopes everything to the caller that created it: runs,
threads (per resource), their messages and traces belong to the caller's owner
(`Caller::owner`, a `Principal`, in the caller's tenant), and other callers get `404` or
an empty listing. `krusta-laravel` adds nothing to that; it only makes sure each Laravel
user is a distinct, non-empty owner (`LaravelAuth` with `"<KIND>:<id>"` user ids). So:

- Threads and messages: only the user whose run created the thread sees them.
- Resources: a resource id is scoped by its owner (RFC 0006, "Resources"), so any id
  works, including one derived from the user id (`user:5`); each user only sees their own
  threads of it. The starter kit keeps a random UUID per user, which stays valid. Apps use
  generated thread ids.
- Runs: owner-checked live and when read back from the store, so queued runs are too.
- Traces: visible only to a caller that owns every run they name (a trace naming no run is
  visible to no Laravel user).
- `Krusta::run` and `Krusta::dispatch` go through `RunManager`, which records and checks
  the owner like the `/v1` routes. App code uses `ServerState::scoped(&caller)` (RFC 0006)
  and checks `Caller::owns` itself.

Tests cover each route and `run` with two users, and two user types with the same id.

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
// `Store` comes from krusta-core's blanket impl.
```

- Tables `krusta_threads`, `krusta_messages`, `krusta_runs`, `krusta_checkpoints`,
  `krusta_resources` (`(tenant_id, owner_key, id)` primary key, `owner_key` empty when
  there is none) and `krusta_queued_runs` (`(tenant_id, run_id)` primary key and a JSON
  `body`: one queued-run record per run, with no foreign key to the run, added by a second
  package migration). A third package migration keys every table by tenant and adds
  `krusta_resources`. Every table carries `tenant_id` as the first column of its primary
  key and indexes (RFC 0011). On PostgreSQL the columns and types match `krusta-postgres`
  (`JSONB` payloads), so an app can switch between the two stores on the same database;
  the migrations use `CREATE TABLE IF NOT EXISTS`. On MySQL/MariaDB payloads are `JSON`
  and ids are `VARCHAR(255)` (MySQL cannot index a `TEXT` primary key), except in
  `krusta_resources`: ASCII `VARCHAR(128)` tenants and ids and a `VARCHAR(261)` owner key,
  to fit InnoDB's 3072-byte key limit. On SQLite payloads are `TEXT`, like
  `krusta-sqlite`. Timestamps are integer milliseconds everywhere.
- SQL is written per `laravel::db::Driver` where dialects differ (upserts, keyset
  pagination). Queries use bound parameters only.

### Background runs on the app's queues (issue #50)

```rust
/// Queued job that runs one stored, `pending` run on a Laravel queue worker.
///
/// Carries only ids (the tenant and the run id; run ids are unique per tenant, RFC 0011):
/// the request and the caller's context are in the run's queued-run record, and the owner
/// is on the run, so the payload stays small (SQS and some Redis setups cap message size)
/// and no caller data lands in the jobs table.
#[derive(Debug, Clone, laravel::queue::Queueable)]
pub struct RunAgent {
    /// The tenant of the run, from the caller's `scope`.
    pub tenant_id: TenantId,
    /// The run that `Krusta::dispatch` stored as `pending`.
    pub run_id: RunId,
}

#[laravel::queue::job(name = "krusta.run_agent", tries = 1, timeout = 10.minutes())] // same as RUN_TIMEOUT
impl RunAgent {
    /// Starts the stored run with `RunManager::start_stored(agent, &self.tenant_id,
    /// &self.run_id)` and waits for its segment to end. A run that is missing (for example
    /// a `MemoryStore` in the worker) fails with `not_found`; one that is no longer
    /// `pending` is skipped.
    async fn handle(self, krusta: Inject<Krusta>) -> laravel::Result<()>;
    /// Marks the run `failed` unless it is already terminal (idempotent).
    async fn failed(self, error: &laravel::Error, krusta: Inject<Krusta>) -> laravel::Result<()>;
}
```

- The job name is fixed (`krusta.run_agent`): the default name is the Rust type path, and
  payloads already queued would stop resolving if it moved.
- `start_stored` returns a `StoredRunGuard`; `handle` holds it while it waits. When the
  job's timeout drops `handle`, the guard aborts the run's task and stores the run as
  `failed` (timeout), so no detached task outlives its job. When the segment ends the
  run leaves the worker's in-memory table, so suspended runs do not pile up against
  `max_live_runs`.
- Tries: 1 (a model call is not idempotent). A worker killed abruptly has its job
  reclaimed about a minute later; the reclaimed attempt exceeds the tries, so the job
  fails and `failed` stores the run as failed. On `SIGTERM` the worker waits for
  in-flight jobs.
- What works for a queued run in phase 2: `GET /v1/runs/{id}` (owner-checked) and the
  thread's messages. It is not live in the web process, so `GET /v1/runs` does not list
  it and there is no SSE. After the owner check, `cancel` of a queued run that is still
  `pending` cancels it (the job then skips it), `cancel` of one `running` (on a worker)
  answers `conflict`, and `resume` answers `conflict` (see the changes table). A queued run that suspends (tool approval) stays suspended; resuming it from a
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
/// (`ErrorCode::http_status`: 400, 401, 404, 409, 429, 501, ...). Client errors (4xx)
/// keep their message in the response; server errors keep the Krusta error as their
/// source, which Laravel reports and hides from responses outside debug mode.
pub fn to_laravel_error(error: krusta_core::Error) -> laravel::Error;
```

A `From` impl is not possible: both types are foreign to `krusta-laravel` (Rust's orphan
rule), and Laravel's blanket `From<E: Into<anyhow::Error>>` already covers the type.

### Traces

Laravel Rust exports `tracing` spans over OTLP when its `opentelemetry` feature is on, and
continues an incoming `traceparent`. `RunManager` starts run work with a plain
`tokio::spawn`, so today Krusta's spans would not nest under the request span; the server
change below instruments spawned run tasks with the caller's current span. Exporting Krusta's own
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
layout (`.agents/skills/`), and a Laravel Cloud deploy guide (which sets the worker stop
timeout above twice the job timeout, as Laravel Rust advises). It is the exit gate of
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
  invalid input fails in `dispatch` with nothing queued; a failed push stores the run as
  `failed`; `Krusta::new` without a store fails; a failing and
  a timed-out run are stored as `failed`; `failed` after a terminal run changes nothing.
- Ownership: every thread, message, run and trace route with two Laravel users, and two
  user types with the same id; an empty context is `invalid_input` in `run` and
  `dispatch`; `cancel` of a queued run that is `pending` (cancelled, the job skips it) and
  `running` (`conflict`).
- Tenants: two users in two teams never see each other's threads or runs; a `tenant()`
  that fails `TenantId` is `invalid_input`; a run started from a controller is visible
  through the API in its tenant; after a team switch the next request sees the other
  tenant; `RunAgent` carries the tenant through the queue; `run` and `dispatch` answer
  `unauthorized` for a tenant the server's `TenancyMode` does not serve.

## Changes to other crates and RFCs

Each is additive and lands in its own PR, with its own RFC update, before the
`krusta-laravel` code that needs it:

| Change | Where | Needed by |
|---|---|---|
| `Authenticator::authenticate_parts(&Parts)`, provided, default `authenticate(&parts.headers)`; the server calls it instead of `authenticate` | `krusta-server`, RFC 0006 | Auth bridge (#48) |
| `ServerBuilder::require_store()`: `build` fails without an explicit store | `krusta-server`, RFC 0006 | `Krusta::new` |
| `RunManager::store_pending`, `RunManager::start_stored`, `StoredRunGuard` (types below) | `krusta-server`, RFC 0006 | `dispatch`, `RunAgent` (#50) |
| Behaviour change: `cancel` of a queued run (one with a queued-run record) that is not live in this process: `pending` is cancelled with a conditional write (the job then skips it); `running` answers `conflict`, because a worker owns it (a worker that dies has its job fail, and `failed` stores the run as failed). Other statuses keep today's behaviour (a `suspended` queued run is cancelled and its record deleted). Runs without the record keep today's behaviour (a stored `running` run left by a previous process is cancelled). `resume` of a run that is not live already answers `conflict` after the owner check | `krusta-server`, RFC 0006 | Queued runs (#50) |
| Spawned run tasks instrumented with the current span | `krusta-server` | Traces |
| `RunManager::start` and `RunManager::store_pending` apply the server's `TenancyMode` to the caller, like the authenticator path (`unauthorized` for a tenant the mode does not serve), so `krusta-laravel` needs no access to the mode; needs `TenancyMode` (RFC 0011, step 5) first | `krusta-server`, RFC 0006 | Tenants from `KrustaUser::tenant` |
| The queued-run record, **not** a wire field: the validated request and the caller's full `RequestContext` (`values` included, so the agent sees the same context as with `start`), kept by stores in a store-only record (`RunStore::put_queued_run`, `get_queued_run`, `delete_queued_run`, provided methods answering `unsupported`; each takes the tenant, RFC 0011). Written by `store_pending`, read by `start_stored`, deleted when the run reaches a terminal status | `krusta-core`, `krusta-server`, every store, RFC 0006 | Queued runs (#50) |

```rust
impl RunManager {
    /// Validates `request` like `start`, stores the queued-run record, resolves or creates
    /// the thread with `caller` as its owner (owner checks included), stores a `pending`
    /// run owned by `caller`, and returns the run id. Nothing runs yet. If a step after the
    /// record fails, the record is deleted.
    pub async fn store_pending(
        &self,
        agent: &Arc<dyn AgentRunner>,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> Result<RunId>;

    /// Moves a stored `pending` run to `running` with a conditional write and starts it with
    /// the request and `RequestContext` from its queued-run record.
    /// `Ok(None)` when the run is no longer `pending` (already started or cancelled):
    /// at-least-once queues may deliver a job twice. `not_found` when the run or its record
    /// is missing.
    pub async fn start_stored(
        self: &Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        tenant: &TenantId,
        run_id: &RunId,
    ) -> Result<Option<StoredRunGuard>>;
}

/// A run started with `start_stored`. Dropping it before `wait` returns aborts the run's
/// task and stores the run as `failed` (the write runs on a spawned task, since `Drop`
/// cannot await). The run leaves the in-memory table when its segment ends.
#[must_use]
pub struct StoredRunGuard { /* run id, manager, abort handle */ }

impl StoredRunGuard {
    /// Waits for the segment to end and the run to be stored, and returns the run and its
    /// new messages; fails with the store's error when the run could not be stored.
    pub async fn wait(self) -> Result<RunResult>;
}
```

The conditional write
(`RunStore::transition_run(tenant, id, from: RunStatus, to: &Run) -> Result<bool>`,
provided method answering `unsupported`) also keeps `failed` and a failed push from
overwriting a run that already finished. A second live delivery of the same job is
prevented by Laravel's reservation and heartbeats, not by this write. `store_pending`
writes the queued-run record first, then the run, so a store without `put_queued_run` changes
nothing. `wait` disarms the guard before it returns.

On the `sync` queue (the default in Laravel's `testing` environment) `dispatch()` runs the
job inline and returns the job's own error, so `Krusta::dispatch` returns a failed run's
error; the run is already `failed` and the conditional write leaves it as is.

Run ownership (#283, #315) and `Authenticator` changes land with the `krusta-server` work
already in progress; the rest follows in that order.

## Dependencies

Each needs approval in the PR that adds it (AGENTS.md rule 5).

| Crate | Where | Why |
|---|---|---|
| `laravel-rust` (MIT, `default-features = false`; a database driver only through the driver features) | `krusta-laravel` | The framework we integrate with; nothing else provides its provider, container, routing, DB and queue APIs. |
| `krusta-core`, `krusta-server`, `axum` (and `axum::http`), `tower`, `async-trait`, `serde`, `serde_json` (already in the workspace) | `krusta-laravel` | Forwarding to Krusta's router, the `Authenticator` impl, the job payload. |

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

- Live events for queued runs before phase 6 (Laravel broadcasting is an option).
- Serving the Studio inside the app (under the same prefix, behind the app's auth).
- Where the starter kit lives: a directory in this repository or its own repository.
- MySQL/MariaDB in CI: the store supports them through `Driver`, but CI runs SQLite and
  PostgreSQL only at first.
