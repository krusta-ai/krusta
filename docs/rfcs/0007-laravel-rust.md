# RFC 0007: Laravel Rust integration (`krusta-laravel`)

- Status: Proposed
- Phase: 2
- Issues: #46, #47, #48, #49, #50, #51, #52

## Summary

`krusta-laravel` adds Krusta agents to a [Laravel Rust](https://laravel.com/rust/docs) app
(crate `laravel-rust`, Axum 0.8 + Tokio + SQLx 0.9). It ships a service provider, a route
file that mounts the Krusta HTTP API v1 inside the app's own router, a `Krusta` service that
app code injects with `Inject<Krusta>`, a `Store` on the app's database connection with
migrations that `laravel migrate` runs, and a queued job that runs agents on the app's queue
workers. The Inertia chat components and the starter kit build on these pieces and on the
existing HTTP API; they need no new wire types.

## Motivation

Laravel Rust apps already have routing, a service container, auth, a database, queues and
OpenTelemetry. A Krusta integration should reuse each of them instead of starting a second
HTTP server, a second connection pool or a second worker fleet. The design follows Laravel
Rust's own extension model (see its "Package development" guide): a `ServiceProvider` with
`config`, `register` and `boot`, services resolved lazily from the container, routes
registered by the app in its route files, and migrations embedded in the package.

What Laravel Rust gives us, as of `laravel-rust` 0.2 (beta, MIT, MSRV 1.99):

| Laravel Rust | Used for |
|---|---|
| `ServiceProvider` (`config`, `register`, `boot`), `Registrar`, `Container` | Register services, migrations and jobs; check setup at boot. |
| `#[singleton]`, `Registrar::singleton`, `Inject<T>` | The `Krusta` service, injected in handlers, jobs and commands. |
| `laravel::routing::Router` (`any`, `prefix`, `middleware`, `group`, `{*path}`) | Mount the Krusta API under a prefix chosen by the app. |
| Handlers take any Axum extractor and return any `IntoResponse` | Forward a request to Krusta's `axum::Router` with `tower::ServiceExt::oneshot`. |
| Auth middleware (`Authenticate`, `Authenticate::via::<G>()`), `laravel::auth::user_id` | Who the caller is; Krusta reads the result, it does not authenticate again. |
| `laravel::db` (`AnyConnection`, `Driver`, SQLx re-export), `migrations!` | `LaravelStore` and its tables. |
| `#[derive(Queueable)]`, `#[job]`, `dispatch()` | `RunAgent` job on database, Redis, SQS or Laravel Cloud queues. |
| OpenTelemetry (`opentelemetry` feature), W3C `traceparent` | Krusta's `tracing` spans land in the app's trace. |

## Design (complete types)

### Crate and dependencies

```text
app ──► krusta-laravel ──► krusta-server ──► krusta-core
              │                 ▲
              └── laravel-rust ─┘ (axum 0.8, tower 0.5: same major versions as krusta-server)
```

`krusta-laravel` lives in `crates/krusta-laravel`, behind the `laravel` feature of the
`krusta` facade (AGENTS.md rule 21). It depends on `krusta-core`, `krusta-server`,
`laravel-rust` (`default-features = false`, features `database`), `axum`, `tower`,
`async-trait`, `serde`. It has its own `rust-version = "1.99"`, like `krusta-model-rig` has
its own MSRV; the workspace MSRV job (1.89) does not build it, the stable quality job does.

Cargo features of `krusta-laravel`:

| Feature | Default | Adds |
|---|---|---|
| `store` | yes | `LaravelStore` and the package migrations. |
| `queue` | yes | The `RunAgent` job and `Krusta::dispatch`. |

The app picks the database driver on `laravel-rust` (`database-postgres`,
`database-sqlite`, `database-mysql`); Cargo unifies the features, so `krusta-laravel` never
enables a driver itself.

### Service provider

```rust
/// Registers Krusta in a Laravel Rust app.
///
/// `register` adds the package migrations (feature `store`) and discovers the `RunAgent`
/// job (feature `queue`). `boot` resolves the [`Krusta`] service once, so a missing or
/// failing registration stops the app at startup with a clear error instead of failing on
/// the first request.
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

The provider has no `config` hook: Krusta has nothing to read from `.env` that the app's
own service factory cannot read itself (model API keys, agent settings).

### The `Krusta` service

The app builds its agents in a service factory, where it can read config and resolve other
services. This keeps agent construction in app code, typed, with no stringly registry.

```rust
/// Krusta inside a Laravel Rust app: the configured server, its agents and its store.
///
/// Register one as a singleton in `src/app.rs`; inject it with `Inject<Krusta>`.
///
/// ```ignore
/// app.singleton(async |app| {
///     let store = LaravelStore::default_connection()?;
///     let server = Server::builder()
///         .agent(Arc::new(support_agent(app.config())?))
///         .store(Arc::new(store))
///         .auth(Arc::new(LaravelAuth))
///         .build()?;
///     Ok(Krusta::new(server))
/// });
/// ```
#[derive(Clone)]
pub struct Krusta { /* server: krusta_server::Server, mounted: axum::Router */ }

impl Krusta {
    /// Wraps a configured server.
    pub fn new(server: krusta_server::Server) -> Self;

    /// The wrapped server (its state, run manager and store).
    pub fn server(&self) -> &krusta_server::Server;

    /// The agent with this id. `not_found` when no agent has it.
    pub fn agent(&self, id: &AgentId) -> krusta_core::Result<Arc<dyn AgentRunner>>;

    /// Starts a run in this process and waits for its current segment to end (finished or
    /// suspended). For controllers that answer with the agent's reply.
    pub async fn run(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        context: RequestContext,
    ) -> krusta_core::Result<RunResult>;

    /// Queues a run as a `RunAgent` job on the app's default queue connection and returns
    /// its id at once. Feature `queue`.
    pub async fn dispatch(
        &self,
        agent: &AgentId,
        request: CreateRunRequest,
        context: RequestContext,
    ) -> krusta_core::Result<RunId>;
}
```

`run` and `dispatch` go through `RunManager`, so runs started from app code are stored,
owned by `context` and visible in the API and Studio like runs started over HTTP.

### Routes (issue #48)

The app mounts the API in its own route file, with its own prefix and middleware. Laravel
Rust identifies routes by handler, so the handler is `pub`.

```rust
/// Registers the Krusta HTTP API v1 (`/v1/...`) on `route`.
///
/// ```ignore
/// // src/routes/web.rs
/// route.prefix("/krusta").middleware(Authenticate).group(krusta_laravel::routes);
/// ```
pub fn routes(route: &mut laravel::routing::Router);

/// Forwards one request to Krusta's router. Registered by [`routes`] for
/// `/v1` and `/v1/{*path}` on every method.
pub async fn forward(
    krusta: Inject<Krusta>,
    request: laravel::http::Request,
) -> axum::response::Response;
```

`forward` rewrites the request URI to `/v1/<path>?<query>` (from the matched `{*path}`
parameter, so the app's prefix never reaches Krusta), attaches the caller (next section)
as a request extension, and calls `Krusta`'s router with `oneshot`. Responses, including
SSE streams and the error envelope, pass through unchanged.

Which group to mount in is the app's choice:

- `web` (the starter kit): session cookie, CSRF on writes (`X-XSRF-TOKEN`, which Inertia
  and `@laravel/stream-*` already send), `Authenticate` redirects or answers 401.
- `api`: stateless; protect it with `Authenticate::via::<G>()` and a `RequestGuard`, for
  `krusta-client` and other servers.

Laravel's per-route `Timeout` stops when the handler returns, so SSE streams keep
streaming. Its default 2 MB body limit is above Krusta's request sizes.

### Auth bridge

Laravel authenticates; Krusta trusts the result. `forward` reads the authenticated user
id with `laravel::auth::user_id`, which works without knowing the app's user type (session
guard or any `RequestGuard`), turns it into a string and inserts a `RequestContext` with that `user_id`
as a request extension. Clients cannot set request extensions, so nothing a client sends
can impersonate a user.

```rust
/// Authenticator for a `Server` mounted with [`routes`]: lets in requests that Laravel
/// authenticated, as that user, and rejects the rest with `unauthorized`.
#[derive(Debug, Clone, Copy, Default)]
pub struct LaravelAuth;

#[async_trait]
impl krusta_server::Authenticator for LaravelAuth { /* see below */ }
```

This needs one additive change in `krusta-server` (RFC 0006): today
`Authenticator::authenticate` receives only the headers. We add a provided method that
receives the request parts and defaults to the current behaviour:

```rust
#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(&self, headers: &http::HeaderMap) -> Result<RequestContext>;

    /// Authenticates a request from its parts (headers, extensions, URI).
    /// The default calls `authenticate(&parts.headers)`.
    async fn authenticate_parts(&self, parts: &http::request::Parts) -> Result<RequestContext> {
        self.authenticate(&parts.headers).await
    }
}
```

`LaravelAuth::authenticate_parts` reads the extension; `LaravelAuth::authenticate` (no
extension available) answers `unauthorized`. Existing authenticators keep working. The
server change is its own PR, after the open `krusta-server` audit fixes merge.

Tenants: the user id is the only mapped field in phase 2. Apps that need `tenant_id`
wrap `LaravelAuth` in their own `Authenticator` (open question below).

### Store on the app's database (issue #49)

```rust
/// `Store` on a Laravel Rust database connection (PostgreSQL, MySQL, MariaDB or SQLite),
/// sharing the app's pool. Tables come from the package migrations.
#[derive(Clone)]
pub struct LaravelStore { /* connection: laravel::db::AnyConnection */ }

impl LaravelStore {
    /// On the app's default connection.
    pub fn default_connection() -> krusta_core::Result<Self>;
    /// On the named connection from `src/config/database.rs`.
    pub fn connection(name: &str) -> krusta_core::Result<Self>;
}

impl ThreadStore for LaravelStore { /* ... */ }
impl RunStore for LaravelStore { /* ... */ }
impl Store for LaravelStore {}
```

- Tables `krusta_threads`, `krusta_messages`, `krusta_runs`, `krusta_checkpoints`,
  same columns as `krusta-postgres` and `krusta-sqlite` (JSON payloads as text, timestamps
  as integer milliseconds). Migrations live in `crates/krusta-laravel/database/migrations`,
  are embedded with `laravel::db::migrations!` and added in `register`; `laravel migrate`
  runs them with the app's own, in filename order. Laravel Rust has no "publish" step for
  package migrations, so the app does not copy them.
- SQL is written per `laravel::db::Driver` where dialects differ (upserts, `LIMIT`/keyset
  pagination). Queries use bound parameters only.
- Tests run `krusta_testkit::store::run_all` on SQLite in memory (no service needed), and on
  PostgreSQL when `KRUSTA_TEST_POSTGRES_URL` is set, like `krusta-postgres`.

### Background runs on the app's queues (issue #50)

```rust
/// Queued job that runs one agent run on a Laravel queue worker.
///
/// Carries plain data only (Laravel serializes jobs to JSON); the worker resolves
/// `Krusta` from the container, starts the run with `RunManager` and waits for the
/// segment to end, so messages and the run status land in the store.
#[derive(Debug, Clone, Serialize, Deserialize, laravel::queue::Queueable)]
pub struct RunAgent {
    pub run_id: RunId,
    pub agent_id: AgentId,
    pub request: CreateRunRequest,
    pub context: RequestContext,
}

#[laravel::queue::job]
impl RunAgent {
    async fn handle(self, krusta: Inject<Krusta>) -> laravel::Result<()>;
}
```

- `Krusta::dispatch` picks the `RunId` before dispatching, so the caller can return it
  right away (`202` with the id), and stores a `pending` run first.
- Tries: 1 by default. A model call is not idempotent, so Krusta does not retry a run on
  its own; apps raise `tries` in their own job if they want to.
- Events of a run on a worker are not streamed live to the web process: the event log is
  per process (RFC 0006). Clients poll `GET /v1/runs/{id}` or read the thread. A shared
  event log is phase 6 (#122).
- Krusta's `Queue` trait is **not** implemented on Laravel queues. Laravel's queue `Driver`
  handles are internal to the framework and its workers own reservation and heartbeats,
  so a `Queue` adapter would need either private API or a second jobs table that duplicates
  `krusta-postgres`. Issue #50's acceptance criterion changes from "Queue conformance
  suite passes" to "a dispatched run finishes on a queue worker and is stored", tested with
  the `sync` and `database` (SQLite) connections.

### Errors

Krusta errors and Laravel errors are both foreign types to this crate, so Rust's orphan
rule forbids `impl From<krusta_core::Error> for laravel::Error` here. The crate exposes one
private-by-default conversion and uses it at every boundary (`handle`, `boot`):

```rust
/// Converts a Krusta error to a Laravel error with the matching HTTP status
/// (`not_found` → 404, `invalid_input` → 422, `unauthorized` → 401, `conflict` → 409,
/// `unsupported` → 501, everything else → 500). The message is kept; the source chain is
/// kept as the report.
pub fn to_laravel_error(error: krusta_core::Error) -> laravel::Error;
```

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
the routes under (for example `/krusta`) as the base URL. Components: message list, input, streaming from
`GET /v1/runs/{id}/events` (SSE, resumed with `Last-Event-ID`) and approve/reject buttons
for a suspended run (`POST /v1/runs/{id}/resume`). With the `web` group they send the
session cookie and the `X-XSRF-TOKEN` header through a custom `fetch`; with the `api` group
they send a bearer token. The resume payload for a tool approval is defined by #19 (tool
approval, phase 1); until it lands the components keep that shape in one adapter. They add
no wire types; anything they need that the API lacks goes through RFC 0006.

### Starter kit (issue #52)

A Laravel Rust app (React starter) with `krusta-laravel`, one agent, the chat page, the
store on the app database, a queue worker, `AGENTS.md` and agent skills in the Laravel Rust
layout (`.agents/skills/`), and a Laravel Cloud deploy guide. It is the exit gate of
phase 2.

## Dependencies

Each needs approval in the PR that adds it (AGENTS.md rule 5).

| Crate | Where | Why |
|---|---|---|
| `laravel-rust` (MIT, `default-features = false`, `database`) | `krusta-laravel` | The framework we integrate with; nothing else provides its provider, container, routing, DB and queue APIs. |
| `axum`, `tower`, `async-trait`, `serde` (already in the workspace) | `krusta-laravel` | Forwarding to Krusta's router, the `Authenticator` impl, the job payload. |

`laravel-rust` is pre-1.0 and says minor releases may break APIs; `krusta-laravel` pins
`0.2` and follows its upgrade guide. `cargo deny` runs on its dependency tree in the PR
that adds it.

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
- **Implement `Queue` on Laravel queues.** Rejected for now (see issue #50 above).
- **Laravel durable workflows (`#[workflow]`) for suspended runs.** Not now: Krusta runs
  already suspend and resume through `RunManager` and the store. Mapping a Krusta
  suspension onto a Laravel workflow wait is a candidate for phase 4.

## Open questions

- `tenant_id` from Laravel (team, organization): a hook on `LaravelAuth` or left to apps.
- Live events for runs on queue workers before phase 6: Laravel broadcasting (Reverb) is
  an option, as an optional feature.
- Serving the Studio inside the app (under the same prefix, behind the app's auth).
- Where the starter kit lives: a directory in this repository or its own repository.
- MySQL/MariaDB in CI: the store supports them through `Driver`, but CI runs SQLite and
  PostgreSQL only at first.
