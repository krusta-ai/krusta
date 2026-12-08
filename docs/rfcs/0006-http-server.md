# RFC 0006: HTTP server v1 (`krusta-server`)

- Status: Accepted
- Phase: 1
- Issues: #31, #32, #33, #34, #35, #36, #18, #531, #547, #552, #447

## Summary

`krusta-server` serves agents over the HTTP API v1 described in `spec/openapi/v1.yaml`:
JSON routes for agents, runs, threads and traces, Server-Sent Events for run streams with
resume by sequence number, bearer-token authentication, user middleware (Tower layers),
custom routes next to the API, and room for the embedded Studio. Clients in Rust
(`krusta-client`) and TypeScript (`@krusta/client`) are generated from the same spec.

## Motivation

Phase 1 needs one way to put agents behind HTTP that the CLI (`krusta dev`), the Studio,
Krusta Cloud and user apps all share. The server must not depend on the agent runtime, so
both can evolve (and be tested) independently, and every byte it sends must be a wire type
from `krusta-core`, so non-Rust clients can rely on the schemas.

## Design

### Layering

```text
krusta (facade) ──► krusta-server ──► krusta-core  ◄── krusta-agent
                         │                 ▲
                         └── axum, tower ──┘  AgentRunner, Store, wire types
```

`krusta-server` depends only on `krusta-core`. It serves anything that implements
`krusta_core::runner::AgentRunner` (in `krusta-core` so the agent crate can implement it
without depending on the server):

```rust
#[async_trait]
pub trait AgentRunner: Send + Sync {
    fn id(&self) -> &AgentId;
    fn description(&self) -> Option<&str> { None }
    fn tools(&self) -> Vec<ToolSpec>;
    /// Events without seq; ends with exactly one RunFinished (or Suspended).
    /// Errors during the run become RunFinished { status: failed }.
    /// Dropping the stream cancels the run.
    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>>;
    /// Default: unsupported.
    async fn resume(&self, run_id: &RunId, payload: Value, context: RequestContext)
        -> Result<BoxStream<'static, RunEvent>>;
    // Studio API (RFC 0018), all provided (defaults in the comments):
    /// Model, tool sources, processors, context schema, allowed settings. Default: empty.
    fn details(&self) -> RunnerDetails { RunnerDetails::default() }
    /// A run that calls one tool through the agent's call check. Default: unsupported.
    async fn start_tool(&self, input: RunInput, tool: ToolName, arguments: Value)
        -> Result<BoxStream<'static, RunEvent>>;
    /// Default: `invalid_input` for a non-empty map.
    fn accept_context(&self, values: &Map<String, Value>) -> Result<()>;
    /// Default: `invalid_input` for non-empty settings.
    fn accept_settings(&self, settings: &RunSettings) -> Result<()>;
}

#[non_exhaustive]
pub struct RequestContext { /// Who calls, in which tenant and project, with which roles
                            /// (RFC 0011). Filled by the `Authenticator`.
                            pub caller: Caller,
                            pub values: Map<String, Value>,
                            /// Values the client sent and the agent accepted (RFC 0018);
                            /// never mixed into `values`. Serialized with queued runs.
                            pub client_values: Map<String, Value>,   // client_values_as::<T>()
                            /// Typed values (one per type, shared in an `Arc`); not
                            /// serialized, so a queued run read back from a store has none.
                            #[serde(skip)] pub extensions: Extensions }
impl RequestContext {
    /// A user in the local scope: `Caller::new(Some(Principal::User { user_id }),
    /// Scope::local())`.
    pub fn for_user(user_id: UserId) -> Self;
}
#[non_exhaustive]
pub struct RunInput { pub run_id: RunId, pub thread_id: Option<ThreadId>,
                      pub resource_id: Option<ResourceId>, pub messages: Vec<Message>,
                      pub context: RequestContext,
                      /// Model and sampling the client chose, accepted by the agent (RFC 0018);
                      /// set with `RunInput::with_settings`.
                      pub settings: RunSettings }
```

`Extensions` (#349) is `Debug + Clone + Default` and holds at most one value per type, in an
`Arc`. Two maps are equal when they hold the same types with the same shared values (clones
are equal). `RequestContext` is not a wire type, so the HTTP API, `spec/schemas/` and the
wire format do not change. It replaced its `user_id` and `tenant_id` strings with `caller`
(RFC 0011). A context stored by an earlier release (a queued run) with only a `user_id`
reads as that user in the `default` tenant. One that names a tenant fails with `backend`
until the backend migration of RFC 0011 (order of work, step 4) converts it; one whose
`user_id` is not a valid `UserId` fails with `backend` and is a migration error the
operator sees. Nothing runs under the wrong caller.

`RunEvent` gains an additive variant, `Message { message: Message }`, sent once per
completed assistant or tool-results message. The non-streaming response (`RunResult`) is
built from these events.

`RunEvent::Usage { usage }` (additive) is sent once after each model call with that call's
tokens. When a runner sends them, the server sums them for the run's `usage`, so a
cancelled or failed run keeps the usage of the calls that finished, and the `usage` of
`RunFinished` is informational. A runner that sends none reports its usage only in
`RunFinished`.

`RunEvent::TraceStarted { trace_id, root_span_id }` (additive, RFC 0017) names the trace
and root `invoke_agent` span of the run's current segment. A runner whose agent has a
trace exporter sends it right after `RunStarted`, and first in the stream of a run resumed
after approval, before any other event of that stream: the resumed segment has a new root
span, in a new trace unless an RFC 0014 trace parent applies (RFC 0004). The server copies both ids to
`Run.trace_id` and `Run.root_span_id` when the event arrives, as it sums `Usage`, so the
stored run names its latest segment and feedback can name the run's root span. A runner
that sends none leaves both absent. Older clients read it as `unknown` and skip it.

**Who persists messages:** the runner. When `thread_id` is set, the `AgentRunner` (through
its memory, RFC 0004 in progress) appends the input messages and every `RunEvent::Message`
to the thread. The server never writes messages; it stores the `Run` record and the event
log. The server creates the thread (empty) before starting the run when it does not exist.

**Buggy runners:** if a stream ends without `RunFinished` or `Suspended`, or the task
panics, the `RunManager` appends `RunFinished { status: failed, error: internal }` itself.

**Input:** `InputMessage` accepts only the `user` role and at least one part, and only
`text` and `image` parts (tool calls, tool results and reasoning are model or runtime output); `system`,
`assistant` and `tool` input would let callers inject instructions or fake tool results.
`CreateRunRequest.messages` must not be empty. Both answer `invalid_input`.

### Wire types (`krusta_core::api`)

Request and response bodies are wire types in `krusta-core` (AGENTS.md rule 17), exported
to `spec/schemas/` and referenced by the OpenAPI document instead of inline schemas:
`HealthResponse`, `AgentInfo`, `InputMessage`, `CreateRunRequest`, `RunResult`,
`ResumeRunRequest`, `RunInfo`, `Suspension`, `TraceSummary`, `TraceDetail`, and for the
Studio API (RFC 0018) `ToolRunRequest`, `ToolSource`, `McpTransport`, `ProcessorInfo`,
`ProcessorKind`, `SettingsInfo`, `SamplingAccess` and `RunSettings`. Lists use the existing
`Page<T>` shape.

### Public API of `krusta-server`

```rust
/// A configured server. Cheap to clone (Arc inside).
#[derive(Clone)]
pub struct Server { /* state, router */ }

impl Server {
    pub fn builder() -> ServerBuilder;
    /// The full Axum router: API under /v1, custom routes, user layers.
    pub fn router(&self) -> axum::Router;
    /// Binds and serves until SIGINT/SIGTERM, then drains in-flight requests.
    pub async fn serve(self, addr: impl tokio::net::ToSocketAddrs) -> Result<()>;
    /// Same, with a caller-provided shutdown signal.
    pub async fn serve_with_shutdown(self, addr: impl ToSocketAddrs,
        signal: impl Future<Output = ()> + Send + 'static) -> Result<()>;
    /// Reads KRUSTA_ADDR (default 127.0.0.1:4111), for `krusta dev` and containers.
    pub async fn serve_from_env(self) -> Result<()>;
    /// Shared state, also what custom route handlers receive.
    pub fn state(&self) -> &ServerState;
}

pub struct ServerBuilder { /* … */ }
impl ServerBuilder {
    pub fn agent(self, agent: Arc<dyn AgentRunner>) -> Self;   // duplicate id: build() fails with conflict
    pub fn store(self, store: Arc<dyn Store>) -> Self;          // default: MemoryStore
    /// build() fails with invalid_input unless `store` was called (no MemoryStore fallback).
    pub fn require_store(self) -> Self;
    /// Durable or in-memory trace storage (RFC 0013). Default: none (501 unsupported).
    pub fn trace_store(self, traces: Arc<dyn TraceStore>) -> Self;
    /// Deletes traces older than the policy in a background task (RFC 0013, Retention).
    pub fn trace_retention(self, policy: RetentionPolicy) -> Self;
    /// Timeout of each trace store call made by a route. Default: 10 seconds.
    pub fn trace_query_timeout(self, timeout: Duration) -> Self;
    pub fn auth(self, auth: Arc<dyn Authenticator>) -> Self;    // default: none (open API)
    /// How callers map to tenants (see Ownership). Default: `TenancyMode::Single`.
    pub fn tenancy(self, mode: TenancyMode) -> Self;
    pub fn streams(self, config: StreamConfig) -> Self;
    pub fn cors(self, cors: CorsConfig) -> Self;
    /// Whether `GET /v1/agents` adds model, tool sources and settings (RFC 0018).
    /// Default: `AgentDetails::Hidden`.
    pub fn agent_details(self, mode: AgentDetails) -> Self;
    /// Whether `POST /v1/agents/{agent_id}/tools/{tool_name}/runs` is served (RFC 0018).
    /// Default: `ToolRuns::Disabled`.
    pub fn tool_runs(self, mode: ToolRuns) -> Self;
    /// Custom routes with access to ServerState; behind auth, outside /v1.
    pub fn routes(self, router: axum::Router<ServerState>) -> Self;
    /// Routes merged as-is, public (no auth), for example the Studio's static assets.
    pub fn merge(self, router: axum::Router) -> Self;
    /// Any Tower layer, applied to every route (outermost first in call order).
    pub fn layer<L>(self, layer: L) -> Self where L: Layer<Route> + Clone + Send + Sync + 'static, …;
    pub fn build(self) -> Result<Server>;
}

/// State shared by every handler, also exposed to custom routes.
#[derive(Clone)]
pub struct ServerState { /* Arc inside */ }
impl ServerState {
    pub fn agent(&self, id: &AgentId) -> Option<Arc<dyn AgentRunner>>;
    pub fn agents(&self) -> impl Iterator<Item = &Arc<dyn AgentRunner>>;
    /// The store, not bound to a tenant: for operators and migrations. Routes use `scoped`.
    pub fn store(&self) -> &Arc<dyn Store>;
    /// The store bound to `caller.scope.tenant_id` (RFC 0011 `Scoped`): what the `/v1`
    /// routes and custom routes use.
    pub fn scoped(&self, caller: &Caller) -> Scoped<'_, dyn Store>;
    /// An `Arc`, so a handler can move a clone into a spawned task.
    pub fn runs(&self) -> &Arc<RunManager>;
    /// The trace store given to `ServerBuilder::trace_store`, if any. Every read takes
    /// the caller's tenant (`caller.scope.tenant_id`); `prune` crosses tenants and is for
    /// the retention task only, never for a route.
    pub fn trace_store(&self) -> Option<&Arc<dyn TraceStore>>;
}

/// Request context extractor for custom routes (the authenticated request). Named
/// `CallerContext` so it does not clash with `krusta_core::principal::Caller`, which it
/// holds in `.0.caller`.
pub struct CallerContext(pub RequestContext);
```

### Runs and streams (issue #18)

`RunManager` owns live runs. Creating a run stores a `pending` `Run`, calls
`AgentRunner::start`, moves the run to `running` and spawns a task that drains the stream:
each event gets the next `seq` (0, 1, 2 … without gaps) and is appended to the run's
in-memory `EventLog` and broadcast to subscribers. `Suspended` and `RunFinished` update and
persist the run. Runs are **detached from the HTTP connection**: a client that disconnects
reconnects with `GET /v1/runs/{id}/events` and `Last-Event-ID: <seq>` and receives exactly
`seq + 1 ..`. `POST /cancel` stops the task, which drops the agent stream (cancelling it)
and appends `RunFinished { status: cancelled }`.

```rust
pub struct StreamConfig {
    /// Max events kept per run; older ones are dropped and resuming before them is a conflict.
    pub max_events_per_run: usize,          // default 10_000
    /// How long a finished run's events stay available for resume.
    pub retain_finished_for: Duration,      // default 5 minutes
    /// SSE keep-alive comment interval.
    pub keep_alive: Duration,               // default 15 s
    /// Max runs whose logs are kept at once (running, suspended, or finished within
    /// `retain_finished_for`); starting one more answers `429 rate_limited`.
    pub max_live_runs: usize,               // default 10_000
}
```

`StreamConfig` is `#[non_exhaustive]` with a setter per field
(`StreamConfig::default().max_live_runs(100)`). `max_events_per_run`, `max_live_runs` and
`keep_alive` must not be zero: `ServerBuilder::build` fails with `invalid_input`. The
`max_live_runs` bound is approximate under concurrent starts, and a suspended run keeps
its slot until it is resumed to completion or cancelled.

SSE frames: `id: <seq>`, `event: <type>`, `data: <EventEnvelope JSON>`. The stream ends after
`run_finished` (or `suspended`). `seq` never restarts: a resumed run continues with the next
number in the same log. A suspended run's log is kept until the run finishes (bounded by
`max_events_per_run`); `retain_finished_for` starts at the terminal event. A `Last-Event-ID` older than the retained window answers
`409 conflict` instead of a stream with a gap. Starting and resuming run in their own
Tokio task, so a client that disconnects mid-request never leaves a run half-started.
Unknown paths under `/v1` answer `404` without authentication; this reveals only which
routes exist, which the public spec already does. The log is per process until Phase 4,
when RFC 0012 moves it into `RunStore` and any instance resumes any run (see "Run
execution" below); pub/sub (#122, phase 6) only speeds up live delivery between servers.

`GET /v1/runs?status=&agent_id=&limit=&cursor=` lists the runs this process keeps in memory
(running, suspended, and finished within `retain_finished_for`), newest first, as
`Page<RunInfo>`. `RunInfo { run, suspension? }` carries the `reason` and `payload` of a
suspended run, so a client can show pending approvals without replaying each event log;
it is absent while a resume or cancel is in progress. The cursor names the last run of the
previous page (`<created_at ms>:<run id>`), so runs that start or change between two
pages do not shift the next one.

A run belongs to the caller that started it; see [Ownership](#ownership).

#### Stored runs (RFC 0007)

A queue worker starts runs that a web process stored earlier:

```rust
impl RunManager {
    /// Validates like `start`, stores the queued-run record (`QueuedRun`: the request and
    /// the caller's `RequestContext` without its typed `extensions`, which are not
    /// serialized: the worker rebuilds any it needs), resolves or creates the thread (owner checks
    /// included) and stores a `pending` run owned by the caller. Nothing runs.
    pub async fn store_pending(&self, agent: &Arc<dyn AgentRunner>, request: CreateRunRequest,
        caller: RequestContext) -> Result<RunId>;
    /// `pending -> running` with `RunStore::transition_run`, then starts the agent with the
    /// record's request and context. `Ok(None)` when the run is no longer `pending`.
    /// Runs live in a tenant (ids are unique per tenant), so a stored run is named by both.
    pub async fn start_stored(self: &Arc<Self>, agent: Arc<dyn AgentRunner>,
        tenant: &TenantId, run_id: &RunId) -> Result<Option<StoredRunGuard>>;
}

#[must_use]
pub struct StoredRunGuard { /* ... */ }
impl StoredRunGuard {
    pub fn run_id(&self) -> RunId;
    /// Waits for the segment to end and the run to be stored; fails with the store's error
    /// when the run could not be stored.
    pub async fn wait(self) -> Result<RunResult>;
}
```

- The record is written first, so a store without queued runs answers `unsupported`
  before anything (thread or run) is written; if a later step fails, the record is
  deleted again.
- `start_stored` fails with `not_found` when the run or its record is missing,
  `invalid_input` when the run is for another agent, and `rate_limited` (the run stays
  `pending`) when `max_live_runs` is reached. An agent that fails to start leaves the run
  `failed` (conditional write: a cancelled run stays cancelled) and its record deleted.
- Dropping the guard before `wait` returns aborts the run's task, stores the run as
  `failed` with a `timeout` error (or, if its segment had already ended, as it ended) and
  removes it from the table; the write runs on a spawned task, since `Drop` cannot await.
- A started stored run is live in the worker while its segment runs (cancel works there as
  for any live run) and leaves the table when the segment ends, so suspended runs do not
  hold `max_live_runs` slots. `resume` of such a run answers `conflict`, also while it is
  still in the table. Its record is deleted when the run is stored with a terminal
  status.
- `cancel` of a run that is not live in this process (after the owner check): a queued run
  (one with a queued-run record) that is `pending` or `suspended` is cancelled with
  `RunStore::transition_run` from that status and its record deleted, so a `pending` one
  is then skipped by `start_stored`; one that is `running` answers `409 conflict`, because a
  worker owns it, and so does one whose status changed during the cancel. A run without
  the record (left by a previous process) is cancelled from any non-terminal status, as
  before, with a conditional write where the store has one, so a queued run that finished
  meanwhile is never overwritten.

#### Run execution (RFC 0012)

RFC 0012 journals every effect of a run (model calls, tool calls, waits) so a run resumes
on any worker without repeating a finished effect. What changes for the server:

- **Durable events** (Phase 4). The event log is written through `RunStore`
  (`append_events`, `list_events(tenant, run, after)`) instead of the in-memory
  `EventLog`, so any server resumes any run's stream with `Last-Event-ID`, and several
  clients follow the same run. Resume across instances then no longer depends on
  pub/sub (#122), which only speeds up live delivery between servers. `seq` keeps its
  meaning: the event's number, without gaps. `max_events_per_run`, `retain_finished_for`
  and the `409 conflict` for a `Last-Event-ID` before the retained window keep their
  meaning for the stored log. From Phase 4 no suspended run holds a `max_live_runs` slot,
  approval waits included (RFC 0012, "Durable waits"); until then the slot rule above
  applies.
- **New events**, additive `RunEvent` variants:
  - `StepStarted { step_seq, kind }` before the events an effect produces, so a client
    knows which deltas and tool events belong to which journal step. `step_seq` is the
    journal's number; the envelope's `seq` stays the event's number. `kind` is
    `model_call`, `tool_call` or `wait`.
  - `StepRetracted { step_seq }` when a step is attempted again after a crash: the
    client drops what it showed since the matching `StepStarted`.
  - `AgentVersionChanged { from, to }` when a run resumes on another agent version.
  Older clients read them as `unknown` events and skip them.
- **Disconnect is not cancel.** As today, closing the stream only detaches the client.
  Only `POST /v1/runs/{id}/cancel` (or dropping a `StoredRunGuard`, above) cancels;
  cancelling aborts the provider request, so generation stops being billed, and from
  Phase 4 the effect in flight is journaled as `cancelled` by a spawned task (rule 33).
- **New `Run` fields**, optional on the wire: `agent_version` (the `AgentVersion` that
  started the run), `usage_through_seq` (the highest journal `seq` up to which every step
  is finished and counted in `Run.usage`, which the engine then writes with
  `finish_step`) and `pause` (the `RunPause` of a paused run).
- **Pauses.** A run paused by the engine has status `suspended`, holds no
  `max_live_runs` slot like every suspended run from Phase 4, and its `Suspension` has the
  pause's `type` as `reason` and the `RunPause` as `payload`. `Suspension.reason` then
  selects the type of the resume payload, and its rustdoc says so.
  `POST /v1/runs/{id}/resume` takes, per reason:

  | `reason` | Resume payload | Notes |
  |---|---|---|
  | `tool_approval` | `ToolApprovalResponse` (RFC 0004) | Unchanged; entries may carry edited `arguments` (Phase 4; `unsupported` before, RFC 0004) |
  | `rate_limited` | None | `409 conflict`: the run wakes up by itself at `until` |
  | `budget_exceeded` | `{ budget, note }`, as RFC 0010 `RaiseBudget` | A raise that breaks RFC 0010's rules is `invalid_input`; needs the permission to approve; or cancel; may fail with `budget_exceeded` after a timeout |
  | `uncertain_effect` | `UncertainEffectResolution` | Needs the permission to approve tool calls (RFC 0011 `Action::Approve`); written to the audit log |

  A payload that does not parse as the type of the run's `reason` is `invalid_input` and
  leaves the run suspended. Until the engine of Phase 4, no run pauses this way, so only
  `tool_approval` resumes exist.
- **Blob references in client input.** A request whose messages contain a blob reference
  (`MediaSource::Blob`) or a media source this version does not know
  (`MediaSource::Unknown`) is `invalid_input`, from the PR that adds the variants: in 0.1
  only the server writes references, so a client can never point a run at a blob it does
  not own. An upload route that hands out references owned by a thread can come later.

### Ownership

Everything a caller creates through the API belongs to that caller, in the caller's
tenant. Reading another caller's data answers as for an unknown id (`404`, or an empty
listing), so reads never reveal that someone else's data exists. Data of another tenant
is never read at all.

```rust
// krusta_core::principal (RFC 0011; `owner` and `owns` are added here and go into RFC
// 0011 with their code)
pub enum Principal { User { user_id }, ServiceAccount { service_account_id },
                     Agent { agent_id, run_id, on_behalf_of: Box<Principal> }, Unknown }
pub struct Caller { pub principal: Option<Principal>, pub scope: Scope,
                   pub roles: Vec<ProjectRole> }
impl Caller {
    /// The owner of what the caller creates: `principal.subject()`, so what an agent
    /// creates belongs to the user or service account it acts for. None without a
    /// principal (authentication off).
    pub fn owner(&self) -> Option<Principal>;
    /// Whether the caller owns a record of `tenant` owned by `owner`: the caller's tenant
    /// and the same subject. A caller without a principal owns only what has no owner; a
    /// principal whose subject is `Unknown` owns nothing.
    pub fn owns(&self, tenant: &TenantId, owner: Option<&Principal>) -> bool;
}
// Wire fields (v1 is unpublished, so the shape change from the earlier untagged
// `{user_id, tenant_id}` object is allowed; see RFC 0001):
pub struct Run    { /* ... */ pub tenant_id: TenantId, pub owner: Option<Principal> }
pub struct Thread { /* ... */ pub tenant_id: TenantId, pub owner: Option<Principal> }
```

Stored owners of earlier releases still read: `{user_id}` reads as `Principal::User`, and
a `user_id` that is not a valid `UserId` fails with `backend`. The backend migration that
adds the tenant column (RFC 0011, order of work, step 4) moves a record whose earlier
owner names a tenant to that tenant and converts the owner as RFC 0011 describes; until
then such an owner fails to read with `backend`, never silently in `default`.

- **Tenants (RFC 0011):** every stored record carries its `tenant_id`, and every storage
  key starts with it. Ids are unique per tenant: the same thread id in two tenants names
  two unrelated threads. The `/v1` routes reach the store through
  `ServerState::scoped(&caller)`, a handle bound to `caller.scope.tenant_id`, so no route
  can name another tenant; a write through it whose record carries another tenant fails
  with `internal`. `ServerState::store()` is not bound to a tenant and stays for
  operators and migrations.
- **Tenancy mode:** `TenancyMode::Single` (the default) puts every caller in
  `TenantId::local()` (`default`) and rejects with `unauthorized` a caller whose
  authenticator set another tenant. `TenancyMode::Multi` takes the tenant from the
  authenticator and rejects with `unauthorized` a caller left in `default`, unless
  authentication is off. The routes are the same in both modes: the tenant comes from the
  credential, never from the URL or the body.
- **Runs:** the server records `caller.owner()` and the caller's tenant in the run when it
  creates it. Only the owner lists, reads, streams, resumes or cancels it, live or read
  back from the store.
- **Threads:** the server records the owner and the tenant when it creates the thread
  (on the first run that names it). `GET`/`DELETE /v1/threads/{id}` and
  `GET /v1/threads/{id}/messages` answer as for an unknown thread to anyone else (`DELETE`
  stays `204` and deletes nothing). A run that names another caller's thread is `404`;
  this check comes before the resource-mismatch `conflict`, which is only for the caller's
  own threads. `ThreadStore` backends store and
  return `owner` unchanged (conformance suite); SQL backends add a nullable `owner` column
  in a new migration, and `tenant_id` as the first column of every key (RFC 0011,
  "Storage traits").
- **Resources:** a resource id is scoped by its owner: two callers may use the same
  resource id, and each one only ever sees and runs in its own threads of it. Nothing
  claims a resource, so using a resource id never depends on what another caller did with
  the same id. A run that names a resource needs no check beyond the owner check of the
  thread it names, if any. `GET /v1/threads?resource_id=` lists only the caller's threads
  of that resource. Until stores filter by owner (`ThreadFilter.owner`, below), the
  listing leaves out other callers' threads and fills the page as for traces ("Listing
  pages", below). Data kept per resource outside a
  thread (tool data, future working memory or semantic recall) is keyed by the owner and
  the resource together; `ToolContext` carries both (`resource_id` and the run's
  `RequestContext`). The storage keys follow the same rule: a stored `Resource` is keyed
  by `(tenant, owner, resource)`, the owner being `PrincipalKey` (`user:<id>` or
  `service_account:<id>`, never an agent), and the thread listing filters by owner in the
  store (`ThreadFilter.owner`).
- **Taken ids:** thread ids are unique per tenant, so creating a thread under an id that
  another caller of the same tenant already uses answers `404`; ids in other tenants
  never collide. Applications use generated thread ids
  (`ThreadId::generate`). Resource ids are not taken this way (see Resources).
- **Traces:** spans carry `krusta.tenant.id` (and `krusta.project.id` when set; the
  store keeps it as a column for a later project filter). Every trace read goes through
  `TraceStore` (RFC 0013) with the caller's
  tenant, so a trace of another tenant answers as unknown (`404`, or left out of a
  listing) without being read. Inside the tenant, a trace is visible only to a caller
  that owns every run named by a `krusta.run.id` attribute in its spans; a run that
  cannot be read back counts as not owned. The listing takes those runs from
  `TraceSummary.run_ids` when `run_ids_complete` is `true`, and otherwise reads the trace
  (`get_trace`), refusing it when the read is `truncated`. `GET /v1/traces/{trace_id}`
  checks the spans it read and answers a `truncated` detail as unknown (`404`), so runs
  beyond the 10 000th span are never left unchecked. A trace that names no run is
  visible only to callers without a principal. `TraceSummary.run_id` stays the root
  span's run. The listing leaves out the traces the caller may not see and fills the
  page ("Listing pages", below). Span queries and
  aggregations (`POST /v1/spans/query`, `POST /v1/traces/aggregate`) need a tenant-level
  `ProjectRole::Owner` when authentication is on (RFC 0013, HTTP routes).
- **Listing pages:** a listing that leaves out items the caller may not see
  (`GET /v1/traces`, `POST /v1/traces/query`, `GET /v1/threads?resource_id=`) keeps
  reading store pages until it holds `limit` visible items or the store has no more, and
  returns `next_cursor` only when it continues right after the last item returned, so a
  cursor never refers to an item the caller was not given and a page is short only when
  it is the last one (the page after a full one can be empty). The first store page it
  reads holds `limit` items, later ones 100 (or `limit` if larger), so a caller who sees
  every item costs one read. Store cursors stay opaque: when a store page holds more
  visible items than the listing needs, the listing reads the same position again with a
  smaller `limit`, so the store's own cursor ends on the last item returned. That relies
  on a store rule written on `Page::next_cursor`: a store's cursor continues right after
  the last item it returns, never after one it read but left out (a row deleted between
  two reads), unless the page is empty. The whole listing runs under a timeout (the trace
  query timeout for traces, 10 seconds for threads) and answers `timeout` past it, never
  a partial page with a cursor.
- **Callers without a principal** (authentication off) see only what has no owner in
  their tenant, and share it with each other. With an authenticator set, a context
  without a principal is answered `401 unauthorized`, so an authenticator that forgets the
  principal fails loudly instead of sharing the ownerless data.
- Data stored before owners were recorded has no owner, so callers with a principal never
  see it (fail closed). Backfilling `owner` is an operator task.
- Ownership is enforced by the `/v1` routes and `RunManager` only. Custom routes and
  application code use `ServerState::scoped(&caller)` (or, for operators,
  `ServerState::store()`), check `Caller::owns` and set `Thread.owner` themselves; until
  stores filter by owner, code that lists a resource's threads keeps paging past other
  callers' threads. A thread recreated without an owner (for example by memory after the
  thread was deleted mid-run) is hidden from callers with a principal.

### Authentication and middleware (issue #34)

```rust
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// Ok(context) to let the request in; Err(unauthorized) to answer 401. The context's
    /// `caller` (principal, tenant, project, roles) comes from the credential (a token
    /// claim, an API key, an extension set by trusted code), never from a request body or
    /// a header the client chooses.
    async fn authenticate(&self, headers: &http::HeaderMap) -> Result<RequestContext>;
    /// What the server calls. Provided: `self.authenticate(&parts.headers)`. Override it
    /// to read the method, URI or request extensions, which clients cannot set (the
    /// Laravel auth bridge of RFC 0007 trusts an extension set by Laravel's middleware).
    async fn authenticate_parts(&self, parts: &http::request::Parts) -> Result<RequestContext> {
        self.authenticate(&parts.headers).await
    }
}

/// Static bearer tokens. Compares SHA-256 digests in constant time (hand-written XOR fold,
/// no extra crate), so neither the token content nor its length leaks through timing.
/// With several tokens, every digest is compared without stopping early, so timing does
/// not reveal which one matched.
pub struct SimpleAuth { /* digests and user ids */ }
impl SimpleAuth {
    pub fn new() -> Self;
    /// Accepts `token`, as user `user_id` in the `default` tenant. Empty tokens and user
    /// ids that are not a valid `UserId` are rejected (invalid_input).
    pub fn token(self, token: impl Into<String>, user_id: impl Into<String>) -> Result<Self>;
    /// Reads KRUSTA_API_KEY (one token, user "default"); Ok(None) when unset.
    pub fn from_env() -> Result<Option<Self>>;
}

pub struct CorsConfig { pub allowed_origins: Vec<HeaderValue> }  // default: none (same origin)
```

Rules: `/v1/health` and `merge`d routes are public; everything else under `/v1` and every
`routes` route needs auth when an authenticator is set. Failures answer
`401 {"error": {"code": "unauthorized", ...}}` with `WWW-Authenticate: Bearer`. Without an
authenticator the API is open, and `serve*` logs a warning when it binds a non-loopback
address. Each caller sees only what it owns (see [Ownership](#ownership)). Sharing data between
callers (roles, tenant-wide access) is phase 6 (#138).

### Errors

Every error is `{"error": ErrorBody}` with the status from `ErrorCode::http_status`.
Axum rejections (bad JSON, bad path id) are mapped to `invalid_input`; unknown paths under
`/v1` to `route_not_found` (also HTTP 404). `not_found` always means that the route exists
and the resource it names does not, so a client can read it as absence (`Ok(None)`), while
`route_not_found` means the URL is wrong (for example a base URL that already ends in
`/v1`) and stays an error. Clients older than `route_not_found` read it as `unknown`, which
is also an error. For `internal`, `backend`, `model` and `tool` errors the message is
logged and the response carries only the code and a generic message, so connection
strings, provider responses and URLs never leak. `RunFinished.error` in the event stream
follows the same rule.

### Traces

Trace storage and queries are specified in RFC 0013: the `TraceStore` trait,
`MemoryTraceStore` (bounded, for `krusta dev` and the Studio, replacing the earlier
`MemoryTraces`), the SQLite and Postgres implementations, and the routes
`GET /v1/traces` (with filters), `POST /v1/traces/query`, `GET /v1/traces/{trace_id}`,
`POST /v1/spans/query` and `POST /v1/traces/aggregate`. The earlier `TraceQuery` trait,
which took no tenant, is removed.

### Studio API (issue #447)

RFC 0018 (Proposed, PR #729) extends this RFC, additively on the wire; the details are
there:

- `AgentRunner` gains four provided methods (see Layering), so existing runners compile
  unchanged.
- `CreateRunRequest` gains optional `context` (client values) and `settings` (model and
  sampling). The server caps `context` at 64 KiB and calls `accept_context` and
  `accept_settings` when it stores the pending run and again when the run starts; a
  failure when a stored run starts fails the run, as an agent that fails to start does.
- `POST /v1/agents/{agent_id}/tools/{tool_name}/runs` (body `ToolRunRequest`) is a run
  route like `POST /v1/agents/{agent_id}/runs`: same response shapes, stream, ownership,
  slots and cancel, with `RunTarget::Tool { agent_id, tool_name }`. Before storing
  anything it answers `not_found` for a tool not in `AgentRunner::tools()` and
  `invalid_input` for an input that is not an object or `null`. `RunManager::start_tool`
  starts it directly; tool runs are never queued (`QueuedRun` still holds a
  `CreateRunRequest`), so a dying process fails them. The run emits one `tool` message, so
  `RunResult.messages` holds the output; no message is saved to the thread. Served only
  after `ServerBuilder::tool_runs(ToolRuns::Enabled)`; otherwise `route_not_found`.
- The `agent_id` filter of `GET /v1/runs` matches tool runs of that agent too.
- `GET /v1/agents` adds the runner's details only with
  `ServerBuilder::agent_details(AgentDetails::Shown)`.

### Studio and custom routes (issue #35)

The Studio is a separate crate (`krusta-studio`) exposing `router() -> axum::Router` that
serves `/studio/*`. Apps mount it with `.merge(krusta_studio::router())`; the facade does it
automatically in dev mode. The server sets no fallback at the root, so the Studio router may.

Order: `/v1` API, then `routes` (authenticated), then `merge` (public). A custom route that
collides with an API route panics at `build()` time in Axum; `build()` checks it first and
returns `conflict`.

### Clients (issue #36)

- Rust: `krusta-client`, a thin `reqwest` client written by hand over the `krusta_core::api`
  types (the types are the generated part: they are the schema source), plus an SSE stream
  that reconnects with `Last-Event-ID`.
- TypeScript: `clients/ts` (`@krusta/client`), types generated with `openapi-typescript`,
  calls through `openapi-fetch`, and a hand-written SSE helper with resume. CI checks the
  generated file is current.

Both run an end-to-end test against a local server.

## Dependencies

All already in the workspace or the standard Rust HTTP stack; each needs approval in the
PR that adds it (AGENTS.md rule 5):

| Crate | Where | Why not std or an existing dependency |
|---|---|---|
| `axum` (already a workspace test dependency) | `krusta-server` | The issue asks for Axum; it is the de facto Rust HTTP framework on Tokio and Tower. |
| `tower`, `tower-http` (`cors`) | `krusta-server` | User middleware is a Tower `Layer`; CORS is a well-tested layer we should not rewrite. |
| `tokio` (`net`, `signal`), `futures-util` | `krusta-server` | Already used; `net` and `signal` features for binding and graceful shutdown. |
| `sha2` (already a workspace dependency) | `krusta-server` | Fixed-length digests for the constant-time token compare. No `subtle`: the compare is a short hand-written fold. |
| `reqwest` (already a workspace dependency) | `krusta-client` | HTTP client with rustls and streaming bodies for SSE. |
| `@redocly/cli` (npm, dev only) | root `package.json` | Lints `spec/openapi/v1.yaml` in `cargo xtask quality` (check `openapi`, rules in `redocly.yaml`). It resolves the external `$ref`s to `spec/schemas/` that the TypeScript generator also reads; there is no maintained OpenAPI 3.1 linter in Rust. Telemetry is turned off in `redocly.yaml`. |
| `openapi-typescript`, `openapi-fetch` (npm) | `clients/ts` | Type generation from the spec and a typed fetch wrapper; zero runtime dependencies besides `openapi-fetch`. |

## Alternatives considered

- **Generate OpenAPI from routes (`utoipa`, `aide`).** Rejected for now: adds macros on
  every handler and a second schema generator next to `schemars`. The YAML stays
  hand-written; a contract test checks every route answers with the referenced schema.
- **Server depends on `krusta-agent`.** Rejected: serializes two workstreams and prevents
  serving other runners (workflows, remote agents).
- **WebSockets instead of SSE.** Rejected: SSE is plain HTTP, resumes natively with
  `Last-Event-ID`, and works through proxies and from `curl`.
- **Runs tied to the connection.** Rejected: resumable streams need runs to outlive the
  request.

## Open questions

- Sharing between users of the same tenant.
- A caller who sees very few of a large tenant's traces (or of a resource id's threads)
  can hit the listing timeout before a page fills, and a retry starts from the same
  place. Filtering by owner in the store (`ThreadFilter.owner`, a trace owner column) or
  cursors the server seals so they can follow hidden items would lift that limit.
- Filtering a trace listing still reads each run a trace names (`get_run`); the trace
  itself is usually no longer read, since `TraceSummary.run_ids` carries the run ids (RFC 0013).
- Durable, multi-instance event logs: `RunStore` in Phase 4 (RFC 0012); `PubSub` (phase
  6) only speeds up live delivery between servers.
- `GET /v1/runs` lists only the runs in memory. Listing older runs from storage needs a
  `RunStore::list_runs`; added when a client needs history.
- Approving a single tool call (#19) goes through `resume` with a payload defined in RFC 0004
  (agent runtime, in progress). RFC 0005 (CLI) is also in progress.
