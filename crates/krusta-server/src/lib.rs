//! HTTP API v1 of [Krusta](https://krusta.ai): serve agents over HTTP with Axum.
//!
//! The routes, bodies and errors follow `spec/openapi/v1.yaml`; the design is RFC 0006.
//!
//! ```no_run
//! use std::sync::Arc;
//! use krusta_server::{Server, SimpleAuth};
//! # async fn run(agent: Arc<dyn krusta_core::runner::AgentRunner>) -> krusta_core::Result<()> {
//! Server::builder()
//!     .agent(agent)
//!     .auth(Arc::new(SimpleAuth::new().token("change-me", "admin")?))
//!     .build()?
//!     .serve("127.0.0.1:4111")
//!     .await
//! # }
//! ```
//!
//! What it gives you:
//!
//! - JSON routes for agents, runs, threads, traces, datasets, experiments, feedback,
//!   scores and annotation queues under `/v1`.
//! - Runs that outlive the request, streamed as Server-Sent Events. A client that loses
//!   the connection reconnects to `/v1/runs/{id}/events` with `Last-Event-ID` and gets
//!   exactly the events it missed ([`StreamConfig`] bounds what is kept).
//! - Bearer-token auth ([`SimpleAuth`], or your own [`Authenticator`]); `/v1/health` and
//!   routes added with [`ServerBuilder::merge`] stay public.
//! - Your own routes next to the API ([`ServerBuilder::routes`]), with the [`ServerState`]
//!   and the authenticated [`CallerContext`]; and any Tower middleware ([`ServerBuilder::layer`]).
//! - An audit log ([`ServerBuilder::audit`]): approvals of tool calls and accesses denied
//!   to other callers' runs and threads, in any `AuditSink`.

mod access;
mod auth;
mod claims;
mod datasets;
mod error;
mod experiments;
mod paging;
mod queues;
mod recovery;
mod routes;
mod runs;
mod scoped;
mod scores;
mod state;
mod traces;

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::Request;
use axum::http::HeaderValue;
use axum::response::IntoResponse;
use axum::routing::Route;
use krusta_core::connector::{
    AuditSink, DatasetStore, ExperimentStore, ScoreStore, Store, TraceStore,
};
use krusta_core::memory::MemoryStore;
use krusta_core::observe::RetentionPolicy;
use krusta_core::runner::AgentRunner;
use krusta_core::score::Scorer;
use krusta_core::{Error, ErrorCode, Result};
use tower::{Layer, Service};
use tower_http::cors::{AllowHeaders, AllowMethods, CorsLayer};

pub use auth::{API_KEY_ENV, Authenticator, CallerContext, SimpleAuth, TenancyMode};
pub use error::ApiError;
pub use recovery::RecoveryConfig;
pub use routes::RUN_ID_HEADER;
pub use runs::{RunManager, StoredRunGuard, StreamConfig};
pub use scoped::Scoped;
pub use state::ServerState;

/// Environment variable read by [`Server::serve_from_env`].
pub const ADDR_ENV: &str = "KRUSTA_ADDR";
/// Address used when [`ADDR_ENV`] is not set.
pub const DEFAULT_ADDR: &str = "127.0.0.1:4111";
/// How long shutdown waits for open requests (such as SSE streams) before closing them.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// Origins allowed to call the API from a browser on another origin.
///
/// The default allows none: browsers can only call the API from the same origin (for
/// example the Studio served by the same server). A Studio served elsewhere
/// (`krusta studio --server <this server>`, or `krusta_studio::Studio` with a server URL)
/// needs its origin here, for example `http://127.0.0.1:4200`.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CorsConfig {
    /// Exact origins, for example `https://app.example.com`.
    pub allowed_origins: Vec<HeaderValue>,
}

impl CorsConfig {
    /// Allows `origin`. Fails with `invalid_input` when it is not a valid header value.
    pub fn allow_origin(mut self, origin: &str) -> Result<Self> {
        let value = HeaderValue::from_str(origin).map_err(|err| {
            Error::invalid_input(format!("invalid origin `{origin}`")).with_source(err)
        })?;
        self.allowed_origins.push(value);
        Ok(self)
    }
}

type RouterFn = Box<dyn FnOnce(Router) -> Router + Send>;

/// Which store [`ServerBuilder::build`] uses.
enum StoreChoice {
    /// None given: an in-memory store.
    InMemory,
    /// None given yet, and [`ServerBuilder::require_store`] forbids the in-memory default.
    Required,
    /// The store given to [`ServerBuilder::store`].
    Given(Arc<dyn Store>),
}

/// Configures a [`Server`]. Start with [`Server::builder`].
#[must_use]
pub struct ServerBuilder {
    agents: Vec<Arc<dyn AgentRunner>>,
    store: StoreChoice,
    traces: Option<Arc<dyn TraceStore>>,
    trace_retention: Option<RetentionPolicy>,
    trace_timeout: Duration,
    audit: Option<Arc<dyn AuditSink>>,
    evals: state::EvalStores,
    scorers: Vec<Arc<dyn Scorer>>,
    auth: Option<Arc<dyn Authenticator>>,
    tenancy: TenancyMode,
    streams: StreamConfig,
    recovery: RecoveryConfig,
    cors: CorsConfig,
    routes: Vec<Router<ServerState>>,
    merged: Vec<Router>,
    layers: Vec<RouterFn>,
}

impl std::fmt::Debug for ServerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerBuilder")
            .field("agents", &self.agents.len())
            .field("auth", &self.auth.is_some())
            .field("audit", &self.audit.is_some())
            .field("tenancy", &self.tenancy)
            .finish_non_exhaustive()
    }
}

impl ServerBuilder {
    /// Registers an agent. Two agents with the same id make [`ServerBuilder::build`] fail
    /// with `conflict`.
    pub fn agent(mut self, agent: Arc<dyn AgentRunner>) -> Self {
        self.agents.push(agent);
        self
    }

    /// Where threads, messages and runs live. Default: an in-memory store.
    pub fn store(mut self, store: Arc<dyn Store>) -> Self {
        self.store = StoreChoice::Given(store);
        self
    }

    /// Makes [`build`](Self::build) fail with `invalid_input` unless [`store`](Self::store)
    /// was called (before or after), instead of falling back to an in-memory store.
    ///
    /// For integrations whose runs must outlive the process or be seen by other processes
    /// (for example queued runs started by a worker), where an in-memory store would lose
    /// data without any error.
    ///
    /// ```
    /// use krusta_server::Server;
    ///
    /// let err = Server::builder().require_store().build().unwrap_err();
    /// assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
    /// ```
    pub fn require_store(mut self) -> Self {
        if matches!(self.store, StoreChoice::InMemory) {
            self.store = StoreChoice::Required;
        }
        self
    }

    /// Serves the `/v1/traces` routes from `store` (RFC 0013): durable (`krusta-sqlite`,
    /// `krusta-postgres`) or in memory ([`MemoryTraceStore`]). Without it those routes
    /// answer `unsupported`. Agents write to the same store through a
    /// [`StoreExporter`](krusta_core::connector::StoreExporter).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use krusta_core::memory::MemoryTraceStore;
    /// use krusta_server::Server;
    ///
    /// let server = Server::builder()
    ///     .trace_store(Arc::new(MemoryTraceStore::default()))
    ///     .build()?;
    /// assert!(server.state().trace_store().is_some());
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    ///
    /// [`MemoryTraceStore`]: krusta_core::memory::MemoryTraceStore
    pub fn trace_store(mut self, store: Arc<dyn TraceStore>) -> Self {
        self.traces = Some(store);
        self
    }

    /// Deletes traces whose root started more than `policy.max_age()` ago (RFC 0013,
    /// Retention): while [`Server::serve`] (or `serve_with_shutdown`, `serve_from_env`)
    /// runs, at boot and then every 10 minutes, 1000 traces per store call until a call
    /// deletes fewer. Each call waits at most the
    /// [`trace_query_timeout`](Self::trace_query_timeout); a failed round is logged and
    /// retried next round. An app that only embeds [`Server::router`] runs no retention:
    /// it calls [`TraceStore::prune`] on [`ServerState::trace_store`] itself. Needs a
    /// [`trace_store`](Self::trace_store); without one, [`build`](Self::build) fails with
    /// `invalid_input`. Default: traces are kept.
    pub fn trace_retention(mut self, policy: RetentionPolicy) -> Self {
        self.trace_retention = Some(policy);
        self
    }

    /// How long a trace route may take before answering `timeout`: one trace store call,
    /// or a whole trace listing (every store page read to fill the page, and the
    /// ownership checks of its traces; RFC 0006, "Listing pages"). Default: 10 seconds.
    /// A zero timeout makes [`build`](Self::build) fail with `invalid_input`.
    pub fn trace_query_timeout(mut self, timeout: Duration) -> Self {
        self.trace_timeout = timeout;
        self
    }

    /// Serves `/v1/datasets` from `datasets` (RFC 0017). Without it those routes answer
    /// `unsupported`. With authentication on, the routes need a caller with the `owner`
    /// role at the tenant level and answer `policy_denied` to anyone else: datasets are a
    /// tenant-wide tool, and the role is checked before the request body is read. A batch
    /// write body is at most 64 MiB, parsed off the runtime; other bodies keep Axum's
    /// default limit (2 MiB).
    pub fn datasets(mut self, datasets: Arc<dyn DatasetStore>) -> Self {
        self.evals.datasets = Some(datasets);
        self
    }

    /// Serves feedback and scores from `scores` (RFC 0017): `POST /v1/feedback`,
    /// `GET /v1/runs/{id}/scores`, `GET /v1/traces/{id}/scores`, `GET /v1/scores`,
    /// `POST /v1/scores/stats` and `GET, PUT, DELETE /v1/scores/{id}`. Without it those
    /// routes answer `unsupported`.
    ///
    /// With authentication on, a caller sends feedback on the runs and traces it may read
    /// and becomes its author. Listing and aggregating the tenant's scores need the
    /// `owner` role at the tenant level (`policy_denied` otherwise); the scores of one run
    /// or trace show a tenant owner every record and any other reader only the feedback it
    /// wrote. A feedback or review record can be read, changed and deleted by its author,
    /// every record by a tenant owner. Feedback by trace id alone needs the trace store
    /// ([`trace_store`](Self::trace_store)).
    pub fn scores(mut self, scores: Arc<dyn ScoreStore>) -> Self {
        self.evals.scores = Some(scores);
        self
    }

    /// Serves `/v1/experiments` from `experiments` (RFC 0017): list (by dataset), read,
    /// cancel, delete and compare experiments, and read the results of their items.
    /// Without it those routes answer `unsupported`. Starting one on the server
    /// (`POST /v1/experiments`) also needs [`datasets`](Self::datasets),
    /// [`scores`](Self::scores) and registered [`scorer`](Self::scorer)s, and is bounded
    /// by [`max_experiments_per_tenant`](Self::max_experiments_per_tenant) and
    /// [`max_experiments`](Self::max_experiments). Like datasets, experiments are a
    /// tenant-wide tool: with authentication on the routes need the `owner` role at the
    /// tenant level and answer `policy_denied` to anyone else.
    ///
    /// A cancel sets `cancel_requested`; the server that runs the experiment sees it when
    /// it renews its lease. Deleting an experiment that is not terminal answers `conflict`
    /// while a live server holds its lease. A delete also removes the experiment's score
    /// records from the [`scores`](Self::scores) store, when there is one.
    pub fn experiments(mut self, experiments: Arc<dyn ExperimentStore>) -> Self {
        self.evals.experiments = Some(experiments);
        self
    }

    /// Registers a scorer by its name (RFC 0017), for experiments started on the server
    /// (`POST /v1/experiments`): as one of their scorers, or as the target of a scorer
    /// experiment. `GET /v1/scorers` lists them, with the scorers of the agents' online
    /// scorers (`AgentRunner::online_scorers`), which `build` registers too. Two scorers
    /// with the same name make [`build`](Self::build) fail with `conflict` (the same scorer,
    /// the same `Arc`, registered and attached to agents is kept once).
    pub fn scorer(mut self, scorer: Arc<dyn Scorer>) -> Self {
        self.scorers.push(scorer);
        self
    }

    /// How many experiments one tenant runs at once on this server (RFC 0017); one more
    /// answers `rate_limited`, whatever its target. Default 4. Zero makes
    /// [`build`](Self::build) fail with `invalid_input`.
    pub fn max_experiments_per_tenant(mut self, max: usize) -> Self {
        self.evals.max_experiments_per_tenant = max;
        self
    }

    /// How many experiments this server runs at once, across all tenants (RFC 0017); one
    /// more answers `rate_limited`. Default 16. Zero makes [`build`](Self::build) fail
    /// with `invalid_input`.
    pub fn max_experiments(mut self, max: usize) -> Self {
        self.evals.max_experiments = max;
        self
    }

    /// Records audit events in `sink` (RFC 0011). Without a sink nothing is recorded.
    ///
    /// - Each approval or rejection of a pending tool call, before the agent resumes: a
    ///   resume whose events cannot be recorded fails with `backend` or `timeout` and the
    ///   run stays suspended. A response the agent would refuse
    ///   ([`ToolApprovalResponse::check`]) records nothing. An event records the answer
    ///   given, not that it ran: a resume that fails afterwards keeps its events, and a
    ///   retry records them again.
    /// - Each access denied to another caller's run (`read`, `resume`, `cancel`) and each
    ///   run started in another caller's thread (`run`). The caller is answered like for an
    ///   unknown id, so these are recorded in a spawned task and a failure is only logged.
    ///
    /// Each event waits at most 10 seconds for the sink (a timeout is `timeout`). Events
    /// need a principal, so nothing is recorded while authentication is off. Custom routes
    /// record their own actions (policy changes, ...) through [`ServerState::audit`].
    ///
    /// [`ToolApprovalResponse::check`]: krusta_core::tool::ToolApprovalResponse::check
    pub fn audit(mut self, sink: Arc<dyn AuditSink>) -> Self {
        self.audit = Some(sink);
        self
    }

    /// Requires authentication on the API (except `/v1/health`) and on custom routes.
    /// Without it the API is open.
    pub fn auth(mut self, auth: Arc<dyn Authenticator>) -> Self {
        self.auth = Some(auth);
        self
    }

    /// How callers map to tenants. Default: [`TenancyMode::Single`], where every caller is
    /// in the tenant `default`. With [`TenancyMode::Multi`] the [`Authenticator`] names the
    /// tenant of each caller, and the `/v1` routes read and write the store only in that
    /// tenant (traces are filtered by the runs they name); the store must keep tenants (a store that keeps only `default` answers writes in
    /// another tenant with `unsupported`).
    pub fn tenancy(mut self, mode: TenancyMode) -> Self {
        self.tenancy = mode;
        self
    }

    /// Limits of the run event logs. Invalid limits make [`ServerBuilder::build`] fail
    /// with `invalid_input` (see [`StreamConfig`]).
    pub fn streams(mut self, config: StreamConfig) -> Self {
        self.streams = config;
        self
    }

    /// Sets how the server restarts runs whose worker died and ends experiments whose
    /// server stopped ([`RecoveryConfig`]).
    pub fn recovery(mut self, config: RecoveryConfig) -> Self {
        self.recovery = config;
        self
    }

    /// Cross-origin access for browsers.
    pub fn cors(mut self, cors: CorsConfig) -> Self {
        self.cors = cors;
        self
    }

    /// Adds custom routes that receive the [`ServerState`] and require the same
    /// authentication as the API. Paths must not overlap the API's (`/v1/...`).
    ///
    /// ```
    /// use axum::{Router, extract::State, routing::get};
    /// use krusta_server::{CallerContext, Server, ServerState};
    ///
    /// async fn count(State(state): State<ServerState>, CallerContext(who): CallerContext) -> String {
    ///     format!("{:?} sees {} agents", who.caller.principal, state.agents().count())
    /// }
    ///
    /// let server = Server::builder()
    ///     .routes(Router::new().route("/custom/count", get(count)))
    ///     .build()?;
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn routes(mut self, router: Router<ServerState>) -> Self {
        self.routes.push(router);
        self
    }

    /// Merges a router as-is, without authentication: for example the Studio's static
    /// assets (`krusta_studio::router()`). It may set a fallback.
    pub fn merge(mut self, router: Router) -> Self {
        self.merged.push(router);
        self
    }

    /// Applies a Tower layer to every route (API, custom and merged). Layers added later
    /// wrap the earlier ones.
    pub fn layer<L>(mut self, layer: L) -> Self
    where
        L: Layer<Route> + Clone + Send + Sync + 'static,
        L::Service: Service<Request> + Clone + Send + Sync + 'static,
        <L::Service as Service<Request>>::Response: IntoResponse + 'static,
        <L::Service as Service<Request>>::Error: Into<Infallible> + 'static,
        <L::Service as Service<Request>>::Future: Send + 'static,
    {
        self.layers
            .push(Box::new(move |router| router.layer(layer)));
        self
    }

    /// Checks the trace settings: a timeout longer than zero, and a store for a retention
    /// policy.
    fn check_traces(&self) -> Result<()> {
        if self.trace_timeout.is_zero() {
            return Err(Error::invalid_input(
                "the trace query timeout must be longer than zero",
            ));
        }
        if self.trace_retention.is_some() && self.traces.is_none() {
            return Err(Error::invalid_input(
                "a trace retention policy needs a trace store: call `ServerBuilder::trace_store`",
            ));
        }
        Ok(())
    }

    /// Builds the server. Fails with:
    ///
    /// - `conflict` on duplicate agent ids, overlapping routes, or two scorers with one
    ///   name: two registered [`scorer`](Self::scorer)s, or an agent's online scorer
    ///   (`AgentRunner::online_scorers`) named like another scorer. The same `Arc`
    ///   registered and attached to agents counts once.
    /// - `invalid_input` on an invalid [`StreamConfig`] or [`RecoveryConfig`], when
    ///   [`require_store`](Self::require_store) was called without a store, on invalid
    ///   trace settings ([`trace_retention`](Self::trace_retention) without a trace store,
    ///   a zero [`trace_query_timeout`](Self::trace_query_timeout)), or when
    ///   [`max_experiments`](Self::max_experiments) or
    ///   [`max_experiments_per_tenant`](Self::max_experiments_per_tenant) is zero.
    pub fn build(self) -> Result<Server> {
        self.streams.validate()?;
        self.recovery.validate()?;
        self.evals.validate()?;
        self.check_traces()?;
        let store: Arc<dyn Store> = match self.store {
            StoreChoice::Given(store) => store,
            StoreChoice::InMemory => Arc::new(MemoryStore::default()),
            StoreChoice::Required => {
                return Err(Error::invalid_input(
                    "a store is required: call `ServerBuilder::store`",
                ));
            }
        };
        let agents = registry(
            self.agents,
            |agent| agent.id().clone(),
            "two agents have the id",
        )?;
        let mut evals = self.evals;
        evals.scorers = registry(
            self.scorers,
            |scorer| scorer.info().name.clone(),
            "two scorers have the name",
        )?;
        register_online_scorers(&mut evals.scorers, agents.values())?;
        let has_auth = self.auth.is_some();
        let runs = Arc::new(RunManager::new(
            Arc::clone(&store),
            self.streams,
            self.audit.clone(),
        ));
        let state = ServerState::new(
            agents,
            store,
            runs,
            state::TraceConfig {
                store: self.traces,
                timeout: self.trace_timeout,
            },
            self.audit,
            evals,
        );

        let auth_state = auth::AuthState {
            auth: self.auth,
            tenancy: self.tenancy,
        };
        let auth_layer = axum::middleware::from_fn_with_state(auth_state, auth::require_auth);
        let api = routes::public()
            .merge(routes::protected().route_layer(auth_layer.clone()))
            // A known path with a method it lacks is a route that does not exist either;
            // Axum still sets the `Allow` header.
            .method_not_allowed_fallback(routes::not_found)
            .fallback(routes::not_found);
        let mut app: Router<ServerState> = Router::new().nest("/v1", api);
        for custom in self.routes {
            // `layer`, not `route_layer`: a fallback of the custom router needs auth too.
            app = try_merge(app, custom.layer(auth_layer.clone()))?;
        }
        let mut router: Router = app.with_state(state.clone());
        for merged in self.merged {
            router = try_merge(router, merged)?;
        }
        if !self.cors.allowed_origins.is_empty() {
            router = router.layer(
                CorsLayer::new()
                    .allow_origin(self.cors.allowed_origins)
                    .allow_methods(AllowMethods::mirror_request())
                    .allow_headers(AllowHeaders::mirror_request())
                    .expose_headers([axum::http::HeaderName::from_static(RUN_ID_HEADER)]),
            );
        }
        for layer in self.layers {
            router = layer(router);
        }
        Ok(Server {
            state,
            router,
            has_auth,
            recovery: self.recovery,
            trace_retention: self.trace_retention,
        })
    }
}

/// Adds the scorers of each agent's online scorers to `scorers` (RFC 0017, online scoring
/// rule 5), so `GET /v1/scorers` lists them and experiments use them by name. A scorer
/// registered already, or shared by several agents, is the same one (`Arc`) and is kept
/// once; another scorer under a name already taken is `conflict`.
fn register_online_scorers<'a>(
    scorers: &mut BTreeMap<krusta_core::id::ScorerName, Arc<dyn Scorer>>,
    agents: impl Iterator<Item = &'a Arc<dyn AgentRunner>>,
) -> Result<()> {
    for agent in agents {
        for online in agent.online_scorers() {
            match scorers.entry(online.name().clone()) {
                Entry::Occupied(e) => {
                    if !std::ptr::addr_eq(Arc::as_ptr(e.get()), Arc::as_ptr(online.scorer())) {
                        return Err(Error::conflict(format!(
                            "agent `{}` has an online scorer named `{}`, a name another \
                             scorer already has",
                            agent.id(),
                            e.key()
                        )));
                    }
                }
                Entry::Vacant(e) => {
                    e.insert(Arc::clone(online.scorer()));
                }
            }
        }
    }
    Ok(())
}

/// `items` by `key`; two with the same key are `conflict`, the message starting with
/// `twice` and naming the key.
fn registry<K: Ord + std::fmt::Display, V>(
    items: Vec<V>,
    key: impl Fn(&V) -> K,
    twice: &str,
) -> Result<BTreeMap<K, V>> {
    let mut map = BTreeMap::new();
    for item in items {
        match map.entry(key(&item)) {
            Entry::Occupied(e) => {
                return Err(Error::conflict(format!("{twice} `{}`", e.key())));
            }
            Entry::Vacant(e) => {
                e.insert(item);
            }
        }
    }
    Ok(map)
}

/// Axum panics when merged routers overlap; turn that into a `conflict` error.
///
/// Axum offers no fallible merge, so this catches the panic. Its message still reaches the
/// panic hook (stderr), and with `panic = "abort"` the process aborts instead. The panic
/// message (which names the overlapping route) is kept as the error's source.
fn try_merge<S: Clone + Send + Sync + 'static>(a: Router<S>, b: Router<S>) -> Result<Router<S>> {
    std::panic::catch_unwind(AssertUnwindSafe(|| a.merge(b))).map_err(|payload| {
        let err = Error::conflict("custom routes overlap existing routes");
        match panic_message(payload) {
            Some(message) => err.with_source(RoutePanic(message)),
            None => err,
        }
    })
}

/// The message of a panic payload, when it is a string (the payload is not an error type).
fn panic_message(payload: Box<dyn std::any::Any + Send>) -> Option<String> {
    match payload.downcast::<String>() {
        Ok(message) => Some(*message),
        Err(payload) => payload
            .downcast::<&'static str>()
            .ok()
            .map(|message| (*message).to_owned()),
    }
}

/// The message of the panic Axum raised for overlapping routes, kept as an error source.
#[derive(Debug)]
struct RoutePanic(String);

impl std::fmt::Display for RoutePanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RoutePanic {}

/// A configured Krusta HTTP server. Cheap to clone.
#[derive(Clone)]
pub struct Server {
    state: ServerState,
    router: Router,
    has_auth: bool,
    recovery: RecoveryConfig,
    trace_retention: Option<RetentionPolicy>,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("state", &self.state)
            .field("has_auth", &self.has_auth)
            .finish_non_exhaustive()
    }
}

impl Server {
    /// Starts configuring a server.
    pub fn builder() -> ServerBuilder {
        ServerBuilder {
            agents: Vec::new(),
            store: StoreChoice::InMemory,
            traces: None,
            trace_retention: None,
            trace_timeout: traces::DEFAULT_QUERY_TIMEOUT,
            audit: None,
            evals: state::EvalStores::default(),
            scorers: Vec::new(),
            auth: None,
            tenancy: TenancyMode::default(),
            streams: StreamConfig::default(),
            recovery: RecoveryConfig::default(),
            cors: CorsConfig::default(),
            routes: Vec::new(),
            merged: Vec::new(),
            layers: Vec::new(),
        }
    }

    /// The complete Axum router, to embed in another app or test with `tower::ServiceExt`.
    /// Serving it this way runs neither run recovery nor trace retention: see
    /// [`Server::recover_lapsed_runs`] and [`ServerBuilder::trace_retention`].
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    /// Shared state (agents, store, runs).
    pub fn state(&self) -> &ServerState {
        &self.state
    }

    /// Runs one round of run recovery (RFC 0012): when this server holds the store's
    /// `run_recovery` lease, restarts the runs whose claim lapsed while they were active and
    /// whose agent it has, from their queued-run records. Returns how many it restarted.
    ///
    /// [`Server::serve`] runs a round at boot and then every [`RecoveryConfig::interval`]
    /// unless recovery is disabled. An app that only embeds [`Server::router`] calls this
    /// itself; a call runs a round even when [`RecoveryConfig::enabled`] is `false`. Fails
    /// with `unsupported` when the store cannot recover runs.
    pub async fn recover_lapsed_runs(&self) -> Result<usize> {
        recovery::round(&self.state, &self.recovery).await
    }

    /// Runs one round of experiment recovery (RFC 0017): ends every experiment whose
    /// lease lapsed at least [`RecoveryConfig::grace`] ago, or that never got one in that
    /// time (its server stopped). One whose cancel was requested becomes `cancelled`; any
    /// other `failed`, with code `timeout` and the message "server stopped". Each is
    /// claimed for this server first, so one a live server holds is left alone. Its runs
    /// are failed by run recovery, never restarted. Returns how many it ended.
    ///
    /// [`Server::serve`] runs it with run recovery, on every server. Fails with
    /// `unsupported` when the server keeps no experiments or their store keeps no leases.
    pub async fn recover_lapsed_experiments(&self) -> Result<usize> {
        recovery::experiment_round(&self.state, &self.recovery).await
    }

    /// Serves on `addr` until SIGINT or SIGTERM.
    ///
    /// While it serves, it runs run recovery ([`RecoveryConfig`]), and experiment recovery
    /// when it keeps experiments: a round at boot and then one every interval, unless
    /// recovery is disabled; and trace retention when
    /// [`ServerBuilder::trace_retention`] is set. When it stops, it gives the
    /// recovery lease up (waiting at most 2 seconds), so another server can lead at once.
    pub async fn serve(self, addr: impl tokio::net::ToSocketAddrs) -> Result<()> {
        self.serve_with_shutdown(addr, shutdown_signal()).await
    }

    /// Serves on [`ADDR_ENV`] (`KRUSTA_ADDR`), or [`DEFAULT_ADDR`] when unset.
    pub async fn serve_from_env(self) -> Result<()> {
        let addr = match std::env::var(ADDR_ENV) {
            Ok(addr) => addr,
            Err(std::env::VarError::NotPresent) => DEFAULT_ADDR.to_owned(),
            Err(err) => return Err(err.into()),
        };
        self.serve(addr).await
    }

    /// Serves on `addr` until `signal` completes, then stops accepting connections and
    /// waits up to 10 seconds for open requests. Runs recovery and trace retention like
    /// [`Server::serve`], and then gives the recovery lease up, waiting at most 2 more
    /// seconds.
    ///
    /// Binding fails with `conflict` when the address is in use, `invalid_input` when it is
    /// malformed, and `backend` otherwise (for example permission denied).
    #[allow(
        clippy::cognitive_complexity,
        reason = "only fires when another crate enables tracing's `log` feature, which makes \
                  each tracing macro count more; the function is short and reads top to bottom"
    )]
    pub async fn serve_with_shutdown(
        self,
        addr: impl tokio::net::ToSocketAddrs,
        signal: impl Future<Output = ()> + Send + 'static,
    ) -> Result<()> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(bind_error)?;
        let local = listener.local_addr().map_err(Error::backend)?;
        self.warn_if_open(local);
        tracing::info!(addr = %local, "krusta server listening");

        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        // Aborted when this function returns or is dropped, so the signal handler does not
        // outlive the server.
        let _signal_task = AbortOnDrop(tokio::spawn(async move {
            signal.await;
            stop_tx.send_replace(true);
        }));
        // Stops when the shutdown starts, and is aborted with the server like the signal
        // handler. A restart it began runs on a task of its own.
        let recovery_task = AbortOnDrop(tokio::spawn(recovery::run(
            self.state.clone(),
            self.recovery.clone(),
            stop_rx.clone(),
        )));
        // Stops when the shutdown starts, and is aborted with the server: a round stopped
        // midway resumes at the next boot.
        let _retention_task =
            self.state
                .trace_store()
                .zip(self.trace_retention)
                .map(|(store, policy)| {
                    AbortOnDrop(tokio::spawn(traces::run_retention(
                        Arc::clone(store),
                        policy,
                        self.state.trace_timeout(),
                        stop_rx.clone(),
                    )))
                });
        let (state, recovering) = (self.state.clone(), self.recovery.enabled);
        let mut graceful = stop_rx.clone();
        let serve = axum::serve(listener, self.router).with_graceful_shutdown(async move {
            let _ = graceful.wait_for(|stop| *stop).await;
        });
        let mut deadline = stop_rx;
        let result = tokio::select! {
            result = serve => result.map_err(Error::backend),
            () = async move {
                let _ = deadline.wait_for(|stop| *stop).await;
                tokio::time::sleep(SHUTDOWN_GRACE).await;
            } => {
                tracing::warn!("closing requests still open after the shutdown grace period");
                Ok(())
            }
        };
        // Stopped first, so it cannot take the lease again: another server can lead at once.
        recovery_task.stop().await;
        if recovering {
            recovery::release_lease(&state).await;
        }
        result
    }

    fn warn_if_open(&self, addr: SocketAddr) {
        if !self.has_auth && !addr.ip().is_loopback() {
            tracing::warn!(
                addr = %addr,
                "serving the API without authentication on a non-loopback address"
            );
        }
    }
}

/// Aborts a task when dropped.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl AbortOnDrop {
    /// Aborts the task and waits until it has stopped.
    async fn stop(mut self) {
        self.0.abort();
        // Cancelled, or ended before the abort: either way it no longer runs.
        drop((&mut self.0).await);
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The error for a failed bind: `conflict` when the address is in use, `invalid_input` for
/// a malformed address, `backend` otherwise (for example permission denied).
fn bind_error(err: std::io::Error) -> Error {
    let message = format!("cannot bind: {err}");
    match err.kind() {
        std::io::ErrorKind::AddrInUse => Error::conflict(message).with_source(err),
        std::io::ErrorKind::InvalidInput => Error::invalid_input(message).with_source(err),
        _ => Error::new(ErrorCode::Backend, message).with_source(err),
    }
}

/// Completes on Ctrl-C or, on Unix, SIGTERM. A handler that cannot be installed never
/// completes, instead of stopping the server at once.
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            tracing::warn!(error = %err, "cannot listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                sig.recv().await;
            }
            Err(err) => {
                tracing::warn!(error = %err, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

/// Re-exported for custom routes and middleware.
pub use axum;

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::id::AgentId;

    #[test]
    fn duplicate_agents_are_rejected() {
        struct A(AgentId);
        #[async_trait::async_trait]
        impl AgentRunner for A {
            fn id(&self) -> &AgentId {
                &self.0
            }
            fn tools(&self) -> Vec<krusta_core::tool::ToolSpec> {
                vec![]
            }
            async fn start(
                &self,
                _input: krusta_core::runner::RunInput,
            ) -> Result<futures_util::stream::BoxStream<'static, krusta_core::event::RunEvent>>
            {
                Err(Error::unsupported("test"))
            }
        }
        let id = AgentId::try_from("a").unwrap();
        let err = Server::builder()
            .agent(Arc::new(A(id.clone())))
            .agent(Arc::new(A(id)))
            .build()
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Conflict);
    }

    #[test]
    fn an_invalid_origin_keeps_the_header_error_as_source() {
        let err = CorsConfig::default()
            .allow_origin("bad\norigin")
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let source = std::error::Error::source(&err).expect("the header error is kept");
        assert!(
            source
                .downcast_ref::<axum::http::header::InvalidHeaderValue>()
                .is_some(),
            "{source:?}"
        );
    }

    #[test]
    fn overlapping_routes_keep_the_panic_message_as_source() {
        let route = || Router::<()>::new().route("/x", axum::routing::get(|| async {}));
        let err = try_merge(route(), route()).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Conflict);
        assert_eq!(err.message(), "custom routes overlap existing routes");
        let source = std::error::Error::source(&err).expect("the panic message is kept");
        let panic = source
            .downcast_ref::<RoutePanic>()
            .expect("the source is the route panic");
        assert!(panic.0.contains("/x"), "{panic}");
    }

    #[tokio::test]
    async fn an_address_in_use_is_a_conflict() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap();
        let server = Server::builder().build().unwrap();
        let err = server
            .serve_with_shutdown(addr, std::future::ready(()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Conflict);
    }

    #[test]
    fn bind_errors_map_to_codes() {
        use std::io::{Error as IoError, ErrorKind};
        let cases = [
            (ErrorKind::AddrInUse, ErrorCode::Conflict),
            (ErrorKind::InvalidInput, ErrorCode::InvalidInput),
            (ErrorKind::PermissionDenied, ErrorCode::Backend),
            (ErrorKind::AddrNotAvailable, ErrorCode::Backend),
        ];
        for (kind, code) in cases {
            assert_eq!(bind_error(IoError::from(kind)).code(), code, "{kind:?}");
        }
    }

    #[tokio::test]
    async fn the_signal_task_stops_with_the_server() {
        let (alive_tx, alive_rx) = tokio::sync::oneshot::channel::<()>();
        let signal = async move {
            let _alive = alive_tx;
            std::future::pending::<()>().await;
        };
        let server = Server::builder().build().unwrap();
        let serving = server.serve_with_shutdown("127.0.0.1:0", signal);
        // Drop the server future: its signal task must not keep running.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(50), serving).await;
        tokio::time::timeout(std::time::Duration::from_secs(5), alive_rx)
            .await
            .expect("the signal task is still running")
            .unwrap_err();
    }

    #[test]
    fn zero_stream_settings_are_rejected() {
        let zero = [
            StreamConfig::default().max_events_per_run(0),
            StreamConfig::default().max_live_runs(0),
            StreamConfig::default().keep_alive(std::time::Duration::ZERO),
        ];
        for config in zero {
            let err = Server::builder()
                .streams(config.clone())
                .build()
                .unwrap_err();
            assert_eq!(
                err.code(),
                krusta_core::ErrorCode::InvalidInput,
                "{config:?}"
            );
        }
        let zero_retention = StreamConfig::default().retain_finished_for(std::time::Duration::ZERO);
        assert!(Server::builder().streams(zero_retention).build().is_ok());
    }
}
