//! State shared by every handler.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use krusta_core::connector::{
    AuditSink, DatasetStore, ExperimentStore, ScoreStore, Store, TraceStore,
};
use krusta_core::id::{AgentId, ScorerName};
use krusta_core::principal::Caller;
use krusta_core::runner::AgentRunner;
use krusta_core::score::Scorer;

use crate::experiments::{Slots, Wakers};
use crate::runs::RunManager;
use crate::scoped::Scoped;

/// The trace store and how long a route waits for it.
pub(crate) struct TraceConfig {
    pub(crate) store: Option<Arc<dyn TraceStore>>,
    pub(crate) timeout: Duration,
}

/// The stores of RFC 0017, each optional, the scorers registered on the server and how
/// many experiments run at once, per tenant and on the whole server.
pub(crate) struct EvalStores {
    pub(crate) datasets: Option<Arc<dyn DatasetStore>>,
    pub(crate) scores: Option<Arc<dyn ScoreStore>>,
    pub(crate) experiments: Option<Arc<dyn ExperimentStore>>,
    pub(crate) scorers: BTreeMap<ScorerName, Arc<dyn Scorer>>,
    pub(crate) max_experiments_per_tenant: usize,
    pub(crate) max_experiments: usize,
}

impl EvalStores {
    /// Checks the settings: `max_experiments_per_tenant` and `max_experiments` must be at
    /// least 1.
    pub(crate) fn validate(&self) -> krusta_core::Result<()> {
        if self.max_experiments_per_tenant == 0 {
            return Err(krusta_core::Error::invalid_input(
                "max_experiments_per_tenant must be at least 1",
            ));
        }
        if self.max_experiments == 0 {
            return Err(krusta_core::Error::invalid_input(
                "max_experiments must be at least 1",
            ));
        }
        Ok(())
    }
}

impl Default for EvalStores {
    fn default() -> Self {
        Self {
            datasets: None,
            scores: None,
            experiments: None,
            scorers: BTreeMap::new(),
            max_experiments_per_tenant: crate::experiments::DEFAULT_MAX_EXPERIMENTS_PER_TENANT,
            max_experiments: crate::experiments::DEFAULT_MAX_EXPERIMENTS,
        }
    }
}

/// What handlers (including custom routes) can reach: agents, the store, live runs and
/// traces. Cheap to clone.
///
/// Custom routes added with [`ServerBuilder::routes`](crate::ServerBuilder::routes) receive
/// it through `axum::extract::State<ServerState>`.
#[derive(Clone)]
pub struct ServerState {
    inner: Arc<Inner>,
}

struct Inner {
    agents: BTreeMap<AgentId, Arc<dyn AgentRunner>>,
    store: Arc<dyn Store>,
    runs: Arc<RunManager>,
    traces: Option<Arc<dyn TraceStore>>,
    trace_timeout: Duration,
    audit: Option<Arc<dyn AuditSink>>,
    datasets: Option<Arc<dyn DatasetStore>>,
    scores: Option<Arc<dyn ScoreStore>>,
    experiments: Option<Arc<dyn ExperimentStore>>,
    scorers: BTreeMap<ScorerName, Arc<dyn Scorer>>,
    experiment_slots: Arc<Slots>,
    experiment_wakers: Arc<Wakers>,
}

impl std::fmt::Debug for ServerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerState")
            .field("agents", &self.inner.agents.keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl ServerState {
    pub(crate) fn new(
        agents: BTreeMap<AgentId, Arc<dyn AgentRunner>>,
        store: Arc<dyn Store>,
        runs: Arc<RunManager>,
        traces: TraceConfig,
        audit: Option<Arc<dyn AuditSink>>,
        evals: EvalStores,
    ) -> Self {
        let EvalStores {
            datasets,
            scores,
            experiments,
            scorers,
            max_experiments_per_tenant,
            max_experiments,
        } = evals;
        let TraceConfig {
            store: traces,
            timeout: trace_timeout,
        } = traces;
        Self {
            inner: Arc::new(Inner {
                agents,
                store,
                runs,
                traces,
                trace_timeout,
                audit,
                datasets,
                scores,
                experiments,
                scorers,
                experiment_slots: Arc::new(Slots::new(max_experiments_per_tenant, max_experiments)),
                experiment_wakers: Arc::new(Wakers::default()),
            }),
        }
    }

    /// The agent with `id`, if registered.
    pub fn agent(&self, id: &AgentId) -> Option<Arc<dyn AgentRunner>> {
        self.inner.agents.get(id).cloned()
    }

    /// Every registered agent, ordered by id.
    pub fn agents(&self) -> impl Iterator<Item = &Arc<dyn AgentRunner>> {
        self.inner.agents.values()
    }

    /// Threads, messages and runs, not bound to a tenant: for operators and migrations.
    /// Routes use [`scoped`](Self::scoped), so they cannot name another tenant.
    pub fn store(&self) -> &Arc<dyn Store> {
        &self.inner.store
    }

    /// The store bound to the caller's tenant (`caller.scope.tenant_id`): what custom
    /// routes should use (see [`Scoped`]).
    pub fn scoped(&self, caller: &Caller) -> Scoped<'_, dyn Store> {
        Scoped::new(self.inner.store.as_ref(), caller.scope.tenant_id.clone())
    }

    /// Live runs: start, resume, cancel, subscribe to events.
    pub fn runs(&self) -> &Arc<RunManager> {
        &self.inner.runs
    }

    /// The trace store given to
    /// [`ServerBuilder::trace_store`](crate::ServerBuilder::trace_store), if any. Every
    /// read takes the caller's tenant (`caller.scope.tenant_id`); `prune` crosses tenants
    /// and is for the retention task only, never for a route.
    pub fn trace_store(&self) -> Option<&Arc<dyn TraceStore>> {
        self.inner.traces.as_ref()
    }

    /// How long a trace route may take: one trace store call, or a whole listing.
    pub(crate) fn trace_timeout(&self) -> Duration {
        self.inner.trace_timeout
    }

    /// The audit sink given to [`ServerBuilder::audit`](crate::ServerBuilder::audit), when
    /// configured: custom routes record the actions they audit (policy changes, ...) here.
    pub fn audit(&self) -> Option<&Arc<dyn AuditSink>> {
        self.inner.audit.as_ref()
    }

    /// The dataset store given to [`ServerBuilder::datasets`](crate::ServerBuilder::datasets),
    /// when configured. Not bound to a tenant: pass the caller's
    /// (`caller.scope.tenant_id`) to every call.
    pub fn datasets(&self) -> Option<&Arc<dyn DatasetStore>> {
        self.inner.datasets.as_ref()
    }

    /// The score store given to [`ServerBuilder::scores`](crate::ServerBuilder::scores),
    /// when configured. Not bound to a tenant: pass the caller's (`caller.scope.tenant_id`)
    /// to every call.
    pub fn scores(&self) -> Option<&Arc<dyn ScoreStore>> {
        self.inner.scores.as_ref()
    }

    /// The experiment store given to
    /// [`ServerBuilder::experiments`](crate::ServerBuilder::experiments), when configured.
    /// Not bound to a tenant: pass the caller's (`caller.scope.tenant_id`) to every call.
    pub fn experiments(&self) -> Option<&Arc<dyn ExperimentStore>> {
        self.inner.experiments.as_ref()
    }

    /// The scorer registered as `name` with
    /// [`ServerBuilder::scorer`](crate::ServerBuilder::scorer), if any.
    pub fn scorer(&self, name: &ScorerName) -> Option<Arc<dyn Scorer>> {
        self.inner.scorers.get(name).cloned()
    }

    /// Every registered scorer, ordered by name.
    pub fn scorers(&self) -> impl Iterator<Item = &Arc<dyn Scorer>> {
        self.inner.scorers.values()
    }

    /// The experiments each tenant runs on this server.
    pub(crate) fn experiment_slots(&self) -> &Arc<Slots> {
        &self.inner.experiment_slots
    }

    /// The experiments with an open event stream on this server.
    pub(crate) fn experiment_wakers(&self) -> &Arc<Wakers> {
        &self.inner.experiment_wakers
    }
}
