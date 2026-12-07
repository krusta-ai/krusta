//! State shared by every handler.

use std::collections::BTreeMap;
use std::sync::Arc;

use krusta_core::connector::{AuditSink, DatasetStore, Store};
use krusta_core::id::AgentId;
use krusta_core::principal::Caller;
use krusta_core::runner::AgentRunner;

use crate::runs::RunManager;
use crate::scoped::Scoped;
use crate::traces::TraceQuery;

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
    traces: Option<Arc<dyn TraceQuery>>,
    audit: Option<Arc<dyn AuditSink>>,
    datasets: Option<Arc<dyn DatasetStore>>,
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
        traces: Option<Arc<dyn TraceQuery>>,
        audit: Option<Arc<dyn AuditSink>>,
        datasets: Option<Arc<dyn DatasetStore>>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                agents,
                store,
                runs,
                traces,
                audit,
                datasets,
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

    /// Trace reader, when configured.
    pub fn traces(&self) -> Option<&Arc<dyn TraceQuery>> {
        self.inner.traces.as_ref()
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
}
