//! `POST /v1/experiments`: starts an experiment that runs in this server process
//! (RFC 0017, "Starting an experiment on the server").
//!
//! The route checks the request, picks the target and scorers registered on the server,
//! takes one of the tenant's experiment slots and runs the experiment with
//! [`ExperimentRunner::run`] on a task of its own, which outlives the request. It answers
//! once the experiment is `running` (or already over), so a client reads a stored
//! experiment right away. From then on the experiment is the runner's: it is leased and
//! renewed, a cancel reaches it through the store, and recovery fails it if this server
//! stops.
//!
//! The answer waits for the runner's `experiment_started` event. The runner's event queue
//! drops its oldest events when full, so in a run that floods it before the event is
//! delivered the answer falls back to `experiment_finished`, or to the run's result: the
//! request then waits for the whole run (an open question in RFC 0017). Runs started here
//! are not tracked on shutdown: a server that stops leaves them to recovery, which fails
//! them once their lease lapses.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use krusta_core::cancel::CancellationToken;
use krusta_core::connector::{DatasetStore, ExperimentStore, RunStore, ScoreStore};
use krusta_core::dataset::DatasetVersion;
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentEvent, ExperimentTarget,
    MAX_EXPERIMENT_REQUEST_BYTES,
};
use krusta_core::id::{DatasetId, ExperimentId, TenantId};
use krusta_core::runner::RequestContext;
use krusta_core::score::Scorer;
use krusta_core::{Error, Result};
use krusta_evals::experiment::{
    AgentTarget, EvalTarget, ExperimentObserver, ExperimentReport, ExperimentRunner, ScorerTarget,
};
use tokio::sync::oneshot;
use tracing::Instrument;

use super::Wakers;
use crate::access::require_tenant_owner;
use crate::auth::CallerContext;
use crate::routes::{ApiJson, ApiResult};
use crate::state::ServerState;

/// How many experiments a tenant runs at once on one server, by default.
pub(crate) const DEFAULT_MAX_EXPERIMENTS_PER_TENANT: usize = 4;

/// The largest `POST /v1/experiments` body read: twice the request's own cap
/// ([`MAX_EXPERIMENT_REQUEST_BYTES`]), which `validate` measures compact, so pretty
/// printed JSON still fits.
pub(super) const MAX_START_BODY_BYTES: usize = 2 * MAX_EXPERIMENT_REQUEST_BYTES;

/// How many experiments one server runs at once, across all tenants, by default.
pub(crate) const DEFAULT_MAX_EXPERIMENTS: usize = 16;

/// The experiments running on this server, bounded per tenant and in total.
#[derive(Debug)]
pub(crate) struct Slots {
    per_tenant: usize,
    total: usize,
    running: Mutex<Running>,
}

/// How many experiments run, in total and per tenant.
#[derive(Debug, Default)]
struct Running {
    total: usize,
    tenants: HashMap<TenantId, usize>,
}

impl Slots {
    pub(crate) fn new(per_tenant: usize, total: usize) -> Self {
        Self {
            per_tenant,
            total,
            running: Mutex::new(Running::default()),
        }
    }

    /// Takes a slot of `tenant`, held until the returned guard drops. `rate_limited`
    /// when the tenant, or the whole server, already runs the most it may.
    fn take(self: &Arc<Self>, tenant: &TenantId) -> Result<Slot> {
        let mut running = self.running.lock().unwrap_or_else(PoisonError::into_inner);
        if running.total >= self.total {
            return Err(Error::rate_limited(format!(
                "this server already runs {} experiments; retry when one ends",
                self.total
            )));
        }
        if running.tenants.get(tenant).copied().unwrap_or(0) >= self.per_tenant {
            return Err(Error::rate_limited(format!(
                "this tenant already runs {} experiments; retry when one ends",
                self.per_tenant
            )));
        }
        *running.tenants.entry(tenant.clone()).or_default() += 1;
        running.total += 1;
        Ok(Slot {
            slots: Arc::clone(self),
            tenant: tenant.clone(),
        })
    }
}

/// One running experiment of a tenant; gives its slot back when dropped.
struct Slot {
    slots: Arc<Slots>,
    tenant: TenantId,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut running = self
            .slots
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        running.total = running.total.saturating_sub(1);
        if let Some(count) = running.tenants.get_mut(&self.tenant) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                running.tenants.remove(&self.tenant);
            }
        }
    }
}

/// The stores an experiment run on the server writes to.
struct Stores {
    datasets: Arc<dyn DatasetStore>,
    experiments: Arc<dyn ExperimentStore>,
    scores: Arc<dyn ScoreStore>,
}

fn stores(state: &ServerState) -> Result<Stores> {
    let missing = || {
        Error::unsupported(
            "this server does not run experiments: it needs dataset, experiment and score stores",
        )
    };
    Ok(Stores {
        datasets: Arc::clone(state.datasets().ok_or_else(missing)?),
        experiments: Arc::clone(state.experiments().ok_or_else(missing)?),
        scores: Arc::clone(state.scores().ok_or_else(missing)?),
    })
}

/// Starts an experiment and answers it `201` once it runs (or is already over).
pub(super) async fn start_experiment(
    State(state): State<ServerState>,
    CallerContext(context): CallerContext,
    ApiJson(request): ApiJson<CreateExperimentRequest>,
) -> ApiResult<(StatusCode, Json<Experiment>)> {
    require_tenant_owner(&context)?;
    let stores = stores(&state)?;
    request.validate()?;
    let target = target(&state, &request.target)?;
    let scorers = scorers(&state, &request)?;
    let version = version(stores.datasets.as_ref(), &context, &request).await?;
    let slot = state
        .experiment_slots()
        .take(&context.caller.scope.tenant_id)?;

    let (started, answer) = oneshot::channel();
    let observer = Arc::new(Observer {
        started: Mutex::new(Some(started)),
        experiment_id: Mutex::new(None),
        wakers: Arc::clone(state.experiment_wakers()),
        tenant: context.caller.scope.tenant_id.clone(),
    });
    let dataset_id = request.dataset_id.clone();
    let name = request.name.clone();
    let mut builder = ExperimentRunner::builder(target)
        .name(request.name)
        .dataset(request.dataset_id, version)
        .scorers(scorers)
        .metadata(request.metadata)
        .request_context(context)
        .observer(observer)
        .stores(stores.datasets, stores.experiments, stores.scores);
    if let Some(config) = request.config {
        builder = builder.config(config);
    }
    let runner = builder.build()?;
    // The run outlives the request: dropping the request never cancels it. A cancel
    // reaches it through the store, and recovery ends it if this server stops.
    let running = tokio::spawn(
        async move {
            let report = runner.run(CancellationToken::new()).await;
            drop(slot);
            log_end(&report, &dataset_id, &name);
            report
        }
        .in_current_span(),
    );
    let experiment = first_state(answer, running).await?;
    Ok((StatusCode::CREATED, Json(experiment)))
}

/// The registered agent or scorer that `target` names. A target the server cannot run
/// (`custom`, `workflow`, a variant of a newer version) is `unsupported`; an unknown
/// agent or scorer, the caller's input, is `invalid_input`, and so is an agent `version`:
/// the server records the version that ran, the caller does not pick one.
fn target(state: &ServerState, target: &ExperimentTarget) -> Result<Arc<dyn EvalTarget>> {
    match target {
        ExperimentTarget::Agent {
            version: Some(_), ..
        } => Err(Error::invalid_input(
            "an agent target takes no `version`: the server records the version that ran",
        )),
        ExperimentTarget::Agent {
            agent_id,
            version: None,
        } => {
            let agent = state.agent(agent_id).ok_or_else(|| {
                Error::invalid_input(format!("no agent `{agent_id}` is registered"))
            })?;
            let runs: Arc<dyn RunStore> = Arc::clone(state.store()) as Arc<dyn RunStore>;
            Ok(Arc::new(AgentTarget::new(agent, runs)))
        }
        ExperimentTarget::Scorer { scorer } => {
            let scorer = state.scorer(scorer).ok_or_else(|| {
                Error::invalid_input(format!("no scorer `{scorer}` is registered"))
            })?;
            Ok(Arc::new(ScorerTarget::new(scorer)))
        }
        _ => Err(Error::unsupported(
            "the server runs agent and scorer experiments only",
        )),
    }
}

/// The registered scorers the request names, in its order; `invalid_input` for an
/// unknown one.
fn scorers(state: &ServerState, request: &CreateExperimentRequest) -> Result<Vec<Arc<dyn Scorer>>> {
    request
        .scorers
        .iter()
        .map(|name| {
            state
                .scorer(name)
                .ok_or_else(|| Error::invalid_input(format!("no scorer `{name}` is registered")))
        })
        .collect()
}

/// The dataset version to run: the request's, or the dataset's latest. `not_found` for
/// an unknown dataset, `invalid_input` for one with no version yet. The runner checks a
/// version the request names.
async fn version(
    datasets: &dyn DatasetStore,
    context: &RequestContext,
    request: &CreateExperimentRequest,
) -> Result<DatasetVersion> {
    if let Some(version) = request.dataset_version {
        return Ok(version);
    }
    let dataset = datasets
        .get_dataset(&context.caller.scope.tenant_id, &request.dataset_id)
        .await?
        .ok_or_else(|| Error::not_found("dataset", &request.dataset_id))?;
    dataset.latest_version.ok_or_else(|| {
        Error::invalid_input(format!(
            "dataset `{}` has no version yet: write items first",
            request.dataset_id
        ))
    })
}

/// Sends the experiment to the request once, when it starts or (for one that never
/// started) ends, and wakes the experiment's event streams on this server when a result
/// is stored or the experiment ends.
struct Observer {
    started: Mutex<Option<oneshot::Sender<Experiment>>>,
    /// Set once the experiment starts, to wake its streams when events were dropped.
    experiment_id: Mutex<Option<ExperimentId>>,
    wakers: Arc<Wakers>,
    tenant: TenantId,
}

impl Observer {
    fn answer(&self, experiment: &Experiment) {
        let sender = self
            .started
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(sender) = sender {
            // The request may have gone; the experiment runs on.
            let _ = sender.send(experiment.clone());
        }
    }
}

impl ExperimentObserver for Observer {
    fn on_event(&self, event: &ExperimentEvent) {
        match event {
            ExperimentEvent::ExperimentStarted { experiment } => {
                *self
                    .experiment_id
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(experiment.id.clone());
                self.answer(experiment);
            }
            ExperimentEvent::ItemCompleted { result } => {
                self.wakers.wake(&self.tenant, &result.experiment_id);
            }
            ExperimentEvent::ExperimentFinished { experiment } => {
                self.answer(experiment);
                self.wakers.wake(&self.tenant, &experiment.id);
            }
            // A dropped event may be a stored result: let the streams read.
            ExperimentEvent::Dropped { .. } => {
                let id = self
                    .experiment_id
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                if let Some(id) = id {
                    self.wakers.wake(&self.tenant, &id);
                }
            }
            _ => {}
        }
    }
}

/// The experiment as soon as it runs; when the run ends first (it failed to start, or
/// finished at once), its report's experiment or its error.
async fn first_state(
    started: oneshot::Receiver<Experiment>,
    running: tokio::task::JoinHandle<Result<ExperimentReport>>,
) -> Result<Experiment> {
    if let Ok(experiment) = started.await {
        return Ok(experiment);
    }
    // The observer is gone without a word: the run ended before it started.
    let report = running
        .await
        .map_err(|err| Error::internal("the experiment task failed").with_source(err))??;
    Ok(report.experiment)
}

/// Logs how an experiment started on the server ended.
fn log_end(report: &Result<ExperimentReport>, dataset_id: &DatasetId, name: &str) {
    match report {
        Ok(report) => log_ended(&report.experiment),
        Err(err) => log_failed(err, dataset_id, name),
    }
}

fn log_ended(experiment: &Experiment) {
    tracing::info!(
        experiment_id = %experiment.id,
        status = experiment.status.as_str(),
        "experiment ended"
    );
}

fn log_failed(err: &Error, dataset_id: &DatasetId, name: &str) {
    tracing::warn!(error = %err, %dataset_id, name, "experiment failed to run");
}
