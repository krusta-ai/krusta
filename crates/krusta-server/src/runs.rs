//! Live runs: starting them, numbering and buffering their events, resuming streams.
//!
//! Runs are detached from HTTP connections. Each run has an in-memory event log; clients
//! read it from any position with [`RunManager::subscribe`], which is what makes SSE
//! streams resumable with `Last-Event-ID`.

use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::{CreateRunRequest, InputMessage, RunInfo, RunResult, Suspension};
use krusta_core::audit::{AccessDecision, AuditAction, AuditEvent, AuditTarget};
use krusta_core::claim::{ClaimOutcome, ClaimTtl, RunClaim};
use krusta_core::connector::{AuditSink, QueuedRun, Resource, Store, Thread};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId, WorkerId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::Principal;
use krusta_core::run::{Run, RunStatus, RunTarget, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::time::Timestamp;
use krusta_core::tool::{TOOL_APPROVAL_REASON, ToolApprovalRequest, ToolApprovalResponse};
use krusta_core::{Error, ErrorBody, ErrorCode, Result};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::Instrument;

use crate::access;
use crate::claims::{self, HeldClaim};
use crate::error::public_error_body;
use crate::scoped::Scoped;

/// Limits of the in-memory event logs.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamConfig {
    /// Most events kept per run. Older ones are dropped, and resuming before them answers
    /// `conflict`.
    pub max_events_per_run: usize,
    /// How long a finished run's events stay available, counted from its last event.
    pub retain_finished_for: Duration,
    /// Interval of SSE keep-alive comments.
    pub keep_alive: Duration,
    /// Most runs whose logs are kept at once. Starting a run beyond it answers
    /// `rate_limited`. Approximate under concurrent starts. Suspended runs keep their slot
    /// until they are resumed to completion or cancelled, except runs started with
    /// [`RunManager::start_stored`], which leave when their segment ends.
    pub max_live_runs: usize,
    /// How long the claim of a run started with [`RunManager::start_stored`] lasts unless
    /// renewed (RFC 0012); renewed every third of it. Default 15 seconds.
    pub claim_ttl: ClaimTtl,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            max_events_per_run: 10_000,
            retain_finished_for: Duration::from_secs(300),
            keep_alive: Duration::from_secs(15),
            max_live_runs: 10_000,
            claim_ttl: ClaimTtl::DEFAULT,
        }
    }
}

impl StreamConfig {
    /// Sets [`StreamConfig::max_events_per_run`]. Zero makes [`ServerBuilder::build`]
    /// fail with `invalid_input`.
    ///
    /// [`ServerBuilder::build`]: crate::ServerBuilder::build
    #[must_use]
    pub fn max_events_per_run(mut self, max: usize) -> Self {
        self.max_events_per_run = max;
        self
    }

    /// Sets [`StreamConfig::retain_finished_for`].
    #[must_use]
    pub fn retain_finished_for(mut self, duration: Duration) -> Self {
        self.retain_finished_for = duration;
        self
    }

    /// Sets [`StreamConfig::max_live_runs`]. Zero makes [`ServerBuilder::build`] fail
    /// with `invalid_input`.
    ///
    /// [`ServerBuilder::build`]: crate::ServerBuilder::build
    #[must_use]
    pub fn max_live_runs(mut self, max: usize) -> Self {
        self.max_live_runs = max;
        self
    }

    /// Sets [`StreamConfig::claim_ttl`].
    #[must_use]
    pub fn claim_ttl(mut self, ttl: ClaimTtl) -> Self {
        self.claim_ttl = ttl;
        self
    }

    /// Sets [`StreamConfig::keep_alive`]. Zero makes [`ServerBuilder::build`] fail with
    /// `invalid_input`.
    ///
    /// [`ServerBuilder::build`]: crate::ServerBuilder::build
    #[must_use]
    pub fn keep_alive(mut self, interval: Duration) -> Self {
        self.keep_alive = interval;
        self
    }

    /// Checks the settings: `max_events_per_run`, `max_live_runs` and `keep_alive` must not
    /// be zero. `retain_finished_for` may be: finished runs are then dropped at once.
    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_events_per_run == 0 {
            return Err(Error::invalid_input(
                "stream config: max_events_per_run must be at least 1",
            ));
        }
        if self.max_live_runs == 0 {
            return Err(Error::invalid_input(
                "stream config: max_live_runs must be at least 1",
            ));
        }
        if self.keep_alive.is_zero() {
            return Err(Error::invalid_input(
                "stream config: keep_alive must be longer than zero",
            ));
        }
        Ok(())
    }
}

/// Mutable state of one live run. Every change of status happens together with the event
/// that announces it, under one lock, so readers never see one without the other.
struct EntryState {
    run: Run,
    agent: Arc<dyn AgentRunner>,
    /// Seq of `events[0]`.
    first_seq: u64,
    events: VecDeque<EventEnvelope>,
    next_seq: u64,
    /// Where the current stream segment is.
    phase: Phase,
    finished_at: Option<Instant>,
    /// Completed messages of the run, capped like the event log.
    messages: VecDeque<Message>,
    /// Why the run is suspended; `Some` exactly while it is.
    suspension: Option<Suspension>,
    /// Where the run's usage comes from.
    usage_source: UsageSource,
    /// Whether a queued run's final state was stored and the run left the table.
    release: Release,
    /// The status of the run as this server last stored it: the `from` of a fenced write.
    stored_status: RunStatus,
}

/// Where a run started from a queue is in leaving the table. Runs started by requests
/// stay `InTable`.
#[derive(Debug)]
enum Release {
    /// Its final state is not stored yet.
    InTable,
    /// Its final state was written (or the write failed with `write_error`) and it left.
    Left { write_error: Option<Error> },
}

/// Where a live run's current stream segment is. A requested cancel wins over a later
/// suspend or resume; once `close` records it the phase is `Closed` and the run terminal.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    /// The agent's stream is being driven.
    Streaming,
    /// A cancel was requested while streaming; the drive task stops at its next poll.
    StreamingCancelRequested,
    /// The segment ended (`suspended` or `run_finished` was appended).
    Closed,
    /// The run is suspended and a resume is calling the agent; a second resume is refused.
    Resuming,
    /// A cancel was requested while a resume was calling the agent; the resume records it.
    ResumingCancelRequested,
}

impl Phase {
    /// The segment ended: no more events until a resume succeeds.
    fn segment_closed(self) -> bool {
        match self {
            Self::Closed | Self::Resuming | Self::ResumingCancelRequested => true,
            Self::Streaming | Self::StreamingCancelRequested => false,
        }
    }

    /// A resume is calling the agent.
    fn resuming(self) -> bool {
        match self {
            Self::Resuming | Self::ResumingCancelRequested => true,
            Self::Streaming | Self::StreamingCancelRequested | Self::Closed => false,
        }
    }

    /// A cancel was requested and not yet recorded.
    fn cancel_requested(self) -> bool {
        match self {
            Self::StreamingCancelRequested | Self::ResumingCancelRequested => true,
            Self::Streaming | Self::Closed | Self::Resuming => false,
        }
    }
}

/// How a runner reports usage (see the `runner` module contract).
#[derive(Clone, Copy, PartialEq, Eq)]
enum UsageSource {
    /// Only in `RunFinished`: add it at the end.
    RunFinished,
    /// In `usage` events, one per model call: sum them and ignore `RunFinished.usage`.
    Events,
}

impl EntryState {
    /// The run as listed: a suspension shows only while the run waits to be resumed.
    fn info(&self) -> RunInfo {
        let waiting = !self.phase.resuming() && !self.phase.cancel_requested();
        RunInfo {
            run: self.run.clone(),
            suspension: self.suspension.clone().filter(|_| waiting),
        }
    }
    /// Appends an event with the next `seq`, dropping the oldest beyond `max`.
    fn append(&mut self, event: RunEvent, max: usize) {
        let envelope = EventEnvelope {
            run_id: self.run.id.clone(),
            seq: self.next_seq,
            event,
        };
        self.next_seq += 1;
        self.events.push_back(envelope);
        while self.events.len() > max {
            self.events.pop_front();
            self.first_seq += 1;
        }
    }

    /// Moves the run to the outcome's status, appends the matching event and closes the
    /// segment. A requested cancel turns a suspend (or a failure to resume) into a cancel.
    fn close(&mut self, outcome: Outcome, max: usize) {
        let outcome = match outcome {
            Outcome::Suspended { .. } if self.phase.cancel_requested() => Outcome::Cancelled,
            other => other,
        };
        let id = self.run.id.clone();
        let event = match outcome {
            Outcome::Completed(usage) => {
                if self.usage_source == UsageSource::RunFinished {
                    self.run.usage += usage;
                }
                log_transition(&id, self.run.transition(RunStatus::Completed));
                RunEvent::RunFinished {
                    status: RunStatus::Completed,
                    usage: self.run.usage,
                    error: None,
                }
            }
            Outcome::Cancelled => {
                log_transition(&id, self.run.transition(RunStatus::Cancelled));
                cancelled_event(self.run.usage)
            }
            Outcome::Failed(body, usage) => {
                if let Some(usage) = usage.filter(|_| self.usage_source == UsageSource::RunFinished)
                {
                    self.run.usage += usage;
                }
                tracing::warn!(run_id = %id, code = %body.code, error = %body.message, "run failed");
                // The run record is served to clients too: keep only the public message.
                let public = public_error_body(&body);
                log_transition(&id, self.run.fail(&Error::from(public.clone())));
                RunEvent::RunFinished {
                    status: RunStatus::Failed,
                    usage: self.run.usage,
                    error: Some(public),
                }
            }
            Outcome::Suspended { reason, payload } => {
                log_transition(&id, self.run.transition(RunStatus::Suspended));
                self.suspension = Some(Suspension {
                    reason: reason.clone(),
                    payload: payload.clone(),
                });
                RunEvent::Suspended { reason, payload }
            }
        };
        if self.run.status() != RunStatus::Suspended {
            self.suspension = None;
        }
        self.append(event, max);
        self.phase = Phase::Closed;
        if self.run.status().is_terminal() {
            self.finished_at = Some(Instant::now());
        }
    }
}

fn changed_during_cancel(run_id: &RunId) -> Error {
    Error::conflict(format!(
        "run `{run_id}` changed while it was being cancelled"
    ))
}

fn log_store_error(run_id: &RunId, err: &Error, what: &str) {
    tracing::error!(run_id = %run_id, error = %err, "{what}");
}

fn log_transition(run_id: &RunId, result: Result<()>) {
    if let Err(err) = result {
        tracing::error!(run_id = %run_id, error = %err, "illegal run transition");
    }
}

/// Result of looking up a live run for a caller.
enum Lookup {
    /// Live and started by the caller.
    Live(Arc<Entry>),
    /// Live but started by another caller.
    Hidden,
    /// Not live in this process (maybe in the store).
    NotLive,
}

/// How a live run was started.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Origin {
    /// By [`RunManager::start`]: the run stays in the table until its retention ends.
    Request,
    /// By [`RunManager::start_stored`] from a queued-run record: the record is deleted when
    /// the run reaches a terminal status, and the run leaves the table when its segment
    /// ends.
    Queued,
}

struct Entry {
    /// The run's tenant and who started it (copies of `run.tenant_id` and `run.owner`,
    /// readable without the lock).
    tenant_id: TenantId,
    owner: Option<Principal>,
    origin: Origin,
    state: Mutex<EntryState>,
    /// Bumped after every change, to wake subscribers.
    version: watch::Sender<u64>,
    /// Set to `true` (never back) to stop the task draining the agent stream.
    cancel: watch::Sender<bool>,
    /// Serializes writes to the store; each write takes the latest snapshot.
    persist: tokio::sync::Mutex<()>,
    /// The run's claim, for a run started from a queue on a store that keeps claims. Every
    /// write of the run then carries its fence.
    claim: Option<HeldClaim>,
}

impl Entry {
    fn lock(&self) -> MutexGuard<'_, EntryState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `change` under the lock, then wakes subscribers.
    fn update<T>(&self, change: impl FnOnce(&mut EntryState) -> T) -> T {
        let out = change(&mut self.lock());
        self.version.send_modify(|v| *v = v.wrapping_add(1));
        out
    }
}

/// Key of the live-run table: the run's tenant and id.
type LiveKey = (TenantId, RunId);

/// Owns live runs and their event logs. One per [`Server`](crate::Server).
pub struct RunManager {
    store: Arc<dyn Store>,
    config: StreamConfig,
    /// Live runs by tenant and id: run ids are unique per tenant only (RFC 0011), so two
    /// tenants' runs of the same id are two entries, and a lookup only sees the caller's.
    runs: Mutex<HashMap<LiveKey, Arc<Entry>>>,
    /// Where approvals and denied accesses are recorded, when configured.
    audit: Option<Arc<dyn AuditSink>>,
    /// This server's identity when it claims runs.
    worker: WorkerId,
}

/// How long the server waits for an [`AuditSink`] to record one event.
const AUDIT_TIMEOUT: Duration = Duration::from_secs(10);

impl std::fmt::Debug for RunManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunManager")
            .field("config", &self.config)
            .field("worker", &self.worker)
            .finish_non_exhaustive()
    }
}

impl RunManager {
    pub(crate) fn new(
        store: Arc<dyn Store>,
        config: StreamConfig,
        audit: Option<Arc<dyn AuditSink>>,
    ) -> Self {
        Self {
            store,
            config,
            runs: Mutex::new(HashMap::new()),
            audit,
            worker: WorkerId::generate(),
        }
    }

    /// The stream limits in use.
    pub fn config(&self) -> &StreamConfig {
        &self.config
    }

    /// The store bound to `tenant`: every store call of the manager goes through it, so a
    /// run is never read or written in another tenant than the one it was started in.
    fn store_in(&self, tenant: &TenantId) -> Scoped<'_, dyn Store> {
        Scoped::new(self.store.as_ref(), tenant.clone())
    }

    /// This server's identity when it claims runs.
    pub(crate) fn worker(&self) -> &WorkerId {
        &self.worker
    }

    fn runs(&self) -> MutexGuard<'_, HashMap<LiveKey, Arc<Entry>>> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The live run `id` of the caller's tenant if `caller` started it. A run of another
    /// caller is [`Lookup::Hidden`], answered like an unknown run, and its `action` is
    /// audited as denied; a run of another tenant has a different key and is never found.
    fn entry_for(
        &self,
        id: &RunId,
        caller: &RequestContext,
        action: Option<AuditAction>,
    ) -> Lookup {
        let key = (caller.caller.scope.tenant_id.clone(), id.clone());
        let entry = self.runs().get(&key).cloned();
        match entry {
            Some(entry) if caller.caller.owns(&entry.tenant_id, entry.owner.as_ref()) => {
                Lookup::Live(entry)
            }
            Some(_) => {
                if let Some(action) = action {
                    self.audit_denied(caller, action, run_target(id));
                }
                Lookup::Hidden
            }
            None => Lookup::NotLive,
        }
    }

    /// Records that `caller` was denied `action` on `target`, when an audit sink is set and
    /// the caller has a principal (authentication on).
    ///
    /// The event is recorded in a spawned task, so a client that disconnects cannot skip
    /// it. A failure is only logged: the caller is answered like for an unknown target
    /// either way, so the audit log never reveals that the target exists.
    fn audit_denied(&self, caller: &RequestContext, action: AuditAction, target: AuditTarget) {
        let (Some(sink), Some(principal)) = (&self.audit, &caller.caller.principal) else {
            return;
        };
        let event = AuditEvent::new(
            caller.caller.scope.tenant_id.clone(),
            principal.clone(),
            action,
            target,
            AccessDecision::Deny,
        );
        let sink = Arc::clone(sink);
        spawn_in_span(async move {
            if let Err(err) = record_bounded(sink.as_ref(), &event, AUDIT_TIMEOUT).await {
                tracing::warn!(code = %err.code(), error = %err, "could not record a denied access");
            }
        });
    }

    /// Records the approver's answer to each pending tool call of a suspended run, before
    /// the agent resumes: no approval takes effect without its audit event. An event
    /// records the answer given, not that the agent acted on it: a resume that fails later
    /// (or fails after some of its events) leaves them recorded, and a retry records them
    /// again.
    ///
    /// Only an approval resume is recorded: the suspension is a tool approval
    /// ([`TOOL_APPROVAL_REASON`]) and `payload` a [`ToolApprovalResponse`] that passes
    /// [`ToolApprovalResponse::check`]. Anything else is left to the agent, which
    /// rejects it. Without a sink or a principal (authentication off) nothing is
    /// recorded. A sink error other than a timeout is `backend`.
    async fn audit_approvals(
        &self,
        run_id: &RunId,
        suspension: Option<&Suspension>,
        payload: &Value,
        caller: &RequestContext,
    ) -> Result<()> {
        let (Some(sink), Some(principal)) = (&self.audit, &caller.caller.principal) else {
            return Ok(());
        };
        for event in approval_events(run_id, suspension, payload, principal, caller) {
            record_bounded(sink.as_ref(), &event, AUDIT_TIMEOUT)
                .await
                // Any failure but a timeout is the sink's (`backend`), never ours, so it
                // leaves the run suspended instead of failing it like an `internal` error.
                .map_err(|err| match err.code() {
                    ErrorCode::Timeout | ErrorCode::Backend => err,
                    _ => Error::backend(err),
                })?;
        }
        Ok(())
    }

    /// Drops logs of runs that finished longer ago than the retention.
    fn prune(&self) {
        let retain = self.config.retain_finished_for;
        self.runs().retain(|_, entry| {
            entry
                .lock()
                .finished_at
                .is_none_or(|at| at.elapsed() < retain)
        });
    }

    /// Validates the request, stores a pending run, starts the agent and returns the run
    /// id. The run continues in a background task.
    ///
    /// The work runs in its own task, so a caller that goes away (a client disconnect, a
    /// timeout layer) never leaves a run half-started.
    pub async fn start(
        self: &Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        request: CreateRunRequest,
        context: RequestContext,
    ) -> Result<RunId> {
        let manager = Arc::clone(self);
        spawn_in_span(async move { manager.start_detached(agent, request, context).await })
            .await
            .map_err(|err| Error::internal("starting the run panicked").with_source(err))?
    }

    async fn start_detached(
        self: Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        request: CreateRunRequest,
        context: RequestContext,
    ) -> Result<RunId> {
        // Validate first: invalid input is answered as such, never as `rate_limited`.
        let messages = into_messages(request.messages)?;
        self.check_capacity()?;

        let resource_id = self
            .resolve_thread(request.thread_id.as_ref(), request.resource_id, &context)
            .await?;

        let mut run = Run::for_agent(agent.id().clone());
        run.thread_id = request.thread_id.clone();
        run.resource_id = resource_id.clone();
        run.tenant_id = context.caller.scope.tenant_id.clone();
        run.owner = context.caller.owner();
        let store = self.store_in(&context.caller.scope.tenant_id);
        store.put_run(&run).await?;

        let input = RunInput::new(run.id.clone(), messages)
            .with_thread(request.thread_id)
            .with_resource(resource_id)
            .with_context(context);
        let stream = match start_agent(agent.as_ref(), input).await {
            Ok(stream) => stream,
            Err(err) => {
                run.fail(&Error::from(crate::error::public_body(&err)))?;
                // A cleanup error is logged and never hides the agent's error.
                if let Err(store_err) = store.put_run(&run).await {
                    log_store_error(&run.id, &store_err, "could not store the failed run");
                }
                return Err(err);
            }
        };
        run.transition(RunStatus::Running)?;

        let run_id = run.id.clone();
        let entry = self.insert(run, agent, Origin::Request, None);
        // The drive task runs on its own; nothing waits for it.
        drop(self.spawn_drive(Arc::clone(&entry), stream));
        self.persist(&entry).await;
        Ok(run_id)
    }

    /// Fails with `rate_limited` when the table already holds `max_live_runs` runs.
    fn check_capacity(&self) -> Result<()> {
        self.prune();
        if self.runs().len() >= self.config.max_live_runs {
            return Err(Error::rate_limited("too many live runs; retry later"));
        }
        Ok(())
    }

    /// Puts a run that was just started into the table.
    fn insert(
        &self,
        run: Run,
        agent: Arc<dyn AgentRunner>,
        origin: Origin,
        claim: Option<HeldClaim>,
    ) -> Arc<Entry> {
        let run_id = run.id.clone();
        let tenant_id = run.tenant_id.clone();
        let stored_status = run.status();
        let entry = Arc::new(Entry {
            tenant_id: tenant_id.clone(),
            owner: run.owner.clone(),
            origin,
            state: Mutex::new(EntryState {
                run,
                agent,
                first_seq: 0,
                events: VecDeque::new(),
                next_seq: 0,
                phase: Phase::Streaming,
                finished_at: None,
                messages: VecDeque::new(),
                suspension: None,
                usage_source: UsageSource::RunFinished,
                release: Release::InTable,
                stored_status,
            }),
            version: watch::Sender::new(0),
            cancel: watch::Sender::new(false),
            persist: tokio::sync::Mutex::new(()),
            claim,
        });
        self.runs().insert((tenant_id, run_id), Arc::clone(&entry));
        entry
    }

    /// Stores a run to be started later, for example by a queue worker, without running
    /// it: validates `request` like [`RunManager::start`], stores the queued-run record
    /// ([`QueuedRun`]: the request and the caller's full context), resolves or creates the
    /// thread with `caller` as its owner (owner checks included), stores a `pending` run
    /// owned by `caller`, and returns the run id.
    ///
    /// The record is written first, so a store that cannot keep queued runs answers
    /// `unsupported` before anything else is written; when a later step fails, the record
    /// is deleted again. [`RunManager::start_stored`] starts the run.
    pub async fn store_pending(
        &self,
        agent: &Arc<dyn AgentRunner>,
        request: CreateRunRequest,
        caller: RequestContext,
    ) -> Result<RunId> {
        into_messages(request.messages.clone())?;
        let mut run = Run::for_agent(agent.id().clone());
        run.thread_id = request.thread_id.clone();
        run.tenant_id = caller.caller.scope.tenant_id.clone();
        run.owner = caller.caller.owner();
        // The record first: a store that cannot keep it answers `unsupported` before
        // anything (thread or run) is written.
        let queued = QueuedRun::new(request.clone(), caller.clone());
        let store = self.store_in(&caller.caller.scope.tenant_id);
        store.put_queued_run(&run.id, &queued).await?;
        // Deletes the record if this future is dropped before the run is stored.
        let mut record = RecordGuard {
            store: Arc::clone(&self.store),
            tenant_id: run.tenant_id.clone(),
            run_id: Some(run.id.clone()),
            span: tracing::Span::current(),
        };
        let stored = async {
            run.resource_id = self
                .resolve_thread(request.thread_id.as_ref(), request.resource_id, &caller)
                .await?;
            store.put_run(&run).await
        }
        .await;
        // Nothing will start a run that was never stored: on an error the guard deletes
        // its record.
        stored?;
        record.run_id = None;
        Ok(run.id)
    }

    /// Starts run `run_id` of `tenant`, stored by [`RunManager::store_pending`] (a job
    /// carries the tenant with the run id, since run ids are unique per tenant): moves it
    /// from `pending` to `running` with a conditional write ([`RunStore::transition_run`])
    /// and starts `agent` with the request and the [`RequestContext`] of its queued-run
    /// record.
    ///
    /// Returns `Ok(None)` when the run is no longer `pending` (already started or
    /// cancelled): at-least-once queues may deliver a job twice. Fails with `not_found`
    /// when the run or its record is missing in `tenant` (a run of another tenant
    /// included), `invalid_input` when the run is for another agent, and `rate_limited`
    /// (the run stays `pending`) when the table is full. When the agent fails to start,
    /// the run is stored as `failed`, its record deleted and the error returned.
    ///
    /// The work runs in its own task, like [`RunManager::start`]: a caller that goes away
    /// never leaves the run `running` with nothing driving it.
    ///
    /// On a store that keeps run claims (RFC 0012), the run is claimed first and only the
    /// worker that claims it starts it (`Ok(None)` for the others). The claim lasts
    /// [`StreamConfig::claim_ttl`] and is renewed on a task of its own every third of it;
    /// every write of the run carries the claim's fence, and the claim is released once the
    /// run is stored at the end of its segment. If another worker takes the run, this one
    /// stops it, stores nothing more, and [`StoredRunGuard::wait`] fails with `conflict`.
    ///
    /// [`RunStore::transition_run`]: krusta_core::connector::RunStore::transition_run
    pub async fn start_stored(
        self: &Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        tenant: &TenantId,
        run_id: &RunId,
    ) -> Result<Option<StoredRunGuard>> {
        let manager = Arc::clone(self);
        let tenant = tenant.clone();
        let run_id = run_id.clone();
        spawn_in_span(async move { manager.start_stored_detached(agent, tenant, run_id).await })
            .await
            .map_err(|err| Error::internal("starting the stored run panicked").with_source(err))?
    }

    async fn start_stored_detached(
        self: Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        tenant: TenantId,
        run_id: RunId,
    ) -> Result<Option<StoredRunGuard>> {
        let store = self.store_in(&tenant);
        let Some(run) = store.get_run(&run_id).await? else {
            return Err(Error::not_found("run", &run_id));
        };
        if run.status() != RunStatus::Pending {
            return Ok(None);
        }
        let Some(queued) = store.get_queued_run(&run_id).await? else {
            // Cancelled (which deletes the record) since the run was read: skip it.
            return match store.get_run(&run_id).await? {
                None => Err(Error::not_found("run", &run_id)),
                Some(run) if run.status() == RunStatus::Pending => {
                    Err(Error::not_found("queued run", &run_id))
                }
                Some(_) => Ok(None),
            };
        };
        let messages = stored_messages(&agent, &run, queued.request.messages)?;
        self.check_capacity()?;

        let Some(claim) = self.claim_stored(&tenant, &run_id).await? else {
            return Ok(None);
        };
        let request = StoredRequest {
            messages,
            context: queued.context,
        };
        self.launch_stored(agent, tenant, run, request, claim).await
    }

    /// Moves a stored `pending` or `running` run to `running` (under `claim`'s fence when it
    /// has one), starts `agent` on it and drives it like [`RunManager::start_stored`].
    /// `Ok(None)` when the stored run changed meanwhile. The claim is released when the run
    /// does not start. Every write is bound to `tenant`, the tenant the run was read in.
    async fn launch_stored(
        self: Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        tenant: TenantId,
        run: Run,
        request: StoredRequest,
        claim: Option<HeldClaim>,
    ) -> Result<Option<StoredRunGuard>> {
        let StoredRequest { messages, context } = request;
        let from = run.status();
        let mut running = run;
        if from != RunStatus::Running
            && let Err(err) = running.transition(RunStatus::Running)
        {
            if let Some(held) = &claim {
                held.release(self.store.as_ref()).await;
            }
            return Err(err);
        }
        let moved = self
            .transition_stored(&tenant, &running, from, claim.as_ref())
            .await;
        if !matches!(moved, Ok(true)) {
            // Not moved: the run is unchanged, so the claim is released. An error may hide
            // a write that went through: the claim is left to lapse, for recovery.
            if let Some(held) = &claim {
                held.finish(self.store.as_ref(), moved.is_ok()).await;
            }
            return moved.map(|_| None);
        }

        let run_id = running.id.clone();
        let input = RunInput::new(run_id.clone(), messages)
            .with_thread(running.thread_id.clone())
            .with_resource(running.resource_id.clone())
            .with_context(context);
        let stream = match start_agent(agent.as_ref(), input).await {
            Ok(stream) => stream,
            Err(err) => {
                return Err(self.fail_start(&tenant, running, err, claim.as_ref()).await);
            }
        };
        // The run is already stored as `running`: nothing to persist yet.
        let entry = self.insert(running, agent, Origin::Queued, claim);
        let drive = self.spawn_drive(Arc::clone(&entry), stream);
        Ok(Some(StoredRunGuard {
            manager: self,
            entry,
            drive: Some(drive),
            span: tracing::Span::current(),
        }))
    }

    /// Stores `running` as failed with the agent's start error `err`, deletes its queued-run
    /// record, gives up its claim, and returns `err`. Conditional: a run cancelled meanwhile
    /// stays cancelled. A cleanup error is logged and never hides the agent's error. When
    /// the failed run cannot be stored, the run stays `running` with its record, like any
    /// unfinished run, and its claim is left to lapse so recovery restarts it.
    async fn fail_start(
        &self,
        tenant: &TenantId,
        running: Run,
        err: Error,
        claim: Option<&HeldClaim>,
    ) -> Error {
        let run_id = running.id.clone();
        let mut failed = running;
        if let Err(fail_err) = failed.fail(&Error::from(crate::error::public_body(&err))) {
            if let Some(held) = claim {
                held.abandon();
            }
            return fail_err;
        }
        let stored = match self
            .transition_stored(tenant, &failed, RunStatus::Running, claim)
            .await
        {
            Ok(_) => {
                self.delete_queued_run(tenant, &run_id).await;
                true
            }
            Err(store_err) => {
                log_store_error(&run_id, &store_err, "could not store the failed run");
                false
            }
        };
        if let Some(held) = claim {
            held.finish(self.store.as_ref(), stored).await;
        }
        err
    }

    /// Restarts the run of `lapsed`, a claim that lapsed while its run was active (RFC 0012,
    /// recovery), with `agent`: takes the claim with a TTL doubled per takeover, so a run
    /// that keeps losing its workers gets more time, and starts the run again from its
    /// queued-run record, from the start. The growth counts from the listed claim's
    /// takeovers. `Ok(None)` when another worker took it first or
    /// it is no longer active. A run whose record is gone or corrupt can never restart: it
    /// is stored as failed. `rate_limited` at capacity, before the claim is touched, so the
    /// run stays listed for a later round.
    pub(crate) async fn restart_lapsed(
        self: Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        lapsed: RunClaim,
    ) -> Result<Option<StoredRunGuard>> {
        let (tenant, run_id) = (&lapsed.tenant_id, &lapsed.run_id);
        self.check_capacity()?;
        let ttl = claims::grown_ttl(self.config.claim_ttl, lapsed.takeovers.saturating_add(1));
        let taken_at = tokio::time::Instant::now();
        let ClaimOutcome::Claimed(claim) = self
            .store
            .claim_run(tenant, run_id, &self.worker, ttl)
            .await?
        else {
            return Ok(None);
        };
        let held = HeldClaim::keep(Arc::clone(&self.store), &claim, ttl, taken_at);
        // Read under the claim: the run's last worker can no longer change it.
        let read = async {
            let run = self.store.get_run(tenant, run_id).await?;
            let queued = self.store.get_queued_run(tenant, run_id).await?;
            Ok::<_, Error>((run, queued))
        }
        .await;
        let (run, queued) = match read {
            // A claim that was released since it was listed is a fresh one (no takeover):
            // its worker stored the run's last state, so there is nothing to restart.
            Ok((Some(run), queued)) if claim.takeovers > 0 && is_restartable(&run) => (run, queued),
            Ok(_) => {
                held.release(self.store.as_ref()).await;
                return Ok(None);
            }
            Err(err) => {
                held.abandon();
                return Err(err);
            }
        };
        let messages = queued
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Backend,
                    "the queued run of an active run is gone",
                )
            })
            .and_then(|queued| {
                let messages = stored_messages(&agent, &run, queued.request.messages)?;
                Ok(StoredRequest {
                    messages,
                    context: queued.context,
                })
            });
        let request = match messages {
            Ok(request) => request,
            Err(err) => return self.fail_unrestartable(tenant, run, err, &held).await,
        };
        let guard = self
            .launch_stored(agent, tenant.clone(), run, request, Some(held))
            .await?;
        if guard.is_some() {
            tracing::warn!(
                run_id = %run_id,
                takeovers = claim.takeovers,
                ttl_ms = ttl.as_millis(),
                "restarted a run whose worker let its claim lapse"
            );
        }
        Ok(guard)
    }

    /// Stores `run`, which recovery cannot restart, as failed with `err` under `held`'s
    /// fence, deletes its queued-run record, gives up the claim, and returns `err`.
    /// `Ok(None)` when the run changed meanwhile (a cancel), which explains the missing
    /// record. When the failed run cannot be stored, the claim is left to lapse.
    async fn fail_unrestartable(
        &self,
        tenant: &TenantId,
        run: Run,
        err: Error,
        held: &HeldClaim,
    ) -> Result<Option<StoredRunGuard>> {
        let from = run.status();
        let mut failed = run;
        if failed
            .fail(&Error::from(crate::error::public_body(&err)))
            .is_err()
        {
            held.abandon();
            return Err(err);
        }
        let moved = self
            .transition_stored(tenant, &failed, from, Some(held))
            .await;
        match &moved {
            Ok(true) => self.delete_queued_run(tenant, &failed.id).await,
            Ok(false) => {}
            Err(store_err) => {
                log_store_error(&failed.id, store_err, "could not store the failed run");
            }
        }
        held.finish(self.store.as_ref(), moved.is_ok()).await;
        match moved {
            Ok(false) => Ok(None),
            Ok(true) | Err(_) => Err(err),
        }
    }

    /// Claims a stored run before it starts, so of two workers given the same job only one
    /// runs it, and a worker that loses the run later cannot overwrite it (RFC 0012).
    /// `Ok(None)` when another worker holds the run or it finished; `Ok(Some(None))` when
    /// the store cannot keep claims, so the run runs unclaimed.
    async fn claim_stored(
        &self,
        tenant: &TenantId,
        run_id: &RunId,
    ) -> Result<Option<Option<HeldClaim>>> {
        let ttl = self.config.claim_ttl;
        let taken_at = tokio::time::Instant::now();
        match claims::claim(self.store.as_ref(), tenant, run_id, &self.worker, ttl).await? {
            None => Ok(Some(None)),
            Some(ClaimOutcome::Claimed(claim)) => Ok(Some(Some(HeldClaim::keep(
                Arc::clone(&self.store),
                &claim,
                ttl,
                taken_at,
            )))),
            Some(_) => Ok(None),
        }
    }

    /// Replaces the stored run with `to` if its status is `from`, under `claim`'s fence
    /// when the run has one. Bound to `tenant`, the entry's tenant, not `to`'s own field.
    async fn transition_stored(
        &self,
        tenant: &TenantId,
        to: &Run,
        from: RunStatus,
        claim: Option<&HeldClaim>,
    ) -> Result<bool> {
        match claim {
            Some(held) if held.is_lost() => Err(claims::lost_error(held.fence())),
            Some(held) => {
                self.store
                    .transition_fenced_run(tenant, &to.id, from, to, held.fence())
                    .await
            }
            None => self.store_in(tenant).transition_run(&to.id, from, to).await,
        }
    }

    /// Cleans up after a guard dropped before `wait` returned, or a drive task that died:
    /// the drive task is already aborted, maybe in the middle of storing the run. A
    /// segment still open is closed as `failed` with `err` at once; then the run is
    /// released ([`RunManager::release`]) on a spawned task, since `Drop` cannot await.
    ///
    /// Until the abort lands, a drive task being polled on another thread may still append
    /// an event after the `run_finished` one; its own close is skipped, since the segment
    /// is already closed.
    ///
    /// The cleanup runs in `span` (the span the run was started in), since a guard may be
    /// dropped outside any span, for example by the runtime discarding a task's output.
    fn abandon(self: &Arc<Self>, entry: &Arc<Entry>, err: &Error, span: &tracing::Span) {
        let max = self.config.max_events_per_run;
        entry.update(|state| {
            if !state.phase.segment_closed() {
                state.close(Outcome::Failed(err.to_body(), None), max);
            }
        });
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            let run_id = entry.lock().run.id.clone();
            tracing::error!(run_id = %run_id, "no runtime to store the abandoned run on");
            return;
        };
        let manager = Arc::clone(self);
        let entry = Arc::clone(entry);
        drop(
            handle.spawn(
                async move {
                    // Once the drive task released the run, the store may hold a newer state (a
                    // cancel from another process): `release` then writes nothing.
                    manager.release(&entry).await;
                }
                .instrument(span.clone()),
            ),
        );
    }

    /// Checks the thread against the resource, creating it (owned by `caller`) when
    /// missing. Returns the resource of the run. Another caller's thread is `not_found`; a
    /// resource id is scoped by its owner, so it needs no check (RFC 0006, "Resources").
    async fn resolve_thread(
        &self,
        thread_id: Option<&ThreadId>,
        resource_id: Option<ResourceId>,
        caller: &RequestContext,
    ) -> Result<Option<ResourceId>> {
        let store = self.store_in(&caller.caller.scope.tenant_id);
        let Some(thread_id) = thread_id else {
            return Ok(resource_id);
        };
        if let Some(thread) = store.get_thread(thread_id).await? {
            // The owner check comes first: the `conflict` below is only for the caller's
            // own threads.
            if !caller.caller.owns(&thread.tenant_id, thread.owner.as_ref()) {
                let target = AuditTarget::Thread {
                    thread_id: thread_id.clone(),
                };
                self.audit_denied(caller, AuditAction::Run, target);
                return Err(Error::not_found("thread", thread_id));
            }
            if resource_id
                .as_ref()
                .is_some_and(|given| *given != thread.resource_id)
            {
                return Err(Error::conflict(format!(
                    "thread `{thread_id}` belongs to another resource"
                )));
            }
            return Ok(Some(thread.resource_id));
        }
        let Some(resource) = resource_id else {
            return Err(Error::invalid_input(
                "`resource_id` is required to create a new thread",
            ));
        };
        record_resource(&store, &resource, caller).await?;
        let mut thread = Thread::new(resource.clone());
        thread.id = thread_id.clone();
        thread.tenant_id = caller.caller.scope.tenant_id.clone();
        thread.owner = caller.caller.owner();
        match store.create_thread(&thread).await {
            Ok(()) => Ok(Some(resource)),
            // Created at the same moment by someone else: a taken id answers `404`, unless
            // the caller itself created it (then it is the thread just checked for).
            Err(err) if err.code() == ErrorCode::Conflict => {
                match access::owned_thread(&store, thread_id, caller).await? {
                    Some(mine) if mine.resource_id != resource => Err(Error::conflict(format!(
                        "thread `{thread_id}` belongs to another resource"
                    ))),
                    Some(_) => Ok(Some(resource)),
                    None => Err(Error::not_found("thread", thread_id)),
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Resumes a suspended run with `payload`.
    ///
    /// Only one resume at a time calls the agent; a concurrent one answers `conflict`.
    pub async fn resume(
        self: &Arc<Self>,
        run_id: &RunId,
        payload: Value,
        context: RequestContext,
    ) -> Result<Run> {
        let entry = match self.entry_for(run_id, &context, Some(AuditAction::Resume)) {
            Lookup::Live(entry) => entry,
            Lookup::Hidden => return Err(Error::not_found("run", run_id)),
            Lookup::NotLive => {
                return Err(
                    match self
                        .stored_run(run_id, &context, Some(AuditAction::Resume))
                        .await?
                    {
                        Some(_) => Error::conflict(format!(
                            "run `{run_id}` is not live on this server and cannot be resumed"
                        )),
                        None => Error::not_found("run", run_id),
                    },
                );
            }
        };
        if entry.origin == Origin::Queued {
            // It leaves the table when its segment ends; resuming queued runs is phase 4.
            return Err(Error::conflict(format!(
                "run `{run_id}` was started from a queue and cannot be resumed here"
            )));
        }
        let agent = {
            let mut state = entry.lock();
            if state.run.status() != RunStatus::Suspended || state.phase != Phase::Closed {
                return Err(Error::conflict(format!(
                    "run `{run_id}` is not waiting to be resumed"
                )));
            }
            state.phase = Phase::Resuming;
            Arc::clone(&state.agent)
        };
        // From here the resume runs in its own task: if the caller goes away, the run still
        // ends up running or back in a consistent state.
        let manager = Arc::clone(self);
        let task_entry = Arc::clone(&entry);
        let task_run_id = run_id.clone();
        let task = spawn_in_span(async move {
            manager
                .resume_detached(task_entry, &task_run_id, agent, payload, context)
                .await
        });
        match task.await {
            Ok(result) => result,
            Err(join_err) => {
                let max = self.config.max_events_per_run;
                entry.update(|state| {
                    state.phase = Phase::Closed;
                    if state.run.status() == RunStatus::Suspended {
                        let err = Error::internal("resuming the run panicked");
                        state.close(Outcome::Failed(err.to_body(), None), max);
                    }
                });
                self.persist(&entry).await;
                Err(Error::internal("resuming the run panicked").with_source(join_err))
            }
        }
    }

    async fn resume_detached(
        self: Arc<Self>,
        entry: Arc<Entry>,
        run_id: &RunId,
        agent: Arc<dyn AgentRunner>,
        payload: Value,
        context: RequestContext,
    ) -> Result<Run> {
        // The approver's answers are recorded before the agent acts on them. Without the
        // record the agent is not called and the run stays suspended (or is cancelled, if
        // a cancel came meanwhile), so it may be resumed again.
        let suspension = entry.lock().suspension.clone();
        // Catch a panic here, not in the caller: the caller may be gone. A cancel requested
        // meanwhile stops waiting for the audit sink and the agent.
        let mut cancel = entry.cancel.subscribe();
        let this = &self;
        let resumed = async move {
            this.audit_approvals(run_id, suspension.as_ref(), &payload, &context)
                .await?;
            AssertUnwindSafe(agent.resume(run_id, payload, context))
                .catch_unwind()
                .await
                .unwrap_or_else(|_panic| Err(Error::internal("the agent panicked while resuming")))
        };
        let result = tokio::select! {
            biased;
            () = cancelled(&mut cancel) => Err(Error::cancelled("run cancelled")),
            result = resumed => result,
        };
        let max = self.config.max_events_per_run;
        let outcome = entry.update(|state| {
            let cancel_requested = state.phase.cancel_requested();
            state.phase = Phase::Closed;
            match result {
                Err(err) => {
                    if cancel_requested {
                        // A cancel waits for this resume; record it now.
                        state.close(Outcome::Cancelled, max);
                        return Err(Error::conflict(format!("run `{run_id}` was cancelled")));
                    } else if err.code() == ErrorCode::Internal {
                        // A broken agent: fail the run rather than leave it half-resumed.
                        state.close(Outcome::Failed(err.to_body(), None), max);
                    }
                    Err(err)
                }
                Ok(_) if cancel_requested => {
                    // Cancelled while the agent was resuming: drop its stream.
                    state.close(Outcome::Cancelled, max);
                    Err(Error::conflict(format!("run `{run_id}` was cancelled")))
                }
                Ok(stream) => match state.run.transition(RunStatus::Running) {
                    Ok(()) => {
                        state.phase = Phase::Streaming;
                        state.suspension = None;
                        Ok((stream, state.run.clone()))
                    }
                    Err(err) => Err(err),
                },
            }
        });
        let (stream, run) = match outcome {
            Ok(ok) => ok,
            Err(err) => {
                self.persist(&entry).await;
                return Err(err);
            }
        };
        drop(self.spawn_drive(Arc::clone(&entry), stream));
        self.persist(&entry).await;
        Ok(run)
    }

    /// Cancels a run, waits until the cancellation is recorded and stored, and returns the
    /// cancelled run. A live run started by another caller is `not_found`. A queued run that
    /// is `running` on a queue worker (not live here), or a stored run whose status changes
    /// during the cancel, answers `conflict`. A stored run
    /// whose target this server does not know ([`RunTarget::Unknown`]) is `unsupported`
    /// and left unchanged.
    pub async fn cancel(self: &Arc<Self>, run_id: &RunId, caller: &RequestContext) -> Result<Run> {
        // In its own task, so the stored run is updated even if the caller goes away.
        let manager = Arc::clone(self);
        let run_id = run_id.clone();
        let caller = caller.clone();
        spawn_in_span(async move { manager.cancel_detached(&run_id, &caller).await })
            .await
            .map_err(|err| Error::internal("cancelling the run panicked").with_source(err))?
    }

    async fn cancel_detached(&self, run_id: &RunId, caller: &RequestContext) -> Result<Run> {
        let entry = match self.entry_for(run_id, caller, Some(AuditAction::Cancel)) {
            Lookup::Live(entry) => entry,
            Lookup::Hidden => return Err(Error::not_found("run", run_id)),
            Lookup::NotLive => return self.cancel_stored(run_id, caller).await,
        };
        let max = self.config.max_events_per_run;
        let mut version = entry.version.subscribe();
        entry.update(|state| {
            if state.run.status().is_terminal() || state.phase.cancel_requested() {
                return Err(Error::conflict(format!(
                    "run `{run_id}` already finished or is being cancelled"
                )));
            }
            match state.phase {
                Phase::Streaming => state.phase = Phase::StreamingCancelRequested,
                Phase::Resuming => state.phase = Phase::ResumingCancelRequested,
                // Suspended and idle: nothing will record the cancel, so record it now.
                Phase::Closed => state.close(Outcome::Cancelled, max),
                Phase::StreamingCancelRequested | Phase::ResumingCancelRequested => {}
            }
            Ok(())
        })?;
        // A running drive task stops at its next poll; a pending resume sees the flag.
        entry.cancel.send_replace(true);
        while !entry.lock().run.status().is_terminal() {
            if version.changed().await.is_err() {
                break;
            }
        }
        self.persist(&entry).await;
        let run = entry.lock().run.clone();
        Ok(run)
    }

    /// Cancels a run that is not live in this process.
    ///
    /// A queued run (one with a queued-run record) is cancelled with a conditional write,
    /// so a queue worker starting it at the same moment never loses its `running` state:
    /// `pending` and `suspended` runs are cancelled and their record deleted; a `running`
    /// one answers `conflict`, because a worker owns it. A run without the record is one
    /// left over by a previous process and is cancelled from any non-terminal status, with
    /// a conditional write too where the store has one. A run whose status changes during
    /// the cancel answers `conflict`.
    async fn cancel_stored(&self, run_id: &RunId, caller: &RequestContext) -> Result<Run> {
        let Some(run) = self
            .stored_run(run_id, caller, Some(AuditAction::Cancel))
            .await?
        else {
            return Err(Error::not_found("run", run_id));
        };
        // A target this version does not know lost its fields when read: writing the run
        // back would replace the real target with `unknown`.
        if run.target == RunTarget::Unknown {
            return Err(Error::unsupported(format!(
                "run `{run_id}` has a target this server does not know and cannot be cancelled here"
            )));
        }
        let from = run.status();
        let tenant = caller.caller.scope.tenant_id.clone();
        let store = self.store_in(&tenant);
        let mut cancelled = run;
        if !self.is_queued(&tenant, run_id).await? {
            cancelled.transition(RunStatus::Cancelled)?;
            // Conditional where the store can: a queued run may have finished (and lost
            // its record) since it was read, and must not be overwritten.
            let written = match store.transition_run(run_id, from, &cancelled).await {
                Ok(written) => written,
                Err(err) if err.code() == ErrorCode::Unsupported => {
                    store.put_run(&cancelled).await?;
                    true
                }
                Err(err) => return Err(err),
            };
            if !written {
                return Err(changed_during_cancel(run_id));
            }
            return Ok(cancelled);
        }
        if from == RunStatus::Running {
            return Err(Error::conflict(format!(
                "run `{run_id}` is running on a queue worker and cannot be cancelled here"
            )));
        }
        cancelled.transition(RunStatus::Cancelled)?;
        if !store.transition_run(run_id, from, &cancelled).await? {
            // A worker started (or another request cancelled) it meanwhile.
            return Err(changed_during_cancel(run_id));
        }
        self.delete_queued_run(&tenant, run_id).await;
        Ok(cancelled)
    }

    /// Whether run `run_id` has a queued-run record. A store that cannot keep them has
    /// none.
    async fn is_queued(&self, tenant: &TenantId, run_id: &RunId) -> Result<bool> {
        match self.store_in(tenant).get_queued_run(run_id).await {
            Ok(record) => Ok(record.is_some()),
            Err(err) if err.code() == ErrorCode::Unsupported => Ok(false),
            Err(err) => Err(err),
        }
    }

    /// Runs of `caller` whose logs this server keeps (live, suspended, and finished within
    /// the retention), newest first, optionally filtered by status and agent.
    ///
    /// A run counts as suspended only while it waits to be resumed: not while a resume or
    /// a cancel is in progress. The cursor names the last run of the previous page, so
    /// runs that start, resume or finish between two pages never shift the next page.
    pub fn list(
        &self,
        caller: &RequestContext,
        status: Option<RunStatus>,
        agent: Option<&AgentId>,
        page: &PageRequest,
    ) -> Result<Page<RunInfo>> {
        let after = page.cursor.as_deref().map(parse_run_cursor).transpose()?;
        self.prune();
        let entries: Vec<Arc<Entry>> = self
            .runs()
            .values()
            .filter(|entry| caller.caller.owns(&entry.tenant_id, entry.owner.as_ref()))
            .cloned()
            .collect();
        let mut all: Vec<RunInfo> = entries
            .iter()
            .map(|entry| entry.lock().info())
            .filter(|info| {
                status.is_none_or(|s| {
                    info.run.status() == s
                        && (s != RunStatus::Suspended || info.suspension.is_some())
                })
            })
            .filter(|info| {
                agent.is_none_or(|a| match &info.run.target {
                    RunTarget::Agent { agent_id } => agent_id == a,
                    _ => false,
                })
            })
            .filter(|info| {
                after
                    .as_ref()
                    .is_none_or(|(at, id)| (info.run.created_at, &info.run.id) < (*at, id))
            })
            .collect();
        all.sort_by(|a, b| (b.run.created_at, &b.run.id).cmp(&(a.run.created_at, &a.run.id)));
        let limit = page.effective_limit();
        let more = all.len() > limit;
        all.truncate(limit);
        let next_cursor = more
            .then(|| all.last())
            .flatten()
            .map(|last| format!("{}:{}", last.run.created_at.as_millis(), last.run.id));
        Ok(Page {
            items: all,
            next_cursor,
        })
    }

    /// The latest state of a run: from memory when live, otherwise from the store. A run
    /// of another caller is `None`, and the read is audited as denied.
    pub async fn get(&self, run_id: &RunId, caller: &RequestContext) -> Result<Option<Run>> {
        self.lookup(run_id, caller, Some(AuditAction::Read)).await
    }

    /// Like [`get`](Self::get), but records nothing: for checks the caller did not ask
    /// for (whether a trace names only the caller's runs).
    pub(crate) async fn owned(
        &self,
        run_id: &RunId,
        caller: &RequestContext,
    ) -> Result<Option<Run>> {
        self.lookup(run_id, caller, None).await
    }

    async fn lookup(
        &self,
        run_id: &RunId,
        caller: &RequestContext,
        action: Option<AuditAction>,
    ) -> Result<Option<Run>> {
        match self.entry_for(run_id, caller, action) {
            Lookup::Live(entry) => Ok(Some(entry.lock().run.clone())),
            Lookup::Hidden => Ok(None),
            Lookup::NotLive => self.stored_run(run_id, caller, action).await,
        }
    }

    /// The stored run `run_id` if `caller` owns it; another caller's run is `None`, like an
    /// unknown one, and its `action` is audited as denied.
    async fn stored_run(
        &self,
        run_id: &RunId,
        caller: &RequestContext,
        action: Option<AuditAction>,
    ) -> Result<Option<Run>> {
        let run = self
            .store_in(&caller.caller.scope.tenant_id)
            .get_run(run_id)
            .await?;
        Ok(match run {
            Some(run) if caller.caller.owns(&run.tenant_id, run.owner.as_ref()) => Some(run),
            Some(_) => {
                if let Some(action) = action {
                    self.audit_denied(caller, action, run_target(run_id));
                }
                None
            }
            None => None,
        })
    }

    /// Waits until the current stream segment ends and returns the run with the messages
    /// produced so far. A live run started by another caller is `not_found`.
    pub async fn wait(&self, run_id: &RunId, caller: &RequestContext) -> Result<RunResult> {
        let entry = match self.entry_for(run_id, caller, Some(AuditAction::Read)) {
            Lookup::Live(entry) => entry,
            Lookup::Hidden => return Err(Error::not_found("run", run_id)),
            Lookup::NotLive => return Err(self.missing(run_id, caller).await),
        };
        let mut version = entry.version.subscribe();
        loop {
            {
                let state = entry.lock();
                if state.phase.segment_closed() {
                    return Ok(RunResult {
                        run: state.run.clone(),
                        messages: state.messages.iter().cloned().collect(),
                    });
                }
            }
            if let Err(err) = version.changed().await {
                return Err(Error::internal("run task stopped").with_source(err));
            }
        }
    }

    /// The run's events with `seq > after` (all of them when `after` is `None`), live, until
    /// the current segment ends.
    ///
    /// Fails with `not_found` for unknown runs and `conflict` when the requested events are
    /// no longer retained. A live run started by another caller is `not_found`.
    pub async fn subscribe(
        &self,
        run_id: &RunId,
        after: Option<u64>,
        caller: &RequestContext,
    ) -> Result<BoxStream<'static, EventEnvelope>> {
        let entry = match self.entry_for(run_id, caller, Some(AuditAction::Read)) {
            Lookup::Live(entry) => entry,
            Lookup::Hidden => return Err(Error::not_found("run", run_id)),
            Lookup::NotLive => return Err(self.missing(run_id, caller).await),
        };
        let start = after.map_or(0, |seq| seq.saturating_add(1));
        {
            let state = entry.lock();
            if start < state.first_seq {
                return Err(Error::conflict(format!(
                    "events before seq {} of run `{run_id}` are no longer retained",
                    state.first_seq
                )));
            }
            if start > state.next_seq {
                return Err(Error::invalid_input(format!(
                    "`Last-Event-ID` {} is past the end of run `{run_id}`",
                    start - 1
                )));
            }
        }
        let version = entry.version.subscribe();
        let stream = futures_util::stream::unfold(
            (entry, version, start, false),
            |(entry, mut version, mut cursor, ended)| async move {
                if ended {
                    return None;
                }
                loop {
                    version.borrow_and_update();
                    {
                        let state = entry.lock();
                        if cursor < state.first_seq {
                            // The subscriber fell behind the retention window: stop rather
                            // than send a stream with a gap. The client reconnects and gets
                            // a `conflict`.
                            return None;
                        }
                        let index = usize::try_from(cursor - state.first_seq).ok()?;
                        if let Some(envelope) = state.events.get(index).cloned() {
                            cursor += 1;
                            let last = cursor == state.next_seq && state.phase.segment_closed();
                            drop(state);
                            return Some((envelope, (entry, version, cursor, last)));
                        }
                        if state.phase.segment_closed() {
                            return None;
                        }
                    }
                    if version.changed().await.is_err() {
                        return None;
                    }
                }
            },
        );
        Ok(stream.boxed())
    }

    /// The error for a run that has no live log.
    async fn missing(&self, run_id: &RunId, caller: &RequestContext) -> Error {
        match self
            .stored_run(run_id, caller, Some(AuditAction::Read))
            .await
        {
            Ok(Some(_)) => Error::conflict(format!(
                "events of run `{run_id}` are no longer retained by this server"
            )),
            Ok(None) => Error::not_found("run", run_id),
            Err(err) => err,
        }
    }

    /// Stores the latest state of the run. Writes are serialized per run and each takes
    /// its snapshot after acquiring the turn, so a slow write never overwrites a newer one.
    ///
    /// A queued run's record is deleted once the run is stored with a terminal status.
    async fn persist(&self, entry: &Entry) {
        let _turn = entry.persist.lock().await;
        // Logged by `write`; a live run keeps its state in memory.
        drop(self.write(entry).await);
    }

    /// Stores a queued run's final state once and takes it out of the table, in one write
    /// turn, so no later write (a dropped guard's) can undo a state stored after it. Does
    /// nothing when the run was already released.
    async fn release(&self, entry: &Arc<Entry>) {
        let _turn = entry.persist.lock().await;
        if matches!(entry.lock().release, Release::Left { .. }) {
            return;
        }
        let write_error = self.write(entry).await.err();
        // A run whose final state could not be stored stays active in the store: its claim
        // is left to lapse, so recovery restarts it, instead of released.
        if let Some(held) = &entry.claim {
            held.finish(self.store.as_ref(), write_error.is_none())
                .await;
        }
        let key = {
            let mut state = entry.lock();
            state.release = Release::Left { write_error };
            (entry.tenant_id.clone(), state.run.id.clone())
        };
        let mut runs = self.runs();
        if runs.get(&key).is_some_and(|live| Arc::ptr_eq(live, entry)) {
            runs.remove(&key);
        }
    }

    /// Writes the entry's latest snapshot; the caller holds the write turn. A failed write
    /// is logged and returned.
    async fn write(&self, entry: &Entry) -> Result<()> {
        let (run, from) = {
            let state = entry.lock();
            (state.run.clone(), state.stored_status)
        };
        let written = match &entry.claim {
            // Bound to the entry's copy of the tenant, not the snapshot's own field, so a
            // snapshot whose tenant changed is refused instead of written.
            None => self.store_in(&entry.tenant_id).put_run(&run).await,
            // Fenced: refused once another worker took the run, and conditional on the
            // status this server stored last, so a cancel from another process is kept.
            Some(held) => self
                .transition_stored(&entry.tenant_id, &run, from, Some(held))
                .await
                .map(|moved| {
                    if moved {
                        entry.lock().stored_status = run.status();
                    } else {
                        tracing::warn!(run_id = %run.id, "the stored run changed meanwhile; kept it");
                    }
                }),
        };
        if let Err(err) = written {
            log_store_error(&run.id, &err, "could not store run");
            return Err(err);
        }
        if entry.origin == Origin::Queued && run.status().is_terminal() {
            self.delete_queued_run(&entry.tenant_id, &run.id).await;
        }
        Ok(())
    }

    /// Deletes a finished run's queued-run record; a failure is logged, since the run itself
    /// is already stored.
    async fn delete_queued_run(&self, tenant: &TenantId, run_id: &RunId) {
        if let Err(err) = self.store_in(tenant).delete_queued_run(run_id).await {
            tracing::error!(run_id = %run_id, error = %err, "could not delete the queued run");
        }
    }

    fn spawn_drive(
        self: &Arc<Self>,
        entry: Arc<Entry>,
        stream: BoxStream<'static, RunEvent>,
    ) -> JoinHandle<()> {
        let manager = Arc::clone(self);
        spawn_in_span(async move { manager.drive(&entry, stream).await })
    }

    /// Drains the agent stream into the log until it ends, suspends, fails or is cancelled.
    async fn drive(&self, entry: &Arc<Entry>, mut stream: BoxStream<'static, RunEvent>) {
        let max = self.config.max_events_per_run;
        let mut cancel = entry.cancel.subscribe();
        let outcome = loop {
            let next = tokio::select! {
                biased;
                () = cancelled(&mut cancel) => break Outcome::Cancelled,
                () = claim_lost(entry.claim.as_ref()) => {
                    let fence = entry.claim.as_ref().map(HeldClaim::fence);
                    let err = fence.map_or_else(
                        || Error::internal("the run lost a claim it did not hold"),
                        claims::lost_error,
                    );
                    break Outcome::Failed(err.to_body(), None);
                }
                next = AssertUnwindSafe(stream.next()).catch_unwind() => next,
            };
            let event = match next {
                Ok(Some(event)) => event,
                Ok(None) => {
                    let err = Error::internal("agent stream ended early");
                    break Outcome::Failed(err.to_body(), None);
                }
                Err(_panic) => {
                    let err = Error::internal("agent panicked");
                    break Outcome::Failed(err.to_body(), None);
                }
            };
            match event {
                RunEvent::Suspended { reason, payload } => {
                    break Outcome::Suspended { reason, payload };
                }
                RunEvent::RunFinished {
                    status,
                    usage,
                    error,
                } => {
                    break match status {
                        RunStatus::Completed => Outcome::Completed(usage),
                        RunStatus::Cancelled => Outcome::Cancelled,
                        RunStatus::Failed
                        | RunStatus::Pending
                        | RunStatus::Running
                        | RunStatus::Suspended => Outcome::Failed(
                            error.unwrap_or_else(|| Error::internal("run failed").to_body()),
                            Some(usage),
                        ),
                    };
                }
                RunEvent::Usage { usage } => entry.update(|state| {
                    state.usage_source = UsageSource::Events;
                    state.run.usage += usage;
                    state.append(RunEvent::Usage { usage }, max);
                }),
                RunEvent::Message { message } => entry.update(|state| {
                    state.messages.push_back(message.clone());
                    while state.messages.len() > max {
                        state.messages.pop_front();
                    }
                    state.append(RunEvent::Message { message }, max);
                }),
                other => entry.update(|state| state.append(other, max)),
            }
        };
        drop(stream);
        entry.update(|state| {
            // An abandoned queued run was already closed as failed.
            if !state.phase.segment_closed() {
                state.close(outcome, max);
            }
        });
        match entry.origin {
            Origin::Request => self.persist(entry).await,
            Origin::Queued => self.release(entry).await,
        }
    }
}

/// A run started with [`RunManager::start_stored`].
///
/// Dropping it before [`StoredRunGuard::wait`] returns aborts the run's task, so no detached
/// task outlives, for example, the queue job that holds it: a run still going is stored as
/// `failed` with a `timeout` error, one whose segment had already ended is stored as it
/// ended (the write runs on a spawned task, since `Drop` cannot await). The run leaves the
/// manager's table when its segment ends, and cannot be resumed from it.
#[must_use = "dropping the guard stops the run"]
pub struct StoredRunGuard {
    manager: Arc<RunManager>,
    entry: Arc<Entry>,
    /// The drive task; `None` once `wait` saw it end (the guard is disarmed).
    drive: Option<JoinHandle<()>>,
    /// The span the run was started in, for the cleanup after a drop.
    span: tracing::Span,
}

impl std::fmt::Debug for StoredRunGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredRunGuard")
            .field("run_id", &self.run_id())
            .field("armed", &self.drive.is_some())
            .finish_non_exhaustive()
    }
}

impl StoredRunGuard {
    /// The id of the run.
    pub fn run_id(&self) -> RunId {
        self.entry.lock().run.id.clone()
    }

    /// Waits until the run's segment ends (finished or suspended) and the run is stored,
    /// and returns the run with its new messages; fails with the store's error when the
    /// run could not be stored. The guard is disarmed only when this
    /// returns: dropping the future earlier fails the run, like dropping the guard.
    pub async fn wait(mut self) -> Result<RunResult> {
        if let Some(drive) = self.drive.as_mut() {
            let ended = drive.await;
            self.drive = None;
            if ended.is_err() {
                // The task died (a panic, or the runtime shutting down) before storing the
                // run: fail it and store it here.
                let err = Error::internal("the run's task stopped unexpectedly");
                self.manager.abandon(&self.entry, &err, &self.span);
                return Err(err);
            }
        }
        let mut state = self.entry.lock();
        // The final state could not be stored: report it, so the job fails.
        if let Release::Left { write_error } = &mut state.release
            && let Some(err) = write_error.take()
        {
            return Err(err);
        }
        Ok(RunResult {
            run: state.run.clone(),
            messages: state.messages.iter().cloned().collect(),
        })
    }
}

impl Drop for StoredRunGuard {
    fn drop(&mut self) {
        if let Some(drive) = self.drive.take() {
            drive.abort();
            let err = Error::timeout(
                "the run was stopped before it finished: its worker stopped waiting for it",
            );
            self.manager.abandon(&self.entry, &err, &self.span);
        }
    }
}

/// Deletes a queued-run record when dropped while armed (`run_id` is `Some`), on a spawned
/// task, since `Drop` cannot await.
struct RecordGuard {
    store: Arc<dyn Store>,
    /// The tenant of the run and its record.
    tenant_id: TenantId,
    run_id: Option<RunId>,
    /// The span of the `store_pending` call, for the cleanup after a drop.
    span: tracing::Span,
}

impl Drop for RecordGuard {
    fn drop(&mut self) {
        let Some(run_id) = self.run_id.take() else {
            return;
        };
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::error!(run_id = %run_id, "no runtime to delete the queued run on");
            return;
        };
        // Not `Scoped`: the spawned cleanup is `'static`, and `Scoped` borrows the store.
        let store = Arc::clone(&self.store);
        let tenant = self.tenant_id.clone();
        drop(
            handle.spawn(
                async move {
                    if let Err(err) = store.delete_queued_run(&tenant, &run_id).await {
                        log_store_error(&run_id, &err, "could not delete the queued run");
                    }
                }
                .instrument(self.span.clone()),
            ),
        );
    }
}

/// The audit target of run `run_id`.
fn run_target(run_id: &RunId) -> AuditTarget {
    AuditTarget::Run {
        run_id: run_id.clone(),
    }
}

/// One `approve` or `reject` event per pending call of an approval resume (see
/// [`RunManager::audit_approvals`]); none for any other resume, or for a response that
/// [`ToolApprovalResponse::check`] refuses (the agent refuses it too, so nothing takes
/// effect).
fn approval_events(
    run_id: &RunId,
    suspension: Option<&Suspension>,
    payload: &Value,
    principal: &Principal,
    caller: &RequestContext,
) -> Vec<AuditEvent> {
    let Some(suspension) = suspension.filter(|s| s.reason == TOOL_APPROVAL_REASON) else {
        return Vec::new();
    };
    let (Ok(request), Ok(response)) = (
        ToolApprovalRequest::deserialize(&suspension.payload),
        ToolApprovalResponse::deserialize(payload),
    ) else {
        return Vec::new();
    };
    if response.check(&request).is_err() {
        return Vec::new();
    }
    request
        .calls
        .iter()
        .map(|call| {
            let action = if response.approves(&call.call_id) {
                AuditAction::Approve
            } else {
                AuditAction::Reject
            };
            AuditEvent::new(
                caller.caller.scope.tenant_id.clone(),
                principal.clone(),
                action,
                AuditTarget::ToolCall {
                    run_id: run_id.clone(),
                    tool_call_id: call.call_id.clone(),
                },
                AccessDecision::Allow,
            )
        })
        .collect()
}

/// Records `event` in `sink` within `limit` ([`AUDIT_TIMEOUT`]); a panicking sink is
/// `backend`, a slow one `timeout`.
async fn record_bounded(sink: &dyn AuditSink, event: &AuditEvent, limit: Duration) -> Result<()> {
    let record = AssertUnwindSafe(sink.record(event)).catch_unwind();
    match tokio::time::timeout(limit, record).await {
        Ok(Ok(result)) => result,
        Ok(Err(_panic)) => Err(Error::new(ErrorCode::Backend, "the audit sink panicked")),
        Err(elapsed) => Err(Error::new(
            ErrorCode::Timeout,
            format!("the audit sink did not record within {limit:?}"),
        )
        .with_source(elapsed)),
    }
}

/// Spawns `future` inside the caller's current `tracing` span, so the spans and events of a
/// run's background work nest under the request that started it (an app exporting traces
/// sees one trace per request, not orphan spans).
///
/// A span closes when its last handle drops, so the request's span stays open until the
/// run's drive task ends: an exporter records its end when the run ends, not when the
/// response was sent.
fn spawn_in_span<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::spawn(future.in_current_span())
}

/// Converts the request's messages, which must not be empty.
fn into_messages(messages: Vec<InputMessage>) -> Result<Vec<Message>> {
    if messages.is_empty() {
        return Err(Error::invalid_input("`messages` must not be empty"));
    }
    messages
        .into_iter()
        .map(InputMessage::into_message)
        .collect()
}

/// Calls `agent.start`, turning a panic into an `internal` error.
async fn start_agent(
    agent: &dyn AgentRunner,
    input: RunInput,
) -> Result<BoxStream<'static, RunEvent>> {
    AssertUnwindSafe(agent.start(input))
        .catch_unwind()
        .await
        .unwrap_or_else(|_panic| Err(Error::internal("the agent panicked")))
}

enum Outcome {
    Completed(Usage),
    Cancelled,
    Failed(ErrorBody, Option<Usage>),
    Suspended { reason: String, payload: Value },
}

/// Records the stored [`Resource`] a new thread of `caller` belongs to (RFC 0011), keyed by
/// the caller's tenant, the subject of its principal and `id`. An existing one is kept as
/// it is. A caller whose subject has no key gets none. A store that keeps no resources
/// (`unsupported`, the provided default of
/// [`ThreadStore::put_resource`](krusta_core::connector::ThreadStore::put_resource)) is
/// skipped: the resource only labels memory, and the thread keeps its id.
async fn record_resource(
    store: &Scoped<'_, dyn Store>,
    id: &ResourceId,
    caller: &RequestContext,
) -> Result<()> {
    let resource = Resource::new(
        caller.caller.scope.tenant_id.clone(),
        id.clone(),
        caller.caller.principal.as_ref(),
    );
    // A principal whose subject has no key (`Unknown`) owns nothing and has no resource;
    // its thread is created as before, and no listing returns it.
    if resource.owner_key().is_err() {
        return Ok(());
    }
    let owner = resource.owner.as_ref().and_then(Principal::key);
    match store.get_resource(owner.as_ref(), id).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => match store.put_resource(&resource).await {
            Err(err) if err.code() == ErrorCode::Unsupported => Ok(()),
            other => other,
        },
        Err(err) if err.code() == ErrorCode::Unsupported => Ok(()),
        Err(err) => Err(err),
    }
}

/// Whether recovery restarts a run in this state: one that was queued or running.
fn is_restartable(run: &Run) -> bool {
    matches!(run.status(), RunStatus::Pending | RunStatus::Running)
}

/// The request of a stored run, read from its queued-run record.
struct StoredRequest {
    messages: Vec<Message>,
    context: RequestContext,
}

/// The messages of a stored run's request, after checking that the run is a run of
/// `agent`: `invalid_input` otherwise. The record was validated by `store_pending`, so one
/// that no longer is is corrupt stored data (`backend`).
fn stored_messages(
    agent: &Arc<dyn AgentRunner>,
    run: &Run,
    messages: Vec<InputMessage>,
) -> Result<Vec<Message>> {
    let for_agent = match &run.target {
        RunTarget::Agent { agent_id } => agent_id == agent.id(),
        _ => false,
    };
    if !for_agent {
        return Err(Error::invalid_input(format!(
            "run `{}` is not a run of agent `{}`",
            run.id,
            agent.id()
        )));
    }
    into_messages(messages).map_err(|err| {
        Error::new(ErrorCode::Backend, "the stored queued run is invalid").with_source(err)
    })
}

/// Completes when the run's claim is lost; never for a run without a claim.
async fn claim_lost(claim: Option<&HeldClaim>) {
    match claim {
        Some(held) => held.lost().await,
        None => std::future::pending().await,
    }
}

/// Completes once the cancel flag is set.
async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    if cancel.wait_for(|c| *c).await.is_err() {
        std::future::pending::<()>().await;
    }
}

fn cancelled_event(usage: Usage) -> RunEvent {
    RunEvent::RunFinished {
        status: RunStatus::Cancelled,
        usage,
        error: None,
    }
}

/// Parses a `GET /v1/runs` cursor: `<created_at ms>:<run id>` of the last run listed.
fn parse_run_cursor(cursor: &str) -> Result<(Timestamp, RunId)> {
    let invalid = || Error::invalid_input("invalid cursor");
    let (millis, id) = cursor.split_once(':').ok_or_else(invalid)?;
    let millis = millis
        .parse::<i64>()
        .map_err(|err| invalid().with_source(err))?;
    let id = RunId::try_from(id).map_err(|err| invalid().with_source(err))?;
    Ok((Timestamp(millis), id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::id::UserId;

    /// A sink that hangs or panics, as told.
    struct Faulty {
        panics: bool,
    }

    #[async_trait::async_trait]
    impl AuditSink for Faulty {
        async fn record(&self, _event: &AuditEvent) -> Result<()> {
            assert!(!self.panics, "sink bug");
            std::future::pending().await
        }
        async fn list(&self, _: &TenantId, _: &PageRequest) -> Result<Page<AuditEvent>> {
            Err(Error::unsupported("write-only"))
        }
    }

    fn event() -> AuditEvent {
        AuditEvent::new(
            TenantId::local(),
            Principal::User {
                user_id: UserId::try_from("ana").unwrap(),
            },
            AuditAction::Read,
            AuditTarget::Tenant,
            AccessDecision::Deny,
        )
    }

    #[tokio::test]
    async fn a_slow_sink_is_a_timeout_and_a_panicking_one_backend() {
        let limit = Duration::from_millis(20);
        let err = record_bounded(&Faulty { panics: false }, &event(), limit)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Timeout);
        let err = record_bounded(&Faulty { panics: true }, &event(), limit)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[test]
    fn invalid_run_cursors_keep_the_parse_error_as_source() {
        let err = parse_run_cursor("soon:r_1").unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert_eq!(err.message(), "invalid cursor");
        let source = std::error::Error::source(&err).expect("the parse error is kept");
        assert!(
            source.downcast_ref::<std::num::ParseIntError>().is_some(),
            "{source:?}"
        );
    }
}
