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
use krusta_core::api::{CreateRunRequest, RunResult};
use krusta_core::connector::{Store, Thread};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::RunId;
use krusta_core::message::Message;
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::{Error, ErrorBody, ErrorCode, Result};
use serde_json::Value;
use tokio::sync::watch;

use crate::error::public_error_body;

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
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            max_events_per_run: 10_000,
            retain_finished_for: Duration::from_secs(300),
            keep_alive: Duration::from_secs(15),
        }
    }
}

impl StreamConfig {
    /// Sets [`StreamConfig::max_events_per_run`] (at least 1).
    #[must_use]
    pub fn max_events_per_run(mut self, max: usize) -> Self {
        self.max_events_per_run = max.max(1);
        self
    }

    /// Sets [`StreamConfig::retain_finished_for`].
    #[must_use]
    pub fn retain_finished_for(mut self, duration: Duration) -> Self {
        self.retain_finished_for = duration;
        self
    }

    /// Sets [`StreamConfig::keep_alive`].
    #[must_use]
    pub fn keep_alive(mut self, interval: Duration) -> Self {
        self.keep_alive = interval;
        self
    }
}

/// Mutable state of one live run.
struct EntryState {
    run: Run,
    agent: Arc<dyn AgentRunner>,
    /// Seq of `events[0]`.
    first_seq: u64,
    events: VecDeque<EventEnvelope>,
    next_seq: u64,
    /// The current stream segment ended (`suspended` or `run_finished` was appended).
    segment_closed: bool,
    finished_at: Option<Instant>,
    messages: Vec<Message>,
}

struct Entry {
    state: Mutex<EntryState>,
    /// Bumped after every change, to wake subscribers.
    version: watch::Sender<u64>,
    /// Set to `true` to cancel the task draining the agent stream.
    cancel: watch::Sender<bool>,
}

impl Entry {
    fn lock(&self) -> MutexGuard<'_, EntryState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wake(&self) {
        self.version.send_modify(|v| *v = v.wrapping_add(1));
    }

    /// Appends an event with the next `seq`. Returns the envelope.
    fn push(&self, event: RunEvent, max_events: usize) -> EventEnvelope {
        let envelope = {
            let mut state = self.lock();
            let envelope = EventEnvelope {
                run_id: state.run.id.clone(),
                seq: state.next_seq,
                event,
            };
            state.next_seq += 1;
            state.events.push_back(envelope.clone());
            while state.events.len() > max_events {
                state.events.pop_front();
                state.first_seq += 1;
            }
            envelope
        };
        self.wake();
        envelope
    }
}

/// Owns live runs and their event logs. One per [`Server`](crate::Server).
pub struct RunManager {
    store: Arc<dyn Store>,
    config: StreamConfig,
    runs: Mutex<HashMap<RunId, Arc<Entry>>>,
}

impl std::fmt::Debug for RunManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunManager")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl RunManager {
    pub(crate) fn new(store: Arc<dyn Store>, config: StreamConfig) -> Self {
        Self {
            store,
            config,
            runs: Mutex::new(HashMap::new()),
        }
    }

    /// The stream limits in use.
    pub fn config(&self) -> &StreamConfig {
        &self.config
    }

    fn runs(&self) -> MutexGuard<'_, HashMap<RunId, Arc<Entry>>> {
        self.runs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn entry(&self, id: &RunId) -> Option<Arc<Entry>> {
        self.runs().get(id).cloned()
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
    pub async fn start(
        self: &Arc<Self>,
        agent: Arc<dyn AgentRunner>,
        request: CreateRunRequest,
        context: RequestContext,
    ) -> Result<RunId> {
        self.prune();
        if request.messages.is_empty() {
            return Err(Error::invalid_input("`messages` must not be empty"));
        }
        let messages = request
            .messages
            .into_iter()
            .map(krusta_core::api::InputMessage::into_message)
            .collect::<Result<Vec<_>>>()?;

        let mut resource_id = request.resource_id;
        if let Some(thread_id) = &request.thread_id {
            if let Some(thread) = self.store.get_thread(thread_id).await? {
                match &resource_id {
                    Some(given) if *given != thread.resource_id => {
                        return Err(Error::conflict(format!(
                            "thread `{thread_id}` belongs to another resource"
                        )));
                    }
                    Some(_) => {}
                    None => resource_id = Some(thread.resource_id),
                }
            } else {
                let Some(owner) = resource_id.clone() else {
                    return Err(Error::invalid_input(
                        "`resource_id` is required to create a new thread",
                    ));
                };
                let mut thread = Thread::new(owner);
                thread.id = thread_id.clone();
                self.store.create_thread(&thread).await?;
            }
        }

        let mut run = Run::for_agent(agent.id().clone());
        run.thread_id = request.thread_id.clone();
        run.resource_id = resource_id.clone();
        self.store.put_run(&run).await?;

        let input = RunInput::new(run.id.clone(), messages)
            .with_thread(request.thread_id)
            .with_resource(resource_id)
            .with_context(context);
        let stream = match agent.start(input).await {
            Ok(stream) => stream,
            Err(err) => {
                run.fail(&Error::from(crate::error::public_body(&err)))?;
                self.persist(&run).await;
                return Err(err);
            }
        };
        run.transition(RunStatus::Running)?;
        self.persist(&run).await;

        let run_id = run.id.clone();
        let entry = Arc::new(Entry {
            state: Mutex::new(EntryState {
                run,
                agent,
                first_seq: 0,
                events: VecDeque::new(),
                next_seq: 0,
                segment_closed: false,
                finished_at: None,
                messages: Vec::new(),
            }),
            version: watch::Sender::new(0),
            cancel: watch::Sender::new(false),
        });
        self.runs().insert(run_id.clone(), Arc::clone(&entry));
        self.spawn_drive(entry, stream);
        Ok(run_id)
    }

    /// Resumes a suspended run with `payload`.
    pub async fn resume(
        self: &Arc<Self>,
        run_id: &RunId,
        payload: Value,
        context: RequestContext,
    ) -> Result<Run> {
        let Some(entry) = self.entry(run_id) else {
            return Err(self.missing(run_id).await);
        };
        let agent = {
            let state = entry.lock();
            if state.run.status() != RunStatus::Suspended {
                return Err(Error::conflict(format!(
                    "run `{run_id}` is {:?}, not suspended",
                    state.run.status()
                )));
            }
            Arc::clone(&state.agent)
        };
        let stream = agent.resume(run_id, payload, context).await?;
        let run = {
            let mut state = entry.lock();
            // Re-check: a concurrent resume or cancel may have won the race.
            state.run.transition(RunStatus::Running)?;
            state.segment_closed = false;
            state.run.clone()
        };
        entry.cancel.send_replace(false);
        self.persist(&run).await;
        entry.wake();
        self.spawn_drive(entry, stream);
        Ok(run)
    }

    /// Cancels a run and waits until its log is closed. Returns the cancelled run.
    pub async fn cancel(&self, run_id: &RunId) -> Result<Run> {
        let Some(entry) = self.entry(run_id) else {
            // Not live in this process: a run left over by a previous process.
            let Some(mut run) = self.store.get_run(run_id).await? else {
                return Err(Error::not_found("run", run_id));
            };
            run.transition(RunStatus::Cancelled)?;
            self.store.put_run(&run).await?;
            return Ok(run);
        };
        let status = entry.lock().run.status();
        match status {
            RunStatus::Running | RunStatus::Pending => {
                let mut version = entry.version.subscribe();
                entry.cancel.send_replace(true);
                // Wait for the drain task to record the cancellation.
                while !entry.lock().run.status().is_terminal() {
                    if version.changed().await.is_err() {
                        break;
                    }
                }
            }
            RunStatus::Suspended => {
                let run = {
                    let mut state = entry.lock();
                    state.run.transition(RunStatus::Cancelled)?;
                    state.run.clone()
                };
                self.finish(&entry, &run, cancelled_event(run.usage));
                self.persist(&run).await;
            }
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled => {
                return Err(Error::conflict(format!("run `{run_id}` already finished")));
            }
        }
        let run = entry.lock().run.clone();
        Ok(run)
    }

    /// The latest state of a run: from memory when live, otherwise from the store.
    pub async fn get(&self, run_id: &RunId) -> Result<Option<Run>> {
        if let Some(entry) = self.entry(run_id) {
            return Ok(Some(entry.lock().run.clone()));
        }
        self.store.get_run(run_id).await
    }

    /// Waits until the current stream segment ends and returns the run with the messages
    /// produced so far.
    pub async fn wait(&self, run_id: &RunId) -> Result<RunResult> {
        let Some(entry) = self.entry(run_id) else {
            return Err(self.missing(run_id).await);
        };
        let mut version = entry.version.subscribe();
        loop {
            {
                let state = entry.lock();
                if state.segment_closed {
                    return Ok(RunResult {
                        run: state.run.clone(),
                        messages: state.messages.clone(),
                    });
                }
            }
            if version.changed().await.is_err() {
                return Err(Error::new(ErrorCode::Internal, "run task stopped"));
            }
        }
    }

    /// The run's events with `seq > after` (all of them when `after` is `None`), live, until
    /// the current segment ends.
    ///
    /// Fails with `not_found` for unknown runs and `conflict` when the requested events are
    /// no longer retained.
    pub async fn subscribe(
        &self,
        run_id: &RunId,
        after: Option<u64>,
    ) -> Result<BoxStream<'static, EventEnvelope>> {
        let Some(entry) = self.entry(run_id) else {
            return Err(self.missing(run_id).await);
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
                            let last = cursor == state.next_seq && state.segment_closed;
                            drop(state);
                            return Some((envelope, (entry, version, cursor, last)));
                        }
                        if state.segment_closed {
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
    async fn missing(&self, run_id: &RunId) -> Error {
        match self.store.get_run(run_id).await {
            Ok(Some(_)) => Error::conflict(format!(
                "events of run `{run_id}` are no longer retained by this server"
            )),
            Ok(None) => Error::not_found("run", run_id),
            Err(err) => err,
        }
    }

    async fn persist(&self, run: &Run) {
        if let Err(err) = self.store.put_run(run).await {
            tracing::error!(run_id = %run.id, error = %err, "could not store run");
        }
    }

    /// Appends the terminal (or suspending) event and closes the segment.
    fn finish(&self, entry: &Entry, run: &Run, event: RunEvent) {
        let terminal = run.status().is_terminal();
        entry.push(event, self.config.max_events_per_run);
        {
            let mut state = entry.lock();
            state.segment_closed = true;
            if terminal {
                state.finished_at = Some(Instant::now());
            }
        }
        entry.wake();
    }

    fn spawn_drive(self: &Arc<Self>, entry: Arc<Entry>, stream: BoxStream<'static, RunEvent>) {
        let manager = Arc::clone(self);
        tokio::spawn(async move { manager.drive(&entry, stream).await });
    }

    /// Drains the agent stream into the log until it ends, suspends, fails or is cancelled.
    async fn drive(&self, entry: &Entry, mut stream: BoxStream<'static, RunEvent>) {
        let mut cancel = entry.cancel.subscribe();
        loop {
            let next = tokio::select! {
                next = AssertUnwindSafe(stream.next()).catch_unwind() => next,
                () = cancelled(&mut cancel) => {
                    drop(stream);
                    self.end(entry, Outcome::Cancelled).await;
                    return;
                }
            };
            let event = match next {
                Ok(Some(event)) => event,
                Ok(None) => {
                    let err = Error::new(ErrorCode::Internal, "agent stream ended early");
                    self.end(entry, Outcome::Failed(err.to_body(), None)).await;
                    return;
                }
                Err(_panic) => {
                    let err = Error::new(ErrorCode::Internal, "agent panicked");
                    self.end(entry, Outcome::Failed(err.to_body(), None)).await;
                    return;
                }
            };
            match event {
                RunEvent::Suspended { reason, payload } => {
                    self.end(entry, Outcome::Suspended { reason, payload })
                        .await;
                    return;
                }
                RunEvent::RunFinished {
                    status,
                    usage,
                    error,
                } => {
                    let outcome = match status {
                        RunStatus::Completed => Outcome::Completed(usage),
                        RunStatus::Cancelled => Outcome::Cancelled,
                        RunStatus::Failed
                        | RunStatus::Pending
                        | RunStatus::Running
                        | RunStatus::Suspended => Outcome::Failed(
                            error.unwrap_or_else(|| {
                                Error::new(ErrorCode::Internal, "run failed").to_body()
                            }),
                            Some(usage),
                        ),
                    };
                    self.end(entry, outcome).await;
                    return;
                }
                RunEvent::Message { message } => {
                    entry.lock().messages.push(message.clone());
                    entry.push(
                        RunEvent::Message { message },
                        self.config.max_events_per_run,
                    );
                }
                other => {
                    entry.push(other, self.config.max_events_per_run);
                }
            }
        }
    }

    async fn end(&self, entry: &Entry, outcome: Outcome) {
        let (run, event) = {
            let mut state = entry.lock();
            let run = &mut state.run;
            let event = match outcome {
                Outcome::Completed(usage) => {
                    run.usage += usage;
                    if let Err(err) = run.transition(RunStatus::Completed) {
                        tracing::error!(run_id = %run.id, error = %err, "bad transition");
                    }
                    RunEvent::RunFinished {
                        status: RunStatus::Completed,
                        usage: run.usage,
                        error: None,
                    }
                }
                Outcome::Cancelled => {
                    if let Err(err) = run.transition(RunStatus::Cancelled) {
                        tracing::error!(run_id = %run.id, error = %err, "bad transition");
                    }
                    cancelled_event(run.usage)
                }
                Outcome::Failed(body, usage) => {
                    if let Some(usage) = usage {
                        run.usage += usage;
                    }
                    tracing::warn!(run_id = %run.id, code = %body.code, error = %body.message, "run failed");
                    // The run record is served to clients too: keep only the public message.
                    let public = public_error_body(&body);
                    if let Err(e) = run.fail(&Error::from(public.clone())) {
                        tracing::error!(run_id = %run.id, error = %e, "bad transition");
                    }
                    RunEvent::RunFinished {
                        status: RunStatus::Failed,
                        usage: run.usage,
                        error: Some(public),
                    }
                }
                Outcome::Suspended { reason, payload } => {
                    if let Err(err) = run.transition(RunStatus::Suspended) {
                        tracing::error!(run_id = %run.id, error = %err, "bad transition");
                    }
                    RunEvent::Suspended { reason, payload }
                }
            };
            (run.clone(), event)
        };
        self.persist(&run).await;
        self.finish(entry, &run, event);
    }
}

enum Outcome {
    Completed(Usage),
    Cancelled,
    Failed(ErrorBody, Option<Usage>),
    Suspended { reason: String, payload: Value },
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
