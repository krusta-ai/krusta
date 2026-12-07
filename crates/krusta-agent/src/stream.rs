//! [`AgentStream`]: a run as a `Stream` of [`RunEvent`]s.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use futures_core::Stream;
use futures_core::stream::FusedStream;
use krusta_core::Result;
use krusta_core::event::RunEvent;
use krusta_core::id::RunId;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::tool::{TOOL_APPROVAL_REASON, ToolApprovalResponse};
use tokio::sync::mpsc;

use crate::agent::end_trace;
use crate::output::StopReason;
use crate::run_loop::{RunState, Sink};
use crate::suspended::SuspendedRuns;
use crate::trace::SpanError;

/// Events buffered between the run and the consumer. When the buffer is full the run waits
/// (backpressure); nothing grows without bound.
const BUFFER: usize = 32;

type Driver = Pin<Box<dyn Future<Output = ()> + Send>>;

/// The events of one run, from [`Agent::stream`](crate::Agent::stream).
///
/// Yields, in order: `RunStarted`; `TraceStarted` when the agent has a trace exporter; for
/// each step the model's `TextDelta` /
/// `ReasoningDelta` / `ToolCall` events as they arrive, then `Usage` with the tokens of
/// that model call, then `Message` with the assistant message; when it asked for tools,
/// one `ToolResult` per call (in call order, after all calls of the step finished) and
/// `Message` with the `tool` message; finally exactly one `RunFinished`, whose `usage` is
/// the sum of every `Usage` event. A failure (including invalid input) ends the stream
/// with `RunFinished { status: failed, error }`; with memory, a failed history recall ends
/// the stream that way right after `RunStarted` (and `TraceStarted`), before any model call.
///
/// When a tool call needs approval, the stream ends instead with a `suspended` event
/// (reason [`TOOL_APPROVAL_REASON`], payload a
/// [`ToolApprovalRequest`](krusta_core::tool::ToolApprovalRequest)) right after the
/// step's assistant `Message`; [`Agent::resume_stream`](crate::Agent::resume_stream)
/// continues the run in a new stream.
///
/// `Send + Sync + Unpin + 'static`: the run future is only `Send` (the futures of
/// `async_trait` providers and tools are not `Sync`), so it is kept in a
/// [`Mutex`] that is never locked, only reached through `&mut self` in `poll_next`.
///
/// No task is spawned: the run is a future polled by [`poll_next`](Stream::poll_next)
/// itself, so it only makes progress while the stream is polled, and dropping the stream
/// drops the run, cancelling the model request and tool calls in flight. (With
/// [tracing](crate::AgentBuilder::traces), the dropped run's spans are then exported, closed
/// as `cancelled`, from a task spawned on the current Tokio runtime.)
///
/// A [`FusedStream`]: once it has returned `None`, it keeps returning `None` and
/// [`is_terminated`](FusedStream::is_terminated) is `true`.
#[must_use = "streams do nothing unless polled"]
pub struct AgentStream {
    run_id: RunId,
    /// `None` once the run finished. The `Mutex` only makes the stream `Sync`; it is never
    /// locked (see `poll_next`).
    driver: Option<Mutex<Driver>>,
    events: mpsc::Receiver<RunEvent>,
    /// `true` once `poll_next` returned `None`.
    terminated: bool,
}

impl fmt::Debug for AgentStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentStream")
            .field("run_id", &self.run_id)
            .field("running", &self.driver.is_some())
            .field("terminated", &self.terminated)
            .finish_non_exhaustive()
    }
}

impl AgentStream {
    pub(crate) fn new(
        run_id: RunId,
        state: Result<RunState>,
        suspended: Arc<SuspendedRuns>,
    ) -> Self {
        let (tx, events) = mpsc::channel(BUFFER);
        Self::with_driver(
            run_id,
            events,
            Box::pin(drive(state, Sink::Channel(tx), suspended)),
        )
    }

    /// The stream of a run resumed with `response` (taken out of `suspended`, already
    /// checked).
    pub(crate) fn resumed(
        run_id: RunId,
        state: RunState,
        response: ToolApprovalResponse,
        suspended: Arc<SuspendedRuns>,
    ) -> Self {
        let (tx, events) = mpsc::channel(BUFFER);
        let driver = drive_resumed(state, response, Sink::Channel(tx), suspended);
        Self::with_driver(run_id, events, Box::pin(driver))
    }

    fn with_driver(run_id: RunId, events: mpsc::Receiver<RunEvent>, driver: Driver) -> Self {
        Self {
            run_id,
            driver: Some(Mutex::new(driver)),
            events,
            terminated: false,
        }
    }

    /// Id of the run.
    pub fn run_id(&self) -> &RunId {
        &self.run_id
    }
}

impl Stream for AgentStream {
    type Item = RunEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<RunEvent>> {
        let this = self.get_mut();
        if this.terminated {
            return Poll::Ready(None);
        }
        // Drive the run first so it can fill the buffer; it also registers `cx`'s waker,
        // so a run blocked on a full buffer is woken when `poll_recv` frees a slot.
        if let Some(driver) = this.driver.as_mut()
            && driver
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .as_mut()
                .poll(cx)
                .is_ready()
        {
            // The run dropped its sender: `poll_recv` ends after the buffered events.
            this.driver = None;
        }
        let next = this.events.poll_recv(cx);
        // The channel only closes after the run dropped its sender, so `None` is final.
        if let Poll::Ready(None) = next {
            this.terminated = true;
        }
        next
    }
}

impl FusedStream for AgentStream {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}

/// The whole run: `RunStarted`, the loop, then exactly one `RunFinished` (or `Suspended`).
async fn drive(state: Result<RunState>, sink: Sink, suspended: Arc<SuspendedRuns>) {
    let mut state = match state {
        Ok(state) => state,
        Err(err) => {
            sink.emit(RunEvent::RunFinished {
                status: RunStatus::Failed,
                usage: Usage::default(),
                error: Some(err.to_body()),
            })
            .await;
            return;
        }
    };
    sink.emit(RunEvent::RunStarted).await;
    state.announce_trace(&sink).await;
    let result = state.run_steps(&sink).await;
    conclude(state, result, &sink, &suspended).await;
}

/// A resumed run: the decided calls, the rest of the loop, then `RunFinished` (or another
/// `Suspended`).
async fn drive_resumed(
    mut state: RunState,
    response: ToolApprovalResponse,
    sink: Sink,
    suspended: Arc<SuspendedRuns>,
) {
    let result = state.resume_steps(&response, &sink).await;
    conclude(state, result, &sink, &suspended).await;
}

/// Ends a run segment: keeps a suspended run and sends `Suspended`, or finishes the run
/// and sends `RunFinished`.
async fn conclude(
    state: RunState,
    result: Result<StopReason>,
    sink: &Sink,
    suspended: &SuspendedRuns,
) {
    let tracer = state.tracer();
    let usage = state.usage();
    let finished = match result {
        Ok(StopReason::Suspended) => match suspend(state, suspended) {
            Ok(payload) => {
                end_trace(tracer, None).await;
                sink.emit(RunEvent::Suspended {
                    reason: TOOL_APPROVAL_REASON.to_owned(),
                    payload,
                })
                .await;
                return;
            }
            Err(err) => Err(err),
        },
        Ok(stop) => state.finish(stop).await,
        Err(err) => Err(err),
    };
    // Export before `RunFinished`, so a consumer that saw it can read the trace.
    end_trace(tracer, finished.as_ref().err().map(SpanError::Run)).await;
    let finished = match finished {
        Ok(output) => RunEvent::RunFinished {
            status: RunStatus::Completed,
            usage: output.usage(),
            error: None,
        },
        Err(err) => RunEvent::RunFinished {
            status: RunStatus::Failed,
            usage,
            error: Some(err.to_body()),
        },
    };
    sink.emit(finished).await;
}

/// Marks the run suspended and keeps it; returns the `Suspended` event's payload.
fn suspend(mut state: RunState, suspended: &SuspendedRuns) -> Result<serde_json::Value> {
    state.suspend()?;
    let request = state.approval_request();
    let payload = serde_json::to_value(request).map_err(|err| {
        krusta_core::Error::internal("cannot serialize the approval request").with_source(err)
    })?;
    suspended.insert(state)?;
    Ok(payload)
}
