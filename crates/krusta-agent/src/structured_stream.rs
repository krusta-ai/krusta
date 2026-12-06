//! [`StructuredStream`]: a structured run (`Agent::stream_as`) as a `Stream` of
//! [`StructuredEvent`]s, with partial answers parsed while the model writes them.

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
use krusta_core::message::{ContentPart, Message};
use serde_json::Value;
use tokio::sync::mpsc;

use crate::output::Structured;
use crate::partial::{PartialAnswer, Progress};
use crate::schema::SchemaPrompt;

/// Events buffered between the run and the consumer, as in `AgentStream`.
const BUFFER: usize = 32;

/// One event of a [`StructuredStream`]. See [`Agent::stream_as`](crate::Agent::stream_as)
/// for when each one comes.
#[derive(Debug)]
#[non_exhaustive]
#[expect(
    clippy::large_enum_variant,
    reason = "`Done` comes once per stream; boxing it would only make matching harder"
)]
pub enum StructuredEvent<T> {
    /// A run event, exactly as [`Agent::stream`](crate::Agent::stream) yields it, except
    /// `RunFinished` (see [`Done`](Self::Done)) and `Suspended` (never yielded).
    Run(RunEvent),
    /// The answer of the current model request so far, parsed leniently: open strings,
    /// arrays and objects are closed; a trailing partial number, key, literal or escape
    /// sequence is dropped. Sent only when it changed. Not validated against `T`. A root
    /// number or literal in a fenced block appears only once its fence is closed, since
    /// until then it may still grow.
    Partial(Value),
    /// The parsed answer's root is an array (for `final_answer`, after unwrapping
    /// `{ value }`), and element `index` is complete (another element or the closing
    /// bracket followed it). Once per element, in order, since the last
    /// [`Reset`](Self::Reset).
    Element {
        /// Position of the element in the array, from 0.
        index: usize,
        /// The element.
        value: Value,
    },
    /// The `Partial` and `Element` values sent since the last `Reset` are not the answer:
    /// the request that produced them called tools, was sent again, or answered with a
    /// `final_answer` call (whose arguments follow), or a correction starts a new attempt.
    /// Later `Partial` and `Element` events start again from an empty answer and index 0.
    /// Only a correction raises `attempt`; every other `Reset` keeps the current one.
    Reset {
        /// The attempt the next events belong to; the first attempt is 1, and each
        /// correction adds 1.
        attempt: u32,
    },
    /// The last event: what [`Agent::generate_as`](crate::Agent::generate_as) would have
    /// returned.
    Done(Result<Structured<T>>),
}

/// What the run sends to a [`StructuredStream`]: a [`StructuredEvent`] without `Done`,
/// which is not generic.
#[derive(Debug)]
pub(crate) enum StreamOut {
    Run(RunEvent),
    Partial(Value),
    Element { index: usize, value: Value },
    Reset { attempt: u32 },
}

impl<T> From<StreamOut> for StructuredEvent<T> {
    fn from(out: StreamOut) -> Self {
        match out {
            StreamOut::Run(event) => Self::Run(event),
            StreamOut::Partial(value) => Self::Partial(value),
            StreamOut::Element { index, value } => Self::Element { index, value },
            StreamOut::Reset { attempt } => Self::Reset { attempt },
        }
    }
}

/// The answer being parsed, shared by the agent's requests and the structuring calls of
/// one run.
#[derive(Debug)]
struct Parsing {
    answer: PartialAnswer,
    attempt: u32,
}

/// The [`Sink`](crate::run_loop::Sink) of a structured stream.
#[derive(Debug)]
pub(crate) struct StructuredSink {
    tx: mpsc::Sender<StreamOut>,
    /// Never locked across an `.await`.
    parsing: Arc<Mutex<Parsing>>,
    /// Whether run events other than `Usage` are forwarded (`false` for structuring calls).
    forward: bool,
    /// Whether text deltas are parsed as the answer (`false` for the agent's own requests
    /// when a structuring model gives the answer).
    parse: bool,
}

impl StructuredSink {
    pub(crate) fn new(tx: mpsc::Sender<StreamOut>, parse: bool) -> Self {
        Self {
            tx,
            parsing: Arc::new(Mutex::new(Parsing {
                answer: PartialAnswer::default(),
                attempt: 1,
            })),
            forward: true,
            parse,
        }
    }

    /// The sink of the structuring calls: they parse, and forward only `Usage`.
    pub(crate) fn for_structuring(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            parsing: Arc::clone(&self.parsing),
            forward: false,
            parse: true,
        }
    }

    fn with<R>(&self, f: impl FnOnce(&mut Parsing) -> R) -> R {
        f(&mut self.parsing.lock().unwrap_or_else(PoisonError::into_inner))
    }

    async fn send(&self, out: StreamOut) {
        // Fails only when the stream is gone, and then this future is dropped with it.
        let _ = self.tx.send(out).await;
    }

    async fn send_progress(&self, progress: Progress) {
        if let Some(value) = progress.partial {
            self.send(StreamOut::Partial(value)).await;
        }
        for (index, value) in progress.elements {
            self.send(StreamOut::Element { index, value }).await;
        }
    }

    /// Forwards a run event and parses text deltas.
    pub(crate) async fn run(&self, event: RunEvent) {
        let progress = match (&event, self.parse) {
            (RunEvent::TextDelta { text }, true) => Some(self.with(|p| p.answer.push_text(text))),
            (RunEvent::ToolCall { .. }, true) => {
                self.with(|p| p.answer.stop());
                None
            }
            _ => None,
        };
        if self.forward || matches!(event, RunEvent::Usage { .. }) {
            self.send(StreamOut::Run(event)).await;
        }
        if let Some(progress) = progress {
            self.send_progress(progress).await;
        }
    }

    /// A model request ended with `message`: sends its `Reset` when it called tools, and
    /// the answer of a `final_answer` call.
    pub(crate) async fn end_request(&self, message: &Message, schema: Option<&SchemaPrompt>) {
        if !self.parse {
            return;
        }
        let called = message
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::ToolCall { .. }));
        let answer = schema
            .and_then(|schema| schema.final_answer(message))
            .and_then(|text| serde_json::from_str::<Value>(&text).ok());
        let (reset, progress) = self.with(|p| {
            let reset = (called && p.answer.reset()).then_some(p.attempt);
            (reset, answer.map(|value| p.answer.whole(value)))
        });
        if let Some(attempt) = reset {
            self.send(StreamOut::Reset { attempt }).await;
        }
        if let Some(progress) = progress {
            self.send_progress(progress).await;
        }
        self.with(|p| p.answer.reset());
    }

    /// A request is about to be sent with `schema` applied: its answer is unwrapped when
    /// the schema went in as a wrapped `output_schema`.
    pub(crate) fn start_request(&self, schema: Option<&SchemaPrompt>) {
        let wrapped = schema.is_some_and(SchemaPrompt::wraps_output_schema);
        self.with(|p| p.answer.set_wrapped(wrapped));
    }

    /// The request is sent again: its earlier partials are not the answer.
    pub(crate) async fn resent(&self) {
        if let Some(attempt) = self.with(|p| p.answer.reset().then_some(p.attempt)) {
            self.send(StreamOut::Reset { attempt }).await;
        }
    }

    /// A correction starts the next attempt.
    pub(crate) async fn correction(&self) {
        let attempt = self.with(|p| {
            p.answer.reset();
            p.attempt += 1;
            p.attempt
        });
        self.send(StreamOut::Reset { attempt }).await;
    }
}

type Driver<T> = Pin<Box<dyn Future<Output = Result<Structured<T>>> + Send>>;

/// The run future, then its result until `Done` is yielded.
enum State<T> {
    Running(Driver<T>),
    /// `None` once `Done` was yielded. Boxed so the stream is `Unpin` for every `T`.
    Finished(Option<Box<Result<Structured<T>>>>),
}

/// The events of one structured run, from [`Agent::stream_as`](crate::Agent::stream_as).
///
/// Like [`AgentStream`](crate::AgentStream): `Send + Sync + Unpin + 'static`, driven by
/// polling (no task is spawned; dropping the stream cancels the run), and fused. The last
/// item is always [`StructuredEvent::Done`].
#[must_use = "streams do nothing unless polled"]
pub struct StructuredStream<T> {
    run_id: RunId,
    /// The `Mutex` only makes the stream `Sync`; it is never locked (see `poll_next`).
    state: Mutex<State<T>>,
    events: mpsc::Receiver<StreamOut>,
    terminated: bool,
}

impl<T> fmt::Debug for StructuredStream<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StructuredStream")
            .field("run_id", &self.run_id)
            .field("terminated", &self.terminated)
            .finish_non_exhaustive()
    }
}

impl<T> StructuredStream<T> {
    /// A stream over the run that `driver` builds from a sink sending to the stream.
    pub(crate) fn new<F>(run_id: RunId, driver: impl FnOnce(mpsc::Sender<StreamOut>) -> F) -> Self
    where
        F: Future<Output = Result<Structured<T>>> + Send + 'static,
    {
        let (tx, events) = mpsc::channel(BUFFER);
        Self {
            run_id,
            state: Mutex::new(State::Running(Box::pin(driver(tx)))),
            events,
            terminated: false,
        }
    }

    /// Id of the run.
    pub fn run_id(&self) -> &RunId {
        &self.run_id
    }
}

impl<T> Stream for StructuredStream<T> {
    type Item = StructuredEvent<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.terminated {
            return Poll::Ready(None);
        }
        let state = this.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        // Drive the run first (see `AgentStream::poll_next`).
        if let State::Running(driver) = state
            && let Poll::Ready(result) = driver.as_mut().poll(cx)
        {
            *state = State::Finished(Some(Box::new(result)));
        }
        match this.events.poll_recv(cx) {
            Poll::Ready(Some(out)) => Poll::Ready(Some(out.into())),
            // The channel closes only once the run finished and dropped its senders.
            Poll::Ready(None) => match state {
                State::Finished(done) => {
                    if let Some(result) = done.take() {
                        return Poll::Ready(Some(StructuredEvent::Done(*result)));
                    }
                    this.terminated = true;
                    Poll::Ready(None)
                }
                // The driver owns every sender, so this cannot happen; should it, wait for
                // the driver (polled above, with `cx`'s waker) rather than end without
                // `Done`.
                State::Running(_) => Poll::Pending,
            },
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T> FusedStream for StructuredStream<T> {
    fn is_terminated(&self) -> bool {
        self.terminated
    }
}
