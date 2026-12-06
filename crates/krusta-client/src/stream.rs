//! [`RunStream`]: the SSE events of a run, resumed with `Last-Event-ID` after a drop.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll};

use futures_util::future::BoxFuture;
use futures_util::stream::{BoxStream, Stream};
use futures_util::{FutureExt, StreamExt};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::RunId;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::Response;

use crate::sse::SseParser;
use crate::{Client, network_error};

/// The `data` of the SSE events of one response, a batch per body chunk.
type Body = BoxStream<'static, std::result::Result<Vec<String>, BodyError>>;
type Connecting = BoxFuture<'static, Result<Response>>;

/// The events of one run, as a [`Stream`] of [`EventEnvelope`]s in `seq` order.
///
/// Built by [`Client::stream_run`] and [`Client::stream_run_events`]. The stream ends after
/// a `run_finished` event, or after `suspended` (resume the run, then call
/// [`Client::stream_run_events`] with the last `seq`).
///
/// When the connection drops before that, the stream reconnects to
/// `GET /v1/runs/{id}/events` with `Last-Event-ID` set to the last `seq` it yielded,
/// following the client's [`ReconnectPolicy`](crate::ReconnectPolicy). It never yields a
/// `seq` twice. When reconnecting fails for good, it yields the error and ends.
///
/// An event larger than [`Client::with_max_event_bytes`] ends the stream with a `backend`
/// error, without reconnecting (the server would send the same event again).
///
/// Dropping the stream closes the connection; the run keeps going on the server.
pub struct RunStream {
    client: Client,
    run_id: Option<RunId>,
    last_seq: Option<u64>,
    // The mutexes are never locked (`get_mut` only): they make the stream `Sync`.
    body: Option<Mutex<Body>>,
    connecting: Option<Mutex<Connecting>>,
    frames: VecDeque<String>,
    attempts: u32,
    done: bool,
}

impl std::fmt::Debug for RunStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunStream")
            .field("run_id", &self.run_id)
            .field("last_seq", &self.last_seq)
            .field("attempts", &self.attempts)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// Why the body of an event stream ended early.
enum BodyError {
    /// The connection dropped or went silent: reconnecting may help.
    Lost(Error),
    /// The server sent an event over the size limit: reconnecting would read it again.
    Invalid(Error),
}

/// Where [`body`] is: still reading, or about to end with an oversized event's error once
/// the events completed before it were yielded.
enum BodyState {
    Reading(Response, SseParser),
    Invalid(Error),
}

/// Reads `response` and parses it as it arrives. Each response gets a fresh parser, so a
/// reconnection never continues a half-read event of the previous one. A read that waits
/// longer than the client's stream idle limit ends the body with a `timeout` error; an
/// event over its event size limit ends it with a `backend` one, after the events that
/// came before it.
fn body(response: Response, client: &Client) -> Body {
    let idle = client.stream_idle_timeout();
    let state = Some(BodyState::Reading(
        response,
        SseParser::new(client.max_event_bytes()),
    ));
    futures_util::stream::unfold(state, move |state| async move {
        let (mut response, mut parser) = match state? {
            BodyState::Reading(response, parser) => (response, parser),
            BodyState::Invalid(err) => return Some((Err(BodyError::Invalid(err)), None)),
        };
        match tokio::time::timeout(idle, response.chunk()).await {
            Ok(Ok(Some(bytes))) => {
                let (frames, err) = parser.feed(&bytes);
                let next = match err {
                    None => BodyState::Reading(response, parser),
                    Some(err) => BodyState::Invalid(err),
                };
                Some((Ok(frames), Some(next)))
            }
            Ok(Ok(None)) => None,
            Ok(Err(err)) => Some((Err(BodyError::Lost(network_error(err))), None)),
            Err(elapsed) => Some((
                Err(BodyError::Lost(
                    Error::timeout(format!("the event stream sent nothing for {idle:?}"))
                        .with_source(elapsed),
                )),
                None,
            )),
        }
    })
    .boxed()
}

impl RunStream {
    pub(crate) fn new(
        client: Client,
        run_id: Option<RunId>,
        after: Option<u64>,
        response: Response,
    ) -> Self {
        let body = body(response, &client);
        Self {
            client,
            run_id,
            last_seq: after,
            body: Some(Mutex::new(body)),
            connecting: None,
            frames: VecDeque::new(),
            attempts: 0,
            done: false,
        }
    }

    /// The id of the run, from the `Krusta-Run-Id` header or the first event. `None` only
    /// before the first event of a response that had no such header.
    pub fn run_id(&self) -> Option<&RunId> {
        self.run_id.as_ref()
    }

    /// The `seq` of the last event yielded (or the `after` the stream was opened with).
    pub fn last_seq(&self) -> Option<u64> {
        self.last_seq
    }

    /// Turns one SSE frame into the item to yield, or `None` to skip it.
    fn on_frame(&mut self, data: &str) -> Option<Result<EventEnvelope>> {
        let envelope: EventEnvelope = match serde_json::from_str(data) {
            Ok(envelope) => envelope,
            Err(err) => {
                self.finish();
                return Some(Err(Error::new(
                    ErrorCode::Backend,
                    format!("the server sent an event that is not an EventEnvelope: {err}"),
                )
                .with_source(err)));
            }
        };
        if self.last_seq.is_some_and(|last| envelope.seq <= last) {
            return None;
        }
        if self.run_id.is_none() {
            self.run_id = Some(envelope.run_id.clone());
        }
        self.last_seq = Some(envelope.seq);
        self.attempts = 0;
        if matches!(
            envelope.event,
            RunEvent::RunFinished { .. } | RunEvent::Suspended { .. }
        ) {
            self.finish();
        }
        Some(Ok(envelope))
    }

    fn finish(&mut self) {
        self.done = true;
        self.body = None;
        self.connecting = None;
        self.frames.clear();
    }

    /// Starts a reconnection, or ends the stream with `err` when no attempt is left.
    fn reconnect_or_fail(&mut self, err: Error) -> Option<Error> {
        let policy = *self.client.reconnect_policy();
        let Some(run_id) = self.run_id.clone() else {
            self.finish();
            return Some(err);
        };
        if !err.is_retryable() || self.attempts >= policy.max_retries {
            self.finish();
            return Some(err);
        }
        self.attempts += 1;
        let delay = policy.delay(self.attempts);
        let client = self.client.clone();
        let after = self.last_seq;
        let connect = async move {
            tokio::time::sleep(delay).await;
            client.open_events(&run_id, after).await
        };
        self.body = None;
        self.connecting = Some(Mutex::new(connect.boxed()));
        None
    }
}

impl Stream for RunStream {
    type Item = Result<EventEnvelope>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if this.done {
                return Poll::Ready(None);
            }
            if let Some(frame) = this.frames.pop_front() {
                match this.on_frame(&frame) {
                    Some(item) => return Poll::Ready(Some(item)),
                    None => continue,
                }
            }
            if let Some(connecting) = &mut this.connecting {
                let future = connecting.get_mut().unwrap_or_else(PoisonError::into_inner);
                match future.poll_unpin(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(response)) => {
                        this.connecting = None;
                        this.body = Some(Mutex::new(body(response, &this.client)));
                    }
                    Poll::Ready(Err(err)) => {
                        this.connecting = None;
                        if let Some(err) = this.reconnect_or_fail(err) {
                            return Poll::Ready(Some(Err(err)));
                        }
                    }
                }
                continue;
            }
            let Some(body) = &mut this.body else {
                // Neither reading nor connecting: only after `finish`.
                this.done = true;
                continue;
            };
            let body = body.get_mut().unwrap_or_else(PoisonError::into_inner);
            let lost = match body.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frames))) => {
                    this.frames.extend(frames);
                    continue;
                }
                Poll::Ready(Some(Err(BodyError::Lost(err)))) => err,
                Poll::Ready(Some(Err(BodyError::Invalid(err)))) => {
                    this.finish();
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => Error::new(
                    ErrorCode::Backend,
                    "the event stream closed before the run finished or suspended",
                ),
            };
            if let Some(err) = this.reconnect_or_fail(lost) {
                return Poll::Ready(Some(Err(err)));
            }
        }
    }
}
