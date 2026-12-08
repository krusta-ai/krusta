//! `GET /v1/experiments/{experiment_id}/events`: an experiment's results as they are
//! stored, as server-sent events (RFC 0017, "HTTP routes").
//!
//! The stream reads the store on every replica, the one that runs the experiment
//! included, so it never reorders or drops a result: each round reads the experiment's
//! status, then the results stored after the last one sent (`item_results_since`), and
//! sends `experiment_finished` only when the status it read first was terminal. Since a
//! result is never stored once the experiment is terminal, none is missed. The server
//! that runs the experiment wakes its streams when it stores a result ([`Wakers`]);
//! others poll every [`POLL_INTERVAL`]. A client reconnects with `Last-Event-ID`, the
//! `seq` of the last result it got, and misses nothing.
//!
//! The stream ends after `experiment_finished`, when the experiment is deleted, or when
//! the store fails (logged): the client reconnects with `Last-Event-ID` to go on.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::stream::{self, Stream};
use krusta_core::Result;
use krusta_core::connector::ExperimentStore;
use krusta_core::experiment::{Experiment, ExperimentEvent, ItemResult};
use krusta_core::id::{ExperimentId, TenantId};
use tokio::sync::Notify;

use super::{experiments, read};
use crate::auth::CallerContext;
use crate::routes::{ApiPath, ApiResult, id, last_event_id};
use crate::state::ServerState;

/// How often a stream reads the store when nothing woke it.
pub(crate) const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Most results read from the store at once.
const BATCH: u32 = 100;

/// The experiments with an open event stream on this server, to wake when the
/// experiment stores a result or ends here.
#[derive(Debug, Default)]
pub(crate) struct Wakers {
    open: Mutex<HashMap<(TenantId, ExperimentId), Weak<Notify>>>,
}

impl Wakers {
    /// Wakes the streams of `experiment`, if any.
    pub(crate) fn wake(&self, tenant: &TenantId, experiment: &ExperimentId) {
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        // Notified under the lock, so a stream that drops meanwhile sees an exact count.
        if let Some(notify) = open
            .get(&(tenant.clone(), experiment.clone()))
            .and_then(Weak::upgrade)
        {
            notify.notify_waiters();
        }
    }

    /// Follows `experiment` until the returned guard drops.
    fn follow(self: &Arc<Self>, tenant: &TenantId, experiment: &ExperimentId) -> Following {
        let key = (tenant.clone(), experiment.clone());
        let mut open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        let notify = open.get(&key).and_then(Weak::upgrade).unwrap_or_else(|| {
            let notify = Arc::new(Notify::new());
            open.insert(key.clone(), Arc::downgrade(&notify));
            notify
        });
        Following {
            notify,
            wakers: Arc::clone(self),
            key,
        }
    }
}

/// One open stream of an experiment; forgets the experiment when the last one drops.
struct Following {
    notify: Arc<Notify>,
    wakers: Arc<Wakers>,
    key: (TenantId, ExperimentId),
}

impl Drop for Following {
    fn drop(&mut self) {
        let mut open = self
            .wakers
            .open
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // Every other holder takes the lock to clone or upgrade it: a count of 1 here
        // means this stream is the last.
        if Arc::strong_count(&self.notify) == 1 {
            open.remove(&self.key);
        }
    }
}

/// Streams the results of an experiment of the caller's tenant; `not_found` for an
/// unknown experiment, `invalid_input` for a malformed `Last-Event-ID`.
pub(super) async fn stream_events(
    State(state): State<ServerState>,
    ApiPath(experiment_id): ApiPath<String>,
    CallerContext(context): CallerContext,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let (store, tenant) = experiments(&state, &context)?;
    let experiment_id: ExperimentId = id(experiment_id)?;
    let after = last_event_id(&headers)?.unwrap_or(0);
    // Answers `not_found` now rather than an empty stream.
    read(store.as_ref(), &tenant, &experiment_id).await?;
    let following = state.experiment_wakers().follow(&tenant, &experiment_id);
    let reader = Reader {
        store,
        tenant,
        experiment_id,
        after,
        following,
        queue: VecDeque::new(),
        done: false,
    };
    Ok(Sse::new(frames(reader))
        .keep_alive(KeepAlive::new().interval(state.runs().config().keep_alive))
        .into_response())
}

/// What a stream has read and still has to send.
struct Reader {
    store: Arc<dyn ExperimentStore>,
    tenant: TenantId,
    experiment_id: ExperimentId,
    /// The `seq` of the last result read.
    after: u64,
    following: Following,
    queue: VecDeque<Event>,
    /// No round is left: send what is queued, then end.
    done: bool,
}

fn frames(reader: Reader) -> impl Stream<Item = std::result::Result<Event, Infallible>> {
    stream::unfold(reader, |mut reader| async move {
        loop {
            if let Some(event) = reader.queue.pop_front() {
                return Some((Ok(event), reader));
            }
            if reader.done {
                return None;
            }
            if let Err(err) = reader.round().await {
                log_failed_read(&reader.experiment_id, &err);
                reader.done = true;
            }
        }
    })
}

impl Reader {
    /// Reads the status, then one batch of results. Waits for a wake or the poll
    /// interval when there was nothing to send.
    async fn round(&mut self) -> Result<()> {
        let mut notified = std::pin::pin!(self.following.notify.notified());
        // Registered before reading, so a wake during the read is not lost.
        notified.as_mut().enable();
        let Some(experiment) = self
            .store
            .get_experiment(&self.tenant, &self.experiment_id)
            .await?
        else {
            // Deleted: nothing more will come.
            self.done = true;
            return Ok(());
        };
        let results = self
            .store
            .item_results_since(&self.tenant, &self.experiment_id, self.after, BATCH)
            .await?;
        let full = results.len() >= BATCH as usize;
        let read_any = !results.is_empty();
        for result in results {
            self.after = self.after.max(result.seq);
            self.queue.push_back(item_completed(result));
        }
        if full {
            // More may be waiting: read again before ending or waiting.
            return Ok(());
        }
        if experiment.status.is_terminal() {
            self.queue.push_back(experiment_finished(experiment));
            self.done = true;
        } else if !read_any {
            // Woken, or time to poll: either way, read again.
            let _ = tokio::time::timeout(POLL_INTERVAL, notified).await;
        }
        Ok(())
    }
}

fn item_completed(result: ItemResult) -> Event {
    let seq = result.seq;
    let event = ExperimentEvent::ItemCompleted {
        result: Box::new(result),
    };
    frame("item_completed", &event).id(seq.to_string())
}

fn experiment_finished(experiment: Experiment) -> Event {
    let event = ExperimentEvent::ExperimentFinished {
        experiment: Box::new(experiment),
    };
    frame("experiment_finished", &event)
}

fn frame(name: &'static str, event: &ExperimentEvent) -> Event {
    Event::default()
        .event(name)
        .json_data(event)
        .unwrap_or_else(|error| {
            tracing::error!(%error, "could not serialize an experiment event for SSE");
            Event::default().comment("unserializable event")
        })
}

fn log_failed_read(experiment_id: &ExperimentId, err: &krusta_core::Error) {
    tracing::warn!(
        %experiment_id,
        error = %err,
        "experiment event stream ended: the store failed"
    );
}
