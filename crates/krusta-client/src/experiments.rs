//! Calls of the experiment routes (`/v1/experiments`, RFC 0017), and
//! [`ExperimentStream`], the results of an experiment as they are stored. With
//! authentication on, the server answers them only to the tenant's owner
//! (`policy_denied` otherwise).

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::stream::Stream;
use futures_util::{FutureExt, StreamExt};
use krusta_core::experiment::{
    CompareExperimentsRequest, CreateExperimentRequest, Experiment, ExperimentComparison,
    ExperimentEvent, ItemResult,
};
use krusta_core::id::{DatasetId, ExperimentId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::{Error, ErrorCode, Result};
use reqwest::{Method, Response};

use crate::stream::{Connecting, Events, Feed, Frame};
use crate::{Client, page_query};

impl Client {
    /// `GET /v1/experiments`: the experiments of the caller's tenant, newest first; only
    /// those on `dataset` when given.
    pub async fn list_experiments(
        &self,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>> {
        let mut query = page_query(page);
        if let Some(dataset) = dataset {
            query.push(("dataset_id", dataset.to_string()));
        }
        let builder = self.request(Method::GET, "/v1/experiments").query(&query);
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/experiments`: starts an experiment that runs on the server, with the
    /// agents and scorers registered there, and answers it once it runs. Follow it with
    /// [`Client::stream_experiment_events`]. An unknown agent or scorer is
    /// `invalid_input`; a tenant or server already running its limit of experiments is
    /// `rate_limited`.
    ///
    /// The call is not retried (`POST` is not idempotent): when it times out, the
    /// experiment may be running on the server without its id; list the dataset's
    /// experiments to find it.
    pub async fn start_experiment(&self, request: &CreateExperimentRequest) -> Result<Experiment> {
        let builder = self.request(Method::POST, "/v1/experiments").json(request);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/experiments/{experiment_id}`. `None` when it does not exist.
    pub async fn get_experiment(&self, id: &ExperimentId) -> Result<Option<Experiment>> {
        self.optional(self.request(Method::GET, &format!("/v1/experiments/{id}")))
            .await
    }

    /// `POST /v1/experiments/{experiment_id}/cancel`: asks the server that runs the
    /// experiment to cancel it, and answers it with `cancel_requested` set. A terminal
    /// experiment is `conflict`.
    pub async fn cancel_experiment(&self, id: &ExperimentId) -> Result<Experiment> {
        let builder = self.request(Method::POST, &format!("/v1/experiments/{id}/cancel"));
        self.json(self.send(builder).await?).await
    }

    /// `DELETE /v1/experiments/{experiment_id}`: deletes the experiment, its item results
    /// and its score records. `conflict` while a live server runs it. Succeeds when it did
    /// not exist.
    pub async fn delete_experiment(&self, id: &ExperimentId) -> Result<()> {
        self.send(self.request(Method::DELETE, &format!("/v1/experiments/{id}")))
            .await?;
        Ok(())
    }

    /// `GET /v1/experiments/{experiment_id}/items`: the results of the experiment's items,
    /// by item id. `not_found` for an unknown experiment.
    pub async fn list_experiment_items(
        &self,
        id: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        let builder = self
            .request(Method::GET, &format!("/v1/experiments/{id}/items"))
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/experiments/compare`: compares experiments on the same dataset with a
    /// baseline, per scorer and per item. An unknown experiment is `not_found`.
    pub async fn compare_experiments(
        &self,
        request: &CompareExperimentsRequest,
    ) -> Result<ExperimentComparison> {
        let builder = self
            .request(Method::POST, "/v1/experiments/compare")
            .json(request);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/experiments/{experiment_id}/events`: the results of the experiment stored
    /// after `after` (a result `seq`), or from the start when `None`, then its end. The
    /// stream resumes by itself after a dropped connection.
    pub async fn stream_experiment_events(
        &self,
        id: &ExperimentId,
        after: Option<u64>,
    ) -> Result<ExperimentStream> {
        let response = self.open_experiment_events(id, after).await?;
        let feed = ExperimentFeed {
            experiment_id: id.clone(),
            last_seq: after,
        };
        Ok(ExperimentStream(Events::new(self.clone(), feed, response)))
    }

    async fn open_experiment_events(
        &self,
        id: &ExperimentId,
        after: Option<u64>,
    ) -> Result<Response> {
        self.open_sse(&format!("/v1/experiments/{id}/events"), after)
            .await
    }
}

/// The results of one experiment as they are stored, as a [`Stream`] of
/// [`ExperimentEvent`]s: `item_completed` in `seq` order, then `experiment_finished`,
/// after which the stream ends. Events a newer server adds come as
/// [`ExperimentEvent::Unknown`], and the stream goes on.
///
/// Built by [`Client::stream_experiment_events`]. When the connection drops before the
/// end, the stream reconnects with `Last-Event-ID` set to the `seq` of the last result it
/// yielded, following the client's [`ReconnectPolicy`](crate::ReconnectPolicy), and never
/// yields a `seq` twice; a retried item comes again with its new `seq`. An experiment
/// deleted meanwhile ends it with `not_found`. When reconnecting fails for good, it yields
/// the error and ends.
///
/// An event larger than [`Client::with_max_event_bytes`] ends the stream with a `backend`
/// error, without reconnecting.
///
/// Dropping the stream closes the connection; the experiment keeps running.
pub struct ExperimentStream(Events<ExperimentFeed>);

impl ExperimentStream {
    /// The experiment.
    pub fn experiment_id(&self) -> &ExperimentId {
        &self.0.feed.experiment_id
    }

    /// The `seq` of the last result yielded (or the `after` the stream was opened with).
    pub fn last_seq(&self) -> Option<u64> {
        self.0.feed.last_seq
    }
}

impl std::fmt::Debug for ExperimentStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExperimentStream")
            .field("experiment_id", &self.0.feed.experiment_id)
            .field("last_seq", &self.0.feed.last_seq)
            .field("attempts", &self.0.attempts)
            .field("done", &self.0.done)
            .finish_non_exhaustive()
    }
}

impl Stream for ExperimentStream {
    type Item = Result<ExperimentEvent>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().0.poll_next_unpin(cx)
    }
}

/// What an [`ExperimentStream`] knows of its experiment.
struct ExperimentFeed {
    experiment_id: ExperimentId,
    last_seq: Option<u64>,
}

impl Feed for ExperimentFeed {
    type Item = ExperimentEvent;

    fn on_frame(&mut self, data: &str) -> Frame<ExperimentEvent> {
        let event: ExperimentEvent = match serde_json::from_str(data) {
            Ok(event) => event,
            Err(err) => {
                return Frame::Fail(
                    Error::new(
                        ErrorCode::Backend,
                        format!("the server sent an event that is not an ExperimentEvent: {err}"),
                    )
                    .with_source(err),
                );
            }
        };
        match &event {
            ExperimentEvent::ItemCompleted { result } => {
                if self.last_seq.is_some_and(|last| result.seq <= last) {
                    return Frame::Skip;
                }
                self.last_seq = Some(result.seq);
                Frame::Yield(event)
            }
            ExperimentEvent::ExperimentFinished { .. } => Frame::Last(event),
            // An event of a newer server: passed on.
            _ => Frame::Yield(event),
        }
    }

    fn reopen(&self, client: &Client) -> Option<Connecting> {
        let client = client.clone();
        let id = self.experiment_id.clone();
        let after = self.last_seq;
        Some(async move { client.open_experiment_events(&id, after).await }.boxed())
    }

    fn closed_early(&self) -> Error {
        Error::new(
            ErrorCode::Backend,
            "the event stream closed before the experiment finished",
        )
    }
}
