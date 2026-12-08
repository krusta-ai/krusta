//! Calls of the feedback and score routes (RFC 0017): feedback on runs and traces, the
//! scores of one run or trace, and the tenant's scores. With authentication on, a caller
//! sends feedback on the runs and traces it may read and sees there only the feedback it
//! wrote; listing and aggregating the tenant's scores need the tenant's owner
//! (`policy_denied` otherwise). Listing the scorers is open to any caller.

use krusta_core::feedback::{
    FeedbackRequest, FeedbackResult, ScoreAggregateQuery, ScoreFilter, ScoreRecord, ScoreUpdate,
};
use krusta_core::id::{RunId, ScoreId};
use krusta_core::observe::AggregateResult;
use krusta_core::page::{Page, PageRequest};
use krusta_core::score::ScorerInfo;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use reqwest::Method;

use crate::{Client, page_query};

/// Most feedback requests in one [`Client::send_feedback`] (the server's limit).
const MAX_FEEDBACK_BATCH: usize = krusta_core::feedback::MAX_FEEDBACK_BATCH;

impl Client {
    /// `POST /v1/feedback`: stores `feedback` (1 to 100 requests) with the caller as
    /// author, and answers the stored records in the same order. Every request is checked
    /// before any is written: a run or trace the caller may not read is `not_found`.
    /// Sending the same feedback again replaces the earlier record.
    pub async fn send_feedback(&self, feedback: &[FeedbackRequest]) -> Result<FeedbackResult> {
        if !(1..=MAX_FEEDBACK_BATCH).contains(&feedback.len()) {
            return Err(Error::invalid_input(format!(
                "send 1 to {MAX_FEEDBACK_BATCH} feedback requests at once, got {}",
                feedback.len()
            )));
        }
        let builder = self.request(Method::POST, "/v1/feedback").json(feedback);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/runs/{run_id}/scores`: the scores of a run, newest first.
    pub async fn list_run_scores(
        &self,
        run_id: &RunId,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        let builder = self
            .request(Method::GET, &format!("/v1/runs/{run_id}/scores"))
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/traces/{trace_id}/scores`: the scores of a trace, newest first.
    pub async fn list_trace_scores(
        &self,
        trace_id: &TraceId,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        let builder = self
            .request(Method::GET, &format!("/v1/traces/{trace_id}/scores"))
            .query(&page_query(page));
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/scores`: the tenant's scores that match `filter`, newest first.
    pub async fn list_scores(
        &self,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        let builder = self
            .request(Method::GET, "/v1/scores")
            .query(&page_query(page))
            .query(&filter_query(filter));
        self.json(self.send(builder).await?).await
    }

    /// `POST /v1/scores/stats`: measures over the tenant's scores that `query` selects,
    /// grouped and bucketed. `unsupported` when the server's store cannot aggregate.
    pub async fn score_stats(&self, query: &ScoreAggregateQuery) -> Result<AggregateResult> {
        let builder = self.request(Method::POST, "/v1/scores/stats").json(query);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/scores/{score_id}`. `None` when it does not exist or the caller may not
    /// read it.
    pub async fn get_score(&self, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        self.optional(self.request(Method::GET, &format!("/v1/scores/{id}")))
            .await
    }

    /// `PUT /v1/scores/{score_id}`: changes a record's comment and metadata (left out,
    /// each is cleared) and, for feedback only, its value (left out, it stays), and
    /// answers the record as stored. A tenant owner may change any record, another caller
    /// the feedback and reviews it wrote; any other record is `not_found`, and a value on
    /// a record that is not feedback is `invalid_input`.
    pub async fn update_score(&self, id: &ScoreId, update: &ScoreUpdate) -> Result<ScoreRecord> {
        let builder = self
            .request(Method::PUT, &format!("/v1/scores/{id}"))
            .json(update);
        self.json(self.send(builder).await?).await
    }

    /// `GET /v1/scorers`: the scorers registered on the server, by name, in one page.
    /// Any caller may list them.
    pub async fn list_scorers(&self) -> Result<Page<ScorerInfo>> {
        self.json(self.send(self.request(Method::GET, "/v1/scorers")).await?)
            .await
    }

    /// `DELETE /v1/scores/{score_id}`. Succeeds when it did not exist, and deletes nothing
    /// the caller may not delete.
    pub async fn delete_score(&self, id: &ScoreId) -> Result<()> {
        self.send(self.request(Method::DELETE, &format!("/v1/scores/{id}")))
            .await?;
        Ok(())
    }
}

/// The query parameters of `filter`: one per field set.
fn filter_query(filter: &ScoreFilter) -> Vec<(&'static str, String)> {
    let text = [
        ("scorer", filter.scorer.as_ref().map(ToString::to_string)),
        ("source", filter.source.map(|s| s.as_str().to_owned())),
        (
            "trace_id",
            filter.trace_id.as_ref().map(ToString::to_string),
        ),
        ("run_id", filter.run_id.as_ref().map(ToString::to_string)),
        (
            "experiment_id",
            filter.experiment_id.as_ref().map(ToString::to_string),
        ),
        (
            "queue_id",
            filter.queue_id.as_ref().map(ToString::to_string),
        ),
        (
            "author",
            filter.author.as_ref().map(|a| a.as_str().to_owned()),
        ),
        ("from", filter.from.map(|t| t.as_millis().to_string())),
        ("to", filter.to.map(|t| t.as_millis().to_string())),
    ];
    text.into_iter()
        .filter_map(|(name, value)| value.map(|value| (name, value)))
        .collect()
}
