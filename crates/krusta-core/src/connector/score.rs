use async_trait::async_trait;

use crate::error::{Error, Result};
use crate::feedback::{
    AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreAggregateQuery, ScoreFilter,
    ScoreRecord,
};
use crate::id::{AnnotationQueueId, DatasetItemId, ExperimentId, ScoreId, TenantId};
use crate::observe::AggregateResult;
use crate::page::{Page, PageRequest};
use crate::principal::PrincipalKey;
use crate::time::Timestamp;
use crate::trace::TraceId;

/// Keeps the scores of experiments, online scoring, feedback and reviews (RFC 0017).
///
/// Contract, checked by `krusta_testkit::score_store`:
///
/// - Every method works in one tenant: a score of tenant A is never read, changed or
///   deleted through tenant B, and the same id in two tenants names two records. Only
///   `prune_scores` spans tenants.
/// - `put_scores` writes 0 to [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH)
///   records atomically, after [`check_score_batch`](crate::feedback::check_score_batch):
///   any error writes nothing. A record whose id is stored replaces it, keeping the stored
///   `created_at` and taking every other field, `updated_at` included, from the new
///   record. Ids come from [`score_id`](crate::feedback::score_id), so a score written
///   again replaces the earlier one.
/// - `replace_score` follows the same rules for one record that must exist.
/// - `list_scores` lists newest `created_at` first, then by id in byte order (the `Ord`
///   of [`ScoreId`]; SQL stores compare ids bytewise, with `COLLATE "C"` in Postgres and
///   SQLite's default `BINARY`), the records [`ScoreFilter::matches`] (after
///   [`ScoreFilter::validate`]). Cursors are [`ScoreCursor`](crate::page::ScoreCursor)s,
///   survive writes between two pages, and a malformed one is `invalid_input`.
/// - Deletes are idempotent: deleting what is absent is `Ok`.
/// - `score_stats` (provided: `unsupported`) aggregates the records of the tenant that
///   [`ScoreFilter::matches`] in `query.filter()` (its `from` and `to` are always set,
///   `from` at or after the epoch), as RFC 0013's `TraceStore::aggregate` does spans:
///   - One group per distinct tuple of
///     [`ScoreDimension`](crate::feedback::ScoreDimension) values, each a
///     `GroupValue::String`: the scorer name, the source kind's wire name, the label, or
///     the author's principal key (such as `user:<id>`). A record without one (no label, no
///     author, a source this version does not know) has `null` there.
///   - The top `limit` groups over the whole range by the first measure, highest first,
///     `null` last, ties broken by the group values in order, each compared bytewise
///     with `null` last; `truncated` when more groups existed.
///   - With `bucket_ms`, each kept group split into buckets aligned at multiples of
///     `bucket_ms` on `created_at` (`created_at / bucket_ms`), one row per group and
///     bucket that holds records (no row for an empty bucket); rows by bucket start,
///     then in the order above.
///   - `Count` counts records; `Value` combines `score.value`, percentiles by nearest
///     rank (the smallest value with at least `p`% of the values at or below it).
///
///   [`aggregate_scores`](crate::feedback::aggregate_scores) is the reference answer.
///
/// **Annotation queues** (provided: `unsupported`; a backend implements all or none):
///
/// - `put_queue` inserts or replaces (by id) a queue that passes
///   [`AnnotationQueue::validate`]. `get_queue`, `list_queues` (newest `created_at` first,
///   then by id) and `delete_queue` work in the queue's tenant; deleting a queue deletes
///   its entries and keeps the scores its reviews wrote (they are about traces).
/// - `add_to_queue` adds 1 to [`MAX_QUEUE_BATCH`](crate::feedback::MAX_QUEUE_BATCH)
///   traces, each at most once, as `needs_review` with `added_at` set by the store (the
///   same for every entry of one call); a trace already in the queue is left as it is.
///   An entry is keyed by its trace.
/// - `assign` sets or clears `assigned_to`; `list_queue_entries` lists oldest `added_at`
///   first, then by trace id, optionally only one status (`Unknown` is `invalid_input`);
///   `get_queue_entry` reads one entry, `None` when the trace is not in the queue.
/// - `submit_review`, in one atomic step, deletes the
///   [`Annotation`](crate::feedback::ScoreSource::Annotation) records of this queue,
///   reviewer and trace, writes `scores` (the rules of `put_scores`), and marks the entry
///   `reviewed` by `reviewer` with `reviewed_at` set by the store. So a field left out of
///   a second review does not linger. A review without a reviewer (authentication off)
///   replaces the earlier review without one: a SQL store matches a null author with
///   `IS NULL`, not `=`. A record of another queue, trace or reviewer is `internal` (the
///   server builds them; [`check_review_batch`](crate::feedback::check_review_batch)). An
///   entry in an `Unknown` status (written by a newer version) is `unsupported`, and
///   nothing is written on any error.
/// - A queue or entry that is absent is `not_found` for `add_to_queue`, `assign`,
///   `list_queue_entries` and `submit_review`, and an absent queue for
///   `get_queue_entry`; deletes are idempotent.
///
/// Score analytics (`score_stats`) arrive in a later step, as a provided method that
/// answers `unsupported`.
#[async_trait]
pub trait ScoreStore: Send + Sync {
    /// Inserts or replaces (by id) the records of `scores`, all of `tenant`, atomically.
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()>;

    /// The score `id` of `tenant`.
    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>>;

    /// The scores of `tenant` that match `filter`, newest first.
    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>>;

    /// Replaces the stored record with the id of `score`, keeping its `created_at`.
    /// `not_found` when absent in the record's tenant.
    async fn replace_score(&self, score: &ScoreRecord) -> Result<()>;

    /// Deletes the score `id` of `tenant`.
    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()>;

    /// Deletes every score of `tenant` whose target is an item of `experiment`.
    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()>;

    /// Deletes every score of `tenant` whose target is `item` in one of `experiments` (at
    /// most [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH), else `invalid_input`).
    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()>;

    /// Deletes up to `limit` scores (1 to
    /// [`MAX_SCORE_BATCH`](crate::feedback::MAX_SCORE_BATCH), else `invalid_input`), of
    /// any tenant, created before `before`, oldest first, and returns how many. Retention,
    /// like `TraceStore::prune`. The default answers `unsupported`.
    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
        let _ = (before, limit);
        Err(Error::unsupported("this score store cannot prune"))
    }

    /// RFC 0013's aggregation over the scores of `tenant` that `query` picks, with its
    /// rules (see the contract above). The default answers `unsupported`.
    async fn score_stats(
        &self,
        tenant: &TenantId,
        query: &ScoreAggregateQuery,
    ) -> Result<AggregateResult> {
        let _ = (tenant, query);
        Err(Error::unsupported(
            "this score store cannot aggregate scores",
        ))
    }

    /// Inserts or replaces (by id) `queue`, in its tenant. The default answers
    /// `unsupported`.
    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
        let _ = queue;
        Err(queues_unsupported())
    }

    /// The queue `id` of `tenant`. The default answers `unsupported`.
    async fn get_queue(
        &self,
        tenant: &TenantId,
        id: &AnnotationQueueId,
    ) -> Result<Option<AnnotationQueue>> {
        let _ = (tenant, id);
        Err(queues_unsupported())
    }

    /// The queues of `tenant`, newest first. The default answers `unsupported`.
    async fn list_queues(
        &self,
        tenant: &TenantId,
        page: &PageRequest,
    ) -> Result<Page<AnnotationQueue>> {
        let _ = (tenant, page);
        Err(queues_unsupported())
    }

    /// Deletes the queue `id` of `tenant` and its entries. The default answers
    /// `unsupported`.
    async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()> {
        let _ = (tenant, id);
        Err(queues_unsupported())
    }

    /// Adds `traces` to `queue` as `needs_review`. The default answers `unsupported`.
    async fn add_to_queue(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        traces: &[EntryTarget],
    ) -> Result<()> {
        let _ = (tenant, queue, traces);
        Err(queues_unsupported())
    }

    /// Sets (or, with `None`, clears) who should review `trace` in `queue`. The default
    /// answers `unsupported`.
    async fn assign(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        to: Option<&PrincipalKey>,
    ) -> Result<()> {
        let _ = (tenant, queue, trace, to);
        Err(queues_unsupported())
    }

    /// The entries of `queue`, oldest first, only those in `status` when given. The
    /// default answers `unsupported`.
    async fn list_queue_entries(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        status: Option<ReviewStatus>,
        page: &PageRequest,
    ) -> Result<Page<QueueEntry>> {
        let _ = (tenant, queue, status, page);
        Err(queues_unsupported())
    }

    /// The entry of `trace` in `queue`, or `None` when the trace is not in it. The
    /// default answers `unsupported`.
    async fn get_queue_entry(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
    ) -> Result<Option<QueueEntry>> {
        let _ = (tenant, queue, trace);
        Err(queues_unsupported())
    }

    /// Replaces `reviewer`'s review of `trace` in `queue` with `scores` and marks the
    /// entry reviewed, atomically. The default answers `unsupported`.
    async fn submit_review(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        reviewer: Option<&PrincipalKey>,
        scores: &[ScoreRecord],
    ) -> Result<()> {
        let _ = (tenant, queue, trace, reviewer, scores);
        Err(queues_unsupported())
    }
}

fn queues_unsupported() -> Error {
    Error::unsupported("this score store has no annotation queues")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::ErrorCode;
    use crate::feedback::{CreateQueueRequest, RubricField, RubricKind};
    use crate::id::ScorerName;

    /// A store with only the required methods.
    struct Plain;

    #[async_trait]
    impl ScoreStore for Plain {
        async fn put_scores(&self, _: &TenantId, _: &[ScoreRecord]) -> Result<()> {
            Ok(())
        }
        async fn get_score(&self, _: &TenantId, _: &ScoreId) -> Result<Option<ScoreRecord>> {
            Ok(None)
        }
        async fn list_scores(
            &self,
            _: &TenantId,
            _: &ScoreFilter,
            _: &PageRequest,
        ) -> Result<Page<ScoreRecord>> {
            Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            })
        }
        async fn replace_score(&self, _: &ScoreRecord) -> Result<()> {
            Ok(())
        }
        async fn delete_score(&self, _: &TenantId, _: &ScoreId) -> Result<()> {
            Ok(())
        }
        async fn delete_experiment_scores(&self, _: &TenantId, _: &ExperimentId) -> Result<()> {
            Ok(())
        }
        async fn delete_item_scores(
            &self,
            _: &TenantId,
            _: &[ExperimentId],
            _: &DatasetItemId,
        ) -> Result<()> {
            Ok(())
        }
    }

    /// Without an implementation, every annotation queue method answers `unsupported`,
    /// also through an `Arc`.
    #[tokio::test]
    async fn queue_methods_are_unsupported_by_default() {
        let store: Arc<dyn ScoreStore> = Arc::new(Plain);
        let tenant = TenantId::local();
        let id = AnnotationQueueId::try_from("aq_1").unwrap();
        let trace = TraceId::try_from("4bf92f3577b34da6a3ce929d0e0e4736").unwrap();
        let field = RubricField::new(ScorerName::try_from("ok").unwrap(), RubricKind::Boolean);
        let queue = AnnotationQueue::new(
            tenant.clone(),
            id.clone(),
            CreateQueueRequest::new("review", vec![field]),
            Timestamp(0),
        );
        let page = PageRequest::default();
        let codes = [
            store.put_queue(&queue).await.unwrap_err().code(),
            store.get_queue(&tenant, &id).await.unwrap_err().code(),
            store.list_queues(&tenant, &page).await.unwrap_err().code(),
            store.delete_queue(&tenant, &id).await.unwrap_err().code(),
            store
                .add_to_queue(&tenant, &id, &[EntryTarget::new(trace.clone(), None)])
                .await
                .unwrap_err()
                .code(),
            store
                .assign(&tenant, &id, &trace, None)
                .await
                .unwrap_err()
                .code(),
            store
                .list_queue_entries(&tenant, &id, None, &page)
                .await
                .unwrap_err()
                .code(),
            store
                .get_queue_entry(&tenant, &id, &trace)
                .await
                .unwrap_err()
                .code(),
            store
                .submit_review(&tenant, &id, &trace, None, &[])
                .await
                .unwrap_err()
                .code(),
        ];
        assert!(codes.iter().all(|code| *code == ErrorCode::Unsupported));
    }

    #[tokio::test]
    async fn score_stats_are_unsupported_by_default() {
        let store: Arc<dyn ScoreStore> = Arc::new(Plain);
        let filter = ScoreFilter {
            from: Some(Timestamp(0)),
            to: Some(Timestamp(1)),
            ..ScoreFilter::default()
        };
        let query =
            ScoreAggregateQuery::new(filter, vec![crate::feedback::ScoreMeasure::Count]).unwrap();
        let err = store
            .score_stats(&TenantId::local(), &query)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unsupported);
    }
}
