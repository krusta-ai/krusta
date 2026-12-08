//! [`MemoryScoreStore`]: a [`ScoreStore`] in process memory (RFC 0017).

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;

use async_trait::async_trait;

use super::lock;
use crate::connector::ScoreStore;
use crate::error::{Error, Result};
use crate::feedback::{
    AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreAggregateQuery, ScoreFilter,
    ScoreRecord, ScoreTarget, aggregate_scores, check_entry_batch, check_experiment_batch,
    check_prune_limit, check_review_batch, check_score_batch, is_review_record,
};
use crate::id::{AnnotationQueueId, DatasetItemId, ExperimentId, ScoreId, TenantId};
use crate::observe::AggregateResult;
use crate::page::{EntryCursor, Page, PageRequest, QueueCursor, ScoreCursor};
use crate::principal::PrincipalKey;
use crate::time::Timestamp;
use crate::trace::TraceId;

/// A [`ScoreStore`] in process memory. Data is lost on exit.
///
/// ```
/// use krusta_core::connector::ScoreStore;
/// use krusta_core::feedback::{FeedbackRequest, FeedbackValue, ScoreRecord, ScoreSource, ScoreTarget};
/// use krusta_core::id::{RunId, ScorerName, TenantId};
/// use krusta_core::memory::MemoryScoreStore;
/// use krusta_core::time::Timestamp;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let store = MemoryScoreStore::new();
///     let run = RunId::try_from("run_1")?;
///     let request = FeedbackRequest::new(ScorerName::try_from("thumbs")?, FeedbackValue::Boolean { value: true })
///         .with_run(run.clone());
///     let (score, _) = request.score()?;
///     let tenant = TenantId::local();
///     let record = ScoreRecord::new(tenant.clone(), ScoreTarget::Run { run_id: run }, ScoreSource::Feedback, score, None, Timestamp::now())?;
///     store.put_scores(&tenant, &[record.clone()]).await?;
///     assert_eq!(store.get_score(&tenant, &record.id).await?, Some(record));
///     Ok(())
/// }
/// ```
#[derive(Default)]
pub struct MemoryScoreStore {
    scores: Mutex<HashMap<(TenantId, ScoreId), ScoreRecord>>,
    /// Annotation queues and their entries. Locked before `scores` when both are held.
    queues: Mutex<Queues>,
}

/// The annotation queues of every tenant, each with its entries by trace.
#[derive(Default)]
struct Queues {
    queues: HashMap<(TenantId, AnnotationQueueId), AnnotationQueue>,
    entries: HashMap<(TenantId, AnnotationQueueId), HashMap<TraceId, QueueEntry>>,
}

impl Queues {
    /// The entries of `queue`, or `not_found` when the queue does not exist.
    fn entries_mut(
        &mut self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
    ) -> Result<&mut HashMap<TraceId, QueueEntry>> {
        let key = (tenant.clone(), queue.clone());
        if !self.queues.contains_key(&key) {
            return Err(Error::not_found("annotation queue", queue));
        }
        Ok(self.entries.entry(key).or_default())
    }

    /// The entries of `queue` (none yet when absent from `entries`), or `not_found` when
    /// the queue does not exist. Reads add nothing.
    fn entries(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
    ) -> Result<Option<&HashMap<TraceId, QueueEntry>>> {
        let key = (tenant.clone(), queue.clone());
        if !self.queues.contains_key(&key) {
            return Err(Error::not_found("annotation queue", queue));
        }
        Ok(self.entries.get(&key))
    }
}

impl fmt::Debug for MemoryScoreStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryScoreStore").finish_non_exhaustive()
    }
}

impl MemoryScoreStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

/// `record`, keeping the `created_at` of the record it replaces, if any.
fn keep_created_at(stored: Option<&ScoreRecord>, record: &ScoreRecord) -> ScoreRecord {
    let mut record = record.clone();
    if let Some(stored) = stored {
        record.created_at = stored.created_at;
    }
    record
}

/// Whether `record` is a score of `item` in one of `experiments` (all when `None`).
fn is_item_of(
    record: &ScoreRecord,
    experiments: &[ExperimentId],
    item: Option<&DatasetItemId>,
) -> bool {
    match &record.target {
        ScoreTarget::ExperimentItem {
            experiment_id,
            item_id,
            ..
        } => experiments.contains(experiment_id) && item.is_none_or(|item| item == item_id),
        _ => false,
    }
}

#[async_trait]
impl ScoreStore for MemoryScoreStore {
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
        check_score_batch(tenant, scores)?;
        let mut stored = lock(&self.scores)?;
        for score in scores {
            let key = (tenant.clone(), score.id.clone());
            let record = keep_created_at(stored.get(&key), score);
            stored.insert(key, record);
        }
        Ok(())
    }

    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        Ok(lock(&self.scores)?
            .get(&(tenant.clone(), id.clone()))
            .cloned())
    }

    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        filter.validate()?;
        let cursor = page
            .cursor
            .as_deref()
            .map(ScoreCursor::try_from)
            .transpose()?;
        let mut scores: Vec<ScoreRecord> = lock(&self.scores)?
            .iter()
            .filter(|((owner, _), record)| {
                owner == tenant
                    && filter.matches(record)
                    && cursor
                        .as_ref()
                        .is_none_or(|cursor| cursor.is_before(record.created_at, &record.id))
            })
            .map(|(_, record)| record.clone())
            .collect();
        scores.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let (items, next_cursor) =
            page.split_overfetch(scores, |last| ScoreCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn score_stats(
        &self,
        tenant: &TenantId,
        query: &ScoreAggregateQuery,
    ) -> Result<AggregateResult> {
        // Copy the tenant's matching records under the lock and aggregate after releasing
        // it, so writers wait only for the copy (rule 13). Filtering here copies fewer
        // records; `aggregate_scores` filters again, as the reference must.
        let records: Vec<ScoreRecord> = lock(&self.scores)?
            .iter()
            .filter(|((owner, _), record)| owner == tenant && query.filter().matches(record))
            .map(|(_, record)| record.clone())
            .collect();
        Ok(aggregate_scores(&records, query))
    }

    async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
        check_score_batch(&score.tenant_id, std::slice::from_ref(score))?;
        let mut stored = lock(&self.scores)?;
        let key = (score.tenant_id.clone(), score.id.clone());
        let record = match stored.get(&key) {
            Some(existing) => keep_created_at(Some(existing), score),
            None => return Err(Error::not_found("score", &score.id)),
        };
        stored.insert(key, record);
        Ok(())
    }

    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        lock(&self.scores)?.remove(&(tenant.clone(), id.clone()));
        Ok(())
    }

    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        let experiments = std::slice::from_ref(experiment);
        lock(&self.scores)?
            .retain(|(owner, _), record| owner != tenant || !is_item_of(record, experiments, None));
        Ok(())
    }

    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()> {
        check_experiment_batch(experiments)?;
        lock(&self.scores)?.retain(|(owner, _), record| {
            owner != tenant || !is_item_of(record, experiments, Some(item))
        });
        Ok(())
    }

    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
        check_prune_limit(limit)?;
        let mut stored = lock(&self.scores)?;
        let mut old: Vec<(Timestamp, (TenantId, ScoreId))> = stored
            .iter()
            .filter(|(_, record)| record.created_at < before)
            .map(|(key, record)| (record.created_at, key.clone()))
            .collect();
        // Only the `limit` oldest, without sorting every candidate under the lock.
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        if old.len() > limit {
            old.select_nth_unstable(limit);
            old.truncate(limit);
        }
        for (_, key) in &old {
            stored.remove(key);
        }
        Ok(u64::try_from(old.len()).unwrap_or(u64::MAX))
    }

    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
        queue.validate()?;
        lock(&self.queues)?
            .queues
            .insert((queue.tenant_id.clone(), queue.id.clone()), queue.clone());
        Ok(())
    }

    async fn get_queue(
        &self,
        tenant: &TenantId,
        id: &AnnotationQueueId,
    ) -> Result<Option<AnnotationQueue>> {
        Ok(lock(&self.queues)?
            .queues
            .get(&(tenant.clone(), id.clone()))
            .cloned())
    }

    async fn list_queues(
        &self,
        tenant: &TenantId,
        page: &PageRequest,
    ) -> Result<Page<AnnotationQueue>> {
        let cursor = page
            .cursor
            .as_deref()
            .map(QueueCursor::try_from)
            .transpose()?;
        let mut queues: Vec<AnnotationQueue> = lock(&self.queues)?
            .queues
            .iter()
            .filter(|((owner, _), queue)| {
                owner == tenant
                    && cursor
                        .as_ref()
                        .is_none_or(|cursor| cursor.is_before(queue.created_at, &queue.id))
            })
            .map(|(_, queue)| queue.clone())
            .collect();
        queues.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let (items, next_cursor) =
            page.split_overfetch(queues, |last| QueueCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()> {
        let key = (tenant.clone(), id.clone());
        let mut queues = lock(&self.queues)?;
        queues.queues.remove(&key);
        queues.entries.remove(&key);
        Ok(())
    }

    async fn add_to_queue(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        traces: &[EntryTarget],
    ) -> Result<()> {
        check_entry_batch(traces)?;
        let now = Timestamp::now();
        let mut queues = lock(&self.queues)?;
        let entries = queues.entries_mut(tenant, queue)?;
        for target in traces {
            entries.entry(target.trace_id.clone()).or_insert_with(|| {
                QueueEntry::new(
                    queue.clone(),
                    target.trace_id.clone(),
                    target.span_id.clone(),
                    now,
                )
            });
        }
        Ok(())
    }

    async fn assign(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        to: Option<&PrincipalKey>,
    ) -> Result<()> {
        let mut queues = lock(&self.queues)?;
        let entry = queues
            .entries_mut(tenant, queue)?
            .get_mut(trace)
            .ok_or_else(|| Error::not_found("queue entry", trace))?;
        entry.assigned_to = to.cloned();
        Ok(())
    }

    async fn get_queue_entry(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
    ) -> Result<Option<QueueEntry>> {
        let queues = lock(&self.queues)?;
        Ok(queues
            .entries(tenant, queue)?
            .and_then(|entries| entries.get(trace))
            .cloned())
    }

    async fn list_queue_entries(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        status: Option<ReviewStatus>,
        page: &PageRequest,
    ) -> Result<Page<QueueEntry>> {
        if status == Some(ReviewStatus::Unknown) {
            return Err(Error::invalid_input(
                "cannot list entries of an unknown status",
            ));
        }
        let cursor = page
            .cursor
            .as_deref()
            .map(EntryCursor::try_from)
            .transpose()?;
        let queues = lock(&self.queues)?;
        let mut entries: Vec<QueueEntry> = queues
            .entries(tenant, queue)?
            .into_iter()
            .flat_map(HashMap::values)
            .filter(|entry| {
                status.is_none_or(|status| entry.status == status)
                    && cursor
                        .as_ref()
                        .is_none_or(|cursor| cursor.is_before(entry.added_at, &entry.trace_id))
            })
            .cloned()
            .collect();
        drop(queues);
        entries.sort_by(|a, b| {
            a.added_at
                .cmp(&b.added_at)
                .then_with(|| a.trace_id.cmp(&b.trace_id))
        });
        let (items, next_cursor) =
            page.split_overfetch(entries, |last| EntryCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn submit_review(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        reviewer: Option<&PrincipalKey>,
        scores: &[ScoreRecord],
    ) -> Result<()> {
        check_review_batch(tenant, queue, trace, reviewer, scores)?;
        let now = Timestamp::now();
        // Both locks, queues first, so the review is one step for every reader.
        let mut queues = lock(&self.queues)?;
        let entry = queues
            .entries_mut(tenant, queue)?
            .get_mut(trace)
            .ok_or_else(|| Error::not_found("queue entry", trace))?;
        if entry.status == ReviewStatus::Unknown {
            return Err(Error::unsupported(
                "an entry in a status this version does not know cannot be reviewed",
            ));
        }
        let mut stored = lock(&self.scores)?;
        // A scan of every score under both locks: fine for a store meant for tests and
        // development; SQL stores delete by index.
        stored.retain(|(owner, _), record| {
            owner != tenant || !is_review_record(record, queue, trace, reviewer)
        });
        for score in scores {
            let key = (tenant.clone(), score.id.clone());
            let record = keep_created_at(stored.get(&key), score);
            stored.insert(key, record);
        }
        entry.status = ReviewStatus::Reviewed;
        entry.reviewed_by = reviewer.cloned();
        entry.reviewed_at = Some(now);
        Ok(())
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryScoreStore>();
};
