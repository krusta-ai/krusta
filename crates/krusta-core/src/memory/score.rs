//! [`MemoryScoreStore`]: a [`ScoreStore`] in process memory (RFC 0017).

use std::collections::HashMap;
use std::fmt;
use std::sync::Mutex;

use async_trait::async_trait;

use super::lock;
use crate::connector::ScoreStore;
use crate::error::{Error, Result};
use crate::feedback::{
    ScoreFilter, ScoreRecord, ScoreTarget, check_experiment_batch, check_prune_limit,
    check_score_batch,
};
use crate::id::{DatasetItemId, ExperimentId, ScoreId, TenantId};
use crate::page::{Page, PageRequest, ScoreCursor};
use crate::time::Timestamp;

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
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryScoreStore>();
};
