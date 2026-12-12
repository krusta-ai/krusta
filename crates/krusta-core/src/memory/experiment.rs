//! [`MemoryExperimentStore`]: an [`ExperimentStore`] in process memory (RFC 0017).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;

use super::lock;
use crate::claim::{ClaimTtl, lapse_grace};
use crate::connector::ExperimentStore;
use crate::dataset::item_cursor;
use crate::error::{Error, Result};
use crate::experiment::{
    Experiment, ExperimentClaimOutcome, ExperimentComparison, ExperimentError, ExperimentLease,
    ExperimentStatus, ExperimentSummary, ItemResult, PurgedResults, check_compared,
    check_experiment_limit, check_transition,
};
use crate::id::{DatasetId, DatasetItemId, ExperimentId, TenantId, WorkerId};
use crate::page::{ExperimentCursor, Page, PageRequest};
use crate::time::Timestamp;
use crate::trace::TraceId;

/// An [`ExperimentStore`] in process memory, with leases. Data is lost on exit. For
/// `krusta dev`, tests and the Studio; production uses `krusta-sqlite` or `krusta-postgres`.
///
/// `compare_experiments` copies the results (without outputs) under the lock and computes
/// the comparison after releasing it. `krusta-core` has no runtime, so that work runs on
/// the calling task; the SQL backends move it to `spawn_blocking`.
///
/// ```
/// use krusta_core::connector::ExperimentStore;
/// use krusta_core::dataset::DatasetVersion;
/// use krusta_core::experiment::{CreateExperimentRequest, Experiment, ExperimentTarget};
/// use krusta_core::id::{AgentId, DatasetId, ExperimentId, ScorerName, TenantId};
/// use krusta_core::memory::MemoryExperimentStore;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let store = MemoryExperimentStore::new();
///     let tenant = TenantId::local();
///     let request = CreateExperimentRequest::new(
///         "baseline",
///         DatasetId::try_from("ds_1")?,
///         ExperimentTarget::agent(AgentId::try_from("support")?),
///         vec![ScorerName::try_from("exact_match")?],
///     );
///     let experiment = Experiment::from_request(
///         tenant.clone(),
///         ExperimentId::generate(),
///         request,
///         DatasetVersion::FIRST,
///     );
///     store.create_experiment(&experiment).await?;
///     assert_eq!(store.get_experiment(&tenant, &experiment.id).await?, Some(experiment));
///     Ok(())
/// }
/// ```
#[derive(Default)]
pub struct MemoryExperimentStore {
    state: Mutex<State>,
}

impl fmt::Debug for MemoryExperimentStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryExperimentStore")
            .finish_non_exhaustive()
    }
}

impl MemoryExperimentStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryExperimentStore>();
};

type ExperimentKey = (TenantId, ExperimentId);

/// One experiment with what only the store sees: its lease, the last `seq` it gave and
/// its results by item id.
struct Stored {
    experiment: Experiment,
    lease: Option<ExperimentLease>,
    last_seq: u64,
    results: BTreeMap<DatasetItemId, StoredResult>,
}

/// A result with its JSON size, measured once when it is written, so a page is cut at
/// [`MAX_PAGE_BYTES`](crate::page::MAX_PAGE_BYTES) without measuring or copying the rest.
struct StoredResult {
    result: ItemResult,
    size: usize,
}

/// Counts the bytes written to it and keeps none.
struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The length of the JSON of `result`, without building it.
fn json_size(result: &ItemResult) -> Result<usize> {
    let mut count = ByteCount(0);
    serde_json::to_writer(&mut count, result)
        .map_err(|err| Error::internal("measure an item result").with_source(err))?;
    Ok(count.0)
}

#[derive(Default)]
struct State {
    experiments: HashMap<ExperimentKey, Stored>,
    /// Trace ids of purged results, by `(tenant, dataset, item)`.
    tombstones: HashMap<(TenantId, DatasetId, DatasetItemId), Vec<TraceId>>,
}

impl State {
    fn get_mut(&mut self, tenant: &TenantId, id: &ExperimentId) -> Option<&mut Stored> {
        self.experiments.get_mut(&(tenant.clone(), id.clone()))
    }
}

/// When the lapse of `stored` started (lease expiry, else creation), unless it is
/// terminal.
fn lapse_start(stored: &Stored) -> Option<Timestamp> {
    if stored.experiment.status.is_terminal() {
        return None;
    }
    Some(
        stored
            .lease
            .as_ref()
            .map_or(stored.experiment.created_at, |lease| lease.expires_at),
    )
}

/// Whether `owner` holds the lease of `stored` at `now`.
fn holds_live(stored: &Stored, owner: &WorkerId, now: Timestamp) -> bool {
    stored
        .lease
        .as_ref()
        .is_some_and(|lease| &lease.owner == owner && lease.expires_at > now)
}

#[async_trait]
impl ExperimentStore for MemoryExperimentStore {
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
        let mut state = lock(&self.state)?;
        let key = (experiment.tenant_id.clone(), experiment.id.clone());
        if state.experiments.contains_key(&key) {
            return Err(Error::conflict(format!(
                "experiment `{}` already exists",
                experiment.id
            )));
        }
        state.experiments.insert(
            key,
            Stored {
                experiment: experiment.clone(),
                lease: None,
                last_seq: 0,
                results: BTreeMap::new(),
            },
        );
        Ok(())
    }

    async fn transition_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        from: ExperimentStatus,
        to: ExperimentStatus,
        error: Option<&ExperimentError>,
    ) -> Result<bool> {
        check_transition(from, to, error)?;
        let mut state = lock(&self.state)?;
        let Some(stored) = state.get_mut(tenant, id) else {
            return Ok(false);
        };
        if stored.experiment.status != from {
            return Ok(false);
        }
        stored
            .experiment
            .apply_transition(to, error.cloned(), Timestamp::now());
        Ok(true)
    }

    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool> {
        let mut state = lock(&self.state)?;
        match state.get_mut(tenant, id) {
            Some(stored) if stored.experiment.status == ExperimentStatus::Running => {
                stored.experiment.summary = summary.clone();
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        let mut state = lock(&self.state)?;
        let stored = state
            .get_mut(tenant, id)
            .ok_or_else(|| Error::not_found("experiment", id))?;
        stored.experiment.cancel_requested = true;
        Ok(())
    }

    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        let mut state = lock(&self.state)?;
        let stored = state
            .get_mut(tenant, id)
            .ok_or_else(|| Error::not_found("experiment", id))?;
        if stored.experiment.status.is_terminal() {
            return Ok(ExperimentClaimOutcome::Finished);
        }
        let now = Timestamp::now();
        if let Some(lease) = &stored.lease
            && &lease.owner != owner
            && lease.expires_at > now
        {
            return Ok(ExperimentClaimOutcome::Held(lease.clone()));
        }
        let lease = ExperimentLease::new(id.clone(), owner.clone(), ttl.expires_at(now));
        stored.lease = Some(lease.clone());
        Ok(ExperimentClaimOutcome::Claimed(lease))
    }

    async fn renew_experiment_claim(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<bool> {
        let mut state = lock(&self.state)?;
        let now = Timestamp::now();
        match state.get_mut(tenant, id) {
            Some(stored)
                if !stored.experiment.status.is_terminal() && holds_live(stored, owner, now) =>
            {
                stored.lease = Some(ExperimentLease::new(
                    id.clone(),
                    owner.clone(),
                    ttl.expires_at(now),
                ));
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn list_lapsed_experiments(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<(TenantId, ExperimentId)>> {
        let grace = lapse_grace(grace)?;
        check_experiment_limit(limit)?;
        let now = Timestamp::now().as_millis();
        let state = lock(&self.state)?;
        let mut lapsed: Vec<(Timestamp, &TenantId, &ExperimentId)> = state
            .experiments
            .iter()
            .filter_map(|((tenant, id), stored)| {
                let start = lapse_start(stored)?;
                (start.as_millis().saturating_add(grace) <= now).then_some((start, tenant, id))
            })
            .collect();
        lapsed.sort_unstable();
        Ok(lapsed
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(_, tenant, id)| (tenant.clone(), id.clone()))
            .collect())
    }

    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>> {
        Ok(lock(&self.state)?
            .experiments
            .get(&(tenant.clone(), id.clone()))
            .map(|stored| stored.experiment.clone()))
    }

    async fn list_experiments(
        &self,
        tenant: &TenantId,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>> {
        let cursor = page
            .cursor
            .as_deref()
            .map(ExperimentCursor::try_from)
            .transpose()?;
        let mut experiments: Vec<Experiment> = lock(&self.state)?
            .experiments
            .iter()
            .filter(|((owner, _), stored)| {
                let experiment = &stored.experiment;
                owner == tenant
                    && dataset.is_none_or(|dataset| dataset == &experiment.dataset_id)
                    && cursor.as_ref().is_none_or(|cursor| {
                        cursor.is_before(experiment.created_at, &experiment.id)
                    })
            })
            .map(|(_, stored)| stored.experiment.clone())
            .collect();
        experiments.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let (items, next_cursor) = page.split_overfetch(experiments, |last| {
            ExperimentCursor::after(last).to_string()
        });
        Ok(Page { items, next_cursor })
    }

    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        lock(&self.state)?
            .experiments
            .remove(&(tenant.clone(), id.clone()));
        Ok(())
    }

    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
        // Measured before the lock; the `seq` set below changes it by a few bytes at most.
        let size = json_size(result)?;
        let mut state = lock(&self.state)?;
        let id = &result.experiment_id;
        let stored = state
            .get_mut(tenant, id)
            .ok_or_else(|| Error::not_found("experiment", id))?;
        if stored.experiment.status.is_terminal() {
            return Err(Error::conflict(format!(
                "experiment `{id}` is {}",
                stored.experiment.status.as_str()
            )));
        }
        let seq = stored
            .last_seq
            .checked_add(1)
            .ok_or_else(|| Error::internal("experiment result sequence overflowed"))?;
        stored.last_seq = seq;
        let mut result = result.clone();
        result.seq = seq;
        stored
            .results
            .insert(result.item_id.clone(), StoredResult { result, size });
        Ok(seq)
    }

    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        let cursor = page.cursor.as_deref().map(item_cursor).transpose()?;
        let state = lock(&self.state)?;
        let Some(stored) = state.experiments.get(&(tenant.clone(), experiment.clone())) else {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        };
        // `BTreeMap` iterates by item id already; overfetch one row to find the next page.
        // The page is cut by count and stored size first, so only its results are copied.
        let rows: Vec<(&ItemResult, usize)> = stored
            .results
            .iter()
            .filter(|(item, _)| cursor.as_ref().is_none_or(|cursor| *item > cursor))
            .take(page.effective_limit().saturating_add(1))
            .map(|(_, stored)| (&stored.result, stored.size))
            .collect();
        let (kept, next_cursor) = page.split_overfetch_sized(rows, |last| last.item_id.to_string());
        let items = kept.into_iter().cloned().collect();
        Ok(Page { items, next_cursor })
    }

    async fn item_results_since(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<ItemResult>> {
        check_experiment_limit(limit)?;
        let state = lock(&self.state)?;
        let Some(stored) = state.experiments.get(&(tenant.clone(), experiment.clone())) else {
            return Ok(Vec::new());
        };
        let mut results: Vec<ItemResult> = stored
            .results
            .values()
            .map(|stored| &stored.result)
            .filter(|result| result.seq > after_seq)
            .cloned()
            .collect();
        results.sort_unstable_by_key(|result| result.seq);
        results.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        Ok(results)
    }

    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults> {
        let mut state = lock(&self.state)?;
        let removed: Vec<TraceId> = state
            .experiments
            .iter_mut()
            .filter(|((owner, _), stored)| {
                owner == tenant && &stored.experiment.dataset_id == dataset
            })
            .filter_map(|(_, stored)| stored.results.remove(item))
            .filter_map(|stored| stored.result.trace_id)
            .collect();
        let key = (tenant.clone(), dataset.clone(), item.clone());
        if removed.is_empty() {
            // Nothing new: answer from the tombstone, without writing an empty one.
            let kept = state.tombstones.get(&key).into_iter().flatten().cloned();
            return Ok(PurgedResults::new(kept));
        }
        let tombstone = state.tombstones.entry(key).or_default();
        tombstone.extend(removed);
        tombstone.sort_unstable();
        tombstone.dedup();
        Ok(PurgedResults::new(tombstone.iter().cloned()))
    }

    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()> {
        lock(&self.state)?
            .tombstones
            .remove(&(tenant.clone(), dataset.clone(), item.clone()));
        Ok(())
    }

    async fn compare_experiments(
        &self,
        tenant: &TenantId,
        baseline: &ExperimentId,
        others: &[ExperimentId],
        page: &PageRequest,
    ) -> Result<ExperimentComparison> {
        check_compared(baseline, others)?;
        let (experiments, results) = {
            let state = lock(&self.state)?;
            std::iter::once(baseline)
                .chain(others)
                .map(|id| {
                    let stored = state
                        .experiments
                        .get(&(tenant.clone(), id.clone()))
                        .ok_or_else(|| Error::not_found("experiment", id))?;
                    // Comparisons leave outputs out: never copy them.
                    let results: Vec<ItemResult> = stored
                        .results
                        .values()
                        .map(|stored| stored.result.without_output())
                        .collect();
                    Ok((stored.experiment.clone(), results))
                })
                .collect::<Result<(Vec<_>, Vec<_>)>>()?
        };
        // Counting runs over every result: off the lock, on the calling task (see the
        // type's docs).
        ExperimentComparison::compute(experiments, &results, page)
    }
}
