//! An experiment run from the stores: items paged from the dataset store, the experiment,
//! its results and their scores written as items finish, a lease kept while it runs.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::stream::{self, BoxStream, StreamExt};
use krusta_core::cancel::CancellationToken;
use krusta_core::claim::ClaimTtl;
use krusta_core::connector::{DatasetStore, ExperimentStore, ScoreStore};
use krusta_core::dataset::{DatasetItem, ItemFilter};
use krusta_core::experiment::{
    Experiment, ExperimentClaimOutcome, ExperimentStatus, ExperimentSummary, ItemResult,
};
use krusta_core::feedback::{ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::id::{ExperimentId, TenantId, WorkerId};
use krusta_core::page::{MAX_PAGE_SIZE, PageRequest};
use krusta_core::principal::{Principal, PrincipalKey};
use krusta_core::score::ScoreResult;
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use tokio::task::JoinHandle;

use super::{Inner, Stop, lock};

/// Items read from the dataset store per page; small in tests, to cover paging.
const ITEM_PAGE: u32 = if cfg!(test) { 2 } else { 100 };

/// The lease's TTL: [`ClaimTtl::DEFAULT`], and 1 second in tests, which wait for it in
/// real time (the stores' lease clock is the system clock).
fn lease_ttl() -> ClaimTtl {
    if cfg!(test) {
        ClaimTtl::try_from(Duration::from_secs(1)).unwrap_or_default()
    } else {
        ClaimTtl::DEFAULT
    }
}

/// Least time between two summary writes while items run; the last one is always written.
const PROGRESS_EVERY: Duration = Duration::from_secs(1);

/// The stores an experiment runs from.
#[derive(Clone)]
pub(super) struct Stores {
    datasets: Arc<dyn DatasetStore>,
    experiments: Arc<dyn ExperimentStore>,
    scores: Arc<dyn ScoreStore>,
}

impl Stores {
    pub(super) fn new(
        datasets: Arc<dyn DatasetStore>,
        experiments: Arc<dyn ExperimentStore>,
        scores: Arc<dyn ScoreStore>,
    ) -> Self {
        Self {
            datasets,
            experiments,
            scores,
        }
    }

    /// `not_found` when the dataset is missing, `invalid_input` when it has no such
    /// version yet.
    pub(super) async fn check_dataset(&self, inner: &Inner) -> Result<()> {
        let tenant = &inner.request.caller.scope.tenant_id;
        let dataset = self
            .datasets
            .get_dataset(tenant, &inner.dataset_id)
            .await?
            .ok_or_else(|| Error::not_found("dataset", &inner.dataset_id))?;
        if dataset
            .latest_version
            .is_none_or(|latest| latest < inner.dataset_version)
        {
            return Err(Error::invalid_input(format!(
                "dataset `{}` has no version {}",
                inner.dataset_id, inner.dataset_version
            )));
        }
        Ok(())
    }
}

/// Aborts the lease task when the run ends, however it ends. The task holds nothing to
/// clean up: a lease left behind expires.
struct AbortOnDrop(Option<JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

/// One experiment being run from the stores.
pub(super) struct StoreRun {
    stores: Stores,
    tenant: TenantId,
    experiment_id: ExperimentId,
    /// Who the scores are by: the caller, when it has a key.
    author: Option<PrincipalKey>,
    /// The first store error while items ran.
    failure: Mutex<Option<Error>>,
    last_progress: Mutex<Option<Instant>>,
    /// Cancels the run: lease lost, cancel requested, store failure.
    own: CancellationToken,
    /// Set when the lease was lost: someone else (recovery) owns the experiment's end.
    lease_lost: Arc<AtomicBool>,
    monitor: Mutex<AbortOnDrop>,
}

impl StoreRun {
    /// Creates the experiment `pending`, takes its lease when the store keeps leases and
    /// starts keeping it (through `before_all` too).
    pub(super) async fn begin(
        inner: &Inner,
        stores: Stores,
        experiment: &Experiment,
        own: CancellationToken,
    ) -> Result<Self> {
        let tenant = experiment.tenant_id.clone();
        stores.experiments.create_experiment(experiment).await?;
        let owner = WorkerId::generate();
        let owner = match stores
            .experiments
            .claim_experiment(&tenant, &experiment.id, &owner, lease_ttl())
            .await
        {
            Ok(ExperimentClaimOutcome::Claimed(_)) => Some(owner),
            Err(err) if err.code() == ErrorCode::Unsupported => None,
            Ok(_) => {
                return Err(Error::conflict(format!(
                    "experiment `{}` was taken before its run started",
                    experiment.id
                )));
            }
            Err(err) => return Err(err),
        };
        let author = inner
            .request
            .caller
            .principal
            .as_ref()
            .and_then(Principal::key);
        let lease_lost = Arc::new(AtomicBool::new(false));
        let monitor = tokio::spawn(keep_lease(
            stores.experiments.clone(),
            tenant.clone(),
            experiment.id.clone(),
            owner,
            own.clone(),
            Arc::clone(&lease_lost),
        ));
        Ok(Self {
            stores,
            tenant,
            experiment_id: experiment.id.clone(),
            author,
            failure: Mutex::new(None),
            last_progress: Mutex::new(None),
            own,
            lease_lost,
            monitor: Mutex::new(AbortOnDrop(Some(monitor))),
        })
    }

    /// Writes the experiment `running`; `false` when it did not (no longer `pending`, or a
    /// store error), which cancels the run.
    pub(super) async fn start(&self, experiment: &Experiment) -> bool {
        let moved = self
            .stores
            .experiments
            .transition_experiment(
                &self.tenant,
                &experiment.id,
                ExperimentStatus::Pending,
                ExperimentStatus::Running,
                None,
            )
            .await;
        match moved {
            Ok(true) => true,
            Ok(false) => {
                self.own.cancel();
                false
            }
            Err(err) => {
                self.fail(err);
                false
            }
        }
    }

    /// The items of the experiment's version, page by page, until the run stops. A read
    /// error fails the run and ends the items.
    pub(super) fn items<'a>(
        &'a self,
        inner: &'a Inner,
        stop: &'a Stop,
    ) -> BoxStream<'a, DatasetItem> {
        let pages = stream::unfold(
            Some(PageRequest::first(ITEM_PAGE)),
            move |page| async move {
                let page = page?;
                if stop.is_cancelled() {
                    return None;
                }
                let read = self
                    .stores
                    .datasets
                    .list_items(
                        &self.tenant,
                        &inner.dataset_id,
                        Some(inner.dataset_version),
                        &ItemFilter::default(),
                        &page,
                    )
                    .await;
                match read {
                    Ok(read) => {
                        let next = read.next_cursor.map(|cursor| PageRequest {
                            limit: ITEM_PAGE,
                            cursor: Some(cursor),
                        });
                        Some((stream::iter(read.items), next))
                    }
                    Err(err) => {
                        self.fail(err);
                        None
                    }
                }
            },
        );
        // Stop between items too, not only between pages.
        pages
            .flatten()
            .take_while(move |_| std::future::ready(!stop.is_cancelled()))
            .boxed()
    }

    /// Writes a finished item's result (setting its `seq`), its scores, and now and then
    /// the summary. An experiment ended or deleted through the store cancels the run;
    /// any other error fails it.
    pub(super) async fn record(&self, result: &mut ItemResult) {
        let experiments = &self.stores.experiments;
        match experiments.put_item_result(&self.tenant, result).await {
            Ok(seq) => result.seq = seq,
            Err(err) if matches!(err.code(), ErrorCode::Conflict | ErrorCode::NotFound) => {
                self.own.cancel();
                return;
            }
            Err(err) => {
                self.fail(err);
                return;
            }
        }
        if let Err(err) = self.put_scores(result).await {
            self.fail(err);
        }
    }

    /// Whether the summary is due for a write (at most once per [`PROGRESS_EVERY`]); a
    /// `true` answer counts as the write, so take the summary right after it.
    pub(super) fn progress_due(&self) -> bool {
        let mut last = lock(&self.last_progress);
        let due = last.is_none_or(|at| at.elapsed() >= PROGRESS_EVERY);
        if due {
            *last = Some(Instant::now());
        }
        due
    }

    /// Writes the summary of the running experiment.
    pub(super) async fn write_progress(&self, summary: &ExperimentSummary) {
        let written = self
            .stores
            .experiments
            .update_experiment_summary(&self.tenant, &self.experiment_id, summary)
            .await;
        if let Err(err) = written {
            self.fail(err);
        }
    }

    async fn put_scores(&self, result: &ItemResult) -> Result<()> {
        let now = Timestamp::now();
        let records = result
            .scores
            .iter()
            .filter_map(|score| match score {
                ScoreResult::Scored(score) => Some(score),
                _ => None,
            })
            .map(|score| {
                let target = ScoreTarget::ExperimentItem {
                    experiment_id: self.experiment_id.clone(),
                    item_id: result.item_id.clone(),
                    trace_id: result.trace_id.clone(),
                    run_id: result.run_id.clone(),
                };
                ScoreRecord::new(
                    self.tenant.clone(),
                    target,
                    ScoreSource::Experiment,
                    score.clone(),
                    self.author.clone(),
                    now,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        // At most 20 scorers, far below a batch of `MAX_PAGE_SIZE`.
        debug_assert!(records.len() <= MAX_PAGE_SIZE as usize);
        if records.is_empty() {
            return Ok(());
        }
        self.stores.scores.put_scores(&self.tenant, &records).await
    }

    /// The first store error while items ran, taken out.
    pub(super) fn take_failure(&self) -> Option<Error> {
        lock(&self.failure).take()
    }

    /// Keeps the first error and cancels the run.
    fn fail(&self, err: Error) {
        lock(&self.failure).get_or_insert(err);
        self.own.cancel();
    }

    /// Stops keeping the lease, writes the final summary and moves the experiment from
    /// `from` to its final status. When the stored experiment is in another non-terminal
    /// status (a store error hid whether it turned `running`), it moves from that one.
    /// When someone else ended it (cancel, recovery) or the lease was lost (recovery ends
    /// it), it is left as it is and `experiment` becomes the stored one. A failing
    /// summary write does not keep the transition from being tried; the first error is
    /// returned.
    pub(super) async fn finish(
        &self,
        experiment: &mut Experiment,
        from: ExperimentStatus,
    ) -> Result<()> {
        drop(std::mem::replace(
            &mut *lock(&self.monitor),
            AbortOnDrop(None),
        ));
        let experiments = &self.stores.experiments;
        let tenant = &self.tenant;
        let summary = if from == ExperimentStatus::Running {
            experiments
                .update_experiment_summary(tenant, &experiment.id, &experiment.summary)
                .await
                .map(|_| ())
        } else {
            Ok(())
        };
        let moved = if self.lease_lost.load(Ordering::SeqCst) {
            Ok(false)
        } else {
            self.transition(experiment, from).await
        };
        if !matches!(moved, Ok(true))
            && let Some(stored) = experiments.get_experiment(tenant, &experiment.id).await?
        {
            *experiment = stored;
        }
        summary.and(moved.map(|_| ()))
    }

    /// Moves the experiment from `from` to its status, or from the stored status when it
    /// is another non-terminal one; whether it moved.
    async fn transition(&self, experiment: &Experiment, from: ExperimentStatus) -> Result<bool> {
        let experiments = &self.stores.experiments;
        let move_from = |from| {
            experiments.transition_experiment(
                &self.tenant,
                &experiment.id,
                from,
                experiment.status,
                experiment.error.as_ref(),
            )
        };
        if move_from(from).await? {
            return Ok(true);
        }
        match experiments
            .get_experiment(&self.tenant, &experiment.id)
            .await?
        {
            Some(stored) if !stored.status.is_terminal() && stored.status != from => {
                move_from(stored.status).await
            }
            _ => Ok(false),
        }
    }
}

/// Renews the lease every third of its TTL and reads the experiment: a lost lease, a
/// cancel requested through the store or an experiment ended elsewhere cancels the run.
/// A failing renewal or read is tried again at the next tick; a lease that expires
/// meanwhile is lost at the next renewal.
async fn keep_lease(
    experiments: Arc<dyn ExperimentStore>,
    tenant: TenantId,
    id: ExperimentId,
    owner: Option<WorkerId>,
    own: CancellationToken,
    lease_lost: Arc<AtomicBool>,
) {
    let ttl = lease_ttl();
    let every = ttl.as_duration() / 3;
    loop {
        tokio::time::sleep(every).await;
        if let Some(owner) = &owner
            && let Ok(false) = experiments
                .renew_experiment_claim(&tenant, &id, owner, ttl)
                .await
        {
            lease_lost.store(true, Ordering::SeqCst);
            own.cancel();
            return;
        }
        match experiments.get_experiment(&tenant, &id).await {
            Ok(Some(experiment))
                if experiment.cancel_requested || experiment.status.is_terminal() =>
            {
                own.cancel();
                return;
            }
            Ok(None) => {
                own.cancel();
                return;
            }
            Ok(Some(_)) | Err(_) => {}
        }
    }
}
