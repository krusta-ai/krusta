//! [`ExperimentRunner`]: runs an [`EvalTarget`] on every item, scores the outputs and
//! reports the experiment (RFC 0017, "The runner").

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures_util::future::{Either, join_all, select};
use futures_util::stream::{self, StreamExt};
use krusta_core::cancel::{CancelOnDrop, CancellationToken};
use krusta_core::connector::{DatasetStore, ExperimentStore, ScoreStore};
use krusta_core::dataset::{DatasetItem, DatasetVersion, MockSet, UnmockedToolPolicy};
use krusta_core::experiment::{
    CreateExperimentRequest, Experiment, ExperimentConfig, ExperimentError, ExperimentEvent,
    ExperimentStatus, ExperimentSummary, ItemFailure, ItemFailureKind, ItemResult, ItemStatus,
    ScoreTally,
};
use krusta_core::id::{DatasetId, ExperimentId, ScorerName};
use krusta_core::runner::RequestContext;
use krusta_core::score::{ScoreInput, ScoreResult, Scorer};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tokio::sync::Notify;

mod store;

use store::{StoreRun, Stores};

use crate::unwind::unwinding;

use super::{EvalTarget, ExperimentHooks, ExperimentObserver, ExperimentReport, TargetContext};

/// Most items [`ExperimentRunner::run_items`] takes.
pub const MAX_RUN_ITEMS: usize = 10_000;

/// Most events waiting for an observer; past it the oldest are dropped.
const OBSERVER_BUFFER: usize = 1024;

/// Runs an experiment: a target on every item of a dataset version, each output scored.
///
/// Items run in item id order, at most `concurrency` at once. Each attempt runs the target
/// under `item_timeout_ms`, then the item's scorers concurrently, each under
/// `scorer_timeout_ms` (past it, or on an error, the scorer's result is `not_scorable`).
/// Cancelling stops scheduling items and cancels the running ones, which end `cancelled`,
/// and the experiment ends `cancelled`. The [hook rules](ExperimentHooks) and the
/// [retry rules](EvalTarget::run) are on the traits. The work runs in a spawned task, so
/// dropping the future of a run cancels it and still runs `after_all`.
///
/// ```
/// use krusta_core::cancel::CancellationToken;
/// use krusta_core::dataset::{DatasetItem, DatasetVersion, NewItem};
/// use krusta_core::experiment::{ExperimentStatus, ExperimentTarget};
/// use krusta_core::id::{DatasetId, DatasetItemId};
/// use krusta_core::message::Message;
/// use krusta_core::score::ScoreInput;
/// use krusta_core::time::Timestamp;
/// use krusta_evals::checks::includes;
/// use krusta_evals::experiment::{ExperimentRunner, FnTarget, TargetOutput};
/// use serde_json::json;
/// use std::sync::Arc;
///
/// #[tokio::main(flavor = "current_thread")]
/// async fn main() -> krusta_core::Result<()> {
///     let target = FnTarget::new(
///         ExperimentTarget::Custom { name: "echo".to_owned() },
///         |item: DatasetItem, _ctx| async move {
///             let text = item.input.as_str().unwrap_or_default().to_owned();
///             let input = ScoreInput::new(
///                 vec![Message::user(text.clone())],
///                 vec![Message::assistant(text.clone())],
///             );
///             Ok(TargetOutput::new(json!(text), input))
///         },
///     );
///     let dataset = DatasetId::try_from("ds_1")?;
///     let runner = ExperimentRunner::builder(Arc::new(target))
///         .name("echo")
///         .dataset(dataset.clone(), DatasetVersion::FIRST)
///         .scorers(vec![Arc::new(includes("hello"))])
///         .build()?;
///     let item = DatasetItem::from_new(
///         NewItem::new(json!("hello there")),
///         DatasetItemId::try_from("dsi_1")?,
///         dataset,
///         DatasetVersion::FIRST,
///         Timestamp::now(),
///     )?;
///     let report = runner.run_items(vec![item], CancellationToken::new()).await?;
///     assert_eq!(report.experiment.status, ExperimentStatus::Completed);
///     assert_eq!(report.experiment.summary.completed, 1);
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct ExperimentRunner {
    inner: Arc<Inner>,
}

struct Inner {
    target: Arc<dyn EvalTarget>,
    name: String,
    dataset_id: DatasetId,
    dataset_version: DatasetVersion,
    scorers: Vec<Arc<dyn Scorer>>,
    config: ExperimentConfig,
    hooks: Option<Arc<dyn ExperimentHooks>>,
    observer: Option<Arc<dyn ExperimentObserver>>,
    request: RequestContext,
    metadata: Map<String, Value>,
    stores: Option<Stores>,
}

impl fmt::Debug for ExperimentRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = &self.inner;
        f.debug_struct("ExperimentRunner")
            .field("target", &inner.target.describe())
            .field("name", &inner.name)
            .field("dataset_id", &inner.dataset_id)
            .field("dataset_version", &inner.dataset_version)
            .field("scorers", &scorer_names(&inner.scorers))
            .field("config", &inner.config)
            .finish_non_exhaustive()
    }
}

/// Builds an [`ExperimentRunner`]; see [`ExperimentRunner::builder`].
pub struct ExperimentRunnerBuilder {
    target: Arc<dyn EvalTarget>,
    name: Option<String>,
    dataset: Option<(DatasetId, DatasetVersion)>,
    scorers: Vec<Arc<dyn Scorer>>,
    config: ExperimentConfig,
    hooks: Option<Arc<dyn ExperimentHooks>>,
    observer: Option<Arc<dyn ExperimentObserver>>,
    request: RequestContext,
    metadata: Map<String, Value>,
    stores: Option<Stores>,
}

impl fmt::Debug for ExperimentRunnerBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExperimentRunnerBuilder")
            .field("target", &self.target.describe())
            .field("name", &self.name)
            .field("dataset", &self.dataset)
            .field("scorers", &scorer_names(&self.scorers))
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

fn scorer_names(scorers: &[Arc<dyn Scorer>]) -> Vec<ScorerName> {
    scorers
        .iter()
        .map(|scorer| scorer.info().name.clone())
        .collect()
}

impl ExperimentRunner {
    /// A builder for an experiment that runs `target`.
    pub fn builder(target: Arc<dyn EvalTarget>) -> ExperimentRunnerBuilder {
        ExperimentRunnerBuilder {
            target,
            name: None,
            dataset: None,
            scorers: Vec::new(),
            config: ExperimentConfig::default(),
            hooks: None,
            observer: None,
            request: RequestContext::default(),
            metadata: Map::new(),
            stores: None,
        }
    }

    /// Runs `items`, passed in memory, with no store (`cargo test`). Every item must be of
    /// the builder's dataset at a version no later than the builder's, with distinct ids,
    /// and there may be at most [`MAX_RUN_ITEMS`]; `invalid_input` otherwise. The report
    /// holds every item result, by item id.
    ///
    /// Errors only on that input, or with `internal` when called outside a Tokio runtime:
    /// a failing or panicking target, scorer or hook shows in the report.
    pub async fn run_items(
        &self,
        mut items: Vec<DatasetItem>,
        cancel: CancellationToken,
    ) -> Result<ExperimentReport> {
        self.check_items(&items)?;
        items.sort_by(|a, b| a.id.cmp(&b.id));
        self.start(Source::Memory(items), cancel).await
    }

    /// Runs the items of the builder's dataset version, paged from the dataset store, and
    /// writes the experiment and every result as items finish (RFC 0017, rule 5). Needs
    /// [`stores`](ExperimentRunnerBuilder::stores): `invalid_input` without them, and when
    /// the dataset has no such version; `not_found` when the dataset does not exist.
    ///
    /// The experiment is created `pending` in the request context's tenant, leased (when
    /// the store keeps leases) and renewed every third of [`ClaimTtl::DEFAULT`] from then
    /// on, `before_all` included, so a run
    /// whose process dies is failed by recovery. Every renewal also reads the experiment:
    /// a cancel requested through the store cancels the run, like `cancel`, and so does a
    /// lost lease or an experiment ended by someone else. Items not started when the run
    /// is cancelled get no result, and the summary's `total` counts the items that got
    /// one (the run reads the items page by page, never counting them first). The
    /// `scored` results are written to the score store
    /// too. A store error while items run cancels the rest and fails the experiment; one
    /// while creating or ending it is returned (recovery fails an experiment left
    /// behind). The report holds the experiment and no item result.
    ///
    /// [`ClaimTtl::DEFAULT`]: krusta_core::claim::ClaimTtl::DEFAULT
    pub async fn run(&self, cancel: CancellationToken) -> Result<ExperimentReport> {
        let stores = self.inner.stores.clone().ok_or_else(|| {
            Error::invalid_input("running an experiment from its dataset needs stores")
        })?;
        stores.check_dataset(&self.inner).await?;
        self.start(Source::Store(stores), cancel).await
    }

    async fn start(&self, source: Source, cancel: CancellationToken) -> Result<ExperimentReport> {
        let inner = Arc::clone(&self.inner);
        // The spawned task owns the run: dropping this future cancels it (the guard) but
        // never aborts it, so `after_all` still runs (AGENTS.md rule 33).
        let runtime = Handle::try_current().map_err(|err| {
            Error::internal("an experiment runs on a Tokio runtime").with_source(err)
        })?;
        let guard = CancelOnDrop::new(CancellationToken::new());
        let stop = Stop {
            caller: cancel,
            own: guard.token().clone(),
        };
        let task = runtime.spawn(run_experiment(inner, source, stop));
        let report = task.await;
        drop(guard);
        report.map_err(|err| Error::internal("the experiment task failed").with_source(err))?
    }

    fn check_items(&self, items: &[DatasetItem]) -> Result<()> {
        if items.len() > MAX_RUN_ITEMS {
            return Err(Error::invalid_input(format!(
                "an experiment runs at most {MAX_RUN_ITEMS} items in memory"
            )));
        }
        let inner = &self.inner;
        let mut ids = BTreeSet::new();
        for item in items {
            if item.dataset_id != inner.dataset_id {
                return Err(Error::invalid_input(format!(
                    "item `{}` is of dataset `{}`, the experiment runs `{}`",
                    item.id, item.dataset_id, inner.dataset_id
                )));
            }
            if item.version > inner.dataset_version {
                return Err(Error::invalid_input(format!(
                    "item `{}` was written at version {}, after the experiment's version {}",
                    item.id, item.version, inner.dataset_version
                )));
            }
            if !ids.insert(&item.id) {
                return Err(Error::invalid_input(format!(
                    "item `{}` is listed twice",
                    item.id
                )));
            }
        }
        Ok(())
    }
}

impl ExperimentRunnerBuilder {
    /// The experiment's name, 1 to 200 characters. Required.
    #[must_use]
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// The dataset version the experiment runs. Required.
    #[must_use]
    pub fn dataset(mut self, dataset_id: DatasetId, version: DatasetVersion) -> Self {
        self.dataset = Some((dataset_id, version));
        self
    }

    /// The scorers: 1 to 20, with distinct names. An item that names scorers is scored
    /// by those of them only.
    #[must_use]
    pub fn scorers(mut self, scorers: Vec<Arc<dyn Scorer>>) -> Self {
        self.scorers = scorers;
        self
    }

    /// Concurrency, timeouts, retries, the unmocked-tool policy and what is kept.
    /// Default: [`ExperimentConfig::default`].
    #[must_use]
    pub fn config(mut self, config: ExperimentConfig) -> Self {
        self.config = config;
        self
    }

    /// Hooks around the experiment and each item.
    #[must_use]
    pub fn hooks(mut self, hooks: Arc<dyn ExperimentHooks>) -> Self {
        self.hooks = Some(hooks);
        self
    }

    /// Receives the lifecycle events.
    #[must_use]
    pub fn observer(mut self, observer: Arc<dyn ExperimentObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Who runs the experiment: its tenant owns the experiment, and targets pass it on to
    /// the runs they start. Default: the local tenant, no principal.
    #[must_use]
    pub fn request_context(mut self, request: RequestContext) -> Self {
        self.request = request;
        self
    }

    /// Where [`ExperimentRunner::run`] reads the items and writes the experiment, its
    /// results and their scores. Not needed by [`ExperimentRunner::run_items`].
    #[must_use]
    pub fn stores(
        mut self,
        datasets: Arc<dyn DatasetStore>,
        experiments: Arc<dyn ExperimentStore>,
        scores: Arc<dyn ScoreStore>,
    ) -> Self {
        self.stores = Some(Stores::new(datasets, experiments, scores));
        self
    }

    /// Free-form data stored with the experiment.
    #[must_use]
    pub fn metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// The runner. `invalid_input` without a name or dataset, or when the experiment would
    /// not be a valid request: a name over 200 characters, an invalid target, 0 or more
    /// than 20 scorers or two with one name, or a config value out of range.
    pub fn build(self) -> Result<ExperimentRunner> {
        let name = self
            .name
            .ok_or_else(|| Error::invalid_input("an experiment needs a name"))?;
        let (dataset_id, dataset_version) = self
            .dataset
            .ok_or_else(|| Error::invalid_input("an experiment needs a dataset version"))?;
        // The same checks as a stored experiment's request (rule 32).
        let mut request = CreateExperimentRequest::new(
            name.clone(),
            dataset_id.clone(),
            self.target.describe(),
            scorer_names(&self.scorers),
        );
        request.dataset_version = Some(dataset_version);
        request.config = Some(self.config);
        request.metadata.clone_from(&self.metadata);
        request.validate()?;
        Ok(ExperimentRunner {
            inner: Arc::new(Inner {
                target: self.target,
                name,
                dataset_id,
                dataset_version,
                scorers: self.scorers,
                config: self.config,
                hooks: self.hooks,
                observer: self.observer,
                request: self.request,
                metadata: self.metadata,
                stores: self.stores,
            }),
        })
    }
}

/// What stops a run: the caller's token, or the run's own, which is cancelled when the
/// caller drops the run's future and, for a run from a store, when the experiment is
/// cancelled through the store, its lease is lost or a store write fails.
struct Stop {
    caller: CancellationToken,
    own: CancellationToken,
}

impl Stop {
    fn is_cancelled(&self) -> bool {
        self.caller.is_cancelled() || self.own.is_cancelled()
    }

    /// Resolves once either token is cancelled.
    async fn cancelled(&self) {
        select(pin!(self.caller.cancelled()), pin!(self.own.cancelled())).await;
    }
}

/// Converts a duration in milliseconds from the config.
fn millis(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Runs `work` under `limit`; `None` when it ran past it (its future is dropped).
async fn within<T>(limit: Duration, work: impl Future<Output = T>) -> Option<T> {
    tokio::time::timeout(limit, work).await.ok()
}

/// The experiment's error for a failing experiment hook.
fn hook_error(what: &str, err: &Error) -> ExperimentError {
    ExperimentError::new(err.code(), format!("{what}: {}", err.message()))
}

/// Runs a hook under the hook timeout; running past it, or panicking, is a failure of
/// the hook.
async fn hook(limit: Duration, what: &str, work: impl Future<Output = Result<()>>) -> Result<()> {
    let name = format!("the `{what}` hook");
    within(limit, unwinding(&name, work))
        .await
        .unwrap_or_else(|| Err(Error::timeout(format!("{name} ran past its timeout"))))
}

/// Where the items come from.
enum Source {
    /// Passed to [`ExperimentRunner::run_items`]; the report keeps every result.
    Memory(Vec<DatasetItem>),
    /// Paged from the dataset store; every result is written to the stores instead.
    Store(Stores),
}

/// The summary, kept up to date as items finish, without keeping their results.
struct Progress {
    summary: ExperimentSummary,
    tallies: BTreeMap<ScorerName, ScoreTally>,
}

impl Progress {
    fn new(inner: &Inner, total: u64) -> Self {
        let mut summary = ExperimentSummary::default();
        summary.total = total;
        let tallies = inner
            .scorers
            .iter()
            .map(|scorer| (scorer.info().name.clone(), ScoreTally::default()))
            .collect();
        Self { summary, tallies }
    }

    /// Counts a finished item; `counted` says whether `total` already includes it.
    fn add(&mut self, result: &ItemResult, counted: bool) {
        let summary = &mut self.summary;
        if !counted {
            summary.total += 1;
        }
        match result.status {
            ItemStatus::Completed => summary.completed += 1,
            ItemStatus::Cancelled => summary.cancelled += 1,
            // `failed`, and any status a newer version adds.
            _ => summary.failed += 1,
        }
        summary.usage += result.usage;
        for score in &result.scores {
            if let Some(tally) = score.scorer().and_then(|name| self.tallies.get_mut(name)) {
                tally.add(score);
            }
        }
    }

    fn summary(&self, elapsed: Duration) -> ExperimentSummary {
        let mut summary = self.summary.clone();
        summary.scores = self
            .tallies
            .iter()
            .map(|(name, tally)| (name.clone(), tally.aggregate()))
            .collect();
        summary.duration_ms = elapsed_ms(elapsed);
        summary
    }
}

/// The whole run, in its own task.
async fn run_experiment(
    inner: Arc<Inner>,
    source: Source,
    token: Stop,
) -> Result<ExperimentReport> {
    let started = Instant::now();
    let events = Events::start(inner.observer.clone());
    let mut experiment = new_experiment(&inner);
    let (items, store) = match source {
        Source::Memory(items) => (Some(items), None),
        Source::Store(stores) => {
            let store = StoreRun::begin(&inner, stores, &experiment, token.own.clone()).await?;
            (None, Some(store))
        }
    };
    let total = items
        .as_ref()
        .map_or(0, |items| u64::try_from(items.len()).unwrap_or(u64::MAX));
    let progress = Mutex::new(Progress::new(&inner, total));
    experiment.summary.total = total;
    let hook_limit = millis(inner.config.hook_timeout_ms);
    let before_all = match &inner.hooks {
        Some(hooks) => hook(hook_limit, "before_all", hooks.before_all(&experiment)).await,
        None => Ok(()),
    };
    let results = Mutex::new(Vec::new());
    let from;
    let (end, error) = if let Err(err) = before_all {
        from = ExperimentStatus::Pending;
        (
            ExperimentStatus::Failed,
            Some(hook_error("before_all", &err)),
        )
    } else {
        from = ExperimentStatus::Running;
        experiment.apply_transition(ExperimentStatus::Running, None, Timestamp::now());
        let started_in_store = match &store {
            Some(store) => store.start(&experiment).await,
            None => true,
        };
        if started_in_store {
            events.send(ExperimentEvent::ExperimentStarted {
                experiment: Box::new(experiment.clone()),
            });
        }
        let run = Items {
            inner: &inner,
            experiment_id: &experiment.id,
            token: &token,
            events: &events,
            store: store.as_ref(),
            progress: &progress,
            results: &results,
            started,
        };
        run.run(items).await
    };
    experiment.summary = lock(&progress).summary(started.elapsed());

    let (end, error) = after_all(&inner, &experiment, end, error).await;
    experiment.summary.duration_ms = elapsed_ms(started.elapsed());
    experiment.apply_transition(end, error, Timestamp::now());
    let finished = match &store {
        Some(store) => store.finish(&mut experiment, from).await,
        None => Ok(()),
    };
    events.send(ExperimentEvent::ExperimentFinished {
        experiment: Box::new(experiment.clone()),
    });
    events.finish().await;
    finished?;
    let mut results = results.into_inner().unwrap_or_else(PoisonError::into_inner);
    results.sort_by(|a, b| a.item_id.cmp(&b.item_id));
    Ok(ExperimentReport::new(experiment, results))
}

/// Runs `after_all`, which sees the status the experiment ends with unless it fails, and
/// says how the experiment ends: it moves to its final status once, after the hook
/// (RFC 0017).
async fn after_all(
    inner: &Inner,
    experiment: &Experiment,
    end: ExperimentStatus,
    error: Option<ExperimentError>,
) -> (ExperimentStatus, Option<ExperimentError>) {
    let Some(hooks) = &inner.hooks else {
        return (end, error);
    };
    let mut ending = experiment.clone();
    ending.apply_transition(end, error.clone(), Timestamp::now());
    let limit = millis(inner.config.hook_timeout_ms);
    match hook(limit, "after_all", hooks.after_all(&ending)).await {
        // Only a completed experiment turns failed: never replace an earlier outcome.
        Err(err) if end == ExperimentStatus::Completed => (
            ExperimentStatus::Failed,
            Some(hook_error("after_all", &err)),
        ),
        _ => (end, error),
    }
}

/// What running the items needs.
struct Items<'a> {
    inner: &'a Inner,
    experiment_id: &'a ExperimentId,
    token: &'a Stop,
    events: &'a Events,
    store: Option<&'a StoreRun>,
    progress: &'a Mutex<Progress>,
    /// Every result, for a run in memory only.
    results: &'a Mutex<Vec<ItemResult>>,
    started: Instant,
}

impl Items<'_> {
    /// Runs every item, `concurrency` at once, and says how the experiment ends.
    async fn run(
        &self,
        items: Option<Vec<DatasetItem>>,
    ) -> (ExperimentStatus, Option<ExperimentError>) {
        let stream = match (items, self.store) {
            (Some(items), _) => stream::iter(items).boxed(),
            (None, Some(store)) => store.items(self.inner, self.token),
            (None, None) => stream::empty().boxed(),
        };
        // `build` checked it is 1 to 64.
        let concurrency = usize::try_from(self.inner.config.concurrency).unwrap_or(usize::MAX);
        stream
            .for_each_concurrent(concurrency, |item| self.run_one(item))
            .await;
        match self.store.and_then(StoreRun::take_failure) {
            Some(err) => (ExperimentStatus::Failed, Some(store_error(&err))),
            None if self.token.is_cancelled() => (ExperimentStatus::Cancelled, None),
            None => (ExperimentStatus::Completed, None),
        }
    }

    /// Runs one item, then counts, stores and reports its result.
    async fn run_one(&self, item: DatasetItem) {
        let keep = self.store.is_none();
        let mut result = run_item(
            self.inner,
            self.experiment_id,
            item,
            self.token,
            self.events,
        )
        .await;
        lock(self.progress).add(&result, keep);
        if let Some(store) = self.store {
            store.record(&mut result).await;
            if store.progress_due() {
                let summary = lock(self.progress).summary(self.started.elapsed());
                store.write_progress(&summary).await;
            }
        }
        if keep {
            self.events.send_with(|| ExperimentEvent::ItemCompleted {
                result: Box::new(result.clone()),
            });
            lock(self.results).push(result);
        } else {
            self.events.send_with(|| ExperimentEvent::ItemCompleted {
                result: Box::new(result),
            });
        }
    }
}

/// Locks `mutex`, whose state stays consistent at every step: a panic elsewhere while it
/// was held leaves nothing half done, so a poisoned lock is used as is.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The experiment's error for a store that failed while it ran.
fn store_error(err: &Error) -> ExperimentError {
    ExperimentError::new(err.code(), format!("store: {}", err.message()))
}

fn new_experiment(inner: &Inner) -> Experiment {
    let mut request = CreateExperimentRequest::new(
        inner.name.clone(),
        inner.dataset_id.clone(),
        inner.target.describe(),
        scorer_names(&inner.scorers),
    );
    request.config = Some(inner.config);
    request.metadata.clone_from(&inner.metadata);
    Experiment::from_request(
        inner.request.caller.scope.tenant_id.clone(),
        ExperimentId::generate(),
        request,
        inner.dataset_version,
    )
}

fn elapsed_ms(elapsed: Duration) -> u64 {
    u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
}

/// How one attempt ended.
enum Attempt {
    Done(Box<ItemResult>),
    Retry,
}

/// Runs one item: `before_each`, its attempts, `after_each`.
async fn run_item(
    inner: &Inner,
    experiment_id: &ExperimentId,
    item: DatasetItem,
    token: &Stop,
    events: &Events,
) -> ItemResult {
    if token.is_cancelled() {
        // Never started, so no hook runs: the experiment was cancelled first.
        return ItemResult::new(
            experiment_id.clone(),
            item.id.clone(),
            item.version,
            ItemStatus::Cancelled,
        );
    }
    let started = Instant::now();
    let hook_limit = millis(inner.config.hook_timeout_ms);
    let before = match &inner.hooks {
        Some(hooks) => hook(hook_limit, "before_each", hooks.before_each(&item)).await,
        None => Ok(()),
    };
    let mut result = match before {
        Err(err) => failed(experiment_id, &item, hook_failure("before_each", &err)),
        Ok(()) => attempts(inner, experiment_id, &item, token, events).await,
    };
    result.duration_ms = elapsed_ms(started.elapsed());
    if let Some(hooks) = &inner.hooks
        && let Err(err) = hook(hook_limit, "after_each", hooks.after_each(&item, &result)).await
    {
        result.status = ItemStatus::Failed;
        result.failure = Some(hook_failure("after_each", &err));
    }
    result
}

fn hook_failure(what: &str, err: &Error) -> ItemFailure {
    ItemFailure::new(ItemFailureKind::Hook, format!("{what}: {}", err.message()))
}

fn failed(experiment_id: &ExperimentId, item: &DatasetItem, failure: ItemFailure) -> ItemResult {
    let mut result = ItemResult::new(
        experiment_id.clone(),
        item.id.clone(),
        item.version,
        ItemStatus::Failed,
    );
    result.failure = Some(failure);
    result
}

/// Runs the attempts of an item until one is final.
async fn attempts(
    inner: &Inner,
    experiment_id: &ExperimentId,
    item: &DatasetItem,
    token: &Stop,
    events: &Events,
) -> ItemResult {
    let policy = item
        .unmocked_tool_policy
        .unwrap_or(inner.config.unmocked_tool_policy);
    let target = &inner.target;
    if target.calls_tools()
        && !target.supports_tool_mocks()
        && (!item.tool_mocks.is_empty() || !policy.allows_live_calls())
    {
        return failed(
            experiment_id,
            item,
            ItemFailure::new(
                ItemFailureKind::MocksUnsupported,
                "the target calls tools but cannot serve mocks, and the item needs them",
            ),
        );
    }
    let mut attempt = 1;
    loop {
        if token.is_cancelled() {
            // Cancelled before this attempt (a retry) started: it never runs.
            let mut result = ItemResult::new(
                experiment_id.clone(),
                item.id.clone(),
                item.version,
                ItemStatus::Cancelled,
            );
            result.attempts = attempt - 1;
            return result;
        }
        events.send(ExperimentEvent::ItemStarted {
            item_id: item.id.clone(),
            attempt,
        });
        match run_attempt(inner, experiment_id, item, token, attempt, policy).await {
            Attempt::Done(result) => return *result,
            Attempt::Retry => attempt += 1,
        }
    }
}

/// Runs one attempt: the target under the item timeout, then the scorers.
async fn run_attempt(
    inner: &Inner,
    experiment_id: &ExperimentId,
    item: &DatasetItem,
    token: &Stop,
    attempt: u32,
    policy: UnmockedToolPolicy,
) -> Attempt {
    let mocks = Arc::new(MockSet::new(item.tool_mocks.clone(), policy));
    let mut result = ItemResult::new(
        experiment_id.clone(),
        item.id.clone(),
        item.version,
        ItemStatus::Completed,
    );
    result.attempts = attempt;
    if let Some(failure) = mocks.failure() {
        result.status = ItemStatus::Failed;
        result.failure = Some(failure);
        return Attempt::Done(Box::new(result));
    }
    let attempt_token = CancellationToken::new();
    let ctx = TargetContext::new(
        experiment_id.clone(),
        inner.request.clone(),
        Arc::clone(&mocks),
        attempt_token.clone(),
    );
    let target_run = pin!(unwinding("the target", inner.target.run(item, ctx)));
    let cancelled = pin!(token.cancelled());
    let run = within(
        millis(inner.config.item_timeout_ms),
        select(target_run, cancelled),
    )
    .await;
    // Whatever ended the attempt, tell anything the target left running.
    attempt_token.cancel();
    if inner.target.supports_tool_mocks() {
        result.tool_mocks = Some(mocks.report());
    }
    let output = match run {
        None => {
            result.status = ItemStatus::Failed;
            result.failure = Some(ItemFailure::new(
                ItemFailureKind::Timeout,
                "the attempt ran past the item timeout",
            ));
            return Attempt::Done(Box::new(result));
        }
        Some(Either::Right(_)) => {
            result.status = ItemStatus::Cancelled;
            return Attempt::Done(Box::new(result));
        }
        Some(Either::Left((Err(err), _))) => {
            return target_failed(inner, result, &mocks, token, attempt, &err);
        }
        Some(Either::Left((Ok(output), _))) => output,
    };
    // Set before scoring, so an item cancelled while its scorers run still links to its
    // run and counts the tokens it spent.
    result.run_id = output.run_id;
    result.trace_id = output.trace_id;
    result.usage = output.usage;
    let mut score_input = output.score_input;
    if score_input.expected.is_none() {
        score_input.expected.clone_from(&item.ground_truth);
    }
    let scoring = pin!(score(inner, item, &score_input));
    let Either::Left((scores, _)) = select(scoring, pin!(token.cancelled())).await else {
        result.status = ItemStatus::Cancelled;
        return Attempt::Done(Box::new(result));
    };
    if inner.config.persistence.keeps_output() {
        result.scores = scores;
        result.output = Some(output.output);
    } else {
        // Reasons and details may quote the output (RFC 0017, `Persistence`).
        result.scores = scores.into_iter().map(ScoreResult::redacted).collect();
    }
    Attempt::Done(Box::new(result))
}

/// An attempt whose target returned `err`: a retry when the retry rules allow one.
fn target_failed(
    inner: &Inner,
    mut result: ItemResult,
    mocks: &MockSet,
    token: &Stop,
    attempt: u32,
    err: &Error,
) -> Attempt {
    if let Some(failure) = mocks.failure() {
        // A mock failure explains the error better, and is never retried.
        result.status = ItemStatus::Failed;
        result.failure = Some(failure);
    } else if token.is_cancelled() {
        result.status = ItemStatus::Cancelled;
    } else {
        // A target that calls tools without serving mocks runs them for real, and no
        // report says whether this attempt did: never retry it.
        let target = &inner.target;
        let ran_live = (target.calls_tools() && !target.supports_tool_mocks())
            || !mocks.report().live_calls.is_empty();
        if err.is_retryable()
            && err.code() != ErrorCode::Cancelled
            && !ran_live
            && attempt <= inner.config.max_retries
        {
            return Attempt::Retry;
        }
        result.status = ItemStatus::Failed;
        result.failure = Some(ItemFailure::new(
            ItemFailureKind::Target { code: err.code() },
            err.message().to_owned(),
        ));
    }
    Attempt::Done(Box::new(result))
}

/// Runs the item's scorers concurrently, each under the scorer timeout; a scorer past it,
/// failing, panicking, answering under another name or with a result of an unknown type
/// gives `not_scorable`. A scorer the
/// item names and the experiment lacks is `not_scorable` too (RFC 0017,
/// `DatasetItem::scorers`), after the others.
async fn score(inner: &Inner, item: &DatasetItem, input: &ScoreInput) -> Vec<ScoreResult> {
    let limit = millis(inner.config.scorer_timeout_ms);
    let chosen = inner
        .scorers
        .iter()
        .filter(|scorer| item.scorers.is_empty() || item.scorers.contains(&scorer.info().name));
    let mut results = join_all(chosen.map(|scorer| async move {
        let name = scorer.info().name.clone();
        match within(limit, unwinding("the scorer", scorer.score(input))).await {
            // A result under another name could replace that scorer's score.
            Some(Ok(result)) if result.scorer().is_some_and(|other| *other != name) => {
                ScoreResult::not_scorable(name, "the scorer returned a result under another name")
            }
            // One result per scorer of the item, also for a type this version cannot read.
            Some(Ok(ScoreResult::Unknown)) => {
                ScoreResult::not_scorable(name, "the scorer returned a result of an unknown type")
            }
            Some(Ok(result)) => result,
            Some(Err(err)) => ScoreResult::not_scorable(name, err.message().to_owned()),
            None => ScoreResult::not_scorable(name, "the scorer ran past its timeout"),
        }
    }))
    .await;
    let missing = item
        .scorers
        .iter()
        .filter(|name| {
            !inner
                .scorers
                .iter()
                .any(|scorer| scorer.info().name == **name)
        })
        .map(|name| ScoreResult::not_scorable(name.clone(), "scorer not in experiment"));
    results.extend(missing);
    results
}

/// Events on their way to the observer: a bounded queue that drops the oldest, drained by
/// a task of its own so a slow observer delays nothing.
struct Events {
    queue: Option<Arc<Queue>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

#[derive(Default)]
struct Queue {
    state: Mutex<QueueState>,
    notify: Notify,
}

#[derive(Default)]
struct QueueState {
    events: VecDeque<ExperimentEvent>,
    dropped: u64,
    closed: bool,
}

impl Events {
    fn start(observer: Option<Arc<dyn ExperimentObserver>>) -> Self {
        let Some(observer) = observer else {
            return Self {
                queue: None,
                task: None,
            };
        };
        let queue = Arc::new(Queue::default());
        let task = tokio::spawn(deliver(Arc::clone(&queue), observer));
        Self {
            queue: Some(queue),
            task: Some(task),
        }
    }

    fn send(&self, event: ExperimentEvent) {
        self.send_with(|| event);
    }

    /// Like [`send`](Self::send), but builds the event only when an observer will get it,
    /// so an event that copies a large result costs nothing without one.
    fn send_with(&self, event: impl FnOnce() -> ExperimentEvent) {
        let Some(queue) = &self.queue else {
            return;
        };
        let event = event();
        if let Ok(mut state) = queue.state.lock() {
            if state.events.len() == OBSERVER_BUFFER {
                state.events.pop_front();
                state.dropped += 1;
            }
            state.events.push_back(event);
        }
        queue.notify.notify_one();
    }

    /// Delivers what is queued, then stops the delivery task.
    async fn finish(mut self) {
        self.close();
        if let Some(task) = self.task.take() {
            // An observer that panicked loses its remaining events, nothing else.
            let _ = task.await;
        }
    }

    /// Tells the delivery task to stop once the queue is drained.
    fn close(&self) {
        if let Some(queue) = &self.queue {
            if let Ok(mut state) = queue.state.lock() {
                state.closed = true;
            }
            queue.notify.notify_one();
        }
    }
}

impl Drop for Events {
    /// Stops the delivery task even when the run unwinds before `finish`.
    fn drop(&mut self) {
        self.close();
    }
}

async fn deliver(queue: Arc<Queue>, observer: Arc<dyn ExperimentObserver>) {
    loop {
        let (events, dropped, closed) = match queue.state.lock() {
            Ok(mut state) => (
                std::mem::take(&mut state.events),
                std::mem::take(&mut state.dropped),
                state.closed,
            ),
            Err(_) => return,
        };
        if dropped > 0 {
            observer.on_event(&ExperimentEvent::Dropped { count: dropped });
        }
        for event in &events {
            observer.on_event(event);
        }
        if closed {
            return;
        }
        if events.is_empty() && dropped == 0 {
            queue.notify.notified().await;
        }
    }
}

#[cfg(test)]
mod tests;
