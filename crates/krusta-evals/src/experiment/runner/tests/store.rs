//! `ExperimentRunner::run`, from the memory stores.

use krusta_core::claim::ClaimTtl;
use krusta_core::connector::{DatasetStore, ExperimentStore, ScoreStore};
use krusta_core::dataset::NewDataset;
use krusta_core::experiment::{ExperimentClaimOutcome, ExperimentComparison, PurgedResults};
use krusta_core::feedback::{ScoreFilter, ScoreRecord};
use krusta_core::id::{DatasetName, ScoreId, TenantId, WorkerId};
use krusta_core::memory::{MemoryDatasetStore, MemoryExperimentStore, MemoryScoreStore};
use krusta_core::page::{Page, PageRequest};

use super::*;

/// The memory stores, with a dataset of three items at version 1.
struct Fixture {
    datasets: Arc<MemoryDatasetStore>,
    experiments: Arc<MemoryExperimentStore>,
    scores: Arc<MemoryScoreStore>,
    dataset: DatasetId,
}

impl Fixture {
    async fn new() -> Self {
        let datasets = Arc::new(MemoryDatasetStore::new());
        let tenant = TenantId::local();
        let dataset = datasets
            .create_dataset(
                &tenant,
                &NewDataset::new(DatasetName::try_from("qa").unwrap()),
            )
            .await
            .unwrap();
        let items: Vec<_> = ["dsi_1", "dsi_2", "dsi_3"]
            .iter()
            .map(|id| {
                NewItem::new(json!(id))
                    .with_id(DatasetItemId::try_from(*id).unwrap())
                    .with_ground_truth(json!(id))
            })
            .collect();
        datasets
            .import_items(&tenant, &dataset.id, &items)
            .await
            .unwrap();
        Self {
            datasets,
            experiments: Arc::new(MemoryExperimentStore::new()),
            scores: Arc::new(MemoryScoreStore::new()),
            dataset: dataset.id,
        }
    }

    fn runner(&self, target: Arc<dyn EvalTarget>) -> ExperimentRunnerBuilder {
        self.runner_with_scores(target, self.scores.clone())
    }

    fn runner_with_scores(
        &self,
        target: Arc<dyn EvalTarget>,
        scores: Arc<dyn ScoreStore>,
    ) -> ExperimentRunnerBuilder {
        ExperimentRunner::builder(target)
            .name("stored")
            .dataset(self.dataset.clone(), DatasetVersion::FIRST)
            .scorers(vec![TestScorer::shared(
                "exact",
                ScorerMode::MatchesExpected,
            )])
            .stores(self.datasets.clone(), self.experiments.clone(), scores)
    }

    async fn stored(&self, report: &ExperimentReport) -> Experiment {
        self.experiments
            .get_experiment(&TenantId::local(), &report.experiment.id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn results(&self, report: &ExperimentReport) -> Vec<ItemResult> {
        self.experiments
            .list_item_results(
                &TenantId::local(),
                &report.experiment.id,
                &PageRequest::first(100),
            )
            .await
            .unwrap()
            .items
    }
}

#[tokio::test(start_paused = true)]
async fn run_writes_the_experiment_its_results_and_their_scores() {
    let fixture = Fixture::new().await;
    let runner = fixture.runner(echo()).build().unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();

    assert_eq!(report.items, []);
    let experiment = &report.experiment;
    assert_eq!(experiment.status, ExperimentStatus::Completed);
    assert_eq!(experiment.summary.total, 3);
    assert_eq!(experiment.summary.completed, 3);
    let exact = &experiment.summary.scores[&ScorerName::from_static("exact")];
    assert_eq!((exact.count, exact.mean), (3, Some(1.0)));

    let stored = fixture.stored(&report).await;
    assert_eq!(stored.status, ExperimentStatus::Completed);
    assert_eq!(stored.summary.completed, 3);
    assert_eq!(stored.summary.scores, experiment.summary.scores);
    assert!(stored.started_at.is_some() && stored.finished_at.is_some());

    let results = fixture.results(&report).await;
    let seqs: Vec<_> = results.iter().map(|r| r.seq).collect();
    let mut sorted = seqs.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, [1, 2, 3]);
    assert!(results.iter().all(|r| r.status == ItemStatus::Completed));

    let mut filter = ScoreFilter::default();
    filter.experiment_id = Some(experiment.id.clone());
    let scores = fixture
        .scores
        .list_scores(&TenantId::local(), &filter, &PageRequest::first(100))
        .await
        .unwrap();
    assert_eq!(scores.items.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn run_needs_stores_and_an_existing_dataset_version() {
    let runner = setup(echo(), config().build().unwrap()).build().unwrap();
    let err = runner.run(CancellationToken::new()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let fixture = Fixture::new().await;
    let later = fixture
        .runner(echo())
        .dataset(
            fixture.dataset.clone(),
            DatasetVersion::FIRST.next().unwrap(),
        )
        .build()
        .unwrap();
    let err = later.run(CancellationToken::new()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let missing = fixture
        .runner(echo())
        .dataset(
            DatasetId::try_from("ds_missing").unwrap(),
            DatasetVersion::FIRST,
        )
        .build()
        .unwrap();
    let err = missing.run(CancellationToken::new()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test(start_paused = true)]
async fn a_failing_before_all_writes_the_experiment_failed() {
    let fixture = Fixture::new().await;
    let runner = fixture
        .runner(echo())
        .hooks(Hooks::failing(vec!["before_all"]))
        .build()
        .unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();
    let stored = fixture.stored(&report).await;
    assert_eq!(stored.status, ExperimentStatus::Failed);
    assert!(stored.started_at.is_none());
    assert_eq!(fixture.results(&report).await, []);
}

/// A target that waits until the test lets it go.
fn waiting() -> Arc<dyn EvalTarget> {
    target(|item, _| async move {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Ok(output(item.id.as_str()))
    })
}

/// The id of the one experiment in the store, once it is running.
async fn running(experiments: &MemoryExperimentStore) -> ExperimentId {
    for _ in 0..1000 {
        let page = experiments
            .list_experiments(&TenantId::local(), None, &PageRequest::first(10))
            .await
            .unwrap();
        if let Some(experiment) = page.items.first()
            && experiment.status == ExperimentStatus::Running
        {
            return experiment.id.clone();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the experiment never ran");
}

#[tokio::test(start_paused = true)]
async fn a_cancel_requested_through_the_store_cancels_the_run() {
    let fixture = Fixture::new().await;
    let config = config().concurrency(1).build().unwrap();
    let runner = fixture.runner(waiting()).config(config).build().unwrap();
    let run = tokio::spawn(async move { runner.run(CancellationToken::new()).await });
    let id = running(&fixture.experiments).await;
    fixture
        .experiments
        .request_cancel(&TenantId::local(), &id)
        .await
        .unwrap();

    let report = run.await.unwrap().unwrap();
    assert_eq!(report.experiment.status, ExperimentStatus::Cancelled);
    assert_eq!(
        fixture.stored(&report).await.status,
        ExperimentStatus::Cancelled
    );
    // The running item ends cancelled; the ones never started get no result.
    let results = fixture.results(&report).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].status, ItemStatus::Cancelled);
    assert_eq!(report.experiment.summary.total, 1);
}

#[tokio::test(start_paused = true)]
async fn an_experiment_ended_elsewhere_stops_the_run() {
    let fixture = Fixture::new().await;
    let config = config().concurrency(1).build().unwrap();
    let runner = fixture.runner(waiting()).config(config).build().unwrap();
    let run = tokio::spawn(async move { runner.run(CancellationToken::new()).await });
    let id = running(&fixture.experiments).await;
    // Recovery fails it, as for a server that stopped.
    let error = ExperimentError::new(ErrorCode::Internal, "server stopped");
    let moved = fixture
        .experiments
        .transition_experiment(
            &TenantId::local(),
            &id,
            ExperimentStatus::Running,
            ExperimentStatus::Failed,
            Some(&error),
        )
        .await
        .unwrap();
    assert!(moved);

    let report = run.await.unwrap().unwrap();
    // The report is what the store holds, and recovery's error stays.
    assert_eq!(report.experiment.status, ExperimentStatus::Failed);
    assert_eq!(report.experiment.error, Some(error));
}

/// The memory score store, refusing every write.
struct BrokenScores(MemoryScoreStore);

#[async_trait]
impl ScoreStore for BrokenScores {
    async fn put_scores(&self, _: &TenantId, _: &[ScoreRecord]) -> Result<()> {
        Err(Error::backend("score store down"))
    }

    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        self.0.get_score(tenant, id).await
    }

    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        self.0.list_scores(tenant, filter, page).await
    }

    async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
        self.0.replace_score(score).await
    }

    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        self.0.delete_score(tenant, id).await
    }

    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        self.0.delete_experiment_scores(tenant, experiment).await
    }

    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()> {
        self.0.delete_item_scores(tenant, experiments, item).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_error_fails_the_experiment_and_stops_the_items() {
    let fixture = Fixture::new().await;
    let config = config().concurrency(1).build().unwrap();
    let broken = Arc::new(BrokenScores(MemoryScoreStore::new()));
    let runner = fixture
        .runner_with_scores(echo(), broken)
        .config(config)
        .build()
        .unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();
    let experiment = fixture.stored(&report).await;
    assert_eq!(experiment.status, ExperimentStatus::Failed);
    let error = experiment.error.unwrap();
    assert_eq!(error.code, ErrorCode::Backend);
    assert!(
        error.message.contains("score store down"),
        "{}",
        error.message
    );
    // The first result was written before its scores failed; no other item started.
    assert_eq!(fixture.results(&report).await.len(), 1);
    assert_eq!(experiment.summary.total, 1);
    assert_eq!(experiment.summary.cancelled, 0);
}

/// What [`Faulty`] gets wrong.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Fails the move of an experiment to `running`.
    Start,
    /// Answers that the lease is lost.
    Renew,
}

/// The memory experiment store, with one fault.
struct Faulty(MemoryExperimentStore, Fault);

#[async_trait]
impl ExperimentStore for Faulty {
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
        self.0.create_experiment(experiment).await
    }
    async fn transition_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        from: ExperimentStatus,
        to: ExperimentStatus,
        error: Option<&ExperimentError>,
    ) -> Result<bool> {
        if self.1 == Fault::Start
            && from == ExperimentStatus::Pending
            && to == ExperimentStatus::Running
        {
            return Err(Error::backend("experiment store down"));
        }
        self.0
            .transition_experiment(tenant, id, from, to, error)
            .await
    }
    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool> {
        self.0.update_experiment_summary(tenant, id, summary).await
    }
    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        self.0.request_cancel(tenant, id).await
    }
    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        self.0.claim_experiment(tenant, id, owner, ttl).await
    }
    async fn renew_experiment_claim(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<bool> {
        if self.1 == Fault::Renew {
            return Ok(false);
        }
        self.0.renew_experiment_claim(tenant, id, owner, ttl).await
    }
    async fn list_lapsed_experiments(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<(TenantId, ExperimentId)>> {
        self.0.list_lapsed_experiments(grace, limit).await
    }
    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>> {
        self.0.get_experiment(tenant, id).await
    }
    async fn list_experiments(
        &self,
        tenant: &TenantId,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>> {
        self.0.list_experiments(tenant, dataset, page).await
    }
    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        self.0.delete_experiment(tenant, id).await
    }
    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
        self.0.put_item_result(tenant, result).await
    }
    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        self.0.list_item_results(tenant, experiment, page).await
    }
    async fn item_results_since(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<ItemResult>> {
        self.0
            .item_results_since(tenant, experiment, after_seq, limit)
            .await
    }
    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults> {
        self.0.purge_item_results(tenant, dataset, item).await
    }
    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()> {
        self.0.drop_purge_tombstones(tenant, dataset, item).await
    }
    async fn compare_experiments(
        &self,
        tenant: &TenantId,
        baseline: &ExperimentId,
        others: &[ExperimentId],
        page: &PageRequest,
    ) -> Result<ExperimentComparison> {
        self.0
            .compare_experiments(tenant, baseline, others, page)
            .await
    }
}

#[tokio::test(start_paused = true)]
async fn a_store_error_when_starting_fails_the_experiment() {
    let fixture = Fixture::new().await;
    let experiments = Arc::new(Faulty(MemoryExperimentStore::new(), Fault::Start));
    let runner = ExperimentRunner::builder(echo())
        .name("stored")
        .dataset(fixture.dataset.clone(), DatasetVersion::FIRST)
        .scorers(vec![TestScorer::shared(
            "exact",
            ScorerMode::MatchesExpected,
        )])
        .stores(
            fixture.datasets.clone(),
            experiments.clone(),
            fixture.scores.clone(),
        )
        .build()
        .unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();
    // Never left `pending`: moved straight to `failed`, with the store's error.
    let stored = experiments
        .get_experiment(&TenantId::local(), &report.experiment.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, ExperimentStatus::Failed);
    assert_eq!(stored.error.unwrap().code, ErrorCode::Backend);
    assert_eq!(report.experiment.status, ExperimentStatus::Failed);
    assert_eq!(report.experiment.summary.total, 0);
}

/// Takes longer than the lease's TTL in tests (1 second).
struct SlowBeforeAll;

#[async_trait]
impl ExperimentHooks for SlowBeforeAll {
    async fn before_all(&self, _: &Experiment) -> Result<()> {
        tokio::time::sleep(Duration::from_millis(2500)).await;
        Ok(())
    }
}

/// In real time: the stores' lease clock is the system clock.
#[tokio::test]
async fn the_lease_is_kept_through_a_slow_before_all() {
    let fixture = Fixture::new().await;
    let runner = fixture
        .runner(echo())
        .hooks(Arc::new(SlowBeforeAll))
        .build()
        .unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();
    assert_eq!(report.experiment.status, ExperimentStatus::Completed);
    assert_eq!(report.experiment.summary.completed, 3);
}

#[tokio::test(start_paused = true)]
async fn a_lost_lease_cancels_the_run() {
    let fixture = Fixture::new().await;
    let experiments = Arc::new(Faulty(MemoryExperimentStore::new(), Fault::Renew));
    let runner = ExperimentRunner::builder(waiting())
        .name("stored")
        .dataset(fixture.dataset.clone(), DatasetVersion::FIRST)
        .scorers(vec![TestScorer::shared(
            "exact",
            ScorerMode::MatchesExpected,
        )])
        .stores(
            fixture.datasets.clone(),
            experiments.clone(),
            fixture.scores.clone(),
        )
        .build()
        .unwrap();
    let report = runner.run(CancellationToken::new()).await.unwrap();
    // Nobody else ended it, so the runner's own transition wins: never left running.
    assert_eq!(report.experiment.status, ExperimentStatus::Cancelled);
    let stored = experiments
        .get_experiment(&TenantId::local(), &report.experiment.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, ExperimentStatus::Cancelled);
}
