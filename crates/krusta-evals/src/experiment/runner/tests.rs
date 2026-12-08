use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use krusta_core::async_trait;
use krusta_core::dataset::{MockDecision, MockMatcher, MockResult, NewItem, ToolMock};
use krusta_core::experiment::{ExperimentConfigBuilder, ExperimentTarget, Persistence};
use krusta_core::id::{DatasetItemId, RunId, ToolName};
use krusta_core::message::Message;
use krusta_core::run::Usage;
use krusta_core::score::{ScoreDirection, ScoreValue, ScorerInfo, ScorerKind};
use serde_json::json;

use super::*;
use crate::experiment::{FnTarget, TargetOutput};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<ExperimentRunner>();
};

/// The future of `run_items` is `Send`, so a server can spawn it.
#[expect(dead_code, reason = "compile-time check only")]
fn run_items_is_send(runner: &ExperimentRunner) -> impl Send + '_ {
    runner.run_items(Vec::new(), CancellationToken::new())
}

/// So is the future of `run`.
#[expect(dead_code, reason = "compile-time check only")]
fn run_is_send(runner: &ExperimentRunner) -> impl Send + '_ {
    runner.run(CancellationToken::new())
}

fn dataset() -> DatasetId {
    DatasetId::try_from("ds_1").unwrap()
}

fn item_with(id: &str, new: NewItem) -> DatasetItem {
    DatasetItem::from_new(
        new,
        DatasetItemId::try_from(id).unwrap(),
        dataset(),
        DatasetVersion::FIRST,
        Timestamp(0),
    )
    .unwrap()
}

fn item(id: &str) -> DatasetItem {
    item_with(id, NewItem::new(json!(id)))
}

fn output(text: &str) -> TargetOutput {
    let input = ScoreInput::new(vec![Message::user("q")], vec![Message::assistant(text)]);
    TargetOutput::new(json!(text), input)
}

fn custom() -> ExperimentTarget {
    ExperimentTarget::Custom {
        name: "test".to_owned(),
    }
}

/// A target from a closure that gets the item and the context.
fn target<F, Fut>(f: F) -> Arc<dyn EvalTarget>
where
    F: Fn(DatasetItem, TargetContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<TargetOutput>> + Send + 'static,
{
    Arc::new(FnTarget::new(custom(), f))
}

fn echo() -> Arc<dyn EvalTarget> {
    target(|item, _| async move { Ok(output(item.id.as_str())) })
}

/// A scorer that passes when the output names the expected value, or sleeps or fails.
struct TestScorer {
    info: ScorerInfo,
    mode: ScorerMode,
}

#[derive(Clone, Copy)]
enum ScorerMode {
    MatchesExpected,
    Sleeps,
    Fails,
    Explains,
    Panics,
    /// Answers under the name `exact`, whatever its own name.
    Impersonates,
    /// Answers `not_scorable` under the name `exact`.
    ImpersonatesNotScorable,
    /// Answers with a result type this version cannot read.
    Unknown,
}

impl TestScorer {
    fn shared(name: &'static str, mode: ScorerMode) -> Arc<dyn Scorer> {
        Arc::new(Self {
            info: ScorerInfo::new(
                ScorerName::from_static(name),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Code,
                "test",
            ),
            mode,
        })
    }
}

#[async_trait]
impl Scorer for TestScorer {
    fn info(&self) -> &ScorerInfo {
        &self.info
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        match self.mode {
            ScorerMode::MatchesExpected => {
                let answer = input.output().last().map(Message::text).unwrap_or_default();
                let expected = input.expected.as_ref().and_then(Value::as_str);
                Ok(ScoreResult::Scored(self.info.score(ScoreValue::from_bool(
                    expected == Some(answer.as_str()),
                ))))
            }
            ScorerMode::Sleeps => {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok(self.info.not_scorable("woke up"))
            }
            ScorerMode::Fails => Err(Error::backend("judge down")),
            ScorerMode::Explains => Ok(ScoreResult::Scored(
                self.info
                    .score(ScoreValue::ONE)
                    .with_label("good")
                    .with_reason("the answer says dsi_1")
                    .with_detail("quote", "dsi_1"),
            )),
            ScorerMode::Panics => panic!("scorer bug"),
            ScorerMode::Impersonates => Ok(ScoreResult::Scored(
                ScorerInfo::new(
                    ScorerName::from_static("exact"),
                    ScoreDirection::HigherIsBetter,
                    ScorerKind::Code,
                    "test",
                )
                .score(ScoreValue::ONE),
            )),
            ScorerMode::ImpersonatesNotScorable => Ok(ScorerInfo::new(
                ScorerName::from_static("exact"),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Code,
                "test",
            )
            .not_scorable("not mine")),
            ScorerMode::Unknown => Ok(ScoreResult::Unknown),
        }
    }
}

/// Builds the error a failing target returns.
type MakeError = fn() -> Error;

fn config() -> ExperimentConfigBuilder {
    ExperimentConfig::builder()
}

fn setup(target: Arc<dyn EvalTarget>, config: ExperimentConfig) -> ExperimentRunnerBuilder {
    ExperimentRunner::builder(target)
        .name("test")
        .dataset(dataset(), DatasetVersion::FIRST)
        .scorers(vec![TestScorer::shared(
            "exact",
            ScorerMode::MatchesExpected,
        )])
        .config(config)
}

async fn run(runner: &ExperimentRunner, items: Vec<DatasetItem>) -> ExperimentReport {
    runner
        .run_items(items, CancellationToken::new())
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn items_run_in_id_order_at_most_concurrency_at_once() {
    let running = Arc::new(AtomicU32::new(0));
    let peak = Arc::new(AtomicU32::new(0));
    let order = Arc::new(StdMutex::new(Vec::new()));
    let target = target({
        let (running, peak, order) = (running.clone(), peak.clone(), order.clone());
        move |item, _| {
            let (running, peak, order) = (running.clone(), peak.clone(), order.clone());
            async move {
                order.lock().unwrap().push(item.id.as_str().to_owned());
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                // Later ids finish first, so the report order is not the finish order.
                let wait = 100 - u64::from(item.id.as_str().as_bytes()[4]);
                tokio::time::sleep(Duration::from_millis(wait)).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(output(item.id.as_str()))
            }
        }
    });
    let runner = setup(target, config().concurrency(2).build().unwrap())
        .build()
        .unwrap();
    let ids = ["dsi_5", "dsi_1", "dsi_4", "dsi_2", "dsi_3", "dsi_6"];
    let items = ids
        .iter()
        .map(|id| item_with(id, NewItem::new(json!(id)).with_ground_truth(json!(id))))
        .collect();

    let report = run(&runner, items).await;

    assert_eq!(peak.load(Ordering::SeqCst), 2);
    let started = order.lock().unwrap().clone();
    assert_eq!(
        started,
        ["dsi_1", "dsi_2", "dsi_3", "dsi_4", "dsi_5", "dsi_6"]
    );
    let reported: Vec<_> = report.items.iter().map(|r| r.item_id.as_str()).collect();
    assert_eq!(
        reported,
        ["dsi_1", "dsi_2", "dsi_3", "dsi_4", "dsi_5", "dsi_6"]
    );
    let experiment = &report.experiment;
    assert_eq!(experiment.status, ExperimentStatus::Completed);
    assert!(experiment.started_at.is_some() && experiment.finished_at.is_some());
    assert_eq!(experiment.summary.total, 6);
    assert_eq!(experiment.summary.completed, 6);
    // `expected` came from each item's ground truth, so every item passed.
    let exact = &experiment.summary.scores[&ScorerName::from_static("exact")];
    assert_eq!((exact.count, exact.mean), (6, Some(1.0)));
    assert!(report.items.iter().all(|r| r.output.is_some()));
}

#[tokio::test(start_paused = true)]
async fn retryable_errors_are_retried_up_to_max_retries() {
    let calls = Arc::new(AtomicU32::new(0));
    let flaky = target({
        let calls = calls.clone();
        move |item, _| {
            let calls = calls.clone();
            async move {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(Error::backend("blip")),
                    _ => Ok(output(item.id.as_str())),
                }
            }
        }
    });
    let report = run(
        &setup(flaky, config().build().unwrap()).build().unwrap(),
        vec![item("dsi_1")],
    )
    .await;
    let result = &report.items[0];
    assert_eq!((result.status, result.attempts), (ItemStatus::Completed, 2));

    // Never more than `max_retries`, and never an error that is not retryable.
    let errors: [(MakeError, u32, u32); 4] = [
        (|| Error::backend("down"), 2, 3),
        (|| Error::backend("down"), 0, 1),
        (|| Error::invalid_input("bad"), 2, 1),
        (|| Error::backend("final").never_retry(), 2, 1),
    ];
    for (error, max_retries, attempts) in errors {
        let calls = Arc::new(AtomicU32::new(0));
        let failing = target({
            let calls = calls.clone();
            move |_, _| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(error())
                }
            }
        });
        let config = config().max_retries(max_retries).build().unwrap();
        let report = run(
            &setup(failing, config).build().unwrap(),
            vec![item("dsi_1")],
        )
        .await;
        let result = &report.items[0];
        assert_eq!(result.status, ItemStatus::Failed);
        assert_eq!(result.attempts, attempts);
        assert_eq!(calls.load(Ordering::SeqCst), attempts);
        assert!(matches!(
            result.failure.as_ref().unwrap().kind,
            ItemFailureKind::Target { .. }
        ));
        assert_eq!(report.experiment.summary.failed, 1);
        // A failing item does not fail the experiment.
        assert_eq!(report.experiment.status, ExperimentStatus::Completed);
    }
}

#[tokio::test(start_paused = true)]
async fn an_attempt_past_the_item_timeout_fails_and_is_not_retried() {
    let calls = Arc::new(AtomicU32::new(0));
    let tokens = Arc::new(StdMutex::new(Vec::new()));
    let slow = target({
        let (calls, tokens) = (calls.clone(), tokens.clone());
        move |item, ctx: TargetContext| {
            let calls = calls.clone();
            tokens.lock().unwrap().push(ctx.cancel.clone());
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok(output(item.id.as_str()))
            }
        }
    });
    let config = config()
        .item_timeout(Duration::from_secs(1))
        .max_retries(3)
        .build()
        .unwrap();
    let report = run(&setup(slow, config).build().unwrap(), vec![item("dsi_1")]).await;
    let result = &report.items[0];
    assert_eq!(result.status, ItemStatus::Failed);
    assert_eq!(
        result.failure.as_ref().unwrap().kind,
        ItemFailureKind::Timeout
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    // The attempt's token fired, so work the target started elsewhere stops.
    assert!(tokens.lock().unwrap()[0].is_cancelled());
}

#[tokio::test(start_paused = true)]
async fn slow_or_failing_scorers_are_not_scorable() {
    let config = config()
        .scorer_timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let runner = setup(echo(), config)
        .scorers(vec![
            TestScorer::shared("exact", ScorerMode::MatchesExpected),
            TestScorer::shared("slow", ScorerMode::Sleeps),
            TestScorer::shared("broken", ScorerMode::Fails),
        ])
        .build()
        .unwrap();
    let only_slow = NewItem::new(json!("x")).with_scorers(vec![ScorerName::from_static("slow")]);
    let report = run(&runner, vec![item("dsi_1"), item_with("dsi_2", only_slow)]).await;

    let first = &report.items[0];
    assert_eq!(first.status, ItemStatus::Completed);
    assert_eq!(first.scores.len(), 3);
    for name in ["slow", "broken"] {
        let result = first
            .scores
            .iter()
            .find(|s| s.scorer().map(ScorerName::as_str) == Some(name))
            .unwrap();
        assert!(matches!(result, ScoreResult::NotScorable(_)), "{name}");
    }
    // The second item names one scorer, so only that one ran.
    let second = &report.items[1];
    assert_eq!(second.scores.len(), 1);
    let summary = &report.experiment.summary.scores;
    assert_eq!(summary[&ScorerName::from_static("slow")].not_scorable, 2);
    assert_eq!(summary[&ScorerName::from_static("exact")].count, 1);
}

/// Records every hook call, and fails the ones it is told to.
#[derive(Default)]
struct Hooks {
    calls: StdMutex<Vec<String>>,
    fail: Vec<&'static str>,
}

impl Hooks {
    fn failing(fail: Vec<&'static str>) -> Arc<Self> {
        Arc::new(Self {
            calls: StdMutex::default(),
            fail,
        })
    }

    fn record(&self, call: String) -> Result<()> {
        let failed = self.fail.iter().any(|f| call == *f);
        self.calls.lock().unwrap().push(call);
        if failed {
            return Err(Error::invalid_input("hook says no"));
        }
        Ok(())
    }

    fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap().clone()
    }
}

#[async_trait]
impl ExperimentHooks for Hooks {
    async fn before_all(&self, _: &Experiment) -> Result<()> {
        self.record("before_all".to_owned())
    }

    async fn before_each(&self, item: &DatasetItem) -> Result<()> {
        self.record(format!("before_each {}", item.id))
    }

    async fn after_each(&self, item: &DatasetItem, result: &ItemResult) -> Result<()> {
        assert_eq!(item.id, result.item_id);
        self.record(format!("after_each {}", item.id))
    }

    async fn after_all(&self, experiment: &Experiment) -> Result<()> {
        self.record(format!("after_all {:?}", experiment.status))
    }
}

#[tokio::test(start_paused = true)]
async fn item_hooks_run_once_per_item_and_their_failures_fail_the_item() {
    let hooks = Hooks::failing(vec!["before_each dsi_2", "after_each dsi_3"]);
    let config = config().concurrency(1).build().unwrap();
    let runner = setup(echo(), config).hooks(hooks.clone()).build().unwrap();
    let report = run(&runner, vec![item("dsi_1"), item("dsi_2"), item("dsi_3")]).await;

    assert_eq!(
        hooks.calls(),
        [
            "before_all",
            "before_each dsi_1",
            "after_each dsi_1",
            "before_each dsi_2",
            "after_each dsi_2",
            "before_each dsi_3",
            "after_each dsi_3",
            "after_all Completed",
        ]
    );
    let kinds: Vec<_> = report
        .items
        .iter()
        .map(|r| (r.status, r.failure.as_ref().map(|f| f.kind)))
        .collect();
    assert_eq!(
        kinds,
        [
            (ItemStatus::Completed, None),
            (ItemStatus::Failed, Some(ItemFailureKind::Hook)),
            (ItemStatus::Failed, Some(ItemFailureKind::Hook)),
        ]
    );
    // A failing `before_each` skips the target, so the item has no scores.
    assert_eq!(report.items[1].scores, []);
    assert_eq!(report.items[2].scores.len(), 1);
    assert_eq!(report.experiment.status, ExperimentStatus::Completed);
}

#[tokio::test(start_paused = true)]
async fn experiment_hooks_fail_the_experiment() {
    let hooks = Hooks::failing(vec!["before_all", "after_all Failed"]);
    let runner = setup(echo(), config().build().unwrap())
        .hooks(hooks.clone())
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    assert_eq!(hooks.calls(), ["before_all", "after_all Failed"]);
    assert_eq!(report.items, []);
    let experiment = &report.experiment;
    assert_eq!(experiment.status, ExperimentStatus::Failed);
    // `after_all` failed too, but never replaces the first error.
    let error = experiment.error.as_ref().unwrap();
    assert!(error.message.starts_with("before_all"), "{}", error.message);
    assert!(experiment.started_at.is_none());
    assert_eq!(experiment.summary.total, 1);

    let hooks = Hooks::failing(vec!["after_all Completed"]);
    let runner = setup(echo(), config().build().unwrap())
        .hooks(hooks.clone())
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    assert_eq!(report.experiment.status, ExperimentStatus::Failed);
    let error = report.experiment.error.as_ref().unwrap();
    assert!(error.message.starts_with("after_all"), "{}", error.message);
    assert_eq!(report.items[0].status, ItemStatus::Completed);
}

#[tokio::test(start_paused = true)]
async fn cancelling_stops_scheduling_and_cancels_running_items() {
    let cancel = CancellationToken::new();
    let target = target({
        let cancel = cancel.clone();
        move |_, ctx| {
            let cancel = cancel.clone();
            async move {
                cancel.cancel();
                // The runner drops this future as soon as the experiment is cancelled.
                tokio::time::sleep(Duration::from_secs(3600)).await;
                drop(ctx);
                Err(Error::backend("stopped"))
            }
        }
    });
    let hooks = Hooks::failing(Vec::new());
    let runner = setup(target, config().concurrency(1).build().unwrap())
        .hooks(hooks.clone())
        .build()
        .unwrap();
    let report = runner
        .run_items(vec![item("dsi_1"), item("dsi_2"), item("dsi_3")], cancel)
        .await
        .unwrap();

    assert!(
        report
            .items
            .iter()
            .all(|r| r.status == ItemStatus::Cancelled)
    );
    assert_eq!(report.experiment.status, ExperimentStatus::Cancelled);
    assert_eq!(report.experiment.summary.cancelled, 3);
    // The running item gets its hooks; the ones never started get none.
    assert_eq!(
        hooks.calls(),
        [
            "before_all",
            "before_each dsi_1",
            "after_each dsi_1",
            "after_all Cancelled",
        ]
    );
}

/// Cancels the experiment from `before_each`.
struct CancelsBeforeEach(CancellationToken);

#[async_trait]
impl ExperimentHooks for CancelsBeforeEach {
    async fn before_each(&self, _: &DatasetItem) -> Result<()> {
        self.0.cancel();
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn an_item_cancelled_before_its_first_attempt_never_runs() {
    let cancel = CancellationToken::new();
    let calls = Arc::new(AtomicU32::new(0));
    let counted = target({
        let calls = calls.clone();
        move |item, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(output(item.id.as_str())) }
        }
    });
    let runner = setup(counted, config().build().unwrap())
        .hooks(Arc::new(CancelsBeforeEach(cancel.clone())))
        .build()
        .unwrap();
    let report = runner.run_items(vec![item("dsi_1")], cancel).await.unwrap();
    let result = &report.items[0];
    assert_eq!((result.status, result.attempts), (ItemStatus::Cancelled, 0));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn dropping_the_run_cancels_it_and_still_runs_after_all() {
    let target = target(|_, _| async move {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        Err(Error::backend("stopped"))
    });
    let hooks = Hooks::failing(Vec::new());
    let runner = setup(target, config().build().unwrap())
        .hooks(hooks.clone())
        .build()
        .unwrap();
    let run = tokio::spawn({
        let runner = runner.clone();
        async move {
            runner
                .run_items(vec![item("dsi_1")], CancellationToken::new())
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    run.abort();
    assert!(run.await.unwrap_err().is_cancelled());
    for _ in 0..100 {
        if hooks
            .calls()
            .last()
            .is_some_and(|c| c.starts_with("after_all"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        hooks.calls(),
        [
            "before_all",
            "before_each dsi_1",
            "after_each dsi_1",
            "after_all Cancelled",
        ]
    );
}

/// A target that calls the tool `refund` through its mocks, then fails or answers.
struct ToolTarget {
    mocks: bool,
    fail: bool,
    calls: AtomicUsize,
}

#[async_trait]
impl EvalTarget for ToolTarget {
    fn describe(&self) -> ExperimentTarget {
        custom()
    }

    fn calls_tools(&self) -> bool {
        true
    }

    fn supports_tool_mocks(&self) -> bool {
        self.mocks
    }

    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.mocks {
            let decision = ctx
                .tool_mocks
                .take(&ToolName::from_static("refund"), &json!({}));
            if let MockDecision::Fail(failure) = decision {
                // A retryable error: the mock failure must still not be retried.
                return Err(Error::backend(failure.message));
            }
        }
        if self.fail {
            return Err(Error::backend("down"));
        }
        Ok(output(item.id.as_str()))
    }
}

fn tool_target(mocks: bool, fail: bool) -> Arc<ToolTarget> {
    Arc::new(ToolTarget {
        mocks,
        fail,
        calls: AtomicUsize::new(0),
    })
}

#[tokio::test(start_paused = true)]
async fn tool_mocks_are_served_and_never_retried() {
    // No mock support, and the default policy denies live calls.
    let target = tool_target(false, false);
    let runner = setup(target.clone(), config().build().unwrap())
        .build()
        .unwrap();
    let allowed = NewItem::new(json!("x")).with_unmocked_tool_policy(UnmockedToolPolicy::Allow);
    let report = run(&runner, vec![item("dsi_1"), item_with("dsi_2", allowed)]).await;
    let failure = report.items[0].failure.as_ref().unwrap();
    assert_eq!(failure.kind, ItemFailureKind::MocksUnsupported);
    assert_eq!(report.items[0].tool_mocks, None);
    assert_eq!(report.items[1].status, ItemStatus::Completed);
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);

    // A denied call fails the item, and its retryable error is not retried.
    let target = tool_target(true, false);
    let runner = setup(target.clone(), config().max_retries(3).build().unwrap())
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    let result = &report.items[0];
    assert_eq!(
        result.failure.as_ref().unwrap().kind,
        ItemFailureKind::ToolNotMocked
    );
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);
    assert!(result.tool_mocks.is_some());

    // An attempt that made a live call is not retried either.
    let target = tool_target(true, true);
    let config = config()
        .max_retries(3)
        .unmocked_tool_policy(UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    let runner = setup(target.clone(), config).build().unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    let result = &report.items[0];
    assert!(matches!(
        result.failure.as_ref().unwrap().kind,
        ItemFailureKind::Target {
            code: ErrorCode::Backend
        }
    ));
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);
    let live = &result.tool_mocks.as_ref().unwrap().live_calls;
    assert_eq!(live, &[ToolName::from_static("refund")]);

    // A target that runs tools without mocks may have run them live: never retried.
    let target = tool_target(false, true);
    let live_config = self::config()
        .max_retries(3)
        .unmocked_tool_policy(UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    let runner = setup(target.clone(), live_config).build().unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    assert_eq!(report.items[0].status, ItemStatus::Failed);
    assert_eq!(target.calls.load(Ordering::SeqCst), 1);

    // A target that serves mocks and made no live call is retried as usual.
    let target = tool_target(true, true);
    let runner = setup(
        target.clone(),
        self::config().max_retries(2).build().unwrap(),
    )
    .build()
    .unwrap();
    let mock = ToolMock::new(
        ToolName::from_static("refund"),
        MockMatcher::Any,
        MockResult::Output {
            output: json!({"ok": true}),
        },
    );
    let mocked = NewItem::new(json!("x")).with_tool_mocks(vec![mock]);
    let report = run(&runner, vec![item_with("dsi_1", mocked)]).await;
    let result = &report.items[0];
    assert_eq!(result.status, ItemStatus::Failed);
    assert_eq!(target.calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        result.tool_mocks.as_ref().unwrap().live_calls,
        Vec::<ToolName>::new()
    );
}

fn reason(result: &ScoreResult) -> Option<&str> {
    match result {
        ScoreResult::NotScorable(not_scorable) => Some(&not_scorable.reason),
        _ => None,
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_and_impersonated_scorers_are_not_scorable() {
    let runner = setup(echo(), config().build().unwrap())
        .scorers(vec![
            TestScorer::shared("exact", ScorerMode::MatchesExpected),
            TestScorer::shared("impostor", ScorerMode::Impersonates),
        ])
        .build()
        .unwrap();
    let names = vec![
        ScorerName::from_static("impostor"),
        ScorerName::from_static("typo"),
    ];
    let narrowed = NewItem::new(json!("x")).with_scorers(names);
    let report = run(&runner, vec![item("dsi_1"), item_with("dsi_2", narrowed)]).await;

    // With every scorer: the impostor's score is refused, `exact` keeps its own.
    let scores = &report.items[0].scores;
    assert_eq!(scores.len(), 2);
    assert_eq!(scores[0].scorer(), Some(&ScorerName::from_static("exact")));
    assert!(scores[0].score().is_some());
    assert_eq!(
        scores[1].scorer(),
        Some(&ScorerName::from_static("impostor"))
    );
    assert_eq!(
        reason(&scores[1]),
        Some("the scorer returned a result under another name")
    );

    // An item naming a scorer the experiment lacks says so.
    let scores = &report.items[1].scores;
    assert_eq!(scores.len(), 2);
    assert_eq!(scores[1].scorer(), Some(&ScorerName::from_static("typo")));
    assert_eq!(reason(&scores[1]), Some("scorer not in experiment"));

    // `exact` counted once, from the first item only.
    let exact = &report.experiment.summary.scores[&ScorerName::from_static("exact")];
    assert_eq!(exact.count, 1);
    let impostor = &report.experiment.summary.scores[&ScorerName::from_static("impostor")];
    assert_eq!((impostor.count, impostor.not_scorable), (0, 2));
}

#[tokio::test(start_paused = true)]
async fn foreign_not_scorable_and_unknown_results_are_not_scorable() {
    let runner = setup(echo(), config().build().unwrap())
        .scorers(vec![
            TestScorer::shared("nosy", ScorerMode::ImpersonatesNotScorable),
            TestScorer::shared("future", ScorerMode::Unknown),
        ])
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    let scores = &report.items[0].scores;
    assert_eq!(scores.len(), 2);
    assert_eq!(scores[0].scorer(), Some(&ScorerName::from_static("nosy")));
    assert_eq!(
        reason(&scores[0]),
        Some("the scorer returned a result under another name")
    );
    assert_eq!(scores[1].scorer(), Some(&ScorerName::from_static("future")));
    assert_eq!(
        reason(&scores[1]),
        Some("the scorer returned a result of an unknown type")
    );
    assert!(
        !report
            .experiment
            .summary
            .scores
            .contains_key(&ScorerName::from_static("exact"))
    );
}

#[tokio::test(start_paused = true)]
async fn scores_only_drops_outputs_and_score_reasons() {
    let config = config()
        .persistence(Persistence::ScoresOnly)
        .build()
        .unwrap();
    let recorder = Arc::new(Recorder::default());
    let runner = setup(echo(), config)
        .scorers(vec![
            TestScorer::shared("explains", ScorerMode::Explains),
            TestScorer::shared("broken", ScorerMode::Fails),
        ])
        .observer(recorder.clone())
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1")]).await;
    let result = &report.items[0];
    assert_eq!(result.output, None);
    let expected = vec![
        ScoreResult::Scored(
            ScorerInfo::new(
                ScorerName::from_static("explains"),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Code,
                "test",
            )
            .score(ScoreValue::ONE)
            .with_label("good"),
        ),
        ScoreResult::not_scorable(ScorerName::from_static("broken"), "redacted"),
    ];
    assert_eq!(result.scores, expected);
    // Observers get the redacted result too.
    let events = recorder.0.lock().unwrap().clone();
    let completed = events
        .iter()
        .find_map(|event| match event {
            ExperimentEvent::ItemCompleted { result } => Some(result.clone()),
            _ => None,
        })
        .unwrap();
    assert_eq!(completed.scores, expected);
}

/// Panics after the item `dsi_3`.
struct PanickingHook;

#[async_trait]
impl ExperimentHooks for PanickingHook {
    async fn after_each(&self, item: &DatasetItem, _: &ItemResult) -> Result<()> {
        assert_ne!(item.id.as_str(), "dsi_3", "hook bug");
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn panics_in_targets_scorers_and_hooks_are_failures() {
    let panicking = target(|item, _| async move {
        assert_ne!(item.id.as_str(), "dsi_1", "target bug");
        Ok(output(item.id.as_str()))
    });
    let runner = setup(panicking, config().build().unwrap())
        .scorers(vec![
            TestScorer::shared("exact", ScorerMode::MatchesExpected),
            TestScorer::shared("buggy", ScorerMode::Panics),
        ])
        .hooks(Arc::new(PanickingHook))
        .build()
        .unwrap();
    let report = run(&runner, vec![item("dsi_1"), item("dsi_2"), item("dsi_3")]).await;
    let [first, second, third] = report.items.as_slice() else {
        panic!("three results: {:?}", report.items);
    };
    // A panicking target fails the item with `internal`, and is not retried.
    assert_eq!(
        first.failure.as_ref().unwrap().kind,
        ItemFailureKind::Target {
            code: ErrorCode::Internal
        }
    );
    assert_eq!(first.attempts, 1);
    let message = &first.failure.as_ref().unwrap().message;
    assert!(message.contains("target bug"), "{message}");
    // A panicking scorer is `not_scorable`.
    assert_eq!(second.status, ItemStatus::Completed);
    assert!(matches!(second.scores[1], ScoreResult::NotScorable(_)));
    // A panicking hook is a failing hook.
    assert_eq!(third.failure.as_ref().unwrap().kind, ItemFailureKind::Hook);
    assert_eq!(report.experiment.status, ExperimentStatus::Completed);
}

#[tokio::test(start_paused = true)]
async fn cancelling_while_scoring_cancels_the_item() {
    let cancel = CancellationToken::new();
    let ran = target(|item, _| async move {
        let usage = Usage {
            input_tokens: 3,
            ..Usage::default()
        };
        Ok(output(item.id.as_str())
            .with_run(RunId::try_from("run_1").unwrap(), None)
            .with_usage(usage))
    });
    let runner = setup(ran, config().build().unwrap())
        .scorers(vec![TestScorer::shared("slow", ScorerMode::Sleeps)])
        .build()
        .unwrap();
    let run = tokio::spawn({
        let cancel = cancel.clone();
        async move { runner.run_items(vec![item("dsi_1")], cancel).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    cancel.cancel();
    let report = run.await.unwrap().unwrap();
    let result = &report.items[0];
    assert_eq!(result.status, ItemStatus::Cancelled);
    assert_eq!(report.experiment.status, ExperimentStatus::Cancelled);
    // The target finished: its run and usage stay linked to the item.
    assert_eq!(result.run_id, Some(RunId::try_from("run_1").unwrap()));
    assert_eq!(result.usage.input_tokens, 3);
    assert_eq!(report.experiment.summary.usage.input_tokens, 3);
}

#[test]
fn running_outside_a_runtime_is_an_internal_error() {
    let runner = setup(echo(), config().build().unwrap()).build().unwrap();
    let run = runner.run_items(vec![item("dsi_1")], CancellationToken::new());
    let err = futures_util::FutureExt::now_or_never(run)
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Internal);
}

/// Records events, and sleeps on none.
#[derive(Default)]
struct Recorder(StdMutex<Vec<ExperimentEvent>>);

impl ExperimentObserver for Recorder {
    fn on_event(&self, event: &ExperimentEvent) {
        self.0.lock().unwrap().push(event.clone());
    }
}

#[tokio::test(start_paused = true)]
async fn observers_get_the_lifecycle_in_order() {
    let recorder = Arc::new(Recorder::default());
    let runner = setup(echo(), config().build().unwrap())
        .observer(recorder.clone())
        .build()
        .unwrap();
    run(&runner, vec![item("dsi_1"), item("dsi_2")]).await;
    let events = recorder.0.lock().unwrap().clone();
    assert_eq!(events.len(), 6);
    assert!(matches!(
        events[0],
        ExperimentEvent::ExperimentStarted { .. }
    ));
    let started = events
        .iter()
        .filter(|e| matches!(e, ExperimentEvent::ItemStarted { attempt: 1, .. }))
        .count();
    let completed = events
        .iter()
        .filter(|e| matches!(e, ExperimentEvent::ItemCompleted { .. }))
        .count();
    assert_eq!((started, completed), (2, 2));
    let ExperimentEvent::ExperimentFinished { experiment } = &events[5] else {
        panic!("not finished: {:?}", events[5]);
    };
    assert_eq!(experiment.status, ExperimentStatus::Completed);
}

#[tokio::test]
async fn a_full_observer_queue_drops_the_oldest_events_and_says_how_many() {
    let recorder = Arc::new(Recorder::default());
    let events = Events::start(Some(recorder.clone()));
    // On this single-threaded runtime the delivery task runs only once this test awaits.
    let extra = 10;
    let started = |attempt| ExperimentEvent::ItemStarted {
        item_id: DatasetItemId::try_from("dsi_1").unwrap(),
        attempt,
    };
    let total = u32::try_from(OBSERVER_BUFFER).unwrap() + extra;
    for attempt in 0..total {
        events.send(started(attempt));
    }
    events.finish().await;
    let seen = recorder.0.lock().unwrap().clone();
    assert_eq!(seen.len(), OBSERVER_BUFFER + 1);
    assert_eq!(
        seen[0],
        ExperimentEvent::Dropped {
            count: u64::from(extra)
        }
    );
    // The oldest were dropped: the first one left is the one after them.
    assert_eq!(seen[1], started(extra));
    assert_eq!(seen.last(), Some(&started(total - 1)));
}

#[tokio::test]
async fn invalid_runs_are_refused() {
    let builder = || ExperimentRunner::builder(echo());
    let no_name = builder()
        .dataset(dataset(), DatasetVersion::FIRST)
        .scorers(vec![TestScorer::shared(
            "exact",
            ScorerMode::MatchesExpected,
        )]);
    assert_eq!(no_name.build().unwrap_err().code(), ErrorCode::InvalidInput);
    let no_dataset = builder().name("x").scorers(vec![TestScorer::shared(
        "exact",
        ScorerMode::MatchesExpected,
    )]);
    assert_eq!(
        no_dataset.build().unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    let no_scorers = builder()
        .name("x")
        .dataset(dataset(), DatasetVersion::FIRST);
    assert_eq!(
        no_scorers.build().unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    let twice = setup(echo(), config().build().unwrap()).scorers(vec![
        TestScorer::shared("exact", ScorerMode::MatchesExpected),
        TestScorer::shared("exact", ScorerMode::Fails),
    ]);
    assert_eq!(twice.build().unwrap_err().code(), ErrorCode::InvalidInput);

    let runner = setup(echo(), config().build().unwrap()).build().unwrap();
    let other = DatasetItem::from_new(
        NewItem::new(json!("x")),
        DatasetItemId::try_from("dsi_1").unwrap(),
        DatasetId::try_from("ds_2").unwrap(),
        DatasetVersion::FIRST,
        Timestamp(0),
    )
    .unwrap();
    let later = DatasetItem::from_new(
        NewItem::new(json!("x")),
        DatasetItemId::try_from("dsi_1").unwrap(),
        dataset(),
        DatasetVersion::FIRST.next().unwrap(),
        Timestamp(0),
    )
    .unwrap();
    for items in [
        vec![other],
        vec![later],
        vec![item("dsi_1"), item("dsi_1")],
        vec![item("dsi_1"); MAX_RUN_ITEMS + 1],
    ] {
        let err = runner
            .run_items(items, CancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
    }
}

mod store;
