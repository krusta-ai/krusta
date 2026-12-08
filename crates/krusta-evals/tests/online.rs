//! The online scoring worker: scores handed-over runs off their path and writes them.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{MAX_TEXT_CHARS, ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget};
use krusta_core::id::{AgentId, DatasetItemId, ExperimentId, ScoreId, ScorerName, TenantId};
use krusta_core::memory::MemoryScoreStore;
use krusta_core::message::Message;
use krusta_core::online::{Handoff, OnlineRun, OnlineScorer, OnlineScoring};
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::Run;
use krusta_core::score::{
    NotScorable, ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo,
    ScorerKind,
};
use krusta_core::trace::{SampleRatio, SpanId, TraceId};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use krusta_evals::online::{OnlineStats, OnlineWorker};
use tokio::sync::Notify;

/// What a test scorer does.
enum Behaviour {
    /// Scores 1 when the answer is "good", 0 otherwise.
    Grade,
    NotScorable,
    Fail,
    Hang,
    Panic,
    /// Scores 1 under another scorer's name.
    Impostor,
    /// Scores 1 with a reason longer than a record takes.
    Verbose,
    /// Counts its start, waits for the notify, then scores 1.
    Gate(Arc<Notify>, Arc<AtomicUsize>),
}

struct Test(ScorerInfo, Behaviour);

#[async_trait]
impl Scorer for Test {
    fn info(&self) -> &ScorerInfo {
        &self.0
    }
    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        match &self.1 {
            Behaviour::Grade => {
                let value = if input.output_text() == "good" {
                    ScoreValue::ONE
                } else {
                    ScoreValue::ZERO
                };
                Ok(self.0.score(value).into())
            }
            Behaviour::NotScorable => Ok(ScoreResult::NotScorable(NotScorable::new(
                self.0.name.clone(),
                "no answer",
            ))),
            Behaviour::Fail => Err(Error::model("judge down")),
            Behaviour::Hang => std::future::pending().await,
            #[expect(clippy::panic, reason = "a scorer with a bug")]
            Behaviour::Panic => panic!("scorer bug"),
            Behaviour::Verbose => {
                let score = self
                    .0
                    .score(ScoreValue::ONE)
                    .with_reason("x".repeat(MAX_TEXT_CHARS + 1));
                Ok(score.into())
            }
            Behaviour::Impostor => {
                let other = ScorerInfo::new(
                    ScorerName::try_from("grade").unwrap(),
                    ScoreDirection::HigherIsBetter,
                    ScorerKind::Code,
                    "someone else",
                );
                Ok(other.score(ScoreValue::ONE).into())
            }
            Behaviour::Gate(gate, started) => {
                started.fetch_add(1, Ordering::SeqCst);
                gate.notified().await;
                Ok(self.0.score(ScoreValue::ONE).into())
            }
        }
    }
}

fn scorer(name: &str, behaviour: Behaviour) -> OnlineScorer {
    let info = ScorerInfo::new(
        ScorerName::try_from(name).unwrap(),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
        "test",
    );
    OnlineScorer::new(
        Arc::new(Test(info, behaviour)),
        SampleRatio::try_from(1.0).unwrap(),
    )
}

fn tenant() -> TenantId {
    TenantId::try_from("acme").unwrap()
}

fn run(traced: bool) -> Run {
    let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    run.tenant_id = tenant();
    if traced {
        run.trace_id = Some(TraceId::try_from("0af7651916cd43dd8448eb211c80319c").unwrap());
        run.root_span_id = Some(SpanId::try_from("00f067aa0ba902b7").unwrap());
    }
    run
}

fn online(run: Run, answer: &str, scorers: Vec<OnlineScorer>) -> OnlineRun {
    let messages = vec![Message::user("q"), Message::assistant(answer)];
    OnlineRun::new(run, messages, Vec::new(), scorers).unwrap()
}

async fn stored(store: &MemoryScoreStore) -> Vec<ScoreRecord> {
    store
        .list_scores(&tenant(), &ScoreFilter::default(), &PageRequest::default())
        .await
        .unwrap()
        .items
}

/// Waits until `done` holds for the worker's stats (the worker runs on its own task).
async fn settled(worker: &OnlineWorker, done: impl Fn(&OnlineStats) -> bool) -> OnlineStats {
    for _ in 0..1000 {
        let stats = worker.stats();
        if done(&stats) {
            return stats;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let stats = worker.stats();
    assert!(done(&stats), "the worker did not settle: {stats:?}");
    stats
}

#[tokio::test(start_paused = true)]
async fn graded_runs_are_written_to_their_root_span_or_run() {
    let store = Arc::new(MemoryScoreStore::new());
    let worker = OnlineWorker::builder(Arc::clone(&store) as Arc<dyn ScoreStore>)
        .build()
        .unwrap();
    let traced = run(true);
    let untraced = run(false);
    let grade = || vec![scorer("grade", Behaviour::Grade)];
    assert_eq!(
        worker.submit(online(traced.clone(), "good", grade())),
        Handoff::Accepted
    );
    assert_eq!(
        worker.submit(online(untraced.clone(), "bad", grade())),
        Handoff::Accepted
    );
    settled(&worker, |s| s.scored == 2).await;

    let mut records = stored(&store).await;
    records.sort_by_key(|r| r.score.value.get().to_bits());
    assert_eq!(records.len(), 2, "{records:?}");
    let (bad, good) = (&records[0], &records[1]);
    assert_eq!(good.source, ScoreSource::Online);
    assert_eq!(good.tenant_id, tenant());
    assert_eq!(
        good.target,
        ScoreTarget::Trace {
            trace_id: traced.trace_id.clone().unwrap(),
            span_id: traced.root_span_id.clone(),
            run_id: Some(traced.id.clone()),
        }
    );
    assert_eq!(good.score.value, ScoreValue::ONE);
    assert_eq!(
        bad.target,
        ScoreTarget::Run {
            run_id: untraced.id.clone()
        }
    );

    // Scoring the same run again replaces its score.
    assert_eq!(
        worker.submit(online(traced, "bad", grade())),
        Handoff::Accepted
    );
    settled(&worker, |s| s.scored == 3).await;
    assert_eq!(stored(&store).await.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn failures_are_counted_and_write_nothing() {
    let store = Arc::new(MemoryScoreStore::new());
    let worker = OnlineWorker::builder(Arc::clone(&store) as Arc<dyn ScoreStore>)
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let scorers = vec![
        scorer("skip", Behaviour::NotScorable),
        scorer("fail", Behaviour::Fail),
        scorer("hang", Behaviour::Hang),
        scorer("panic", Behaviour::Panic),
        scorer("impostor", Behaviour::Impostor),
        scorer("verbose", Behaviour::Verbose),
        scorer("grade", Behaviour::Grade),
    ];
    assert_eq!(
        worker.submit(online(run(true), "bad", scorers)),
        Handoff::Accepted
    );
    let stats = settled(&worker, |s| s.timed_out == 1 && s.failed == 4).await;
    assert_eq!(
        (
            stats.accepted,
            stats.scored,
            stats.not_scorable,
            stats.store_errors
        ),
        (1, 1, 1, 0)
    );
    // The impostor's 1 did not replace the real `grade` score of 0.
    let records = stored(&store).await;
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].score.value, ScoreValue::ZERO);
}

// The yields below let the worker's task run: this needs the current-thread runtime.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn scorers_run_within_the_limit_and_a_full_queue_drops_runs() {
    let store = Arc::new(MemoryScoreStore::new());
    let worker = OnlineWorker::builder(Arc::clone(&store) as Arc<dyn ScoreStore>)
        .capacity(1)
        .concurrency(1)
        .build()
        .unwrap();
    let gate = Arc::new(Notify::new());
    let started = Arc::new(AtomicUsize::new(0));
    let gated = || {
        vec![scorer(
            "gated",
            Behaviour::Gate(Arc::clone(&gate), Arc::clone(&started)),
        )]
    };
    // The first run takes the only permit; the second waits in the queue.
    assert_eq!(
        worker.submit(online(run(false), "a", gated())),
        Handoff::Accepted
    );
    while started.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        worker.submit(online(run(false), "a", gated())),
        Handoff::Accepted
    );
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(started.load(Ordering::SeqCst), 1, "one scorer at a time");
    // The task holds the second run while it waits for a permit, so one more fits in
    // the queue; the next one does not.
    let answers: Vec<Handoff> = (0..2)
        .map(|_| worker.submit(online(run(false), "a", gated())))
        .collect();
    assert_eq!(answers, [Handoff::Accepted, Handoff::Full]);
    assert_eq!(worker.stats().dropped, 1);

    // Released one at a time, every accepted run is scored.
    for _ in 0..3 {
        gate.notify_one();
        let before = worker.stats().scored;
        settled(&worker, |s| s.scored > before).await;
    }
    assert_eq!(worker.stats().scored, 3);
}

#[tokio::test(start_paused = true)]
async fn the_queue_drains_after_the_worker_is_dropped_and_writes_time_out() {
    let store = Arc::new(MemoryScoreStore::new());
    let worker = OnlineWorker::builder(Arc::clone(&store) as Arc<dyn ScoreStore>)
        .build()
        .unwrap();
    for _ in 0..3 {
        let grade = vec![scorer("grade", Behaviour::Grade)];
        assert_eq!(
            worker.submit(online(run(false), "good", grade)),
            Handoff::Accepted
        );
    }
    drop(worker);
    for _ in 0..1000 {
        if stored(&store).await.len() == 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(stored(&store).await.len(), 3);

    // A store that never answers holds the permit only until the timeout.
    let worker = OnlineWorker::builder(Arc::new(Stuck))
        .concurrency(1)
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    for _ in 0..2 {
        let grade = vec![scorer("grade", Behaviour::Grade)];
        assert_eq!(
            worker.submit(online(run(false), "good", grade)),
            Handoff::Accepted
        );
    }
    let stats = settled(&worker, |s| s.store_errors == 2).await;
    assert_eq!(stats.scored, 0);
}

/// A score store whose writes never finish.
struct Stuck;

#[async_trait]
impl ScoreStore for Stuck {
    async fn put_scores(&self, _: &TenantId, _: &[ScoreRecord]) -> Result<()> {
        std::future::pending().await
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

#[tokio::test]
async fn zero_settings_are_refused() {
    let store: Arc<dyn ScoreStore> = Arc::new(MemoryScoreStore::new());
    for builder in [
        OnlineWorker::builder(Arc::clone(&store)).capacity(0),
        OnlineWorker::builder(Arc::clone(&store)).concurrency(0),
        OnlineWorker::builder(Arc::clone(&store)).timeout(Duration::ZERO),
    ] {
        assert_eq!(builder.build().unwrap_err().code(), ErrorCode::InvalidInput);
    }
}

#[test]
fn a_worker_needs_a_runtime() {
    let store: Arc<dyn ScoreStore> = Arc::new(MemoryScoreStore::new());
    let err = OnlineWorker::builder(store).build().unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}
