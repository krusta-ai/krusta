//! Online scoring (RFC 0017): the agent hands each completed run that one of its
//! `OnlineScorer`s selects to the worker, with its messages and spans, and never waits.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use futures_util::StreamExt;
use krusta_agent::{Agent, AgentBuilder, GenerateOptions, StopReason};
use krusta_core::connector::{SampledExporter, TraceExporter};
use krusta_core::event::RunEvent;
use krusta_core::experiment::ExperimentRef;
use krusta_core::id::{DatasetItemId, ExperimentId, RunId, ScorerName, ThreadId, UserId};
use krusta_core::message::{Message, Role};
use krusta_core::online::{
    EligibilityFilter, FilterField, Handoff, OnlineRun, OnlineScorer, OnlineScoring,
};
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::score::{
    ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind,
};
use krusta_core::tool::ToolApprovalResponse;
use krusta_core::trace::{SampleRatio, Sampler, SpanRecord};
use krusta_core::{ErrorCode, Result, async_trait};
use serde_json::json;
use support::{Echo, ScriptedModel, calls, text};

/// Keeps the runs handed over, or answers `Full` without keeping them.
#[derive(Debug, Default)]
struct Worker {
    runs: Mutex<Vec<OnlineRun>>,
    full: bool,
    /// Every call of `submit`, taken or not.
    calls: AtomicUsize,
}

impl Worker {
    fn full() -> Arc<Self> {
        Arc::new(Self {
            full: true,
            ..Self::default()
        })
    }

    fn runs(&self) -> Vec<OnlineRun> {
        self.runs.lock().unwrap().clone()
    }
}

impl OnlineScoring for Worker {
    fn submit(&self, run: OnlineRun) -> Handoff {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.full {
            return Handoff::Full;
        }
        self.runs.lock().unwrap().push(run);
        Handoff::Accepted
    }
}

/// Keeps every exported batch.
#[derive(Default)]
struct Recorder(Mutex<Vec<Vec<SpanRecord>>>);

#[async_trait]
impl TraceExporter for Recorder {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        self.0.lock().unwrap().push(spans.to_vec());
        Ok(())
    }
}

struct Always(ScorerInfo);

#[async_trait]
impl Scorer for Always {
    fn info(&self) -> &ScorerInfo {
        &self.0
    }
    async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
        Ok(self.0.score(ScoreValue::ONE).into())
    }
}

fn scorer(name: &str, sample: f64) -> OnlineScorer {
    let info = ScorerInfo::new(
        ScorerName::try_from(name).unwrap(),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
        "always 1",
    );
    OnlineScorer::new(
        Arc::new(Always(info)),
        SampleRatio::try_from(sample).unwrap(),
    )
}

fn names(run: &OnlineRun) -> Vec<&str> {
    run.scorers().iter().map(|s| s.name().as_str()).collect()
}

fn builder(model: Arc<ScriptedModel>, worker: &Arc<Worker>) -> AgentBuilder {
    Agent::builder("support")
        .model_arc(model)
        .online_scoring(Arc::clone(worker) as Arc<dyn OnlineScoring>)
}

#[tokio::test]
async fn a_completed_run_is_handed_over_with_its_messages_and_spans() {
    let worker = Arc::new(Worker::default());
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text("Hello!")]);
    let filter = EligibilityFilter::Exists {
        field: FilterField::try_from("user_id").unwrap(),
    };
    let agent = builder(model, &worker)
        .traces(Arc::clone(&recorder) as Arc<dyn TraceExporter>)
        .online_scorer(scorer("all", 1.0))
        .online_scorer(scorer("none", 0.0))
        .online_scorer(scorer("users", 1.0).with_filter(filter).unwrap())
        .build()
        .unwrap();
    assert_eq!(agent.online_scorers().len(), 3);

    let context = RequestContext::for_user(UserId::try_from("ana").unwrap());
    let output = agent
        .generate("Hi", GenerateOptions::default().with_context(context))
        .await
        .unwrap();

    let runs = worker.runs();
    assert_eq!(runs.len(), 1);
    let run = &runs[0];
    assert_eq!(names(run), ["all", "users"], "sampled and matching only");
    assert_eq!(run.run().id, output.run.id);
    assert_eq!(run.run().trace_id, output.trace_id);
    let roles: Vec<Role> = run.messages().iter().map(|m| m.role).collect();
    assert_eq!(
        roles,
        [Role::User, Role::Assistant],
        "input, then the answer"
    );
    let exported = recorder.0.lock().unwrap().clone();
    assert_eq!(run.spans(), exported[0].as_slice(), "the batch as exported");
}

#[tokio::test]
async fn runs_that_are_not_selected_or_not_kept_are_not_handed_over() {
    // Not in the sample, or not matching the filter.
    let worker = Arc::new(Worker::default());
    let filter = EligibilityFilter::Exists {
        field: FilterField::try_from("user_id").unwrap(),
    };
    let agent = builder(ScriptedModel::new([text("a")]), &worker)
        .online_scorer(scorer("none", 0.0))
        .online_scorer(scorer("users", 1.0).with_filter(filter).unwrap())
        .build()
        .unwrap();
    agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert!(worker.runs().is_empty());

    // The trace exporter drops the trace.
    let dropped = SampledExporter::new(Arc::new(Recorder::default()), Sampler::AlwaysOff);
    let agent = builder(ScriptedModel::new([text("a")]), &worker)
        .traces(Arc::new(dropped))
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert!(worker.runs().is_empty());

    // A failed run.
    let agent = builder(ScriptedModel::new([]), &worker)
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    assert!(
        agent
            .generate("Hi", GenerateOptions::default())
            .await
            .is_err()
    );
    assert!(worker.runs().is_empty());
}

#[tokio::test]
async fn experiment_runs_are_never_scored_online() {
    let worker = Arc::new(Worker::default());
    let agent = builder(ScriptedModel::new([text("a"), text("b")]), &worker)
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    let experiment = ExperimentRef::new(
        ExperimentId::try_from("exp_1").unwrap(),
        DatasetItemId::try_from("dsi_1").unwrap(),
    );
    let input =
        RunInput::new(RunId::generate(), vec![Message::user("Hi")]).with_experiment(experiment);
    let events: Vec<_> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(
            events.last(),
            Some(RunEvent::RunFinished {
                status: RunStatus::Completed,
                ..
            })
        ),
        "{events:?}"
    );
    assert!(worker.runs().is_empty());

    // The same agent scores a production run through the runner (the stream path).
    let input = RunInput::new(RunId::generate(), vec![Message::user("Hi")]);
    let _: Vec<_> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(worker.runs().len(), 1);
}

#[tokio::test]
async fn a_suspended_run_is_scored_once_it_completes() {
    let worker = Arc::new(Worker::default());
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({"order": "A1"}))]),
        text("Refunded."),
    ]);
    let agent = builder(model, &worker)
        .tool_arc(Echo::new("refund") as _)
        .require_approval("refund")
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    let output = agent
        .generate("Refund A1", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Suspended);
    assert!(
        worker.runs().is_empty(),
        "a suspended run has no answer yet"
    );

    agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();
    let runs = worker.runs();
    assert_eq!(runs.len(), 1);
    // The input, then every message the run added, across both segments.
    let roles: Vec<Role> = runs[0].messages().iter().map(|m| m.role).collect();
    assert_eq!(
        roles,
        [Role::User, Role::Assistant, Role::Tool, Role::Assistant]
    );
}

#[derive(Debug, PartialEq, serde::Deserialize, schemars::JsonSchema)]
struct Answer {
    ok: bool,
}

#[tokio::test]
async fn structured_runs_are_scored_and_a_full_worker_never_fails_a_run() {
    let worker = Arc::new(Worker::default());
    let agent = builder(ScriptedModel::new([text(r#"{"ok": true}"#)]), &worker)
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    let result = agent
        .generate_as::<Answer>("Ok?", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(result.value, Answer { ok: true });
    let runs = worker.runs();
    assert_eq!(runs.len(), 1);
    assert!(runs[0].spans().is_empty(), "no tracing, no spans");

    let full = Worker::full();
    let agent = builder(ScriptedModel::new([text("a")]), &full)
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    let output = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.text, "a");
    assert_eq!(
        full.calls.load(Ordering::Relaxed),
        1,
        "handed over, and dropped"
    );
}

#[tokio::test]
async fn streamed_runs_and_runs_that_reach_max_steps_are_scored() {
    let worker = Arc::new(Worker::default());
    let model = ScriptedModel::new([
        text("streamed"),
        text(r#"{"ok": true}"#),
        calls(&[("c1", "lookup", json!({}))]),
    ]);
    let agent = builder(model, &worker)
        .tool_arc(Echo::new("lookup") as _)
        .online_scorer(scorer("all", 1.0))
        .build()
        .unwrap();
    let _: Vec<_> = agent
        .stream("Hi", GenerateOptions::default())
        .collect()
        .await;
    let _: Vec<_> = agent
        .stream_as::<Answer>("Ok?", GenerateOptions::default())
        .collect()
        .await;
    let output = agent
        .generate(
            "Look up",
            GenerateOptions::default().with_max_steps(NonZeroU32::MIN),
        )
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::MaxSteps);
    assert_eq!(worker.runs().len(), 3);
}

#[tokio::test]
async fn filters_read_the_runs_thread() {
    let worker = Arc::new(Worker::default());
    let filter = EligibilityFilter::Eq {
        field: FilterField::try_from("thread_id").unwrap(),
        value: json!("t1"),
    };
    let agent = builder(ScriptedModel::new([text("a"), text("b")]), &worker)
        .online_scorer(scorer("t1", 1.0).with_filter(filter).unwrap())
        .build()
        .unwrap();
    for thread in ["t1", "t2"] {
        let options = GenerateOptions::default().with_thread(ThreadId::try_from(thread).unwrap());
        agent.generate("Hi", options).await.unwrap();
    }
    let runs = worker.runs();
    assert_eq!(runs.len(), 1);
    assert_eq!(
        runs[0].run().thread_id.as_ref().map(ThreadId::as_str),
        Some("t1")
    );
}

#[test]
fn online_scorers_are_checked_when_built() {
    let model = || ScriptedModel::new([]);
    let err = Agent::builder("support")
        .model_arc(model())
        .online_scorer(scorer("a", 1.0))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "no worker");

    let worker = Arc::new(Worker::default());
    let err = builder(model(), &worker)
        .online_scorer(scorer("a", 1.0))
        .online_scorer(scorer("a", 0.5))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert!(err.message().contains("agent `support`"), "{err}");

    let mut many = builder(model(), &worker);
    for i in 0..=100 {
        many = many.online_scorer(scorer(&format!("s{i}"), 1.0));
    }
    assert_eq!(many.build().unwrap_err().code(), ErrorCode::InvalidInput);

    // A worker without scorers does nothing.
    let agent = builder(model(), &worker).build().unwrap();
    assert!(agent.online_scorers().is_empty());
}
