use std::sync::Mutex;
use std::time::Duration;

use futures_util::stream::{self, BoxStream};
use krusta_core::ErrorCode;
use krusta_core::cancel::CancellationToken;
use krusta_core::connector::RunStore;
use krusta_core::dataset::{DatasetVersion, NewItem};
use krusta_core::experiment::{
    ExperimentConfig, ExperimentStatus, ItemFailureKind, ItemResult, ItemStatus,
};
use krusta_core::id::{AgentId, DatasetId, RunId, ScorerName, ToolCallId};
use krusta_core::memory::MemoryStore;
use krusta_core::score::{
    ScoreDirection, ScoreResult, ScoreTurn, ScoreValue, ScorerInfo, ScorerKind,
};
use krusta_core::time::Timestamp;
use krusta_core::tool::ToolSpec;
use krusta_core::trace::{SpanId, TraceId};
use serde_json::json;

use super::*;
use crate::experiment::{ExperimentReport, ExperimentRunner};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<AgentTarget>();
    assert_send_sync::<ScorerTarget>();
};

/// What a [`Scripted`] agent does besides its script.
#[derive(Clone, Copy, PartialEq, Eq)]
enum After {
    /// Nothing: the stream ends after the script.
    Nothing,
    /// The stream never ends, and never sends another event.
    Hang,
    /// Events that never stop, always ready.
    Flood,
    /// `start` refuses the run.
    Refuse,
}

/// An agent that plays back a script of events, or never ends.
struct Scripted {
    id: AgentId,
    script: Vec<RunEvent>,
    after: After,
    mocks: bool,
    /// Whether each start got mocks, and its run id.
    starts: Mutex<Vec<(bool, RunId)>>,
}

impl Scripted {
    fn new(script: Vec<RunEvent>) -> Self {
        Self {
            id: AgentId::try_from("support").unwrap(),
            script,
            after: After::Nothing,
            mocks: false,
            starts: Mutex::default(),
        }
    }
}

#[async_trait]
impl AgentRunner for Scripted {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    fn supports_tool_mocks(&self) -> bool {
        self.mocks
    }

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        assert!(input.experiment.is_some());
        self.starts
            .lock()
            .unwrap()
            .push((input.tool_mocks.is_some(), input.run_id.clone()));
        if self.after == After::Refuse {
            return Err(Error::invalid_input("no such model"));
        }
        let events = stream::iter(self.script.clone());
        Ok(match self.after {
            After::Hang => events.chain(stream::pending()).boxed(),
            After::Flood => events.chain(stream::repeat(RunEvent::RunStarted)).boxed(),
            After::Nothing | After::Refuse => events.boxed(),
        })
    }
}

fn trace() -> (TraceId, SpanId) {
    (
        TraceId::try_from("0af7651916cd43dd8448eb211c80319c").unwrap(),
        SpanId::try_from("b7ad6b7169203331").unwrap(),
    )
}

fn usage(input_tokens: u64) -> Usage {
    Usage {
        input_tokens,
        ..Usage::default()
    }
}

fn tool_message() -> Message {
    Message::new(
        Role::Tool,
        vec![krusta_core::message::ContentPart::text("42")],
    )
}

/// A run that calls a tool, then answers in two messages.
fn answering() -> Vec<RunEvent> {
    let (trace_id, root_span_id) = trace();
    vec![
        RunEvent::RunStarted,
        RunEvent::TraceStarted {
            trace_id,
            root_span_id,
        },
        RunEvent::Message {
            message: Message::assistant("let me look"),
        },
        RunEvent::Message {
            message: tool_message(),
        },
        RunEvent::Message {
            message: Message::assistant("it is"),
        },
        RunEvent::Message {
            message: Message::assistant("42"),
        },
        RunEvent::Usage { usage: usage(3) },
        RunEvent::Usage { usage: usage(4) },
        RunEvent::RunFinished {
            status: RunStatus::Completed,
            usage: usage(100),
            error: None,
        },
    ]
}

fn item(input: Value) -> DatasetItem {
    DatasetItem::from_new(
        NewItem::new(input),
        krusta_core::id::DatasetItemId::try_from("dsi_1").unwrap(),
        DatasetId::try_from("ds_1").unwrap(),
        DatasetVersion::FIRST,
        Timestamp(0),
    )
    .unwrap()
}

/// Passes every output; the experiment needs a scorer.
struct Pass(ScorerInfo);

#[async_trait]
impl Scorer for Pass {
    fn info(&self) -> &ScorerInfo {
        &self.0
    }

    async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
        Ok(ScoreResult::Scored(self.0.score(ScoreValue::ONE)))
    }
}

fn pass() -> Arc<dyn Scorer> {
    Arc::new(Pass(ScorerInfo::new(
        ScorerName::from_static("pass"),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
        "passes",
    )))
}

async fn run(target: Arc<dyn EvalTarget>, config: ExperimentConfig, input: Value) -> ItemResult {
    let runner = ExperimentRunner::builder(target)
        .name("agent")
        .dataset(DatasetId::try_from("ds_1").unwrap(), DatasetVersion::FIRST)
        .scorers(vec![pass()])
        .config(config)
        .build()
        .unwrap();
    let report: ExperimentReport = runner
        .run_items(vec![item(input)], CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(report.experiment.status, ExperimentStatus::Completed);
    report.items.into_iter().next().unwrap()
}

fn allow_live() -> ExperimentConfig {
    ExperimentConfig::builder()
        .unmocked_tool_policy(krusta_core::dataset::UnmockedToolPolicy::Allow)
        .build()
        .unwrap()
}

async fn stored(runs: &MemoryStore, id: &RunId) -> Run {
    runs.get_run(&krusta_core::id::TenantId::local(), id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn an_agent_item_is_a_stored_run_whose_answer_is_the_output() {
    let runs = Arc::new(MemoryStore::new());
    let agent = Arc::new(Scripted::new(answering()));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let result = run(target, allow_live(), json!("what is 6 x 7?")).await;

    assert_eq!(result.status, ItemStatus::Completed, "{:?}", result.failure);
    let answer: Vec<Message> = serde_json::from_value(result.output.clone().unwrap()).unwrap();
    let texts: Vec<_> = answer.iter().map(Message::text).collect();
    assert_eq!(texts, ["it is", "42"]);
    assert_eq!(result.trace_id, Some(trace().0));
    // Summed from the `usage` events, not the total of `run_finished`.
    assert_eq!(result.usage.input_tokens, 7);

    let run_id = result.run_id.clone().unwrap();
    let stored = stored(&runs, &run_id).await;
    assert_eq!(stored.status(), RunStatus::Completed);
    assert_eq!(stored.trace_id, Some(trace().0));
    assert_eq!(stored.root_span_id, Some(trace().1));
    assert_eq!(stored.usage.input_tokens, 7);
    let experiment = stored.experiment.unwrap();
    assert_eq!(experiment.experiment_id, result.experiment_id);
    assert_eq!(experiment.item_id, result.item_id);
    // An agent that serves no mocks never gets them.
    assert!(!agent.starts.lock().unwrap()[0].0);
}

#[tokio::test]
async fn mocks_go_to_an_agent_that_serves_them() {
    let runs = Arc::new(MemoryStore::new());
    let mut scripted = Scripted::new(answering());
    scripted.mocks = true;
    let agent = Arc::new(scripted);
    let target = Arc::new(AgentTarget::new(agent.clone(), runs));
    let result = run(target, ExperimentConfig::default(), json!("hi")).await;
    assert_eq!(result.status, ItemStatus::Completed);
    assert!(agent.starts.lock().unwrap()[0].0);
    assert!(result.tool_mocks.is_some());
}

#[tokio::test]
async fn a_failed_run_fails_the_item_with_its_error() {
    let runs = Arc::new(MemoryStore::new());
    let failing = vec![RunEvent::RunFinished {
        status: RunStatus::Failed,
        usage: Usage::default(),
        error: Some(Error::model("the model refused").to_body()),
    }];
    let agent = Arc::new(Scripted::new(failing));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let result = run(target, allow_live(), json!("hi")).await;
    let failure = result.failure.unwrap();
    assert_eq!(
        failure.kind,
        ItemFailureKind::Target {
            code: ErrorCode::Model
        }
    );
    let run_id = agent.starts.lock().unwrap()[0].1.clone();
    assert_eq!(stored(&runs, &run_id).await.status(), RunStatus::Failed);
}

#[tokio::test]
async fn a_suspended_run_fails_the_item_as_a_wait() {
    let runs = Arc::new(MemoryStore::new());
    let suspending = vec![RunEvent::Suspended {
        reason: "tool_approval".to_owned(),
        payload: json!({ "calls": [{ "call_id": "call_1", "name": "refund", "arguments": {} }] }),
    }];
    let agent = Arc::new(Scripted::new(suspending));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let result = run(target, allow_live(), json!("hi")).await;
    let failure = result.failure.unwrap();
    assert_eq!(failure.kind, ItemFailureKind::WaitInExperiment);
    assert!(failure.message.contains("refund"), "{}", failure.message);
    let run_id = agent.starts.lock().unwrap()[0].1.clone();
    assert_eq!(stored(&runs, &run_id).await.status(), RunStatus::Failed);

    // A suspension that names no tool says why it waited.
    let paused = vec![RunEvent::Suspended {
        reason: "rate limited".to_owned(),
        payload: Value::Null,
    }];
    let target = Arc::new(AgentTarget::new(Arc::new(Scripted::new(paused)), runs));
    let failure = run(target, allow_live(), json!("hi"))
        .await
        .failure
        .unwrap();
    assert_eq!(failure.kind, ItemFailureKind::WaitInExperiment);
    assert!(
        failure.message.contains("rate limited"),
        "{}",
        failure.message
    );
}

#[tokio::test]
async fn an_attempt_that_called_a_real_tool_is_not_retried() {
    let runs = Arc::new(MemoryStore::new());
    let script = vec![
        RunEvent::ToolCall {
            call_id: ToolCallId::try_from("call_1").unwrap(),
            name: krusta_core::id::ToolName::from_static("refund"),
            arguments: json!({}),
        },
        RunEvent::RunFinished {
            status: RunStatus::Failed,
            usage: Usage::default(),
            error: Some(Error::rate_limited("slow down").to_body()),
        },
    ];
    let agent = Arc::new(Scripted::new(script));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs));
    let config = ExperimentConfig::builder()
        .max_retries(3)
        .unmocked_tool_policy(krusta_core::dataset::UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    let result = run(target, config, json!("hi")).await;
    assert_eq!(
        result.failure.unwrap().kind,
        ItemFailureKind::Target {
            code: ErrorCode::RateLimited
        }
    );
    // The refund ran once.
    assert_eq!(agent.starts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn runs_that_end_badly_are_stored_failed_or_cancelled() {
    let cases = [
        // Ends with no terminal event.
        (
            vec![RunEvent::RunStarted],
            ErrorCode::Internal,
            RunStatus::Failed,
        ),
        // The agent cancelled it itself.
        (
            vec![RunEvent::RunFinished {
                status: RunStatus::Cancelled,
                usage: Usage::default(),
                error: None,
            }],
            ErrorCode::Cancelled,
            RunStatus::Cancelled,
        ),
    ];
    for (script, code, status) in cases {
        let runs = Arc::new(MemoryStore::new());
        let agent = Arc::new(Scripted::new(script));
        let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
        let result = run(target, allow_live(), json!("hi")).await;
        assert_eq!(
            result.failure.unwrap().kind,
            ItemFailureKind::Target { code }
        );
        let run_id = agent.starts.lock().unwrap()[0].1.clone();
        assert_eq!(stored(&runs, &run_id).await.status(), status);
    }

    // `start` refusing the run.
    let runs = Arc::new(MemoryStore::new());
    let mut refusing = Scripted::new(Vec::new());
    refusing.after = After::Refuse;
    let agent = Arc::new(refusing);
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let result = run(target, allow_live(), json!("hi")).await;
    assert_eq!(
        result.failure.unwrap().kind,
        ItemFailureKind::Target {
            code: ErrorCode::InvalidInput
        }
    );
    let run_id = agent.starts.lock().unwrap()[0].1.clone();
    assert_eq!(stored(&runs, &run_id).await.status(), RunStatus::Failed);
}

#[tokio::test]
async fn retracted_steps_drop_their_messages_and_usage_falls_back_to_the_total() {
    let runs = Arc::new(MemoryStore::new());
    let script = vec![
        RunEvent::StepStarted {
            step_seq: 1,
            kind: krusta_core::event::StepEventKind::ModelCall,
        },
        RunEvent::Message {
            message: Message::assistant("lost"),
        },
        RunEvent::StepRetracted { step_seq: 1 },
        RunEvent::Message {
            message: Message::assistant("kept"),
        },
        RunEvent::RunFinished {
            status: RunStatus::Completed,
            usage: usage(9),
            error: None,
        },
    ];
    let target = Arc::new(AgentTarget::new(Arc::new(Scripted::new(script)), runs));
    let result = run(target, allow_live(), json!("hi")).await;
    let answer: Vec<Message> = serde_json::from_value(result.output.unwrap()).unwrap();
    let texts: Vec<_> = answer.iter().map(Message::text).collect();
    assert_eq!(texts, ["kept"]);
    // No `usage` events: the run's total counts.
    assert_eq!(result.usage.input_tokens, 9);
}

#[tokio::test]
async fn scorers_see_the_input_and_every_message_of_the_run() {
    /// Passes when it sees the one input message and the run's four messages.
    struct Sees(ScorerInfo);

    #[async_trait]
    impl Scorer for Sees {
        fn info(&self) -> &ScorerInfo {
            &self.0
        }

        async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
            let seen = input.input().len() == 1 && input.output().count() == 4;
            Ok(ScoreResult::Scored(
                self.0.score(ScoreValue::from_bool(seen)),
            ))
        }
    }

    let runs = Arc::new(MemoryStore::new());
    let target = Arc::new(AgentTarget::new(Arc::new(Scripted::new(answering())), runs));
    let sees = Arc::new(Sees(ScorerInfo::new(
        ScorerName::from_static("sees"),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
        "test",
    )));
    let runner = ExperimentRunner::builder(target)
        .name("agent")
        .dataset(DatasetId::try_from("ds_1").unwrap(), DatasetVersion::FIRST)
        .scorers(vec![sees])
        .config(allow_live())
        .build()
        .unwrap();
    let report = runner
        .run_items(vec![item(json!("hi"))], CancellationToken::new())
        .await
        .unwrap();
    let score = report.items[0].scores[0].score().unwrap().value;
    assert_eq!(score, ScoreValue::ONE);
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_experiment_cancels_the_run() {
    let runs = Arc::new(MemoryStore::new());
    let mut scripted = Scripted::new(vec![RunEvent::RunStarted]);
    scripted.after = After::Hang;
    let agent = Arc::new(scripted);
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let runner = ExperimentRunner::builder(target)
        .name("agent")
        .dataset(DatasetId::try_from("ds_1").unwrap(), DatasetVersion::FIRST)
        .scorers(vec![pass()])
        .config(allow_live())
        .build()
        .unwrap();
    let cancel = CancellationToken::new();
    let run = tokio::spawn({
        let cancel = cancel.clone();
        async move { runner.run_items(vec![item(json!("hi"))], cancel).await }
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    cancel.cancel();
    let report = run.await.unwrap().unwrap();
    assert_eq!(report.items[0].status, ItemStatus::Cancelled);
    let run_id = agent.starts.lock().unwrap()[0].1.clone();
    for _ in 0..100 {
        if stored(&runs, &run_id).await.status() == RunStatus::Cancelled {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the run was never stored cancelled");
}

#[tokio::test(start_paused = true)]
async fn a_run_past_the_item_timeout_is_cancelled() {
    let runs = Arc::new(MemoryStore::new());
    let mut scripted = Scripted::new(vec![RunEvent::RunStarted]);
    scripted.after = After::Hang;
    let agent = Arc::new(scripted);
    let target = Arc::new(AgentTarget::new(agent.clone(), runs.clone()));
    let config = ExperimentConfig::builder()
        .item_timeout(Duration::from_secs(1))
        .unmocked_tool_policy(krusta_core::dataset::UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    let result = run(target, config, json!("hi")).await;
    assert_eq!(result.failure.unwrap().kind, ItemFailureKind::Timeout);
    // The run's own task ends it once the attempt is over.
    let run_id = agent.starts.lock().unwrap()[0].1.clone();
    for _ in 0..100 {
        if stored(&runs, &run_id).await.status() == RunStatus::Cancelled {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the run was never stored cancelled");
}

#[tokio::test]
async fn an_agent_item_input_is_a_text_or_messages() {
    let runs = Arc::new(MemoryStore::new());
    let agent = Arc::new(Scripted::new(answering()));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs));
    let messages = serde_json::to_value(vec![Message::user("hi")]).unwrap();
    let result = run(target.clone(), allow_live(), messages).await;
    assert_eq!(result.status, ItemStatus::Completed);
    for input in [json!(42), json!([{"not": "a message"}])] {
        let result = run(target.clone(), allow_live(), input).await;
        let failure = result.failure.unwrap();
        assert_eq!(
            failure.kind,
            ItemFailureKind::Target {
                code: ErrorCode::InvalidInput
            }
        );
    }
    // Neither started a run.
    assert_eq!(agent.starts.lock().unwrap().len(), 1);
}

/// Scores 1 when the answer mentions "refund".
struct MentionsRefund(ScorerInfo);

#[async_trait]
impl Scorer for MentionsRefund {
    fn info(&self) -> &ScorerInfo {
        &self.0
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let answer = input.output().last().map(Message::text).unwrap_or_default();
        Ok(ScoreResult::Scored(
            self.0
                .score(ScoreValue::from_bool(answer.contains("refund"))),
        ))
    }
}

/// Passes when the scorer's result, read back from the answer, has the expected value.
struct AgreesWithPerson(ScorerInfo);

#[async_trait]
impl Scorer for AgreesWithPerson {
    fn info(&self) -> &ScorerInfo {
        &self.0
    }

    async fn score(&self, input: &ScoreInput) -> Result<ScoreResult> {
        let answer = input.output().last().map(Message::text).unwrap_or_default();
        let given: ScoreResult = serde_json::from_str(&answer).unwrap();
        let value = given.score().map(|score| score.value.get());
        let expected = input.expected.as_ref().and_then(Value::as_f64);
        Ok(ScoreResult::Scored(
            self.0.score(ScoreValue::from_bool(value == expected)),
        ))
    }
}

#[tokio::test]
async fn a_scorer_is_calibrated_against_the_scores_people_gave() {
    let info = |name| {
        ScorerInfo::new(
            ScorerName::from_static(name),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "test",
        )
    };
    let under_test = Arc::new(MentionsRefund(info("mentions_refund")));
    let target = Arc::new(ScorerTarget::new(under_test));
    assert_eq!(
        target.describe(),
        ExperimentTarget::Scorer {
            scorer: ScorerName::from_static("mentions_refund")
        }
    );
    let runner = ExperimentRunner::builder(target)
        .name("calibration")
        .dataset(DatasetId::try_from("ds_1").unwrap(), DatasetVersion::FIRST)
        .scorers(vec![Arc::new(AgreesWithPerson(info("agreement")))])
        .build()
        .unwrap();
    let run_input = |answer: &str| {
        let turn = ScoreTurn::new(
            vec![Message::user("my order?")],
            vec![Message::assistant(answer)],
        );
        json!({ "turns": [turn] })
    };
    let calibration = |id: &str, answer: &str, person: f64| {
        DatasetItem::from_new(
            NewItem::new(run_input(answer)).with_ground_truth(json!(person)),
            krusta_core::id::DatasetItemId::try_from(id).unwrap(),
            DatasetId::try_from("ds_1").unwrap(),
            DatasetVersion::FIRST,
            Timestamp(0),
        )
        .unwrap()
    };
    let items = vec![
        calibration("dsi_1", "we will refund you", 1.0),
        // The person disagrees with the scorer here.
        calibration("dsi_2", "your refund is late", 0.0),
        DatasetItem::from_new(
            NewItem::new(json!("not a score input")),
            krusta_core::id::DatasetItemId::try_from("dsi_3").unwrap(),
            DatasetId::try_from("ds_1").unwrap(),
            DatasetVersion::FIRST,
            Timestamp(0),
        )
        .unwrap(),
    ];
    let report = runner
        .run_items(items, CancellationToken::new())
        .await
        .unwrap();
    let agreement = |result: &ItemResult| result.scores[0].score().map(|s| s.value.get());
    assert_eq!(agreement(&report.items[0]), Some(1.0));
    assert_eq!(agreement(&report.items[1]), Some(0.0));
    let output: ScoreResult =
        serde_json::from_value(report.items[0].output.clone().unwrap()).unwrap();
    assert_eq!(output.score().unwrap().value, ScoreValue::ONE);
    assert_eq!(
        report.items[2].failure.as_ref().unwrap().kind,
        ItemFailureKind::Target {
            code: ErrorCode::InvalidInput
        }
    );
}

/// On this single-threaded runtime, only the target's yielding lets the timeout fire.
/// In real time: paused time only moves while the runtime is idle, which it never is here.
#[tokio::test]
async fn a_stream_that_never_stops_still_times_out() {
    let runs = Arc::new(MemoryStore::new());
    let mut scripted = Scripted::new(Vec::new());
    scripted.after = After::Flood;
    let target = Arc::new(AgentTarget::new(Arc::new(scripted), runs));
    let config = ExperimentConfig::builder()
        .item_timeout(Duration::from_secs(1))
        .unmocked_tool_policy(krusta_core::dataset::UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    let result = run(target, config, json!("hi")).await;
    assert_eq!(result.failure.unwrap().kind, ItemFailureKind::Timeout);
}

#[tokio::test]
async fn a_tool_result_alone_also_prevents_a_retry() {
    let runs = Arc::new(MemoryStore::new());
    let script = vec![
        RunEvent::Message {
            message: tool_message(),
        },
        RunEvent::RunFinished {
            status: RunStatus::Failed,
            usage: Usage::default(),
            error: Some(Error::backend("down").to_body()),
        },
    ];
    let agent = Arc::new(Scripted::new(script));
    let target = Arc::new(AgentTarget::new(agent.clone(), runs));
    let config = ExperimentConfig::builder()
        .max_retries(3)
        .unmocked_tool_policy(krusta_core::dataset::UnmockedToolPolicy::Allow)
        .build()
        .unwrap();
    run(target, config, json!("hi")).await;
    assert_eq!(agent.starts.lock().unwrap().len(), 1);
}

#[test]
fn item_messages_reads_the_input_in_place() {
    let list = serde_json::to_value(vec![Message::user("Refund order 7")]).unwrap();
    let messages = item_messages(&list).unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(item_messages(&json!("hi")).unwrap().len(), 1);
    let err = item_messages(&json!([{"no": "role"}])).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert_eq!(err.message(), "the item's input is not a list of messages");
    let err = item_messages(&json!(7)).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}
