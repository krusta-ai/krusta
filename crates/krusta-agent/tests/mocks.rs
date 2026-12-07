//! Tool mocks (RFC 0017): a run started with `RunInput::tool_mocks` serves its tool calls
//! from recorded results, and an experiment run never waits.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt;
use krusta_agent::Agent;
use krusta_core::dataset::{MockMatcher, MockResult, MockSet, ToolMock, UnmockedToolPolicy};
use krusta_core::event::RunEvent;
use krusta_core::experiment::{ExperimentRef, ItemFailureKind};
use krusta_core::id::{DatasetItemId, ExperimentId, RunId, ToolName};
use krusta_core::message::{Message, Role};
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RunInput};
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Value, json};
use support::{Echo, ScriptedModel, calls, results, text};

fn tool(name: &str) -> ToolName {
    ToolName::try_from(name).unwrap()
}

fn output_mock(name: &str, arguments: Option<Value>, output: Value) -> ToolMock {
    let matcher = match arguments {
        Some(arguments) => MockMatcher::Arguments { arguments },
        None => MockMatcher::Any,
    };
    ToolMock::new(tool(name), matcher, MockResult::Output { output })
}

fn experiment() -> ExperimentRef {
    ExperimentRef::new(
        ExperimentId::try_from("exp_1").unwrap(),
        DatasetItemId::try_from("dsi_1").unwrap(),
    )
}

/// Runs `agent` with `mocks` as an experiment item and returns its events.
async fn run(agent: &Agent, mocks: &Arc<MockSet>) -> Vec<RunEvent> {
    let input = RunInput::new(RunId::generate(), vec![Message::user("Go")])
        .with_tool_mocks(Arc::clone(mocks))
        .with_experiment(experiment());
    AgentRunner::start(agent, input)
        .await
        .unwrap()
        .collect()
        .await
}

/// The results of the first `tool` message of a run.
fn tool_results(events: &[RunEvent]) -> Vec<(String, Value, bool)> {
    events
        .iter()
        .find_map(|event| match event {
            RunEvent::Message { message } if message.role == Role::Tool => Some(results(message)),
            _ => None,
        })
        .unwrap_or_default()
}

/// The final status and error code of a run; `pending` when it did not finish.
fn outcome(events: &[RunEvent]) -> (RunStatus, Option<ErrorCode>) {
    match events.last() {
        Some(RunEvent::RunFinished { status, error, .. }) => {
            (*status, error.as_ref().map(|error| error.code))
        }
        // Matches no expected outcome, so the test fails.
        _ => (RunStatus::Pending, None),
    }
}

fn builder(model: &Arc<ScriptedModel>, tools: &[&Arc<Echo>]) -> krusta_agent::AgentBuilder {
    let mut builder = Agent::builder("test").model_arc(Arc::clone(model) as _);
    for tool in tools {
        builder = builder.tool_arc(Arc::clone(tool) as _);
    }
    builder
}

#[tokio::test]
async fn agents_serve_mocks() {
    let model = ScriptedModel::new([text("unused")]);
    let agent = builder(&model, &[]).build().unwrap();
    assert!(agent.supports_tool_mocks());
}

#[tokio::test]
async fn mocked_calls_return_their_recorded_results_without_running_the_tool() {
    let model = ScriptedModel::new([
        calls(&[("c1", "search", json!({"q": "refunds"}))]),
        text("Done."),
    ]);
    let search = Echo::new("search");
    let agent = builder(&model, &[&search]).build().unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![output_mock(
            "search",
            Some(json!({"q": "refunds"})),
            json!(["30 days"]),
        )],
        UnmockedToolPolicy::Deny,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(outcome(&events), (RunStatus::Completed, None));
    assert_eq!(
        tool_results(&events),
        vec![("c1".to_owned(), json!(["30 days"]), false)]
    );
    assert!(search.contexts.lock().unwrap().is_empty(), "the tool ran");
    assert_eq!(mocks.report().used, vec![0]);
}

#[tokio::test]
async fn identical_calls_in_one_response_take_mocks_in_response_order() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "search", json!({"q": "x"})),
            ("c2", "search", json!({"q": "x"})),
        ]),
        text("Done."),
    ]);
    let search = Echo::new("search");
    let agent = builder(&model, &[&search]).build().unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![
            output_mock("search", Some(json!({"q": "x"})), json!("first")),
            output_mock("search", Some(json!({"q": "x"})), json!("second")),
        ],
        UnmockedToolPolicy::Deny,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(
        tool_results(&events),
        vec![
            ("c1".to_owned(), json!("first"), false),
            ("c2".to_owned(), json!("second"), false),
        ]
    );
    assert_eq!(mocks.report().used, vec![0, 1]);
}

#[tokio::test]
async fn a_mocked_error_reaches_the_model_as_an_error_result() {
    let model = ScriptedModel::new([calls(&[("c1", "search", json!({}))]), text("Sorry.")]);
    let search = Echo::new("search");
    let agent = builder(&model, &[&search]).build().unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![ToolMock::new(
            tool("search"),
            MockMatcher::Any,
            MockResult::Error {
                message: "rate limited".into(),
            },
        )],
        UnmockedToolPolicy::Deny,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(outcome(&events), (RunStatus::Completed, None));
    let results = tool_results(&events);
    assert_eq!(results.len(), 1);
    assert!(results[0].2, "not an error result");
    assert_eq!(
        results[0].1,
        json!({"error": {"code": "tool", "message": "rate limited"}})
    );
    assert!(search.contexts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_call_no_mock_covers_fails_the_run_before_any_call_runs() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "fetch", json!({})),
            ("c2", "search", json!({"q": "other"})),
        ]),
        text("never"),
    ]);
    let search = Echo::new("search");
    let fetch = Echo::new("fetch");
    let agent = builder(&model, &[&search, &fetch]).build().unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![output_mock("search", Some(json!({"q": "x"})), json!(1))],
        UnmockedToolPolicy::Allow,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(
        outcome(&events),
        (RunStatus::Failed, Some(ErrorCode::MockFailed))
    );
    assert_eq!(
        mocks.failure().map(|failure| failure.kind),
        Some(ItemFailureKind::MockMismatch)
    );
    // `fetch` was allowed to run live, but the step never ran: `search` failed first.
    assert!(fetch.contexts.lock().unwrap().is_empty());
    assert!(search.contexts.lock().unwrap().is_empty());
    assert_eq!(model.requests().len(), 1, "the model was called again");
}

#[tokio::test]
async fn unmocked_tools_run_live_only_when_allowed() {
    let model = ScriptedModel::new([calls(&[("c1", "fetch", json!({}))]), text("Done.")]);
    let fetch = Echo::new("fetch");
    let agent = builder(&model, &[&fetch]).build().unwrap();
    let mocks = Arc::new(MockSet::new(Vec::new(), UnmockedToolPolicy::Allow));

    let events = run(&agent, &mocks).await;
    assert_eq!(outcome(&events), (RunStatus::Completed, None));
    assert_eq!(fetch.contexts.lock().unwrap().len(), 1);
    assert_eq!(mocks.report().live_calls, vec![tool("fetch")]);

    let model = ScriptedModel::new([calls(&[("c1", "fetch", json!({}))]), text("never")]);
    let fetch = Echo::new("fetch");
    let agent = builder(&model, &[&fetch]).build().unwrap();
    let mocks = Arc::new(MockSet::new(Vec::new(), UnmockedToolPolicy::Deny));
    let events = run(&agent, &mocks).await;
    assert_eq!(
        outcome(&events),
        (RunStatus::Failed, Some(ErrorCode::MockFailed))
    );
    assert_eq!(
        mocks.failure().map(|failure| failure.kind),
        Some(ItemFailureKind::ToolNotMocked)
    );
    assert!(fetch.contexts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_mocked_call_needs_no_approval() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Done.")]);
    let refund = Echo::new("refund");
    let agent = builder(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![output_mock("refund", None, json!({"ok": true}))],
        UnmockedToolPolicy::Deny,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(outcome(&events), (RunStatus::Completed, None));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, RunEvent::Suspended { .. }))
    );
    assert!(refund.contexts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_experiment_run_fails_instead_of_waiting_for_approval() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("never")]);
    let refund = Echo::new("refund");
    let agent = builder(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let mocks = Arc::new(MockSet::new(Vec::new(), UnmockedToolPolicy::Allow));

    let events = run(&agent, &mocks).await;
    assert_eq!(
        outcome(&events),
        (RunStatus::Failed, Some(ErrorCode::Unsupported))
    );
    assert_eq!(
        mocks.failure().map(|failure| failure.kind),
        Some(ItemFailureKind::WaitInExperiment)
    );
    assert!(refund.contexts.lock().unwrap().is_empty());

    // Without mocks, an experiment run still never waits.
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("never")]);
    let agent = builder(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let input =
        RunInput::new(RunId::generate(), vec![Message::user("Go")]).with_experiment(experiment());
    let events: Vec<RunEvent> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(
        outcome(&events),
        (RunStatus::Failed, Some(ErrorCode::Unsupported))
    );
}

#[tokio::test]
async fn a_run_with_mocks_never_waits_even_outside_an_experiment() {
    let model = ScriptedModel::new([
        calls(&[("c1", "search", json!({})), ("c2", "refund", json!({}))]),
        text("never"),
    ]);
    let search = Echo::new("search");
    let refund = Echo::new("refund");
    let agent = builder(&model, &[&search, &refund])
        .require_approval("search")
        .require_approval("refund")
        .build()
        .unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![output_mock("search", None, json!("mocked"))],
        UnmockedToolPolicy::Allow,
    ));
    let input = RunInput::new(RunId::generate(), vec![Message::user("Go")])
        .with_tool_mocks(Arc::clone(&mocks));
    let events: Vec<RunEvent> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert_eq!(
        outcome(&events),
        (RunStatus::Failed, Some(ErrorCode::Unsupported))
    );
    assert_eq!(
        mocks.failure().map(|failure| failure.kind),
        Some(ItemFailureKind::WaitInExperiment)
    );
    assert!(search.contexts.lock().unwrap().is_empty());
    assert!(refund.contexts.lock().unwrap().is_empty());
}

/// Accepts only an object with a string `q`.
struct Strict;

#[async_trait]
impl Tool for Strict {
    fn spec(&self) -> ToolSpec {
        ToolSpec::new(tool("search"), "Searches.", json!({"type": "object"}))
    }

    fn check_input(&self, input: &Value) -> Result<()> {
        if input.get("q").is_some_and(Value::is_string) {
            Ok(())
        } else {
            Err(Error::invalid_input("`q` must be a string"))
        }
    }

    async fn call(&self, _ctx: &ToolContext, input: Value) -> Result<Value> {
        Ok(input)
    }
}

#[tokio::test]
async fn invalid_arguments_are_rejected_before_a_mock_is_used() {
    let model = ScriptedModel::new([
        calls(&[("c1", "search", json!({"q": 1}))]),
        calls(&[("c2", "search", json!({"q": "x"}))]),
        text("Done."),
    ]);
    let agent = Agent::builder("test")
        .model_arc(Arc::clone(&model) as _)
        .tool_arc(Arc::new(Strict) as _)
        .build()
        .unwrap();
    let mocks = Arc::new(MockSet::new(
        vec![output_mock("search", None, json!("hit"))],
        UnmockedToolPolicy::Deny,
    ));

    let events = run(&agent, &mocks).await;
    assert_eq!(outcome(&events), (RunStatus::Completed, None));
    let first = tool_results(&events);
    assert_eq!(first.len(), 1);
    assert!(first[0].2, "invalid arguments were served");
    assert_eq!(first[0].1["error"]["code"], "invalid_input");
    // The mock was left for the valid call.
    assert_eq!(mocks.report().used, vec![0]);
    assert_eq!(mocks.failure(), None);
}
