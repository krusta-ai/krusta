//! Tool approval: a call to a tool that needs approval suspends the run, and a resume
//! approves or declines it.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions, StopReason};
use krusta_core::ErrorCode;
use krusta_core::event::RunEvent;
use krusta_core::id::{RunId, ToolCallId};
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::{
    TOOL_APPROVAL_REASON, ToolApprovalRequest, ToolApprovalResponse, ToolCallApproval,
};
use serde_json::{Value, json};
use support::{Echo, ScriptedModel, calls, results, text};

fn agent(model: &Arc<ScriptedModel>, tools: &[&Arc<Echo>]) -> krusta_agent::AgentBuilder {
    let mut builder = Agent::builder("test").model_arc(Arc::clone(model) as _);
    for tool in tools {
        builder = builder.tool_arc(Arc::clone(tool) as _);
    }
    builder
}

fn call_id(id: &str) -> ToolCallId {
    ToolCallId::try_from(id).unwrap()
}

#[tokio::test]
async fn approval_suspends_then_approve_runs_the_tool() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({"order": "A1"}))]),
        text("Refunded."),
    ]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    assert!(agent.tools()[0].requires_approval);

    let output = agent
        .generate("Refund A1", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Suspended);
    assert_eq!(output.run.status(), RunStatus::Suspended);
    let approval = output.approval.clone().unwrap();
    assert_eq!(approval.calls.len(), 1);
    assert_eq!(approval.calls[0].call_id, call_id("c1"));
    assert_eq!(approval.calls[0].arguments, json!({"order": "A1"}));
    assert!(
        refund.contexts.lock().unwrap().is_empty(),
        "nothing ran yet"
    );
    assert_eq!(model.requests().len(), 1);
    assert_eq!(agent.pending_approval(&output.run.id), Some(approval));

    let resumed = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();
    assert_eq!(resumed.stop, StopReason::Finished);
    assert_eq!(resumed.run.status(), RunStatus::Completed);
    assert_eq!(resumed.run.id, output.run.id);
    assert_eq!(resumed.text, "Refunded.");
    assert!(resumed.approval.is_none());
    assert_eq!(refund.contexts.lock().unwrap().len(), 1);
    // assistant (call), tool (result), assistant (answer): the whole run.
    assert_eq!(resumed.messages.len(), 3);
    assert_eq!(
        results(&resumed.messages[1]),
        vec![("c1".into(), json!({"echo": {"order": "A1"}}), false)]
    );
    assert_eq!(resumed.steps.len(), 2);
    assert_eq!(resumed.usage(), support::usage(15, 3));
    assert!(agent.pending_approval(&output.run.id).is_none());

    // A second resume finds nothing.
    let err = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn decline_returns_the_reason_to_the_model() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({}))]),
        text("I cannot refund it."),
    ]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let output = agent
        .generate("Refund", GenerateOptions::default())
        .await
        .unwrap();

    let resumed = agent
        .resume(
            &output.run.id,
            ToolApprovalResponse::decline_all(Some("over the limit".into())),
        )
        .await
        .unwrap();

    assert!(
        refund.contexts.lock().unwrap().is_empty(),
        "declined: never ran"
    );
    assert_eq!(resumed.text, "I cannot refund it.");
    let (_, output, is_error) = results(&resumed.messages[1]).remove(0);
    assert!(is_error);
    assert_eq!(output["error"]["code"], "cancelled");
    let message = output["error"]["message"].as_str().unwrap();
    assert!(message.contains("declined"), "{message}");
    assert!(message.contains("over the limit"), "{message}");
    // The model saw the declined result.
    let requests = model.requests();
    assert_eq!(requests[1].messages.len(), 3);
}

#[tokio::test]
async fn one_step_mixes_free_approved_and_declined_calls_in_call_order() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "lookup", json!(1)),
            ("c2", "refund", json!(2)),
            ("c3", "refund", json!(3)),
        ]),
        text("Done."),
    ]);
    let lookup = Echo::new("lookup");
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&lookup, &refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    let pending: Vec<_> = output
        .approval
        .unwrap()
        .calls
        .into_iter()
        .map(|c| c.call_id)
        .collect();
    assert_eq!(pending, vec![call_id("c2"), call_id("c3")]);
    assert!(
        lookup.contexts.lock().unwrap().is_empty(),
        "the whole step waits"
    );

    let response = ToolApprovalResponse {
        approved: false,
        reason: None,
        calls: vec![ToolCallApproval {
            call_id: call_id("c2"),
            approved: true,
            reason: None,
            output: None,
            arguments: None,
        }],
    };
    let resumed = agent.resume(&output.run.id, response).await.unwrap();

    let results = results(&resumed.messages[1]);
    let flags: Vec<(&str, bool)> = results.iter().map(|(id, _, e)| (id.as_str(), *e)).collect();
    assert_eq!(flags, vec![("c1", false), ("c2", false), ("c3", true)]);
    assert_eq!(lookup.contexts.lock().unwrap().len(), 1);
    assert_eq!(refund.contexts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_invalid_response_changes_nothing() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Ok.")]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let run_id = agent
        .generate("Refund", GenerateOptions::default())
        .await
        .unwrap()
        .run
        .id;

    let unknown = ToolApprovalResponse {
        approved: true,
        reason: None,
        calls: vec![ToolCallApproval {
            call_id: call_id("nope"),
            approved: true,
            reason: None,
            output: None,
            arguments: None,
        }],
    };
    let err = agent.resume(&run_id, unknown).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let twice = ToolApprovalResponse {
        approved: true,
        reason: None,
        calls: vec![
            ToolCallApproval {
                call_id: call_id("c1"),
                approved: true,
                reason: None,
                output: None,
                arguments: None,
            },
            ToolCallApproval {
                call_id: call_id("c1"),
                approved: false,
                reason: None,
                output: None,
                arguments: None,
            },
        ],
    };
    let err = agent.resume(&run_id, twice).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let err = agent
        .resume(&RunId::generate(), ToolApprovalResponse::approve_all())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // Still suspended and resumable.
    assert!(agent.pending_approval(&run_id).is_some());
    let resumed = agent
        .resume(&run_id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();
    assert_eq!(resumed.text, "Ok.");
}

#[tokio::test]
async fn tools_without_approval_run_as_before() {
    let model = ScriptedModel::new([calls(&[("c1", "lookup", json!(1))]), text("Ok.")]);
    let lookup = Echo::new("lookup");
    let agent = agent(&model, &[&lookup]).build().unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Finished);
    assert!(output.approval.is_none());
}

#[tokio::test]
async fn require_approval_for_an_unknown_tool_fails_build() {
    let model = ScriptedModel::new([]);
    let err = agent(&model, &[])
        .require_approval("missing")
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = agent(&model, &[])
        .require_approval("not valid")
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = agent(&model, &[])
        .suspended_run_ttl(Duration::ZERO)
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn stream_ends_with_suspended_and_resume_stream_continues() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Refunded.")]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();

    let stream = agent.stream("Refund", GenerateOptions::default());
    let run_id = stream.run_id().clone();
    let events: Vec<RunEvent> = stream.collect().await;
    let Some(RunEvent::Suspended { reason, payload }) = events.last() else {
        panic!("expected suspended, got {events:?}");
    };
    assert_eq!(reason, TOOL_APPROVAL_REASON);
    let request: ToolApprovalRequest = serde_json::from_value(payload.clone()).unwrap();
    assert_eq!(request.calls[0].call_id, call_id("c1"));
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, RunEvent::RunFinished { .. }))
    );
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, RunEvent::ToolResult { .. }))
    );

    let events: Vec<RunEvent> = agent
        .resume_stream(&run_id, ToolApprovalResponse::approve_all())
        .unwrap()
        .collect()
        .await;
    assert!(
        matches!(events[0], RunEvent::ToolResult { .. }),
        "{events:?}"
    );
    assert!(!events.iter().any(|e| matches!(e, RunEvent::RunStarted)));
    let Some(RunEvent::RunFinished { status, usage, .. }) = events.last() else {
        panic!("expected run_finished, got {events:?}");
    };
    assert_eq!(*status, RunStatus::Completed);
    assert_eq!(*usage, support::usage(15, 3), "usage of the whole run");
}

#[tokio::test]
async fn runner_resume_takes_a_json_payload() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Ok.")]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let run_id = RunId::generate();
    let input = RunInput::new(
        run_id.clone(),
        vec![krusta_core::message::Message::user("Go")],
    );
    let events: Vec<RunEvent> = AgentRunner::start(&agent, input)
        .await
        .unwrap()
        .collect()
        .await;
    assert!(matches!(events.last(), Some(RunEvent::Suspended { .. })));

    let err = AgentRunner::resume(&agent, &run_id, json!({"ok": 1}), RequestContext::default())
        .await
        .err()
        .unwrap();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let events: Vec<RunEvent> = AgentRunner::resume(
        &agent,
        &run_id,
        json!({"approved": true}),
        RequestContext::default(),
    )
    .await
    .unwrap()
    .collect()
    .await;
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished {
            status: RunStatus::Completed,
            ..
        })
    ));
    assert_eq!(refund.contexts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn approval_on_the_last_step_resumes_into_max_steps() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))])]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .max_steps(std::num::NonZeroU32::MIN)
        .build()
        .unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    let resumed = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();
    assert_eq!(resumed.stop, StopReason::MaxSteps);
    assert_eq!(refund.contexts.lock().unwrap().len(), 1);
    assert_eq!(model.requests().len(), 1);
}

#[tokio::test]
async fn max_suspended_runs_is_enforced() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({}))]),
        calls(&[("c2", "refund", json!({}))]),
    ]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .max_suspended_runs(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    agent
        .generate("one", GenerateOptions::default())
        .await
        .unwrap();
    let err = agent
        .generate("two", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::RateLimited);
}

#[tokio::test]
async fn an_expired_run_cannot_be_resumed() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))])]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .suspended_run_ttl(Duration::from_millis(1))
        .build()
        .unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(agent.pending_approval(&output.run.id).is_none());
    let err = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn generate_as_refuses_to_suspend() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))])]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let err = agent
        .generate_as::<serde_json::Value>("Go", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    assert!(refund.contexts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_reused_run_id_does_not_replace_a_pending_approval() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({}))]),
        calls(&[("c2", "refund", json!({}))]),
    ]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let run_id = RunId::generate();
    agent
        .generate(
            "one",
            GenerateOptions::default().with_run_id(run_id.clone()),
        )
        .await
        .unwrap();
    let err = agent
        .generate(
            "two",
            GenerateOptions::default().with_run_id(run_id.clone()),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    let pending = agent.pending_approval(&run_id).unwrap();
    assert_eq!(pending.calls[0].call_id, call_id("c1"));
}

#[tokio::test]
async fn discard_drops_a_suspended_run() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))])]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    assert!(agent.discard_suspended(&output.run.id));
    assert!(!agent.discard_suspended(&output.run.id));
    assert!(agent.pending_approval(&output.run.id).is_none());
}

#[tokio::test]
async fn dropping_a_resumed_stream_cancels_the_run() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Ok.")]);
    let refund = Echo::slow("refund", Duration::from_secs(60));
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();
    let mut stream = agent
        .resume_stream(&output.run.id, ToolApprovalResponse::approve_all())
        .unwrap();
    // The approved tool starts and blocks; the stream yields nothing yet.
    let next = tokio::time::timeout(Duration::from_millis(50), stream.next()).await;
    assert!(next.is_err(), "the tool is still running");
    assert_eq!(refund.contexts.lock().unwrap().len(), 1);
    drop(stream);
    assert!(agent.pending_approval(&output.run.id).is_none());
    let err = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn an_approved_call_with_an_output_returns_it_without_running_the_tool() {
    let model = ScriptedModel::new([
        calls(&[("c1", "ask", json!({"question": "Which plan?"}))]),
        text("Pro it is."),
    ]);
    let ask = Echo::new("ask");
    let agent = agent(&model, &[&ask])
        .require_approval("ask")
        .build()
        .unwrap();
    let run_id = agent
        .generate("Pick a plan", GenerateOptions::default())
        .await
        .unwrap()
        .run
        .id;

    let response: ToolApprovalResponse = serde_json::from_value(json!({
        "approved": true,
        "calls": [{"call_id": "c1", "approved": true, "output": "Pro"}],
    }))
    .unwrap();
    let resumed = agent.resume(&run_id, response).await.unwrap();

    assert!(
        ask.contexts.lock().unwrap().is_empty(),
        "the tool never ran"
    );
    assert_eq!(resumed.text, "Pro it is.");
    assert_eq!(
        results(&resumed.messages[1]),
        vec![("c1".into(), json!("Pro"), false)]
    );
    // The model saw the provided result.
    assert_eq!(
        results(&model.requests()[1].messages[2]),
        vec![("c1".into(), json!("Pro"), false)]
    );
}

#[tokio::test]
async fn a_declined_call_with_an_output_is_invalid_and_changes_nothing() {
    let model = ScriptedModel::new([calls(&[("c1", "ask", json!({}))]), text("Ok.")]);
    let ask = Echo::new("ask");
    let agent = agent(&model, &[&ask])
        .require_approval("ask")
        .build()
        .unwrap();
    let run_id = agent
        .generate("Ask", GenerateOptions::default())
        .await
        .unwrap()
        .run
        .id;

    let response = ToolApprovalResponse {
        approved: true,
        reason: None,
        calls: vec![ToolCallApproval {
            call_id: call_id("c1"),
            approved: false,
            reason: None,
            output: Some(json!("Pro")),
            arguments: None,
        }],
    };
    let err = agent.resume(&run_id, response).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(agent.pending_approval(&run_id).is_some());
}

#[tokio::test]
async fn edited_arguments_are_refused_until_supported_and_change_nothing() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({"amount": 900}))]),
        text("Ok."),
    ]);
    let refund = Echo::new("refund");
    let agent = agent(&model, &[&refund])
        .require_approval("refund")
        .build()
        .unwrap();
    let run_id = agent
        .generate("Refund", GenerateOptions::default())
        .await
        .unwrap()
        .run
        .id;
    let edited = |approved: bool, output: Option<Value>| ToolApprovalResponse {
        approved: true,
        reason: None,
        calls: vec![ToolCallApproval {
            call_id: call_id("c1"),
            approved,
            reason: None,
            output,
            arguments: Some(json!({"amount": 500})),
        }],
    };

    // Never ignored: running the model's arguments would run what nobody approved.
    let err = agent.resume(&run_id, edited(true, None)).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    let err = agent
        .resume(&run_id, edited(false, None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = agent
        .resume(&run_id, edited(true, Some(json!("done"))))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    // An invalid entry after a valid edited one is still reported as invalid.
    let mut mixed = edited(true, None);
    mixed.calls.push(ToolCallApproval {
        call_id: call_id("nope"),
        approved: true,
        reason: None,
        output: None,
        arguments: None,
    });
    let err = agent.resume(&run_id, mixed).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    assert!(refund.contexts.lock().unwrap().is_empty());
    assert!(agent.pending_approval(&run_id).is_some());
}

/// `refund` with typed arguments: an order id that must not be empty.
struct Refund;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct RefundInput {
    order: String,
}

#[krusta_core::async_trait]
impl krusta_core::tool::TypedTool for Refund {
    type Input = RefundInput;
    type Output = String;
    const NAME: krusta_core::id::ToolName = krusta_core::id::ToolName::from_static("refund");
    const DESCRIPTION: &'static str = "Refunds an order.";
    const REQUIRES_APPROVAL: bool = true;

    fn validate(&self, input: &RefundInput) -> krusta_core::Result<()> {
        if input.order.trim().is_empty() {
            return Err(krusta_core::Error::invalid_input(
                "`order` must not be empty",
            ));
        }
        Ok(())
    }

    async fn run(
        &self,
        _ctx: &krusta_core::tool::ToolContext,
        input: RefundInput,
    ) -> krusta_core::Result<String> {
        Ok(format!("refunded {}", input.order))
    }
}

#[tokio::test]
async fn arguments_the_tool_refuses_never_reach_a_person() {
    let model = ScriptedModel::new([
        calls(&[("c1", "refund", json!({"order": " "}))]),
        text("Which order?"),
    ]);
    let agent = Agent::builder("test")
        .model_arc(Arc::clone(&model) as _)
        .tool(Refund)
        .build()
        .unwrap();

    let output = agent
        .generate("Refund it", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(output.stop, StopReason::Finished);
    assert!(output.approval.is_none());
    assert_eq!(output.text, "Which order?");
    let (_, result, is_error) = results(&output.messages[1]).remove(0);
    assert!(is_error);
    assert_eq!(result["error"]["code"], "invalid_input");
    assert!(
        result["error"]["message"]
            .as_str()
            .unwrap()
            .contains("must not be empty"),
        "{result}"
    );
}

#[tokio::test]
async fn a_refused_call_waits_with_its_step_and_gets_its_error_in_call_order() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "refund", json!({"order": 7})),
            ("c2", "refund", json!({"order": "A1"})),
        ]),
        text("Done."),
    ]);
    let agent = Agent::builder("test")
        .model_arc(Arc::clone(&model) as _)
        .tool(Refund)
        .build()
        .unwrap();

    let output = agent
        .generate("Refund both", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.stop, StopReason::Suspended);
    let pending = output.approval.unwrap();
    assert_eq!(pending.calls.len(), 1, "only the valid call waits");
    assert_eq!(pending.calls[0].call_id, call_id("c2"));

    // Naming the refused call is invalid, as for any call that does not wait.
    let names_refused = ToolApprovalResponse {
        approved: true,
        reason: None,
        calls: vec![ToolCallApproval {
            call_id: call_id("c1"),
            approved: true,
            reason: None,
            output: None,
            arguments: None,
        }],
    };
    let err = agent
        .resume(&output.run.id, names_refused)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let resumed = agent
        .resume(&output.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();
    let step = results(&resumed.messages[1]);
    assert_eq!(step[0].0, "c1");
    assert!(step[0].2, "the refused call is an error");
    assert_eq!(step[1], ("c2".into(), json!("refunded A1"), false));
}
