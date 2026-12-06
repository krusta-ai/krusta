//! The caller's `RequestContext`, the agent id and a cancellation token reach tools.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions};
use krusta_core::ErrorCode;
use krusta_core::event::RunEvent;
use krusta_core::id::RunId;
use krusta_core::message::Message;
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use serde_json::json;
use support::{Echo, ScriptedModel, calls, text};

#[derive(Debug, PartialEq)]
struct Db(&'static str);

#[derive(serde::Deserialize)]
struct Values {
    plan: String,
}

fn caller() -> RequestContext {
    let mut ctx = RequestContext::for_user("ana");
    ctx.tenant_id = Some("acme".into());
    ctx.values.insert("plan".into(), json!("pro"));
    ctx.extensions.insert(Db("primary"));
    ctx
}

#[tokio::test]
async fn a_tool_sees_the_caller_and_the_agent() {
    let model = ScriptedModel::new([calls(&[("c1", "lookup", json!({}))]), text("Ok.")]);
    let lookup = Echo::new("lookup");
    let agent = Agent::builder("support")
        .model_arc(model)
        .tool_arc(Arc::clone(&lookup) as _)
        .context_values::<Values>()
        .build()
        .unwrap();

    agent
        .generate("Go", GenerateOptions::default().with_context(caller()))
        .await
        .unwrap();

    let ctx = lookup.contexts.lock().unwrap()[0].clone();
    assert_eq!(ctx.request.tenant_id.as_deref(), Some("acme"));
    assert_eq!(ctx.request.user_id.as_deref(), Some("ana"));
    assert_eq!(ctx.request.extensions.get::<Db>(), Some(&Db("primary")));
    assert_eq!(ctx.values_as::<Values>().unwrap().plan, "pro");
    assert_eq!(ctx.agent_id.as_ref().map(|id| id.as_str()), Some("support"));
    assert!(ctx.cancellation.is_cancelled(), "the run is over");
}

#[tokio::test]
async fn invalid_context_values_fail_before_any_model_call() {
    let model = ScriptedModel::new([text("never")]);
    let agent = Agent::builder("support")
        .model_arc(Arc::clone(&model) as _)
        .context_values::<Values>()
        .build()
        .unwrap();

    let err = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let input = RunInput::new(RunId::generate(), vec![Message::user("Go")]);
    let err = AgentRunner::start(&agent, input).await.err().unwrap();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let events: Vec<RunEvent> = agent
        .stream("Go", GenerateOptions::default())
        .collect()
        .await;
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished {
            status: RunStatus::Failed,
            ..
        })
    ));
    assert!(model.requests().is_empty());
}

#[tokio::test]
async fn dropping_the_run_cancels_the_tools_token() {
    let model = ScriptedModel::new([calls(&[("c1", "slow", json!({}))]), text("Ok.")]);
    let slow = Echo::slow("slow", Duration::from_secs(60));
    let agent = Agent::builder("support")
        .model_arc(model)
        .tool_arc(Arc::clone(&slow) as _)
        .build()
        .unwrap();

    let mut stream = agent.stream("Go", GenerateOptions::default());
    // Drive the run until the tool is running and blocked.
    let blocked = tokio::time::timeout(Duration::from_millis(100), async {
        while stream.next().await.is_some() {}
    })
    .await;
    assert!(blocked.is_err(), "the tool is still running");
    let token = slow.contexts.lock().unwrap()[0].cancellation.clone();
    assert!(!token.is_cancelled());

    drop(stream);
    assert!(token.is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), token.cancelled())
        .await
        .unwrap();
}
