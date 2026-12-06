//! The caller's `RequestContext`, the agent id and a cancellation token reach tools.

mod support;

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions};
use krusta_core::ErrorCode;
use krusta_core::event::RunEvent;
use krusta_core::id::RunId;
use krusta_core::id::ToolName;
use krusta_core::id::{TenantId, UserId};
use krusta_core::message::Message;
use krusta_core::principal::{Caller, Principal};
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::scope::Scope;
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use serde_json::{Value, json};
use support::{Echo, ScriptedModel, calls, text};

#[derive(Debug, PartialEq)]
struct Db(&'static str);

#[derive(serde::Deserialize)]
struct Values {
    plan: String,
}

#[expect(clippy::expect_used, reason = "a fixed, valid tenant id")]
fn caller() -> RequestContext {
    let ana = Principal::User {
        user_id: UserId::from_static("ana"),
    };
    let scope = Scope::tenant(TenantId::try_from("acme").expect("a valid id"));
    let mut ctx = RequestContext::new(Caller::new(Some(ana), scope));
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
    assert_eq!(ctx.request.caller.scope.tenant_id.as_str(), "acme");
    let key = ctx
        .request
        .caller
        .principal
        .as_ref()
        .and_then(Principal::key);
    assert_eq!(key.map(String::from).as_deref(), Some("user:ana"));
    assert_eq!(ctx.request.extensions.get::<Db>(), Some(&Db("primary")));
    assert_eq!(ctx.values_as::<Values>().unwrap().plan, "pro");
    assert_eq!(
        ctx.agent_id.as_ref().map(krusta_core::id::AgentId::as_str),
        Some("support")
    );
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
    assert_eq!(model.requests(), Vec::new());
}

/// Starts a watcher task that waits for the run's cancellation, then blocks.
struct Watching {
    stopped: Arc<tokio::sync::Notify>,
}

#[krusta_core::async_trait]
impl Tool for Watching {
    fn spec(&self) -> ToolSpec {
        ToolSpec::new(
            ToolName::from_static("watch"),
            "Blocks.",
            json!({"type": "object"}),
        )
    }

    async fn call(&self, ctx: &ToolContext, _input: Value) -> krusta_core::Result<Value> {
        let token = ctx.cancellation.clone();
        let stopped = Arc::clone(&self.stopped);
        tokio::spawn(async move {
            token.cancelled().await;
            stopped.notify_one();
        });
        tokio::time::sleep(Duration::from_secs(60)).await;
        Ok(json!(null))
    }
}

#[tokio::test]
async fn dropping_the_run_stops_work_a_tool_spawned() {
    let model = ScriptedModel::new([calls(&[("c1", "watch", json!({}))]), text("Ok.")]);
    let stopped = Arc::new(tokio::sync::Notify::new());
    let agent = Agent::builder("support")
        .model_arc(model)
        .tool(Watching {
            stopped: Arc::clone(&stopped),
        })
        .build()
        .unwrap();

    let mut stream = agent.stream("Go", GenerateOptions::default());
    // Drive the run until the tool is running and blocked.
    let blocked = tokio::time::timeout(Duration::from_millis(100), async {
        while stream.next().await.is_some() {}
    })
    .await;
    assert!(blocked.is_err(), "the tool is still running");

    drop(stream);
    tokio::time::timeout(Duration::from_secs(5), stopped.notified())
        .await
        .expect("the spawned watcher saw the cancellation");
}
