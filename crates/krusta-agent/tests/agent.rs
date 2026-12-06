//! Behaviour of `Agent` against a scripted model: tool loop, streaming, structured output
//! and the `AgentRunner` contract.

mod support;

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions, StopReason};
use krusta_core::ErrorCode;
use krusta_core::connector::{FinishReason, ModelSettings};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::{Message, Role};
use krusta_core::run::RunStatus;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::Tool;
use serde_json::Value;
use serde_json::json;
use support::{
    Counting, Echo, Failing, FailingWith, Hanging, Pending, Rendezvous, ScriptedModel, calls,
    results, text, usage,
};

fn agent(model: Arc<ScriptedModel>) -> krusta_agent::AgentBuilder {
    Agent::builder("test").model_arc(model)
}

#[tokio::test]
async fn no_tools_returns_the_answer() {
    let model = ScriptedModel::new([text("Olá!")]);
    let agent = agent(Arc::clone(&model))
        .instructions("Be brief.")
        .build()
        .unwrap();

    let output = agent
        .generate("Oi", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(output.text, "Olá!");
    assert_eq!(output.stop, StopReason::Finished);
    assert_eq!(output.finish_reason, FinishReason::Stop);
    assert_eq!(output.steps.len(), 1);
    assert_eq!(output.messages.len(), 1);
    assert_eq!(output.run.status(), RunStatus::Completed);
    assert_eq!(output.usage(), usage(10, 2));
    let requests = model.requests();
    assert_eq!(requests[0].system.as_deref(), Some("Be brief."));
    assert_eq!(requests[0].messages.len(), 1);
    assert_eq!(requests[0].tools.len(), 0);
    assert!(requests[0].output_schema.is_none());
}

#[tokio::test]
async fn one_tool_round_trip() {
    let model = ScriptedModel::new([calls(&[("c1", "echo", json!({"q": 1}))]), text("done")]);
    let echo = Echo::new("echo");
    let agent = agent(Arc::clone(&model))
        .tool_arc(Arc::clone(&echo) as Arc<dyn Tool>)
        .settings(ModelSettings {
            temperature: Some(0.5),
            ..ModelSettings::default()
        })
        .build()
        .unwrap();
    let run_id = RunId::try_from("run_1").unwrap();
    let thread = ThreadId::try_from("t_1").unwrap();
    let resource = ResourceId::try_from("ana").unwrap();

    let output = agent
        .generate(
            "Echo 1",
            GenerateOptions::default()
                .with_run_id(run_id.clone())
                .with_thread(thread.clone())
                .with_resource(resource.clone()),
        )
        .await
        .unwrap();

    assert_eq!(output.text, "done");
    assert_eq!(output.steps.len(), 2);
    assert_eq!(output.usage(), usage(15, 3), "usage summed over steps");
    assert_eq!(output.run.id, run_id);
    assert_eq!(output.run.thread_id.as_ref(), Some(&thread));
    let roles: Vec<Role> = output.messages.iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::Assistant, Role::Tool, Role::Assistant]);
    let tool_message = output.steps[0].tool_results.as_ref().unwrap();
    assert_eq!(
        results(tool_message),
        [("c1".into(), json!({"echo": {"q": 1}}), false)]
    );

    let ctx = echo.contexts.lock().unwrap()[0].clone();
    assert_eq!(ctx.run_id, run_id);
    assert_eq!(ctx.call_id.as_str(), "c1");
    assert_eq!(ctx.thread_id, Some(thread));
    assert_eq!(ctx.resource_id, Some(resource));

    let requests = model.requests();
    assert_eq!(requests[0].tools[0].name.as_str(), "echo");
    assert_eq!(requests[0].settings.temperature, Some(0.5));
    assert_eq!(
        requests[1].messages.len(),
        3,
        "input, tool call, tool result"
    );
}

#[tokio::test]
async fn tool_error_is_fed_back_to_the_model() {
    let model = ScriptedModel::new([calls(&[("c1", "fails", json!({}))]), text("sorry")]);
    let agent = agent(Arc::clone(&model)).tool(Failing).build().unwrap();

    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(output.text, "sorry");
    let sent = &model.requests()[1].messages[2];
    assert_eq!(
        results(sent),
        [(
            "c1".into(),
            json!({"error": {"code": "tool", "message": "disk full"}}),
            true
        )]
    );
}

#[tokio::test]
async fn unknown_tool_is_fed_back_to_the_model() {
    let model = ScriptedModel::new([calls(&[("c1", "nope", json!({}))]), text("ok")]);
    let agent = agent(Arc::clone(&model))
        .tool_arc(Echo::new("echo"))
        .build()
        .unwrap();

    let output = agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();

    let (_, result, is_error) = results(output.steps[0].tool_results.as_ref().unwrap())
        .pop()
        .unwrap();
    assert!(is_error);
    assert_eq!(result["error"]["code"], "not_found");
    let message = result["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("nope") && message.contains("echo"),
        "{message}"
    );
}

#[tokio::test]
async fn parallel_tool_calls_run_concurrently_and_keep_call_order() {
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    // The first call finishes last; both must be running at once to pass the barrier.
    let slow = Rendezvous {
        name: "slow",
        barrier: Arc::clone(&barrier),
        delay: Duration::from_millis(50),
    };
    let fast = Rendezvous {
        name: "fast",
        barrier,
        delay: Duration::ZERO,
    };
    let model = ScriptedModel::new([
        calls(&[("c1", "slow", json!({})), ("c2", "fast", json!({}))]),
        text("both"),
    ]);
    let agent = agent(model).tool(slow).tool(fast).build().unwrap();

    let output = tokio::time::timeout(
        Duration::from_secs(5),
        agent.generate("Go", GenerateOptions::default()),
    )
    .await
    .expect("tools must run concurrently")
    .unwrap();

    let ids: Vec<String> = results(output.steps[0].tool_results.as_ref().unwrap())
        .into_iter()
        .map(|(id, _, _)| id)
        .collect();
    assert_eq!(ids, ["c1", "c2"]);
}

#[tokio::test]
async fn max_steps_stops_the_loop_without_an_error() {
    let model = ScriptedModel::new([
        calls(&[("c1", "echo", json!(1))]),
        calls(&[("c2", "echo", json!(2))]),
        calls(&[("c3", "echo", json!(3))]),
    ]);
    let agent = agent(Arc::clone(&model))
        .tool_arc(Echo::new("echo"))
        .max_steps(NonZeroU32::new(5).unwrap())
        .build()
        .unwrap();

    let output = agent
        .generate(
            "Loop",
            GenerateOptions::default().with_max_steps(NonZeroU32::new(2).unwrap()),
        )
        .await
        .unwrap();

    assert_eq!(output.stop, StopReason::MaxSteps);
    assert_eq!(output.run.status(), RunStatus::Completed);
    assert_eq!(output.steps.len(), 2);
    assert_eq!(output.finish_reason, FinishReason::ToolCalls);
    assert_eq!(output.text, "");
    assert!(
        output.steps[1].tool_results.is_some(),
        "the last step's tools ran"
    );
    assert_eq!(model.requests().len(), 2);
}

#[tokio::test]
async fn model_error_fails_generate_and_the_stream() {
    let failing = || ScriptedModel::new([Err(krusta_core::Error::rate_limited("slow down"))]);

    let err = agent(failing())
        .build()
        .unwrap()
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::RateLimited);

    let events: Vec<RunEvent> = agent(failing())
        .build()
        .unwrap()
        .stream("Hi", GenerateOptions::default())
        .collect()
        .await;
    assert_eq!(events[0], RunEvent::RunStarted);
    match events.last().unwrap() {
        RunEvent::RunFinished { status, error, .. } => {
            assert_eq!(*status, RunStatus::Failed);
            assert_eq!(error.as_ref().unwrap().code, ErrorCode::RateLimited);
        }
        other => panic!("unexpected last event {other:?}"),
    }
}

#[tokio::test]
async fn invalid_input_is_rejected_before_calling_the_model() {
    let model = ScriptedModel::new([text("never")]);
    let agent = agent(Arc::clone(&model)).build().unwrap();

    let err = agent
        .generate(Vec::<Message>::new(), GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let events: Vec<RunEvent> = agent
        .stream(Vec::<Message>::new(), GenerateOptions::default())
        .collect()
        .await;
    assert!(matches!(
        events.as_slice(),
        [RunEvent::RunFinished {
            status: RunStatus::Failed,
            ..
        }]
    ));
    assert_eq!(model.requests().len(), 0);
}

#[tokio::test]
async fn dynamic_instructions_use_the_request_context() {
    let model = ScriptedModel::new([text("hi ana")]);
    let agent = agent(Arc::clone(&model))
        .instructions_fn(|ctx| {
            let user = ctx.caller.principal.as_ref().and_then(|p| p.user_id());
            format!("Help {}.", user.map_or("guest", |u| u.as_str()))
        })
        .build()
        .unwrap();

    agent
        .generate(
            "Hi",
            GenerateOptions::default().with_context(RequestContext::for_user(
                "ana".try_into().expect("a valid id"),
            )),
        )
        .await
        .unwrap();

    assert_eq!(model.requests()[0].system.as_deref(), Some("Help ana."));
}

#[tokio::test]
async fn options_can_replace_the_model() {
    let unused = ScriptedModel::new([]);
    let used = ScriptedModel::new([text("from override")]);
    let agent = agent(Arc::clone(&unused)).build().unwrap();

    let output = agent
        .generate("Hi", GenerateOptions::default().with_model_arc(used))
        .await
        .unwrap();

    assert_eq!(output.text, "from override");
    assert_eq!(unused.requests().len(), 0);
}

#[tokio::test]
async fn stream_event_order_is_deterministic_with_two_tool_calls() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "slow", json!({"n": 1})),
            ("c2", "fast", json!({"n": 2})),
        ]),
        text("done"),
    ]);
    let agent = agent(model)
        .tool_arc(Echo::slow("slow", Duration::from_millis(30)))
        .tool_arc(Echo::new("fast"))
        .build()
        .unwrap();

    let events: Vec<RunEvent> = agent
        .stream("Go", GenerateOptions::default())
        .collect()
        .await;

    let kinds: Vec<String> = events
        .iter()
        .map(|event| match event {
            RunEvent::RunStarted => "run_started".to_owned(),
            RunEvent::TextDelta { text } => format!("text:{text}"),
            RunEvent::ToolCall { call_id, .. } => format!("call:{call_id}"),
            RunEvent::ToolResult { call_id, .. } => format!("result:{call_id}"),
            RunEvent::Usage { usage } => {
                format!("usage:{}/{}", usage.input_tokens, usage.output_tokens)
            }
            RunEvent::Message { message } => format!("message:{:?}", message.role),
            RunEvent::RunFinished { status, .. } => format!("finished:{status:?}"),
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        kinds,
        [
            "run_started",
            "call:c1",
            "call:c2",
            "usage:5/1",
            "message:Assistant",
            "result:c1",
            "result:c2",
            "message:Tool",
            "text:done",
            "usage:10/2",
            "message:Assistant",
            "finished:Completed",
        ]
    );
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished { usage: u, error: None, .. }) if *u == usage(15, 3)
    ));
}

#[tokio::test]
async fn usage_events_sum_to_the_run_usage() {
    let model = ScriptedModel::new([
        calls(&[("c1", "echo", json!({"n": 1}))]),
        calls(&[("c2", "echo", json!({"n": 2}))]),
        text("done"),
    ]);
    let agent = agent(model).tool_arc(Echo::new("echo")).build().unwrap();

    let events: Vec<RunEvent> = agent
        .stream("Go", GenerateOptions::default())
        .collect()
        .await;

    let per_call: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            RunEvent::Usage { usage } => Some(*usage),
            _ => None,
        })
        .collect();
    assert_eq!(per_call, [usage(5, 1), usage(5, 1), usage(10, 2)]);
    let sum = per_call.into_iter().fold(usage(0, 0), |mut total, u| {
        total += u;
        total
    });
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished { status: RunStatus::Completed, usage: u, .. }) if *u == sum
    ));
}

#[tokio::test]
async fn usage_before_a_failure_is_in_the_failed_run_usage() {
    let model = ScriptedModel::new([
        calls(&[("c1", "echo", json!({"n": 1}))]),
        Err(krusta_core::Error::rate_limited("slow down")),
    ]);
    let agent = agent(model).tool_arc(Echo::new("echo")).build().unwrap();

    let events: Vec<RunEvent> = agent
        .stream("Go", GenerateOptions::default())
        .collect()
        .await;

    let usage_at: Vec<_> = events
        .iter()
        .enumerate()
        .filter_map(|(i, event)| match event {
            RunEvent::Usage { usage } => Some((i, *usage)),
            _ => None,
        })
        .collect();
    assert_eq!(usage_at.len(), 1);
    let (index, only) = usage_at[0];
    assert_eq!(only, usage(5, 1));
    assert!(index < events.len() - 1, "Usage comes before RunFinished");
    match events.last().unwrap() {
        RunEvent::RunFinished {
            status,
            usage: u,
            error,
        } => {
            assert_eq!(*status, RunStatus::Failed);
            assert_eq!(error.as_ref().unwrap().code, ErrorCode::RateLimited);
            assert_eq!(*u, only, "run usage is the sum of the Usage events");
        }
        other => panic!("unexpected last event {other:?}"),
    }
}

#[tokio::test]
async fn usage_of_the_first_call_reaches_a_consumer_that_drops_the_stream() {
    let model = ScriptedModel::new([
        calls(&[("c1", "slow", json!({"n": 1}))]),
        text("never sent"),
    ]);
    let agent = agent(Arc::clone(&model))
        .tool(Pending("slow"))
        .build()
        .unwrap();

    let mut stream = agent.stream("Go", GenerateOptions::default());
    let mut seen = None;
    while let Some(event) = stream.next().await {
        if let RunEvent::Usage { usage } = event {
            seen = Some(usage);
            break;
        }
    }
    drop(stream);

    assert_eq!(seen, Some(usage(5, 1)));
    assert_eq!(model.requests().len(), 1, "the second call never started");
}

#[tokio::test]
async fn dropping_the_stream_cancels_the_model_request() {
    let dropped = Arc::new(AtomicBool::new(false));
    let agent = Agent::builder("test")
        .model(Hanging {
            dropped: Arc::clone(&dropped),
        })
        .build()
        .unwrap();

    let mut stream = agent.stream("Hi", GenerateOptions::default());
    assert_eq!(stream.next().await, Some(RunEvent::RunStarted));
    assert_eq!(
        stream.next().await,
        Some(RunEvent::TextDelta { text: "Hi".into() })
    );
    assert!(!dropped.load(Ordering::SeqCst), "request still in flight");

    drop(stream);
    assert!(dropped.load(Ordering::SeqCst), "request cancelled on drop");
}

#[tokio::test]
async fn slow_consumers_get_every_event() {
    // More deltas than the stream buffers: the run must wait for the consumer, not drop.
    let parts: Vec<_> = (0..100)
        .map(|i| krusta_core::message::ContentPart::Reasoning {
            text: format!("r{i}"),
        })
        .chain([krusta_core::message::ContentPart::text("end")])
        .collect();
    let model = ScriptedModel::new([Ok(krusta_core::connector::ModelResponse {
        message: Message::new(Role::Assistant, parts),
        finish_reason: FinishReason::Stop,
        usage: usage(1, 1),
    })]);
    let mut stream = agent(model)
        .build()
        .unwrap()
        .stream("Hi", GenerateOptions::default());

    let mut count = 0;
    while let Some(event) = stream.next().await {
        tokio::task::yield_now().await;
        if matches!(event, RunEvent::ReasoningDelta { .. }) {
            count += 1;
        }
    }
    assert_eq!(count, 100);
}

#[tokio::test]
async fn runner_start_follows_the_contract() {
    let model = ScriptedModel::new([calls(&[("c1", "echo", json!({}))]), text("done")]);
    let agent = agent(model)
        .description("Echoes.")
        .tool_arc(Echo::new("echo"))
        .build()
        .unwrap();
    let runner: Arc<dyn AgentRunner> = Arc::new(agent);
    assert_eq!(runner.id().as_str(), "test");
    assert_eq!(runner.description(), Some("Echoes."));
    assert_eq!(runner.tools()[0].name.as_str(), "echo");

    let input = RunInput::new(RunId::try_from("run_7").unwrap(), vec![Message::user("Hi")])
        .with_thread(Some(ThreadId::try_from("t_1").unwrap()));
    let events: Vec<RunEvent> = runner.start(input).await.unwrap().collect().await;

    let messages: Vec<Role> = events
        .iter()
        .filter_map(|event| match event {
            RunEvent::Message { message } => Some(message.role),
            _ => None,
        })
        .collect();
    assert_eq!(messages, [Role::Assistant, Role::Tool, Role::Assistant]);
    let finished = events
        .iter()
        .filter(|event| matches!(event, RunEvent::RunFinished { .. }))
        .count();
    assert_eq!(finished, 1);
    assert!(matches!(
        events.last(),
        Some(RunEvent::RunFinished {
            status: RunStatus::Completed,
            ..
        })
    ));

    let empty = RunInput::new(RunId::generate(), Vec::new());
    assert_eq!(
        runner.start(empty).await.err().map(|e| e.code()),
        Some(ErrorCode::InvalidInput)
    );
}

#[test]
fn build_rejects_invalid_configuration() {
    let model = || ScriptedModel::new([]);
    let code = |builder: krusta_agent::AgentBuilder| builder.build().unwrap_err().code();

    assert_eq!(code(Agent::builder("test")), ErrorCode::InvalidInput);
    assert_eq!(
        code(Agent::builder("bad id").model_arc(model())),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        code(
            Agent::builder("test")
                .model_arc(model())
                .tools([Echo::new("x") as Arc<dyn Tool>, Echo::new("x")])
        ),
        ErrorCode::InvalidInput
    );

    let agent = Agent::builder("test").model_arc(model()).build().unwrap();
    assert_eq!(agent.max_steps(), krusta_agent::DEFAULT_MAX_STEPS);
    assert_eq!(agent.max_steps().get(), 10);
    assert_eq!(agent.max_parallel_tools().get(), 8);
    let clone = agent.clone();
    assert_eq!(clone.id(), agent.id());
}

#[test]
fn builder_takes_an_agent_id_a_str_or_a_string() {
    let id = AgentId::try_from("support").unwrap();
    let from_id = Agent::builder(id.clone())
        .model_arc(ScriptedModel::new([]))
        .build()
        .unwrap();
    let from_str = Agent::builder("support")
        .model_arc(ScriptedModel::new([]))
        .build()
        .unwrap();
    let from_string = Agent::builder(String::from("support"))
        .model_arc(ScriptedModel::new([]))
        .build()
        .unwrap();

    assert_eq!(from_id.id(), &id);
    assert_eq!(from_str.id(), &id);
    assert_eq!(from_string.id(), &id);
}

#[test]
fn an_invalid_id_fails_at_build_with_its_validation_error() {
    let builder = Agent::builder("bad id").model_arc(ScriptedModel::new([]));
    // The error waits for `build`, also in a clone taken before it.
    let clone = builder.clone();

    let expected = AgentId::try_from("bad id").unwrap_err();
    for err in [builder.build().unwrap_err(), clone.build().unwrap_err()] {
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert_eq!(err.message(), expected.message());
    }
    let err = Agent::builder(String::new())
        .model_arc(ScriptedModel::new([]))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn internal_and_backend_tool_errors_are_not_leaked_to_the_model() {
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "internal", json!({})),
            ("c2", "backend", json!({})),
            ("c3", "invalid", json!({})),
        ]),
        text("sorry"),
    ]);
    let agent = agent(Arc::clone(&model))
        .tool(FailingWith {
            name: "internal",
            code: ErrorCode::Internal,
            message: "panic at /srv/app/secret.rs",
        })
        .tool(FailingWith {
            name: "backend",
            code: ErrorCode::Backend,
            message: "postgres://admin:hunter2@db/prod refused",
        })
        .tool(FailingWith {
            name: "invalid",
            code: ErrorCode::InvalidInput,
            message: "city is required",
        })
        .build()
        .unwrap();

    agent
        .generate("Go", GenerateOptions::default())
        .await
        .unwrap();

    let sent = &model.requests()[1].messages[2];
    assert_eq!(
        results(sent),
        [
            (
                "c1".to_owned(),
                json!({"error": {"code": "internal", "message": "the tool failed (internal error)"}}),
                true
            ),
            (
                "c2".to_owned(),
                json!({"error": {"code": "backend", "message": "the tool failed (backend error)"}}),
                true
            ),
            (
                "c3".to_owned(),
                json!({"error": {"code": "invalid_input", "message": "city is required"}}),
                true
            ),
        ]
    );
}

#[tokio::test]
async fn max_parallel_tools_caps_concurrent_calls_and_keeps_order() {
    let script_calls: Vec<(String, Value)> = (0..6).map(|i| (format!("c{i}"), json!(i))).collect();
    let refs: Vec<(&str, &str, Value)> = script_calls
        .iter()
        .map(|(id, v)| (id.as_str(), "count", v.clone()))
        .collect();
    let counting = Counting::new();

    for (cap, expected_peak) in [(2, 2), (8, 6)] {
        let cap = NonZeroUsize::new(cap).unwrap();
        counting.peak.store(0, Ordering::SeqCst);
        let model = ScriptedModel::new([calls(&refs), text("done")]);
        let agent = agent(Arc::clone(&model))
            .tool_arc(Arc::clone(&counting) as Arc<dyn Tool>)
            .max_parallel_tools(cap)
            .build()
            .unwrap();
        assert_eq!(agent.max_parallel_tools(), cap);

        let output = agent
            .generate("Count", GenerateOptions::default())
            .await
            .unwrap();

        assert_eq!(
            counting.peak.load(Ordering::SeqCst),
            expected_peak,
            "cap {cap}"
        );
        let outputs: Vec<Value> = results(output.steps[0].tool_results.as_ref().unwrap())
            .into_iter()
            .map(|(_, output, _)| output)
            .collect();
        assert_eq!(outputs, (0..6).map(|i| json!(i)).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn stream_is_fused_after_run_finished() {
    use futures_core::stream::FusedStream;

    let model = ScriptedModel::new([text("Olá!")]);
    let agent = agent(model).build().unwrap();
    let mut stream = agent.stream("Oi", GenerateOptions::default());
    assert!(!stream.is_terminated());

    let mut last = None;
    while let Some(event) = stream.next().await {
        assert!(!stream.is_terminated());
        last = Some(event);
    }
    assert!(matches!(last, Some(RunEvent::RunFinished { .. })));
    assert!(stream.is_terminated());
    assert!(stream.next().await.is_none());
    assert!(stream.is_terminated());
}

#[tokio::test]
async fn builder_clones_share_configuration() {
    let model = ScriptedModel::new([text("a"), text("b")]);
    let base = agent(Arc::clone(&model)).instructions("Be brief.");
    let first = base.clone().build().unwrap();
    let second = base.max_steps(NonZeroU32::new(3).unwrap()).build().unwrap();

    assert_eq!(first.id(), second.id());
    assert_eq!(first.max_steps(), krusta_agent::DEFAULT_MAX_STEPS);
    assert_eq!(second.max_steps().get(), 3);
    first
        .generate("Oi", GenerateOptions::default())
        .await
        .unwrap();
    second
        .generate("Oi", GenerateOptions::default())
        .await
        .unwrap();
    let requests = model.requests();
    assert_eq!(requests[0].system.as_deref(), Some("Be brief."));
    assert_eq!(requests[1].system.as_deref(), Some("Be brief."));
}

#[test]
fn input_collects_messages_in_order() {
    let input: krusta_agent::AgentInput = [Message::user("a"), Message::assistant("b")]
        .into_iter()
        .collect();
    let roles: Vec<Role> = input.messages().iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::User, Role::Assistant]);
}
