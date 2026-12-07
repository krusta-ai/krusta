//! Trace spans of agent runs (`AgentBuilder::traces`).

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions, OnInvalidOutput, StructuringModel};
use krusta_core::connector::TraceExporter;
use krusta_core::event::RunEvent;
use krusta_core::id::{RunId, ThreadId, ToolName};
use krusta_core::principal::Caller;
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::scope::Scope;
use krusta_core::tool::{ToolApprovalResponse, ToolContext, TypedTool};
use krusta_core::trace::{SpanKind, SpanRecord, SpanStatus, attr};
use krusta_core::{Error, ErrorCode, Result, async_trait};
use serde_json::{Value, json};
use support::{Echo, FailingWith, Hanging, ScriptedModel, calls, text};

/// Keeps every exported batch.
#[derive(Default)]
struct Recorder {
    batches: Mutex<Vec<Vec<SpanRecord>>>,
}

impl Recorder {
    fn batches(&self) -> Vec<Vec<SpanRecord>> {
        self.batches.lock().unwrap().clone()
    }

    /// The only batch: one run exports once.
    fn single(&self) -> Vec<SpanRecord> {
        let batches = self.batches();
        assert_eq!(batches.len(), 1, "one batch per run");
        batches.into_iter().next().unwrap()
    }
}

#[async_trait]
impl TraceExporter for Recorder {
    async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
        self.batches.lock().unwrap().push(spans.to_vec());
        Ok(())
    }
}

/// Always fails.
struct Broken;

#[async_trait]
impl TraceExporter for Broken {
    async fn export(&self, _spans: &[SpanRecord]) -> Result<()> {
        Err(Error::backend("collector down"))
    }
}

fn traced(model: Arc<ScriptedModel>, recorder: &Arc<Recorder>) -> krusta_agent::AgentBuilder {
    Agent::builder("support")
        .model_arc(model)
        .traces(Arc::clone(recorder) as Arc<dyn TraceExporter>)
}

fn named<'a>(spans: &'a [SpanRecord], name: &str) -> Vec<&'a SpanRecord> {
    spans.iter().filter(|s| s.name == name).collect()
}

fn root(spans: &[SpanRecord]) -> &SpanRecord {
    let roots: Vec<_> = spans
        .iter()
        .filter(|s| s.parent_span_id.is_none())
        .collect();
    assert_eq!(roots.len(), 1, "one root");
    roots[0]
}

fn attr_of<'a>(span: &'a SpanRecord, key: &str) -> &'a Value {
    assert!(
        span.attributes.contains_key(key),
        "`{}` has no `{key}`",
        span.name
    );
    &span.attributes[key]
}

fn error(message: &str) -> SpanStatus {
    SpanStatus::Error {
        message: message.into(),
    }
}

#[tokio::test]
async fn a_run_with_one_tool_call_produces_the_genai_span_tree() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([calls(&[("call_1", "echo", json!({"q": 1}))]), text("done")]);
    let agent = traced(model, &recorder)
        .tool_arc(Echo::new("echo"))
        .build()
        .unwrap();
    let options = GenerateOptions::default()
        .with_run_id(RunId::try_from("run_1").unwrap())
        .with_thread(ThreadId::try_from("t_1").unwrap());

    let output = agent.generate("Hi", options).await.unwrap();

    let spans = recorder.single();
    assert_eq!(spans.len(), 4, "root, chat, tool, chat");
    let root = root(&spans);
    assert_eq!(output.trace_id.as_ref(), Some(&root.trace_id));
    for span in &spans {
        assert_eq!(span.trace_id, root.trace_id);
        assert!(span.start_time_unix_nano <= span.end_time_unix_nano);
        assert_eq!(span.status, SpanStatus::Ok, "{}", span.name);
        if span.span_id != root.span_id {
            assert_eq!(span.parent_span_id.as_ref(), Some(&root.span_id));
            assert!(span.start_time_unix_nano >= root.start_time_unix_nano);
            assert!(span.end_time_unix_nano <= root.end_time_unix_nano);
        }
    }
    let ids: std::collections::HashSet<_> = spans.iter().map(|s| &s.span_id).collect();
    assert_eq!(ids.len(), 4, "distinct span ids");

    assert_eq!(root.name, "invoke_agent support");
    assert_eq!(root.kind, SpanKind::Agent);
    assert_eq!(attr_of(root, attr::GEN_AI_OPERATION_NAME), "invoke_agent");
    assert_eq!(attr_of(root, attr::GEN_AI_AGENT_NAME), "support");
    assert_eq!(attr_of(root, attr::KRUSTA_RUN_ID), "run_1");
    assert_eq!(attr_of(root, attr::GEN_AI_CONVERSATION_ID), "t_1");
    assert_eq!(attr_of(root, attr::KRUSTA_SPAN_KIND), "agent");
    for span in &spans {
        assert_eq!(
            attr_of(span, attr::KRUSTA_TENANT_ID),
            "default",
            "{}",
            span.name
        );
    }
    // calls(): 5 + 1, text(): 10 + 2.
    assert_eq!(attr_of(root, attr::GEN_AI_USAGE_INPUT_TOKENS), 15);
    assert_eq!(attr_of(root, attr::GEN_AI_USAGE_OUTPUT_TOKENS), 3);

    let chats = named(&spans, "chat scripted");
    assert_eq!(chats.len(), 2);
    let mut chats = chats;
    chats.sort_by_key(|s| s.start_time_unix_nano);
    for chat in &chats {
        assert_eq!(chat.kind, SpanKind::Model);
        assert_eq!(attr_of(chat, attr::GEN_AI_OPERATION_NAME), "chat");
        assert_eq!(attr_of(chat, attr::GEN_AI_PROVIDER_NAME), "fake");
        assert_eq!(attr_of(chat, attr::GEN_AI_REQUEST_MODEL), "scripted");
        assert_eq!(attr_of(chat, attr::KRUSTA_SPAN_KIND), "model");
    }
    assert_eq!(attr_of(chats[0], attr::GEN_AI_USAGE_INPUT_TOKENS), 5);
    assert_eq!(attr_of(chats[0], attr::GEN_AI_USAGE_OUTPUT_TOKENS), 1);
    assert_eq!(attr_of(chats[1], attr::GEN_AI_USAGE_INPUT_TOKENS), 10);

    let tool = named(&spans, "execute_tool echo");
    assert_eq!(tool.len(), 1);
    let tool = tool[0];
    assert_eq!(tool.kind, SpanKind::Tool);
    assert_eq!(attr_of(tool, attr::GEN_AI_OPERATION_NAME), "execute_tool");
    assert_eq!(attr_of(tool, attr::GEN_AI_TOOL_NAME), "echo");
    assert_eq!(attr_of(tool, attr::GEN_AI_TOOL_CALL_ID), "call_1");
    assert_eq!(attr_of(tool, attr::KRUSTA_SPAN_KIND), "tool");
    assert!(tool.start_time_unix_nano >= chats[0].end_time_unix_nano);
    assert!(tool.end_time_unix_nano <= chats[1].start_time_unix_nano);
}

#[derive(serde::Deserialize, schemars::JsonSchema)]
#[expect(dead_code, reason = "deserialization target; `x` is never read")]
struct Point {
    x: i32,
}

#[tokio::test]
async fn stream_exports_before_run_finished_and_runner_and_generate_as_trace() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text("a"), text("b"), text(r#"{"x": 1}"#)]);
    let agent = traced(model, &recorder).build().unwrap();

    let mut stream = agent.stream("Hi", GenerateOptions::default());
    while let Some(event) = stream.next().await {
        if matches!(event, RunEvent::RunFinished { .. }) {
            assert_eq!(recorder.batches().len(), 1, "exported before RunFinished");
        }
    }

    let input = RunInput::new(
        RunId::try_from("run_srv").unwrap(),
        vec![krusta_core::message::Message::user("Hi")],
    );
    let events: Vec<RunEvent> = agent.start(input).await.unwrap().collect().await;
    assert!(matches!(events.last(), Some(RunEvent::RunFinished { .. })));

    agent
        .generate_as::<Point>("Point?", GenerateOptions::default())
        .await
        .unwrap();

    let batches = recorder.batches();
    assert_eq!(batches.len(), 3, "stream, runner, generate_as");
    for batch in &batches {
        assert_eq!(batch.len(), 2, "root and one chat");
        assert_eq!(root(batch).status, SpanStatus::Ok);
    }
    assert_eq!(
        attr_of(root(&batches[1]), attr::KRUSTA_RUN_ID),
        "run_srv",
        "the runner traces under the server's run id"
    );
    assert_ne!(
        batches[0][0].trace_id, batches[1][0].trace_id,
        "one trace per run"
    );
    // The runner announces the trace right after `RunStarted`, so a server can store it.
    assert_eq!(events[0], RunEvent::RunStarted);
    assert_eq!(
        events[1],
        RunEvent::TraceStarted {
            trace_id: root(&batches[1]).trace_id.clone(),
            root_span_id: root(&batches[1]).span_id.clone(),
        }
    );
}

#[tokio::test]
async fn model_error_sets_error_status_on_the_chat_and_root_spans() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([Err(Error::rate_limited("slow down"))]);
    let agent = traced(model, &recorder).build().unwrap();

    let err = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::RateLimited);

    let spans = recorder.single();
    assert_eq!(spans.len(), 2);
    assert_eq!(root(&spans).status, error("run failed: rate_limited"));
    let chat = named(&spans, "chat scripted");
    assert_eq!(chat[0].status, error("model call failed: rate_limited"));
    assert!(
        chat[0]
            .attributes
            .get(attr::GEN_AI_USAGE_INPUT_TOKENS)
            .is_none()
    );
}

#[tokio::test]
async fn tool_error_sets_error_status_on_the_tool_span_with_the_code_only() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([
        calls(&[
            ("c1", "fails", json!({})),
            ("c2", "db", json!({})),
            ("c3", "nope", json!({})),
        ]),
        text("sorry"),
    ]);
    let agent = traced(model, &recorder)
        .tool(FailingWith {
            name: "fails",
            code: ErrorCode::Tool,
            message: "disk full",
        })
        .tool(FailingWith {
            name: "db",
            code: ErrorCode::Backend,
            message: "postgres://admin:secret@db",
        })
        .build()
        .unwrap();

    agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();

    let spans = recorder.single();
    assert_eq!(
        root(&spans).status,
        SpanStatus::Ok,
        "tool errors never fail the run"
    );
    assert_eq!(
        named(&spans, "execute_tool fails")[0].status,
        error("tool failed: tool")
    );
    assert_eq!(
        named(&spans, "execute_tool db")[0].status,
        error("tool failed: backend")
    );
    assert_eq!(
        named(&spans, "execute_tool nope")[0].status,
        error("tool failed: not_found")
    );
    let all = serde_json::to_string(&spans).unwrap();
    assert!(
        !all.contains("disk full") && !all.contains("secret"),
        "{all}"
    );
}

#[tokio::test]
async fn dropping_the_stream_exports_open_spans_as_cancelled() {
    let recorder = Arc::new(Recorder::default());
    let agent = Agent::builder("support")
        .model(Hanging {
            dropped: Arc::new(AtomicBool::new(false)),
        })
        .traces(Arc::clone(&recorder) as Arc<dyn TraceExporter>)
        .build()
        .unwrap();

    let mut stream = agent.stream("Hi", GenerateOptions::default());
    assert_eq!(stream.next().await, Some(RunEvent::RunStarted));
    assert!(matches!(
        stream.next().await,
        Some(RunEvent::TraceStarted { .. })
    ));
    assert!(matches!(
        stream.next().await,
        Some(RunEvent::TextDelta { .. })
    ));
    assert_eq!(recorder.batches().len(), 0, "nothing exported mid-run");

    drop(stream);
    wait_for_export(&recorder).await;

    let spans = recorder.single();
    assert_eq!(spans.len(), 2, "root and the chat in flight");
    for span in &spans {
        assert_eq!(span.status, error("cancelled"), "{}", span.name);
    }
    assert_eq!(root(&spans).name, "invoke_agent support");
    assert_eq!(named(&spans, "chat hanging").len(), 1);
}

#[tokio::test]
async fn export_errors_do_not_fail_the_run() {
    let model = ScriptedModel::new([text("ok")]);
    let agent = Agent::builder("support")
        .model_arc(model)
        .traces(Arc::new(Broken))
        .build()
        .unwrap();

    let output = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.text, "ok");
}

#[test]
fn without_an_exporter_the_agent_reports_no_tracing() {
    let agent = Agent::builder("support")
        .model_arc(ScriptedModel::new([text("ok")]))
        .build()
        .unwrap();
    assert!(format!("{agent:?}").contains("traces: false"));
}

/// Waits for the batch exported by a task spawned from `Drop`.
async fn wait_for_export(recorder: &Recorder) {
    for _ in 0..200 {
        if !recorder.batches().is_empty() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn spans_never_carry_an_invalid_structured_answer() {
    const MARKER: &str = "MODEL-OUTPUT-MARKER-7f3a";
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text(&format!("not json {MARKER}"))]);
    let agent = traced(model, &recorder).build().unwrap();
    let mut options = GenerateOptions::default();
    options.structured_retries = 0;

    let err = agent
        .generate_as::<Point>("Point?", options)
        .await
        .err()
        .unwrap();
    assert!(err.message().contains(MARKER), "the caller still gets it");

    let spans = recorder.single();
    let root_status = &root(&spans).status;
    assert!(
        matches!(root_status, SpanStatus::Error { message }
            if message.starts_with("the model's answer does not match the output schema")),
        "{root_status:?}"
    );
    let all = serde_json::to_string(&spans).unwrap();
    assert!(!all.contains(MARKER), "{all}");
}

#[tokio::test]
async fn model_backend_errors_are_redacted_on_chat_and_root_spans() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([Err(Error::backend("postgres://admin:secret@db"))]);
    let agent = traced(model, &recorder).build().unwrap();

    let err = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    let spans = recorder.single();
    assert_eq!(root(&spans).status, error("run failed: backend"));
    assert_eq!(
        named(&spans, "chat scripted")[0].status,
        error("model call failed: backend")
    );
    assert!(!serde_json::to_string(&spans).unwrap().contains("secret"));
}

#[tokio::test]
async fn spans_never_carry_the_message_of_a_model_error() {
    const MARKER: &str = "PROVIDER-ECHO-MARKER-91c2";
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([Err(Error::invalid_input(format!("bad request: {MARKER}")))]);
    let agent = traced(model, &recorder).build().unwrap();

    let err = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap_err();
    assert!(err.message().contains(MARKER), "the caller still gets it");

    let spans = recorder.single();
    assert_eq!(root(&spans).status, error("run failed: invalid_input"));
    assert_eq!(
        named(&spans, "chat scripted")[0].status,
        error("model call failed: invalid_input")
    );
    let all = serde_json::to_string(&spans).unwrap();
    assert!(!all.contains(MARKER), "{all}");
}

/// A typed tool whose argument is a number.
struct Double;

#[derive(serde::Deserialize, schemars::JsonSchema)]
struct DoubleInput {
    n: i64,
}

#[async_trait]
impl TypedTool for Double {
    type Input = DoubleInput;
    type Output = i64;
    const NAME: ToolName = ToolName::from_static("double");
    const DESCRIPTION: &'static str = "Doubles a number.";

    async fn run(&self, _ctx: &ToolContext, input: DoubleInput) -> Result<i64> {
        Ok(input.n * 2)
    }
}

#[tokio::test]
async fn spans_never_carry_the_model_arguments_quoted_by_a_tool_error() {
    const MARKER: &str = "MODEL-ARGUMENT-MARKER-5d0e";
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([
        calls(&[("c1", "double", json!({"n": MARKER}))]),
        text("sorry"),
    ]);
    let agent = traced(model, &recorder).tool(Double).build().unwrap();

    let output = agent
        .generate("Double it", GenerateOptions::default())
        .await
        .unwrap();
    let fed_back = serde_json::to_string(&output.messages).unwrap();
    assert!(
        fed_back.contains(MARKER),
        "the model still sees the full message"
    );

    let spans = recorder.single();
    assert_eq!(
        named(&spans, "execute_tool double")[0].status,
        error("tool failed: invalid_input")
    );
    let all = serde_json::to_string(&spans).unwrap();
    assert!(!all.contains(MARKER), "{all}");
}

#[test]
fn dropping_an_unpolled_stream_outside_a_runtime_does_not_panic() {
    let recorder = Arc::new(Recorder::default());
    let agent = traced(ScriptedModel::new([text("ok")]), &recorder)
        .build()
        .unwrap();

    drop(agent.stream("Hi", GenerateOptions::default()));

    assert_eq!(recorder.batches().len(), 0, "no runtime: spans are dropped");
}

#[tokio::test]
async fn dropping_an_unpolled_stream_exports_a_cancelled_root() {
    let recorder = Arc::new(Recorder::default());
    let agent = traced(ScriptedModel::new([text("ok")]), &recorder)
        .build()
        .unwrap();

    drop(agent.stream("Hi", GenerateOptions::default()));
    wait_for_export(&recorder).await;

    let spans = recorder.single();
    assert_eq!(spans.len(), 1, "only the root");
    assert_eq!(root(&spans).status, error("cancelled"));
}

#[tokio::test]
async fn a_dropped_generate_future_exports_cancelled_spans() {
    let recorder = Arc::new(Recorder::default());
    let dropped = Arc::new(AtomicBool::new(false));
    let agent = Agent::builder("support")
        .model(Hanging {
            dropped: Arc::clone(&dropped),
        })
        .traces(Arc::clone(&recorder) as Arc<dyn TraceExporter>)
        .build()
        .unwrap();

    let timed_out = tokio::time::timeout(
        Duration::from_millis(20),
        agent.generate("Hi", GenerateOptions::default()),
    )
    .await;
    assert!(timed_out.is_err(), "the model hangs");
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    wait_for_export(&recorder).await;

    let spans = recorder.single();
    assert_eq!(spans.len(), 2, "root and the chat in flight");
    for span in &spans {
        assert_eq!(span.status, error("cancelled"), "{}", span.name);
    }
    assert_eq!(named(&spans, "chat hanging").len(), 1);
}

#[tokio::test]
async fn without_an_exporter_the_output_has_no_trace_id() {
    let agent = Agent::builder("support")
        .model_arc(ScriptedModel::new([text("Hello")]))
        .build()
        .unwrap();
    let output = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(output.trace_id, None);
}

#[tokio::test]
async fn a_resumed_run_returns_the_trace_id_of_its_new_segment() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Refunded.")]);
    let agent = traced(model, &recorder)
        .tool_arc(Echo::new("refund"))
        .require_approval("refund")
        .build()
        .unwrap();

    let suspended = agent
        .generate("Refund A1", GenerateOptions::default())
        .await
        .unwrap();
    let resumed = agent
        .resume(&suspended.run.id, ToolApprovalResponse::approve_all())
        .await
        .unwrap();

    let batches = recorder.batches();
    assert_eq!(batches.len(), 2, "one batch per segment");
    assert_eq!(
        suspended.trace_id.as_ref(),
        Some(&root(&batches[0]).trace_id)
    );
    assert_eq!(resumed.trace_id.as_ref(), Some(&root(&batches[1]).trace_id));
    assert_ne!(suspended.trace_id, resumed.trace_id);
    // The run record names the latest segment's trace and root span (RFC 0017).
    assert_eq!(suspended.run.trace_id, suspended.trace_id);
    assert_eq!(
        suspended.run.root_span_id.as_ref(),
        Some(&root(&batches[0]).span_id)
    );
    assert_eq!(resumed.run.trace_id, resumed.trace_id);
    assert_eq!(
        resumed.run.root_span_id.as_ref(),
        Some(&root(&batches[1]).span_id)
    );
}

#[tokio::test]
async fn a_resumed_stream_announces_its_new_trace_first() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))]), text("Refunded.")]);
    let agent = traced(model, &recorder)
        .tool_arc(Echo::new("refund"))
        .require_approval("refund")
        .build()
        .unwrap();

    let suspended = agent
        .generate("Refund A1", GenerateOptions::default())
        .await
        .unwrap();
    let events: Vec<RunEvent> = agent
        .resume_stream(&suspended.run.id, ToolApprovalResponse::approve_all())
        .unwrap()
        .collect()
        .await;

    let batches = recorder.batches();
    assert_eq!(
        events[0],
        RunEvent::TraceStarted {
            trace_id: root(&batches[1]).trace_id.clone(),
            root_span_id: root(&batches[1]).span_id.clone(),
        }
    );
}

#[tokio::test]
async fn without_an_exporter_no_trace_is_announced() {
    let agent = Agent::builder("support")
        .model_arc(ScriptedModel::new([text("Hello"), text("Hello")]))
        .build()
        .unwrap();
    let events: Vec<RunEvent> = agent
        .stream("Hi", GenerateOptions::default())
        .collect()
        .await;
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, RunEvent::TraceStarted { .. }))
    );
    let output = agent
        .generate("Hi", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!((output.run.trace_id, output.run.root_span_id), (None, None));
}

#[tokio::test]
async fn a_structured_fallback_marks_the_root_span_without_the_answer() {
    const MARKER: &str = "MODEL-OUTPUT-MARKER-91c2";
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text(&format!("not json {MARKER}"))]);
    let agent = traced(model, &recorder).build().unwrap();
    let options = GenerateOptions::default()
        .with_structured_retries(0)
        .with_on_invalid_output(OnInvalidOutput::Fallback(json!({"x": 0})));

    let result = agent.generate_as::<Point>("Point?", options).await.unwrap();
    assert!(result.invalid.is_some());

    let spans = recorder.single();
    let root = root(&spans);
    assert_eq!(root.status, SpanStatus::Ok);
    assert_eq!(attr_of(root, attr::KRUSTA_OUTPUT_FALLBACK), &json!(true));
    let all = serde_json::to_string(&spans).unwrap();
    assert!(!all.contains(MARKER), "{all}");
}

#[tokio::test]
async fn a_parsed_structured_answer_has_no_fallback_mark() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text(r#"{"x": 1}"#)]);
    let agent = traced(model, &recorder).build().unwrap();

    agent
        .generate_as::<Point>("Point?", GenerateOptions::default())
        .await
        .unwrap();

    let spans = recorder.single();
    assert!(
        !root(&spans)
            .attributes
            .contains_key(attr::KRUSTA_OUTPUT_FALLBACK)
    );
}

#[tokio::test]
async fn structuring_calls_are_chat_spans_of_the_run() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text("x is one")]);
    let structurer = ScriptedModel::new([text(r#"{"x": 1}"#)]);
    let agent = traced(model, &recorder).build().unwrap();
    let options = GenerateOptions::default()
        .with_structuring_model(StructuringModel::from_arc(structurer as _));

    let result = agent.generate_as::<Point>("Point?", options).await.unwrap();

    let spans = recorder.single();
    assert_eq!(
        named(&spans, "chat scripted").len(),
        2,
        "agent and structuring calls"
    );
    let root = root(&spans);
    assert_eq!(
        attr_of(root, attr::GEN_AI_USAGE_INPUT_TOKENS),
        &json!(result.output.usage().input_tokens)
    );
}

#[tokio::test]
async fn stream_as_exports_before_done_with_structuring_spans() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([text("x is one")]);
    let structurer = ScriptedModel::new([text(r#"{"x": 1}"#)]);
    let agent = traced(model, &recorder).build().unwrap();
    let options = GenerateOptions::default()
        .with_structuring_model(StructuringModel::from_arc(structurer as _));

    let mut stream = agent.stream_as::<Point>("Point?", options);
    let mut done = false;
    let mut traces = Vec::new();
    let mut first = Vec::new();
    while let Some(event) = stream.next().await {
        match event {
            krusta_agent::StructuredEvent::Done(result) => {
                assert!(result.is_ok());
                assert_eq!(recorder.batches().len(), 1, "exported before Done");
                done = true;
            }
            krusta_agent::StructuredEvent::Run(event) => {
                if first.len() < 2 {
                    first.push(event.clone());
                }
                if matches!(event, RunEvent::TraceStarted { .. }) {
                    traces.push(event);
                }
            }
            _ => {}
        }
    }

    assert!(done);
    let spans = recorder.single();
    // Right after `RunStarted`, once: the structuring call does not announce its own.
    let announced = RunEvent::TraceStarted {
        trace_id: root(&spans).trace_id.clone(),
        root_span_id: root(&spans).span_id.clone(),
    };
    assert_eq!(first, [RunEvent::RunStarted, announced.clone()]);
    assert_eq!(traces, [announced]);
    assert_eq!(named(&spans, "chat scripted").len(), 2);
    assert_eq!(root(&spans).status, SpanStatus::Ok);
}

/// RFC 0011: every span of a run carries the run's tenant, so trace readers can keep each
/// tenant's traces apart.
#[tokio::test]
async fn every_span_carries_the_tenant_of_the_run() {
    let recorder = Arc::new(Recorder::default());
    let model = ScriptedModel::new([calls(&[("call_1", "echo", json!({"q": 1}))]), text("done")]);
    let agent = traced(model, &recorder)
        .tool_arc(Echo::new("echo"))
        .build()
        .unwrap();
    let caller = Caller::new(None, Scope::tenant("acme".try_into().unwrap()));
    let options = GenerateOptions::default().with_context(RequestContext::new(caller));

    agent.generate("Hi", options).await.unwrap();

    let spans = recorder.single();
    assert_eq!(spans.len(), 4);
    for span in &spans {
        assert_eq!(
            attr_of(span, attr::KRUSTA_TENANT_ID),
            "acme",
            "{}",
            span.name
        );
    }
}
