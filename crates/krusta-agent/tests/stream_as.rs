//! `Agent::stream_as`: run events, partial answers, completed array elements, `Reset` and
//! `Done`.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unnecessary_wraps,
    reason = "tests fail loudly on errors; helpers return what the script takes"
)]

mod support;

use std::sync::Arc;

use futures_util::StreamExt;
use krusta_agent::{
    Agent, GenerateOptions, OnInvalidOutput, SchemaInjection, StructuredEvent, StructuringModel,
};
use krusta_core::connector::{FinishReason, ModelResponse};
use krusta_core::event::RunEvent;
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::{ErrorCode, Result};
use serde::Deserialize;
use serde_json::{Value, json};
use support::{Echo, ScriptedModel, calls, text, usage};

#[derive(Debug, PartialEq, Deserialize, schemars::JsonSchema)]
struct Weather {
    city: String,
    celsius: f64,
}

/// An answer streamed as one text delta per chunk, then the given tool calls.
fn chunks(chunks: &[&str], tool_calls: &[(&str, &str, Value)]) -> Result<ModelResponse> {
    let mut content: Vec<ContentPart> = chunks
        .iter()
        .map(|chunk| ContentPart::Text {
            text: (*chunk).to_owned(),
        })
        .collect();
    content.extend(
        tool_calls
            .iter()
            .map(|(id, name, arguments)| ContentPart::ToolCall {
                call_id: ToolCallId::try_from(*id).unwrap(),
                name: ToolName::try_from(*name).unwrap(),
                arguments: arguments.clone(),
            }),
    );
    let finish_reason = if tool_calls.is_empty() {
        FinishReason::Stop
    } else {
        FinishReason::ToolCalls
    };
    Ok(ModelResponse {
        message: Message::new(Role::Assistant, content),
        finish_reason,
        usage: usage(10, 2),
    })
}

fn agent(model: &Arc<ScriptedModel>) -> Agent {
    Agent::builder("structured")
        .model_arc(Arc::clone(model) as _)
        .tool_arc(Echo::new("lookup"))
        .build()
        .unwrap()
}

/// A compact view of an event, to compare sequences.
#[derive(Debug, PartialEq)]
enum Seen {
    Started,
    Text(String),
    Call(String),
    Usage,
    Message(Role),
    Result,
    Partial(Value),
    Element(usize, Value),
    Reset(u32),
    Done,
}

async fn collect<T: std::fmt::Debug>(
    mut stream: krusta_agent::StructuredStream<T>,
) -> (Vec<Seen>, Result<krusta_agent::Structured<T>>) {
    let mut seen = Vec::new();
    let mut done = None;
    while let Some(event) = stream.next().await {
        assert!(done.is_none(), "nothing after Done");
        seen.push(match event {
            StructuredEvent::Run(RunEvent::RunStarted) => Seen::Started,
            StructuredEvent::Run(RunEvent::TextDelta { text }) => Seen::Text(text),
            StructuredEvent::Run(RunEvent::ToolCall { name, .. }) => Seen::Call(name.to_string()),
            StructuredEvent::Run(RunEvent::Usage { .. }) => Seen::Usage,
            StructuredEvent::Run(RunEvent::Message { message }) => Seen::Message(message.role),
            StructuredEvent::Run(RunEvent::ToolResult { .. }) => Seen::Result,
            StructuredEvent::Partial(value) => Seen::Partial(value),
            StructuredEvent::Element { index, value } => Seen::Element(index, value),
            StructuredEvent::Reset { attempt } => Seen::Reset(attempt),
            StructuredEvent::Done(result) => {
                done = Some(result);
                Seen::Done
            }
            other => panic!("unexpected event {other:?}"),
        });
    }
    (seen, done.expect("the stream ends with Done"))
}

fn text_of(seen: &[Seen]) -> Vec<&Seen> {
    seen.iter()
        .filter(|s| matches!(s, Seen::Partial(_) | Seen::Element(..) | Seen::Reset(_)))
        .collect()
}

#[tokio::test]
async fn an_array_streams_partials_and_each_completed_element_once() {
    let model = ScriptedModel::new([chunks(&["[{\"n\"", ": 1}", ", {\"n\": 2", "}]"], &[])]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Vec<Value>>("List", GenerateOptions::default())).await;

    assert_eq!(done.unwrap().value, [json!({"n": 1}), json!({"n": 2})]);
    assert_eq!(
        seen,
        [
            Seen::Started,
            Seen::Text("[{\"n\"".into()),
            Seen::Partial(json!([{}])),
            Seen::Text(": 1}".into()),
            Seen::Partial(json!([{"n": 1}])),
            Seen::Text(", {\"n\": 2".into()),
            Seen::Partial(json!([{"n": 1}, {}])),
            Seen::Element(0, json!({"n": 1})),
            Seen::Text("}]".into()),
            Seen::Partial(json!([{"n": 1}, {"n": 2}])),
            Seen::Element(1, json!({"n": 2})),
            Seen::Usage,
            Seen::Message(Role::Assistant),
            Seen::Done,
        ]
    );
}

#[tokio::test]
async fn a_request_that_calls_tools_resets_its_partials() {
    let model = ScriptedModel::new([
        chunks(&["[1, "], &[("c1", "lookup", json!({}))]),
        chunks(&["{\"city\": \"Rec", "ife\", \"celsius\": 29}"], &[]),
    ]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Weather>("Weather?", GenerateOptions::default())).await;

    assert_eq!(done.unwrap().value.city, "Recife");
    let reset = seen.iter().position(|s| *s == Seen::Reset(1)).unwrap();
    assert_eq!(seen[reset - 1], Seen::Usage);
    assert_eq!(seen[reset + 1], Seen::Message(Role::Assistant));
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!([1])),
            &Seen::Element(0, json!(1)),
            &Seen::Reset(1),
            &Seen::Partial(json!({"city": "Rec"})),
            &Seen::Partial(json!({"city": "Recife", "celsius": 29})),
        ]
    );
}

#[tokio::test]
async fn a_request_with_tool_calls_but_no_partials_sends_no_reset() {
    let model = ScriptedModel::new([
        calls(&[("c1", "lookup", json!({}))]),
        text(r#"{"city": "Recife", "celsius": 29}"#),
    ]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Weather>("Weather?", GenerateOptions::default())).await;

    assert!(done.is_ok());
    assert!(!seen.iter().any(|s| matches!(s, Seen::Reset(_))));
    assert!(seen.contains(&Seen::Result), "tool results are run events");
}

#[tokio::test]
async fn a_correction_starts_the_next_attempt() {
    let model = ScriptedModel::new([
        text(r#"{"city": "Recife"}"#),
        text(r#"{"city": "Recife", "celsius": 29}"#),
    ]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Weather>("Weather?", GenerateOptions::default())).await;

    assert_eq!(done.unwrap().value.celsius, 29.0);
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!({"city": "Recife"})),
            &Seen::Reset(2),
            &Seen::Partial(json!({"city": "Recife", "celsius": 29})),
        ]
    );
    let messages = seen
        .iter()
        .filter(|s| matches!(s, Seen::Message(_)))
        .count();
    assert_eq!(messages, 2, "the correction is not yielded");
}

#[tokio::test]
async fn a_failed_run_ends_with_done_err_and_a_fallback_with_done_ok() {
    let model = ScriptedModel::new([text("no"), text("still no")]);
    let (_, done) = collect(agent(&model).stream_as::<Weather>(
        "Weather?",
        GenerateOptions::default().with_structured_retries(1),
    ))
    .await;
    assert_eq!(done.unwrap_err().code(), ErrorCode::Model);

    let model = ScriptedModel::new([text("no")]);
    let (_, done) = collect(
        agent(&model).stream_as::<Option<Weather>>(
            "Weather?",
            GenerateOptions::default()
                .with_structured_retries(0)
                .with_on_invalid_output(OnInvalidOutput::Fallback(Value::Null)),
        ),
    )
    .await;
    let done = done.unwrap();
    assert_eq!(done.value, None);
    assert!(done.invalid.is_some());
}

#[tokio::test]
async fn the_final_answer_call_replaces_the_text_partials() {
    let model = ScriptedModel::new([chunks(
        &["[1, "],
        &[("c1", "final_answer", json!({"value": [1, 2]}))],
    )]);

    let (seen, done) = collect(agent(&model).stream_as::<Vec<i64>>(
        "Numbers?",
        GenerateOptions::default().with_schema_injection(SchemaInjection::FinalAnswerTool),
    ))
    .await;

    assert_eq!(done.unwrap().value, [1, 2]);
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!([1])),
            &Seen::Element(0, json!(1)),
            &Seen::Reset(1),
            &Seen::Partial(json!([1, 2])),
            &Seen::Element(0, json!(1)),
            &Seen::Element(1, json!(2)),
        ]
    );
    let last = seen.iter().rposition(|s| *s == Seen::Element(1, json!(2)));
    assert_eq!(seen[last.unwrap() + 1], Seen::Message(Role::Assistant));
}

#[tokio::test]
async fn a_structuring_model_gives_the_partials_and_only_its_usage() {
    let main = ScriptedModel::new([text("[9, 8]")]);
    let structurer = ScriptedModel::new([
        chunks(&["{\"city\": \"Recife\""], &[]),
        chunks(&["{\"city\": \"Recife\", ", "\"celsius\": 29}"], &[]),
    ]);

    let (seen, done) = collect(
        agent(&main).stream_as::<Weather>(
            "Weather?",
            GenerateOptions::default()
                .with_structuring_model(StructuringModel::from_arc(Arc::clone(&structurer) as _)),
        ),
    )
    .await;

    let done = done.unwrap();
    assert_eq!(done.value.celsius, 29.0);
    assert_eq!(
        seen,
        [
            Seen::Started,
            Seen::Text("[9, 8]".into()),
            Seen::Usage,
            Seen::Message(Role::Assistant),
            Seen::Partial(json!({"city": "Recife"})),
            Seen::Usage,
            Seen::Reset(2),
            Seen::Partial(json!({"city": "Recife"})),
            Seen::Partial(json!({"city": "Recife", "celsius": 29})),
            Seen::Usage,
            Seen::Done,
        ],
        "the agent's text is not parsed; structuring calls only add Usage"
    );
    let usages = seen.iter().filter(|s| **s == Seen::Usage).count();
    assert_eq!(usages, 3);
    assert_eq!(
        done.output.usage().total(),
        36,
        "the sum of the Usage events"
    );
}

#[tokio::test]
async fn invalid_input_yields_only_done() {
    let model = ScriptedModel::new([]);
    let (seen, done) = collect(agent(&model).stream_as::<Weather>(
        "Weather?",
        GenerateOptions::default().with_on_invalid_output(OnInvalidOutput::Fallback(json!(1))),
    ))
    .await;

    assert_eq!(seen, [Seen::Done]);
    assert_eq!(done.unwrap_err().code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn the_auto_fallback_resends_without_a_reset_when_nothing_was_sent() {
    let model =
        ScriptedModel::rejecting_output_schema([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Weather>("Weather?", GenerateOptions::default())).await;

    assert!(done.is_ok());
    assert!(!seen.iter().any(|s| matches!(s, Seen::Reset(_))));
    assert_eq!(model.requests().len(), 2);
}

/// Streams `[1, ` and then fails with `unsupported` while the request has an
/// `output_schema`; answers other requests with `[1, 2]`.
struct RejectsMidStream;

#[krusta_core::async_trait]
impl krusta_core::connector::ModelProvider for RejectsMidStream {
    fn info(&self) -> krusta_core::connector::ModelInfo {
        krusta_core::connector::ModelInfo {
            provider: "fake".into(),
            model: "mid-stream".into(),
        }
    }

    async fn generate(&self, _: &krusta_core::connector::ModelRequest) -> Result<ModelResponse> {
        text("[1, 2]")
    }

    async fn stream(
        &self,
        request: &krusta_core::connector::ModelRequest,
    ) -> Result<futures_core::stream::BoxStream<'static, Result<krusta_core::connector::ModelEvent>>>
    {
        use krusta_core::connector::ModelEvent;
        let events = if request.output_schema.is_some() {
            vec![
                Ok(ModelEvent::TextDelta {
                    text: "[1, ".into(),
                }),
                Err(krusta_core::Error::unsupported("output_schema")),
            ]
        } else {
            vec![
                Ok(ModelEvent::TextDelta {
                    text: "[1, 2]".into(),
                }),
                Ok(ModelEvent::Finish {
                    finish_reason: FinishReason::Stop,
                    usage: usage(1, 1),
                }),
            ]
        };
        Ok(Box::pin(futures_util::stream::iter(events)))
    }
}

#[tokio::test]
async fn a_request_sent_again_after_partials_resets_them() {
    let agent = Agent::builder("structured")
        .model(RejectsMidStream)
        .build()
        .unwrap();

    let (seen, done) =
        collect(agent.stream_as::<Vec<i64>>("Numbers?", GenerateOptions::default())).await;

    assert_eq!(done.unwrap().value, [1, 2]);
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!([1])),
            &Seen::Element(0, json!(1)),
            &Seen::Reset(1),
            &Seen::Partial(json!([1, 2])),
            &Seen::Element(0, json!(1)),
            &Seen::Element(1, json!(2)),
        ]
    );
    let reset = seen.iter().position(|s| *s == Seen::Reset(1)).unwrap();
    assert_eq!(
        seen[reset + 1],
        Seen::Text("[1, 2]".into()),
        "before the second request"
    );
}

#[tokio::test]
async fn the_stream_is_fused_and_knows_its_run() {
    let model = ScriptedModel::new([text("[]")]);
    let options =
        GenerateOptions::default().with_run_id(krusta_core::id::RunId::try_from("run-1").unwrap());
    let mut stream = agent(&model).stream_as::<Vec<i64>>("Empty", options);
    assert_eq!(stream.run_id().as_str(), "run-1");
    while stream.next().await.is_some() {}
    assert!(futures_core::stream::FusedStream::is_terminated(&stream));
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn a_root_object_sends_no_elements() {
    let model = ScriptedModel::new([chunks(
        &["{\"city\": \"Recife\", ", "\"celsius\": 29}"],
        &[],
    )]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Weather>("Weather?", GenerateOptions::default())).await;

    assert!(done.is_ok());
    assert!(!seen.iter().any(|s| matches!(s, Seen::Element(..))));
}

#[tokio::test]
async fn a_failed_structuring_call_still_reports_every_usage() {
    let main = ScriptedModel::new([text("Hot.")]);
    let structurer =
        ScriptedModel::new([text("not json"), Err(krusta_core::Error::backend("down"))]);

    let (seen, done) = collect(
        agent(&main).stream_as::<Weather>(
            "Weather?",
            GenerateOptions::default()
                .with_structuring_model(StructuringModel::from_arc(Arc::clone(&structurer) as _)),
        ),
    )
    .await;

    assert_eq!(done.unwrap_err().code(), ErrorCode::Backend);
    let usages = seen.iter().filter(|s| **s == Seen::Usage).count();
    assert_eq!(usages, 2, "the agent's call and the first structuring call");
    assert_eq!(seen.last(), Some(&Seen::Done));
}

#[tokio::test]
async fn a_tool_that_needs_approval_ends_with_unsupported() {
    let model = ScriptedModel::new([calls(&[("c1", "refund", json!({}))])]);
    let agent = Agent::builder("structured")
        .model_arc(Arc::clone(&model) as _)
        .tool_arc(Echo::new("refund"))
        .require_approval("refund")
        .build()
        .unwrap();

    // `collect` fails on a `Suspended` event.
    let (seen, done) =
        collect(agent.stream_as::<Weather>("Refund?", GenerateOptions::default())).await;

    assert_eq!(done.unwrap_err().code(), ErrorCode::Unsupported);
    assert_eq!(seen.last(), Some(&Seen::Done));
}

#[tokio::test]
async fn dropping_the_stream_cancels_the_model_request() {
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let agent = Agent::builder("structured")
        .model(support::Hanging {
            dropped: Arc::clone(&dropped),
        })
        .build()
        .unwrap();
    let mut stream = agent.stream_as::<Weather>("Weather?", GenerateOptions::default());

    // `RunStarted`, then the first text delta: the request is in flight.
    stream.next().await.unwrap();
    stream.next().await.unwrap();
    assert!(!dropped.load(std::sync::atomic::Ordering::SeqCst));
    drop(stream);

    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
}

#[tokio::test]
async fn a_wrapped_answer_streams_the_inner_array() {
    let model = ScriptedModel::new([chunks(&["{\"value\": [1, ", "2]}"], &[])]);

    let (seen, done) =
        collect(agent(&model).stream_as::<Vec<i64>>("Numbers?", GenerateOptions::default())).await;

    assert_eq!(done.unwrap().value, [1, 2]);
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!([1])),
            &Seen::Element(0, json!(1)),
            &Seen::Partial(json!([1, 2])),
            &Seen::Element(1, json!(2)),
        ]
    );
}

#[tokio::test]
async fn a_structuring_model_streams_a_wrapped_answer_after_a_correction() {
    let main = ScriptedModel::new([text("One and two.")]);
    let structurer = ScriptedModel::new([
        chunks(&["{\"value\": [\"x\""], &[]),
        chunks(&["{\"value\": [1, ", "2]}"], &[]),
    ]);

    let (seen, done) = collect(
        agent(&main).stream_as::<Vec<i64>>(
            "Numbers?",
            GenerateOptions::default()
                .with_structuring_model(StructuringModel::from_arc(Arc::clone(&structurer) as _)),
        ),
    )
    .await;

    assert_eq!(done.unwrap().value, [1, 2]);
    assert_eq!(
        text_of(&seen),
        [
            &Seen::Partial(json!(["x"])),
            &Seen::Reset(2),
            &Seen::Partial(json!([1])),
            &Seen::Element(0, json!(1)),
            &Seen::Partial(json!([1, 2])),
            &Seen::Element(1, json!(2)),
        ]
    );
}
