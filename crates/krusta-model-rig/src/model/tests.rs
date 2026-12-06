//! End-to-end tests through faked HTTP clients: the request JSON each provider receives and
//! the Krusta result. No network.

use futures_util::StreamExt;
use krusta_core::ErrorCode;
use krusta_core::connector::{
    FinishReason, ModelEvent, ModelProvider, ModelRequest, ModelSettings,
};
use krusta_core::id::{ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::Usage;
use krusta_core::tool::ToolSpec;
use rig_core::http_client::{Bytes, StatusCode};
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::gemini::GeminiConfig;
use rig_core::providers::ollama::OllamaConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::test_utils::{CapturedHttpRequest, MockHttpResponse, SequencedHttpClient};
use serde_json::{Value, json};

use crate::RigModel;
use crate::providers::{anthropic_on, gemini_on, ollama_on, openai_on};

// --- fixtures -------------------------------------------------------------------------

fn weather_tool() -> ToolSpec {
    ToolSpec {
        name: ToolName::from_static("get_weather"),
        description: "Current weather in a city.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"]
        }),
        output_schema: None,
        requires_approval: false,
    }
}

fn weather_call() -> ContentPart {
    ContentPart::ToolCall {
        call_id: ToolCallId::try_from("call_1").unwrap(),
        name: ToolName::from_static("get_weather"),
        arguments: json!({"city": "Recife"}),
    }
}

/// A conversation with a finished tool round, a tool and settings.
fn request() -> ModelRequest {
    ModelRequest {
        system: Some("You are terse.".into()),
        messages: vec![
            Message::user("Weather in Recife?"),
            Message::new(Role::Assistant, vec![weather_call()]),
            Message::new(
                Role::Tool,
                vec![ContentPart::ToolResult {
                    call_id: ToolCallId::try_from("call_1").unwrap(),
                    output: json!({"celsius": 29}),
                    is_error: false,
                }],
            ),
            Message::user("And tomorrow?"),
        ],
        tools: vec![weather_tool()],
        output_schema: None,
        settings: ModelSettings {
            temperature: Some(0.5),
            max_output_tokens: Some(100),
            stop: vec![],
        },
    }
}

fn sse(events: &[Value]) -> MockHttpResponse {
    let body = sse_body(events);
    MockHttpResponse::success_typed(Bytes::from(body), "text/event-stream")
}

fn sse_body(events: &[Value]) -> String {
    events.iter().fold(String::new(), |mut body, event| {
        body.push_str("data: ");
        body.push_str(&event.to_string());
        body.push_str("\n\n");
        body
    })
}

fn json_reply(body: &Value) -> MockHttpResponse {
    MockHttpResponse::success_typed(Bytes::from(body.to_string()), "application/json")
}

fn body(request: &CapturedHttpRequest) -> Value {
    serde_json::from_slice(&request.body).unwrap()
}

fn only_request(http: &SequencedHttpClient) -> CapturedHttpRequest {
    let requests = http.requests();
    assert_eq!(requests.len(), 1);
    requests.into_iter().next().unwrap()
}

async fn collect(model: &RigModel, request: &ModelRequest) -> Vec<krusta_core::Result<ModelEvent>> {
    model.stream(request).await.unwrap().collect().await
}

fn anthropic(http: &SequencedHttpClient) -> RigModel {
    anthropic_on(
        &AnthropicConfig::new("test-key").connect(http.clone()),
        "claude-sonnet-4-6".into(),
    )
    .unwrap()
}

fn openai(http: &SequencedHttpClient) -> RigModel {
    openai_on(
        &OpenAIConfig::new("test-key").connect(http.clone()),
        "gpt-5.2".into(),
    )
    .unwrap()
}

fn ollama(http: &SequencedHttpClient) -> RigModel {
    ollama_on(
        &OllamaConfig::new()
            .with_base_url("http://ollama.test:11434")
            .connect(http.clone()),
        "qwen3".into(),
    )
    .unwrap()
}

// --- Anthropic ------------------------------------------------------------------------

fn assert_anthropic_request(sent: &CapturedHttpRequest, stream: bool) {
    assert_eq!(sent.uri, "https://api.anthropic.com/v1/messages");
    assert_eq!(sent.headers["x-api-key"], "test-key");
    let body = body(sent);
    assert_eq!(body["model"], "claude-sonnet-4-6");
    assert_eq!(body["max_tokens"], 100);
    assert_eq!(body["temperature"], 0.5);
    assert_eq!(body["stream"].as_bool().unwrap_or(false), stream);
    assert_eq!(body["system"][0]["text"], "You are terse.", "{body}");
    assert_eq!(body["tools"][0]["name"], "get_weather");
    assert_eq!(
        body["tools"][0]["input_schema"]["required"],
        json!(["city"])
    );
    assert_anthropic_messages(&body);
}

fn assert_anthropic_messages(body: &Value) {
    let messages = body["messages"].as_array().unwrap();
    // Anthropic joins the tool result and the next user text into one user turn.
    assert_eq!(messages.len(), 3, "{body}");
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["role"], "assistant");
    assert_eq!(messages[1]["content"][0]["type"], "tool_use");
    assert_eq!(messages[1]["content"][0]["id"], "call_1");
    assert_eq!(
        messages[1]["content"][0]["input"],
        json!({"city": "Recife"})
    );
    assert_eq!(messages[2]["role"], "user");
    assert_eq!(messages[2]["content"][0]["type"], "tool_result");
    assert_eq!(messages[2]["content"][0]["tool_use_id"], "call_1");
    assert_eq!(messages[2]["content"][1]["text"], "And tomorrow?");
}

#[tokio::test]
async fn anthropic_generate() {
    let http = SequencedHttpClient::new([json_reply(&json!({
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-sonnet-4-6",
        "content": [
            {"type": "text", "text": "Checking."},
            {"type": "tool_use", "id": "toolu_2", "name": "get_weather", "input": {"city": "Recife"}}
        ],
        "stop_reason": "tool_use",
        "stop_sequence": null,
        "usage": {"input_tokens": 50, "output_tokens": 12}
    }))]);
    let model = anthropic(&http);
    assert_eq!(model.info().provider, "anthropic");

    let response = model.generate(&request()).await.unwrap();

    assert_anthropic_request(&only_request(&http), false);
    assert_eq!(response.message.role, Role::Assistant);
    assert_eq!(
        response.message.content,
        vec![
            ContentPart::text("Checking."),
            ContentPart::ToolCall {
                call_id: ToolCallId::try_from("toolu_2").unwrap(),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            },
        ]
    );
    assert_eq!(response.finish_reason, FinishReason::ToolCalls);
    assert_eq!(
        response.usage,
        Usage {
            input_tokens: 50,
            output_tokens: 12
        }
    );
}

#[tokio::test]
async fn anthropic_stream_buffers_a_split_tool_call() {
    let http = SequencedHttpClient::new([sse(&[
        json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "model": "claude-sonnet-4-6", "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 50, "output_tokens": 0}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "Need tool."}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "Check"}}),
        json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "ing."}}),
        json!({"type": "content_block_stop", "index": 1}),
        json!({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "toolu_2", "name": "get_weather", "input": {}}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "{\"ci"}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "ty\": \"Rec"}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "ife\"}"}}),
        json!({"type": "content_block_stop", "index": 2}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use", "stop_sequence": null}, "usage": {"output_tokens": 12}}),
        json!({"type": "message_stop"}),
    ])]);
    let model = anthropic(&http);

    let events = collect(&model, &request()).await;

    assert_anthropic_request(&only_request(&http), true);
    let events: Vec<ModelEvent> = events.into_iter().map(Result::unwrap).collect();
    assert_eq!(
        events,
        vec![
            ModelEvent::ReasoningDelta {
                text: "Need tool.".into()
            },
            ModelEvent::TextDelta {
                text: "Check".into()
            },
            ModelEvent::TextDelta {
                text: "ing.".into()
            },
            ModelEvent::ToolCall {
                call_id: ToolCallId::try_from("toolu_2").unwrap(),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            },
            ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 50,
                    output_tokens: 12
                },
            },
        ]
    );
}

#[tokio::test]
async fn anthropic_sends_stop_sequences_and_images() {
    let http = SequencedHttpClient::new([json_reply(&json!({
        "id": "msg_1", "type": "message", "role": "assistant", "model": "claude-sonnet-4-6",
        "content": [{"type": "text", "text": "A cat"}],
        "stop_reason": "stop_sequence", "stop_sequence": "END",
        "usage": {"input_tokens": 5, "output_tokens": 2}
    }))]);
    let mut req = ModelRequest {
        system: None,
        messages: vec![Message::new(
            Role::User,
            vec![
                ContentPart::text("What is it?"),
                ContentPart::Image {
                    media_type: "image/png".into(),
                    source: krusta_core::message::MediaSource::Base64 {
                        data: "aGk=".into(),
                    },
                },
            ],
        )],
        tools: vec![],
        output_schema: None,
        settings: ModelSettings::default(),
    };
    req.settings.stop = vec!["END".into()];

    let response = anthropic(&http).generate(&req).await.unwrap();

    let body = body(&only_request(&http));
    assert_eq!(body["stop_sequences"], json!(["END"]), "{body}");
    let image = &body["messages"][0]["content"][1];
    assert_eq!(image["type"], "image", "{body}");
    assert_eq!(image["source"]["type"], "base64");
    assert_eq!(image["source"]["media_type"], "image/png");
    assert_eq!(image["source"]["data"], "aGk=");
    assert_eq!(response.message.text(), "A cat");
    assert_eq!(response.finish_reason, FinishReason::Stop);
}

#[tokio::test]
async fn provider_errors_are_mapped() {
    let http = SequencedHttpClient::new([MockHttpResponse::ErrorResponse(
        StatusCode::TOO_MANY_REQUESTS,
        Bytes::from(
            r#"{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}"#,
        ),
    )]);
    let err = anthropic(&http).generate(&request()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::RateLimited, "{err}");
    assert!(!err.to_string().contains("test-key"));

    let http = SequencedHttpClient::new([MockHttpResponse::ErrorResponse(
        StatusCode::UNAUTHORIZED,
        Bytes::from(
            r#"{"type":"error","error":{"type":"authentication_error","message":"bad key"}}"#,
        ),
    )]);
    let err = anthropic(&http).generate(&request()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized, "{err}");
}

#[tokio::test]
async fn invalid_requests_fail_before_sending() {
    let http = SequencedHttpClient::new([]);
    let model = anthropic(&http);
    let mut req = request();
    req.messages
        .push(Message::new(Role::User, vec![weather_call()]));
    assert_eq!(
        model.generate(&req).await.unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        model.stream(&req).await.err().map(|err| err.code()),
        Some(ErrorCode::InvalidInput)
    );
    assert_eq!(http.requests().len(), 0);
}

#[tokio::test]
async fn a_stream_error_ends_the_stream_without_finish() {
    let http = SequencedHttpClient::new([sse(&[
        json!({"type": "message_start", "message": {"id": "msg_1", "type": "message", "role": "assistant", "content": [], "model": "claude-sonnet-4-6", "stop_reason": null, "stop_sequence": null, "usage": {"input_tokens": 5, "output_tokens": 0}}}),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hi"}}),
        json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}),
    ])]);
    let events = collect(&anthropic(&http), &request()).await;
    assert_eq!(
        events[0].as_ref().unwrap(),
        &ModelEvent::TextDelta { text: "Hi".into() }
    );
    let last = events.last().unwrap();
    assert!(last.is_err(), "{events:?}");
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, Ok(ModelEvent::Finish { .. }))),
        "{events:?}"
    );
}

// --- OpenAI (Responses API) -----------------------------------------------------------

fn assert_openai_request(sent: &CapturedHttpRequest, stream: bool) {
    assert_eq!(sent.uri, "https://api.openai.com/v1/responses");
    assert_eq!(sent.headers["authorization"], "Bearer test-key");
    let body = body(sent);
    assert_eq!(body["model"], "gpt-5.2");
    assert_eq!(body["max_output_tokens"], 100, "{body}");
    assert_eq!(body["temperature"], 0.5);
    assert_eq!(body["stream"].as_bool().unwrap_or(false), stream);
    assert_eq!(body["instructions"], "You are terse.", "{body}");
    assert_eq!(body["tools"][0]["name"], "get_weather");
    let input = body["input"].as_array().unwrap();
    let call = input
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap_or_else(|| panic!("no function_call in {body}"));
    assert_eq!(call["call_id"], "call_1");
    assert_eq!(call["name"], "get_weather");
    let output = input
        .iter()
        .find(|item| item["type"] == "function_call_output")
        .unwrap_or_else(|| panic!("no function_call_output in {body}"));
    assert_eq!(output["call_id"], "call_1");
}

#[tokio::test]
async fn openai_generate() {
    let http = SequencedHttpClient::new([json_reply(&json!({
        "id": "resp_1",
        "object": "response",
        "created_at": 0,
        "status": "completed",
        "model": "gpt-5.2",
        "output": [
            {"type": "message", "id": "msg_1", "role": "assistant", "status": "completed",
             "content": [{"type": "output_text", "text": "Sunny.", "annotations": []}]}
        ],
        "tools": [],
        "usage": {"input_tokens": 40, "output_tokens": 3, "total_tokens": 43}
    }))]);
    let model = openai(&http);
    assert_eq!(model.info().provider, "openai");

    let response = model.generate(&request()).await.unwrap();

    assert_openai_request(&only_request(&http), false);
    assert_eq!(response.message.content, vec![ContentPart::text("Sunny.")]);
    assert_eq!(response.finish_reason, FinishReason::Stop);
    assert_eq!(
        response.usage,
        Usage {
            input_tokens: 40,
            output_tokens: 3
        }
    );
}

#[tokio::test]
async fn openai_stream_buffers_a_split_tool_call() {
    let call_item = |arguments: &str, status: &str| {
        json!({"type": "function_call", "id": "fc_1", "call_id": "call_9", "name": "get_weather",
               "arguments": arguments, "status": status})
    };
    let http = SequencedHttpClient::new([sse(&[
        json!({"type": "response.created", "response": {"id": "resp_1", "object": "response", "created_at": 0, "status": "in_progress", "model": "gpt-5.2", "output": [], "tools": []}}),
        json!({"type": "response.output_item.added", "output_index": 0, "item": call_item("", "in_progress")}),
        json!({"type": "response.function_call_arguments.delta", "output_index": 0, "delta": "{\"city\":"}),
        json!({"type": "response.function_call_arguments.delta", "output_index": 0, "delta": "\"Recife\"}"}),
        json!({"type": "response.output_item.done", "output_index": 0, "item": call_item("{\"city\":\"Recife\"}", "completed")}),
        json!({"type": "response.completed", "response": {"id": "resp_1", "object": "response", "created_at": 0, "status": "completed", "model": "gpt-5.2",
               "output": [call_item("{\"city\":\"Recife\"}", "completed")], "tools": [],
               "usage": {"input_tokens": 40, "output_tokens": 9, "total_tokens": 49}}}),
    ])]);

    let events = collect(&openai(&http), &request()).await;

    assert_openai_request(&only_request(&http), true);
    let events: Vec<ModelEvent> = events.into_iter().map(Result::unwrap).collect();
    assert_eq!(
        events,
        vec![
            ModelEvent::ToolCall {
                call_id: ToolCallId::try_from("call_9").unwrap(),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            },
            ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 40,
                    output_tokens: 9
                },
            },
        ]
    );
}

#[tokio::test]
async fn openai_responses_refuses_stop_sequences_as_unsupported() {
    let http = SequencedHttpClient::new([]);
    let mut req = request();
    req.settings.stop = vec!["END".into()];
    let err = openai(&http).generate(&req).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported, "{err}");
    assert_eq!(http.requests().len(), 0);
}

// --- Ollama (OpenAI-compatible Chat Completions) --------------------------------------

#[tokio::test]
async fn ollama_stream_chat_completions_with_stop() {
    let chunk = |delta: Value, finish: Option<&str>| {
        json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": "qwen3",
               "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
    };
    let mut events = vec![
        chunk(json!({"role": "assistant", "content": "Hel"}), None),
        chunk(json!({"content": "lo"}), None),
        chunk(
            json!({"tool_calls": [{"index": 0, "id": "call_5", "type": "function",
                                     "function": {"name": "get_weather", "arguments": "{\"ci"}}]}),
            None,
        ),
        chunk(
            json!({"tool_calls": [{"index": 0, "function": {"arguments": "ty\":\"Recife\"}"}}]}),
            None,
        ),
        chunk(json!({}), Some("tool_calls")),
    ];
    events.push(json!({"id": "c1", "object": "chat.completion.chunk", "created": 0, "model": "qwen3",
                       "choices": [], "usage": {"prompt_tokens": 7, "completion_tokens": 5, "total_tokens": 12}}));
    let mut body = sse_body(&events);
    body.push_str("data: [DONE]\n\n");
    let http = SequencedHttpClient::new([MockHttpResponse::success_typed(
        Bytes::from(body),
        "text/event-stream",
    )]);
    let mut req = request();
    req.settings.stop = vec!["END".into()];
    let model = ollama(&http);
    assert_eq!(model.info().provider, "ollama");

    let events = collect(&model, &req).await;

    let sent = only_request(&http);
    assert_eq!(sent.uri, "http://ollama.test:11434/v1/chat/completions");
    let sent = body_of(&sent);
    assert_eq!(sent["stop"], json!(["END"]), "{sent}");
    assert_eq!(sent["messages"][0]["role"], "system");
    assert_eq!(
        sent["messages"][2]["tool_calls"][0]["id"], "call_1",
        "{sent}"
    );
    assert_eq!(sent["messages"][3]["role"], "tool");
    assert_eq!(sent["messages"][3]["tool_call_id"], "call_1");
    let events: Vec<ModelEvent> = events.into_iter().map(Result::unwrap).collect();
    assert_eq!(
        events,
        vec![
            ModelEvent::TextDelta { text: "Hel".into() },
            ModelEvent::TextDelta { text: "lo".into() },
            ModelEvent::ToolCall {
                call_id: ToolCallId::try_from("call_5").unwrap(),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            },
            ModelEvent::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage: Usage {
                    input_tokens: 7,
                    output_tokens: 5
                },
            },
        ]
    );
}

fn body_of(request: &CapturedHttpRequest) -> Value {
    body(request)
}

// --- Gemini ---------------------------------------------------------------------------

/// A schemars-style input schema: a `$schema` dialect and a `$defs` reference.
fn schemars_tool() -> ToolSpec {
    ToolSpec {
        name: ToolName::from_static("plan_trip"),
        description: "Plan a trip.".into(),
        input_schema: json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "title": "PlanTrip",
            "type": "object",
            "properties": {"to": {"$ref": "#/$defs/City"}},
            "required": ["to"],
            "$defs": {"City": {"type": "string", "enum": ["Recife", "Olinda"]}}
        }),
        output_schema: None,
        requires_approval: false,
    }
}

#[tokio::test]
async fn gemini_tool_schemas_drop_dollar_schema_and_keep_defs() {
    let reply = json!({
        "candidates": [{"content": {"role": "model", "parts": [{"text": "ok"}]}, "finishReason": "STOP"}],
        "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 1, "totalTokenCount": 4}
    });
    let http = SequencedHttpClient::new([json_reply(&reply)]);
    let model = gemini_on(
        &GeminiConfig::new("test-key").connect(http.clone()),
        "gemini-2.5-flash".into(),
    )
    .unwrap();
    let mut request = ModelRequest {
        system: None,
        messages: vec![Message::user("Plan it.")],
        tools: vec![schemars_tool()],
        output_schema: None,
        settings: ModelSettings::default(),
    };
    request.output_schema = Some(schemars_tool().input_schema);
    let response = model.generate(&request).await.unwrap();
    assert_eq!(response.message.text(), "ok");

    let sent = body(&only_request(&http));
    let declared = &sent["tools"][0]["functionDeclarations"][0];
    assert_eq!(declared["name"], "plan_trip");
    // Rig sends full JSON Schema as `parametersJsonSchema`, which takes `$defs`/`$ref`.
    let parameters = &declared["parametersJsonSchema"];
    assert!(parameters.get("$schema").is_none(), "{parameters}");
    assert_eq!(parameters["properties"]["to"]["$ref"], "#/$defs/City");
    assert_eq!(parameters["$defs"]["City"]["type"], "string");
    let output = &sent["generationConfig"]["responseJsonSchema"];
    assert!(output.get("$schema").is_none(), "{output}");
    assert_eq!(output["$defs"]["City"]["type"], "string");
}
