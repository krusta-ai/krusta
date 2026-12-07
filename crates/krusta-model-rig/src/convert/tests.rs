use super::*;
use krusta_core::connector::ModelSettings;
use krusta_core::id::ToolCallId;
use krusta_core::message::{BlobKey, BlobRef};
use rig_core::serde_json::{self, json};

fn call_id(id: &str) -> ToolCallId {
    ToolCallId::try_from(id).unwrap()
}

fn request(messages: Vec<Message>) -> ModelRequest {
    ModelRequest {
        system: None,
        messages,
        tools: vec![],
        output_schema: None,
        settings: ModelSettings::default(),
    }
}

fn tool_call_part() -> ContentPart {
    ContentPart::ToolCall {
        call_id: call_id("call_1"),
        name: ToolName::from_static("get_weather"),
        arguments: json!({"city": "Recife"}),
    }
}

fn history(req: &CompletionRequest) -> Vec<rig::Message> {
    req.chat_history.iter().map(|m| (**m).clone()).collect()
}

// --- request: every ContentPart -------------------------------------------------------

#[test]
fn system_prompt_comes_first() {
    let mut req = request(vec![Message::user("hi")]);
    req.system = Some("be brief".into());
    let out = to_rig_request(&req).unwrap();
    assert_eq!(
        history(&out),
        vec![rig::Message::system("be brief"), rig::Message::user("hi")]
    );
}

#[test]
fn system_messages_join_their_text() {
    let msg = Message::new(
        Role::System,
        vec![ContentPart::text("a"), ContentPart::text("b")],
    );
    let out = to_rig_request(&request(vec![msg, Message::user("hi")])).unwrap();
    assert_eq!(history(&out)[0], rig::Message::system("ab"));
}

#[test]
fn text_part_in_user_and_assistant() {
    let out = to_rig_request(&request(vec![
        Message::user("q"),
        Message::assistant("a"),
        Message::user("q2"),
    ]))
    .unwrap();
    let h = history(&out);
    assert_eq!(h[0], rig::Message::user("q"));
    assert_eq!(h[1], rig::Message::assistant("a"));
}

#[test]
fn image_parts_by_url_and_base64() {
    let msg = Message::new(
        Role::User,
        vec![
            ContentPart::Image {
                media_type: "image/png".into(),
                source: MediaSource::Url {
                    url: "https://example.com/a.png".into(),
                },
            },
            ContentPart::Image {
                media_type: "image/jpeg".into(),
                source: MediaSource::Base64 {
                    data: "aGk=".into(),
                },
            },
        ],
    );
    let out = to_rig_request(&request(vec![msg])).unwrap();
    let rig::Message::User { content } = &history(&out)[0] else {
        panic!("expected a user message");
    };
    let UserContent::Image(url) = &content[0] else {
        panic!("expected an image");
    };
    assert_eq!(
        url.data,
        DocumentSourceKind::url("https://example.com/a.png")
    );
    assert_eq!(url.media_type, Some(ImageMediaType::PNG));
    let UserContent::Image(b64) = &content[1] else {
        panic!("expected an image");
    };
    assert_eq!(b64.data, DocumentSourceKind::base64("aGk="));
    assert_eq!(b64.media_type, Some(ImageMediaType::JPEG));
}

#[test]
fn unknown_image_media_type_is_unsupported() {
    let msg = Message::new(
        Role::User,
        vec![ContentPart::Image {
            media_type: "image/x-bogus".into(),
            source: MediaSource::Base64 {
                data: "aGk=".into(),
            },
        }],
    );
    let err = to_rig_request(&request(vec![msg])).unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
}

#[test]
fn blob_and_unknown_image_sources_are_unsupported() {
    let blob = MediaSource::Blob {
        blob: BlobRef::new(BlobKey::try_from("runs/run_1/media/0").unwrap(), 3),
    };
    for source in [blob, MediaSource::Unknown] {
        let msg = Message::new(
            Role::User,
            vec![ContentPart::Image {
                media_type: "image/png".into(),
                source,
            }],
        );
        let err = to_rig_request(&request(vec![msg])).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unsupported);
    }
}

#[test]
fn reasoning_and_tool_call_in_assistant() {
    let assistant = Message::new(
        Role::Assistant,
        vec![
            ContentPart::Reasoning {
                text: "think".into(),
            },
            tool_call_part(),
        ],
    );
    let out = to_rig_request(&request(vec![Message::user("q"), assistant])).unwrap();
    let rig::Message::Assistant(turn) = &history(&out)[1] else {
        panic!("expected an assistant message");
    };
    assert_eq!(turn.content[0], AssistantContent::reasoning("think"));
    let AssistantContent::ToolCall(call) = &turn.content[1] else {
        panic!("expected a tool call");
    };
    assert_eq!(call.id.wire(), "call_1");
    assert_eq!(call.function.name.as_str(), "get_weather");
    assert_eq!(call.function.arguments_value(), json!({"city": "Recife"}));
}

#[test]
fn tool_results_name_their_call_and_keep_is_error() {
    let assistant = Message::new(Role::Assistant, vec![tool_call_part()]);
    let results = Message::new(
        Role::Tool,
        vec![
            ContentPart::ToolResult {
                call_id: call_id("call_1"),
                output: json!({"celsius": 29}),
                is_error: false,
            },
            ContentPart::ToolResult {
                call_id: call_id("call_1"),
                output: json!("boom"),
                is_error: true,
            },
        ],
    );
    let out = to_rig_request(&request(vec![Message::user("q"), assistant, results])).unwrap();
    let rig::Message::User { content } = &history(&out)[2] else {
        panic!("expected a user message");
    };
    let UserContent::ToolResult(ok) = &content[0] else {
        panic!("expected a tool result");
    };
    assert_eq!(ok.call.wire(), "call_1");
    assert_eq!(ok.name.as_str(), "get_weather");
    assert!(!ok.is_error);
    assert_eq!(
        ok.content,
        vec![ToolResultContent::json(json!({"celsius": 29}))]
    );
    let UserContent::ToolResult(failed) = &content[1] else {
        panic!("expected a tool result");
    };
    assert!(failed.is_error);
    assert_eq!(failed.content, vec![ToolResultContent::text("boom")]);
}

#[test]
fn tool_result_without_its_call_is_invalid_input() {
    let results = Message::new(
        Role::Tool,
        vec![ContentPart::ToolResult {
            call_id: call_id("nope"),
            output: json!(1),
            is_error: false,
        }],
    );
    let err = to_rig_request(&request(vec![results])).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

#[test]
fn misplaced_parts_are_invalid_input() {
    let image = ContentPart::Image {
        media_type: "image/png".into(),
        source: MediaSource::Base64 {
            data: "aGk=".into(),
        },
    };
    let result = ContentPart::ToolResult {
        call_id: call_id("call_1"),
        output: json!(1),
        is_error: false,
    };
    let cases = [
        (Role::System, image),
        (Role::User, tool_call_part()),
        (Role::User, ContentPart::Reasoning { text: "r".into() }),
        (Role::Tool, ContentPart::text("t")),
        (Role::Assistant, result),
    ];
    for (role, part) in cases {
        let messages = vec![
            Message::new(Role::Assistant, vec![tool_call_part()]),
            Message::new(role, vec![part]),
        ];
        let err = to_rig_request(&request(messages)).unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{role:?}: {err}");
    }
}

#[test]
fn empty_conversation_or_message_is_invalid_input() {
    assert_eq!(
        to_rig_request(&request(vec![])).unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    // A system prompt alone is still an empty conversation.
    let mut system_only = request(vec![]);
    system_only.system = Some("be brief".into());
    let err = to_rig_request(&system_only).unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert_eq!(err.message(), "a model request needs at least one message");
    let empty = Message::new(Role::User, vec![]);
    assert_eq!(
        to_rig_request(&request(vec![empty])).unwrap_err().code(),
        ErrorCode::InvalidInput
    );
}

#[test]
fn part_names_are_the_wire_tags() {
    let image = ContentPart::Image {
        media_type: "image/png".into(),
        source: MediaSource::Base64 {
            data: "aGk=".into(),
        },
    };
    let result = ContentPart::ToolResult {
        call_id: call_id("call_1"),
        output: json!(1),
        is_error: true,
    };
    let parts = [
        ContentPart::text("t"),
        ContentPart::Reasoning { text: "r".into() },
        image,
        tool_call_part(),
        result,
        ContentPart::Unknown,
    ];
    for part in parts {
        let tag = serde_json::to_value(&part).unwrap()["type"].clone();
        assert_eq!(json!(part_name(&part)), tag, "{part:?}");
    }
    let err = misplaced(&ContentPart::Reasoning { text: "r".into() }, Role::User);
    assert_eq!(
        err.message(),
        "a reasoning part cannot appear in a user message"
    );
    let err = unknown_part(&ContentPart::Unknown);
    assert_eq!(err.code(), ErrorCode::Unsupported);
    assert_eq!(
        err.message(),
        "content part unknown is not supported by the rig adapter"
    );
}

// --- request: tools, schema, settings -------------------------------------------------

#[test]
fn tools_schema_and_settings() {
    let mut req = request(vec![Message::user("q")]);
    req.tools = vec![
        ToolSpec::new(
            ToolName::from_static("get_weather"),
            "Weather.",
            json!({"type": "object", "properties": {"city": {"type": "string"}}}),
        )
        .with_output_schema(json!({"type": "number"})),
    ];
    req.output_schema = Some(json!({"type": "object"}));
    req.settings = ModelSettings::default()
        .with_temperature(0.7)
        .with_max_output_tokens(256)
        .with_stop(vec!["END".into()]);
    let out = to_rig_request(&req).unwrap();
    assert_eq!(out.tools.len(), 1);
    assert_eq!(out.tools[0].name.as_str(), "get_weather");
    assert_eq!(out.tools[0].description, "Weather.");
    assert_eq!(
        out.tools[0].parameters["properties"]["city"]["type"],
        "string"
    );
    assert_eq!(
        out.output_schema.as_ref().map(|s| s.as_value().clone()),
        Some(json!({"type": "object"}))
    );
    assert_eq!(out.temperature, Some(0.7));
    assert_eq!(out.max_tokens, Some(256));
    assert_eq!(out.options.stop, vec!["END".to_owned()]);
}

#[test]
fn schemas_are_sent_without_a_root_dollar_schema() {
    let schema = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "properties": {"to": {"$ref": "#/$defs/City"}},
        "$defs": {"City": {"type": "string"}}
    });
    let expected = json!({
        "type": "object",
        "properties": {"to": {"$ref": "#/$defs/City"}},
        "$defs": {"City": {"type": "string"}}
    });
    let mut req = request(vec![Message::user("q")]);
    req.tools = vec![ToolSpec::new(
        ToolName::from_static("plan_trip"),
        "Plan.",
        schema.clone(),
    )];
    req.output_schema = Some(schema);
    let out = to_rig_request(&req).unwrap();
    assert_eq!(out.tools[0].parameters, expected);
    assert_eq!(
        out.output_schema.as_ref().map(|s| s.as_value().clone()),
        Some(expected)
    );
    // A boolean schema has no keywords to drop.
    assert_eq!(without_meta_schema(json!(true)), json!(true));
}

#[test]
fn non_schema_output_schema_and_nan_temperature_are_invalid_input() {
    let mut req = request(vec![Message::user("q")]);
    req.output_schema = Some(json!(42));
    assert_eq!(
        to_rig_request(&req).unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    let mut req = request(vec![Message::user("q")]);
    req.settings.temperature = Some(f32::NAN);
    assert_eq!(
        to_rig_request(&req).unwrap_err().code(),
        ErrorCode::InvalidInput
    );
}

// --- response -------------------------------------------------------------------------

fn response(
    choice: Vec<AssistantContent>,
    reason: Option<rig::FinishReason>,
) -> CompletionResponse {
    let usage = rig::Usage::new().input_tokens(10).output_tokens(4);
    let origin = rig_core::message::Origin::new("mock", "mock", "m");
    CompletionResponse::new(choice, usage, origin, Value::Null).with_optional_finish_reason(reason)
}

#[test]
fn response_maps_every_assistant_block() {
    let mut redacted = Reasoning::new("");
    redacted.redacted = true;
    let choice = vec![
        AssistantContent::reasoning("think"),
        AssistantContent::Reasoning(redacted),
        AssistantContent::text("hello"),
        AssistantContent::tool_call(
            "call_1",
            "get_weather".try_into().unwrap(),
            json!({"city": "Recife"}),
        ),
        AssistantContent::image_base64("aGk=", Some(ImageMediaType::PNG), None),
    ];
    let out = from_rig_response(response(choice, Some(rig::FinishReason::ToolCalls))).unwrap();
    assert_eq!(out.message.role, Role::Assistant);
    assert_eq!(
        out.message.content,
        vec![
            ContentPart::Reasoning {
                text: "think".into()
            },
            ContentPart::text("hello"),
            tool_call_part(),
            ContentPart::Image {
                media_type: "image/png".into(),
                source: MediaSource::Base64 {
                    data: "aGk=".into()
                },
            },
        ]
    );
    assert_eq!(out.finish_reason, FinishReason::ToolCalls);
    assert_eq!(
        out.usage,
        Usage {
            input_tokens: 10,
            output_tokens: 4
        }
    );
}

#[test]
fn malformed_tool_arguments_are_passed_as_the_raw_string() {
    let call = AssistantContent::tool_call("c", "t".try_into().unwrap(), json!("{\"a\":"));
    let out = from_rig_response(response(vec![call], Some(rig::FinishReason::ToolCalls))).unwrap();
    let ContentPart::ToolCall { arguments, .. } = &out.message.content[0] else {
        panic!("expected a tool call");
    };
    assert_eq!(arguments, &json!("{\"a\":"));
}

#[test]
fn unusable_tool_calls_keep_the_validation_error_as_source() {
    let call = AssistantContent::tool_call("bad id", "t".try_into().unwrap(), json!({}));
    let err =
        from_rig_response(response(vec![call], Some(rig::FinishReason::ToolCalls))).unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model);
    assert!(std::error::Error::source(&err).is_some());
}

#[test]
fn finish_reason_mapping() {
    use rig::FinishReason as R;
    let cases = [
        (Some(R::Stop), false, FinishReason::Stop),
        (Some(R::Stop), true, FinishReason::ToolCalls),
        (None, false, FinishReason::Stop),
        (None, true, FinishReason::ToolCalls),
        (Some(R::Length), false, FinishReason::Length),
        (Some(R::ToolCalls), true, FinishReason::ToolCalls),
        (Some(R::ContentFilter), false, FinishReason::ContentFilter),
        (
            Some(R::Other("pause_turn".into())),
            false,
            FinishReason::Other,
        ),
    ];
    for (reason, has_call, expected) in cases {
        assert_eq!(
            from_rig_finish_reason(reason.as_ref(), has_call),
            expected,
            "{reason:?} {has_call}"
        );
    }
}

#[test]
fn reported_failure_is_a_model_error_unless_filtered() {
    let mut failed = response(
        vec![AssistantContent::text("x")],
        Some(rig::FinishReason::Stop),
    );
    failed.error = Some("the provider ended the reply with a tool call it never finished".into());
    assert_eq!(
        from_rig_response(failed).unwrap_err().code(),
        ErrorCode::Model
    );

    let mut filtered = response(vec![], Some(rig::FinishReason::ContentFilter));
    filtered.error = Some("Provider finish_reason: content_filter".into());
    let out = from_rig_response(filtered).unwrap();
    assert_eq!(out.finish_reason, FinishReason::ContentFilter);
}

// --- errors ---------------------------------------------------------------------------

#[test]
fn provider_errors_keep_their_kind() {
    use rig_core::http_client::StatusCode;
    let cases = [
        (StatusCode::UNAUTHORIZED, ErrorCode::Unauthorized),
        (StatusCode::TOO_MANY_REQUESTS, ErrorCode::RateLimited),
        (StatusCode::GATEWAY_TIMEOUT, ErrorCode::Timeout),
        (StatusCode::BAD_REQUEST, ErrorCode::InvalidInput),
        (StatusCode::SERVICE_UNAVAILABLE, ErrorCode::Backend),
    ];
    for (status, code) in cases {
        let err = from_provider_error(ProviderError::from_http_response(status, "{}"));
        assert_eq!(err.code(), code, "{status}");
    }
    assert_eq!(
        from_provider_error(ProviderError::Stalled(std::time::Duration::from_secs(1))).code(),
        ErrorCode::Timeout
    );
    assert_eq!(
        from_provider_error(ProviderError::Response("bad".into())).code(),
        ErrorCode::Model
    );
    assert_eq!(
        from_provider_error(ProviderError::request("cannot build")).code(),
        ErrorCode::InvalidInput
    );
}

#[test]
fn a_krusta_error_inside_a_transport_failure_keeps_its_code() {
    use rig_core::http_client;
    for code in [
        ErrorCode::Unauthorized,
        ErrorCode::RateLimited,
        ErrorCode::Timeout,
    ] {
        let wrapped = [
            http_client::Error::permanent(Error::new(code, "credential said no")),
            http_client::Error::transient(Error::new(code, "credential said no")),
        ];
        for http in wrapped {
            let err = from_provider_error(ProviderError::Http(Arc::new(http)));
            assert_eq!(err.code(), code);
            assert_eq!(err.message(), "credential said no");
        }
    }
    // A transport failure without one is still classified by its retry verdict.
    let plain = http_client::Error::transient("connection reset");
    assert_eq!(
        from_provider_error(ProviderError::Http(Arc::new(plain))).code(),
        ErrorCode::Backend
    );
}

// --- stream items ---------------------------------------------------------------------

#[test]
fn stream_items_become_events() {
    use rig_core::streaming::{Part, PartKind};
    let part = Part::new(0);
    let call = AssistantContent::tool_call(
        "call_1",
        "get_weather".try_into().unwrap(),
        json!({"city": "Recife"}),
    );
    let cases = [
        (
            StreamEvent::Text {
                part,
                text: "hi".into(),
            },
            Some(ModelEvent::TextDelta { text: "hi".into() }),
        ),
        (
            StreamEvent::Reasoning {
                part,
                text: "hm".into(),
            },
            Some(ModelEvent::ReasoningDelta { text: "hm".into() }),
        ),
        (
            StreamEvent::Text {
                part,
                text: String::new(),
            },
            None,
        ),
        (
            StreamEvent::Start {
                part,
                kind: PartKind::ToolCall,
                name: None,
            },
            None,
        ),
        (
            StreamEvent::Arguments {
                part,
                json: "{\"ci".into(),
            },
            None,
        ),
        (
            StreamEvent::End {
                part,
                content: AssistantContent::text("hi"),
            },
            None,
        ),
        (
            StreamEvent::End {
                part,
                content: call,
            },
            Some(ModelEvent::ToolCall {
                call_id: call_id("call_1"),
                name: ToolName::from_static("get_weather"),
                arguments: json!({"city": "Recife"}),
            }),
        ),
    ];
    for (event, expected) in cases {
        assert_eq!(
            from_stream_item(Item::Event(event.clone())).unwrap(),
            expected,
            "{event:?}"
        );
    }
}
