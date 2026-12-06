//! `Agent::generate_as`: schema sent to the model, parsing, retries and the fallback for
//! providers without `output_schema`.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;

use krusta_agent::{
    Agent, GenerateOptions, OnInvalidOutput, SchemaFormat, SchemaInjection, StructuringInput,
    StructuringModel,
};
use krusta_core::ErrorCode;
use krusta_core::message::Role;
use serde::Deserialize;
use serde_json::json;
use support::{Echo, ScriptedModel, calls, text};

#[derive(Debug, PartialEq, Deserialize, schemars::JsonSchema)]
struct Weather {
    city: String,
    celsius: f64,
}

fn agent(model: &Arc<ScriptedModel>) -> Agent {
    Agent::builder("structured")
        .instructions("Report the weather.")
        .model_arc(Arc::clone(model) as _)
        .build()
        .unwrap()
}

#[tokio::test]
async fn valid_output_is_parsed_and_the_schema_is_sent() {
    let model = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    let result = agent(&model)
        .generate_as::<Weather>("Weather?", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(
        result.value,
        Weather {
            city: "Recife".into(),
            celsius: 29.0
        }
    );
    assert_eq!(result.output.steps.len(), 1);
    assert!(result.invalid.is_none());
    let schema = model.requests()[0].output_schema.clone().unwrap();
    assert!(schema.get("$schema").is_none());
    assert_eq!(schema["properties"]["city"]["type"], "string");
    assert_eq!(
        model.requests()[0].system.as_deref(),
        Some("Report the weather.")
    );
}

#[tokio::test]
async fn fenced_json_is_accepted() {
    let model = ScriptedModel::new([text(
        "Sure:\n```json\n{\"city\": \"Olinda\", \"celsius\": 28.5}\n```",
    )]);

    let value = agent(&model)
        .generate_as::<Weather>("Weather?", GenerateOptions::default())
        .await
        .unwrap()
        .value;

    assert_eq!(value.city, "Olinda");
}

#[tokio::test]
async fn invalid_json_is_retried_with_the_error() {
    let model = ScriptedModel::new([
        text("It is hot."),
        text(r#"{"city": "Recife", "celsius": 30}"#),
    ]);

    let result = agent(&model)
        .generate_as::<Weather>("Weather?", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(
        result.value,
        Weather {
            city: "Recife".into(),
            celsius: 30.0
        }
    );
    let roles: Vec<Role> = result.output.messages.iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::Assistant, Role::User, Role::Assistant]);
    let retry = &model.requests()[1].messages;
    assert_eq!(retry.len(), 3);
    assert!(
        retry[2].text().contains("does not match"),
        "{}",
        retry[2].text()
    );
    assert_eq!(result.output.usage().total(), 24);
}

#[tokio::test]
async fn schema_mismatch_after_the_last_retry_is_a_model_error() {
    let model = ScriptedModel::new([
        text(r#"{"city": "Recife"}"#),
        text(r#"{"city": "Recife", "celsius": "hot"}"#),
    ]);

    let err = agent(&model)
        .generate_as::<Weather>("Weather?", GenerateOptions::default())
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model);
    assert!(err.message().contains("hot"), "raw text: {err}");
    assert!(err.message().contains("invalid type"), "serde error: {err}");
    assert_eq!(model.requests().len(), 2);
}

#[tokio::test]
async fn retries_can_be_turned_off() {
    let model = ScriptedModel::new([text("nope"), text(r#"{"city": "X", "celsius": 1}"#)]);

    let err = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default().with_structured_retries(0),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model);
    assert_eq!(model.requests().len(), 1);
}

#[tokio::test]
async fn unsupported_output_schema_falls_back_to_instructions() {
    let model =
        ScriptedModel::rejecting_output_schema([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    let value = agent(&model)
        .generate_as::<Weather>("Weather?", GenerateOptions::default())
        .await
        .unwrap()
        .value;

    assert_eq!(value.city, "Recife");
    let requests = model.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].output_schema.is_some());
    assert!(requests[1].output_schema.is_none());
    let system = requests[1].system.as_deref().unwrap();
    assert!(system.starts_with("Report the weather."), "{system}");
    assert!(system.contains("JSON Schema") && system.contains("celsius"));
}

#[tokio::test]
async fn max_steps_fails_without_a_retry() {
    let model = ScriptedModel::new([
        calls(&[("c1", "lookup", json!({}))]),
        text(r#"{"city": "Recife", "celsius": 29}"#),
    ]);

    let err = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default()
                .with_max_steps(std::num::NonZeroU32::MIN)
                .with_structured_retries(3),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model);
    assert!(err.message().contains("max_steps"), "{}", err.message());
    assert_eq!(model.requests().len(), 1, "no retry after max_steps");
}

fn fallback(value: serde_json::Value) -> GenerateOptions {
    GenerateOptions::default()
        .with_structured_retries(0)
        .with_on_invalid_output(OnInvalidOutput::Fallback(value))
}

#[tokio::test]
async fn fallback_completes_the_run_and_flags_the_value() {
    let model = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": "hot"}"#)]);

    let result = agent(&model)
        .generate_as::<Weather>("Weather?", fallback(json!({"city": "?", "celsius": 0})))
        .await
        .unwrap();

    assert_eq!(
        result.value,
        Weather {
            city: "?".into(),
            celsius: 0.0
        }
    );
    let invalid = result.invalid.unwrap();
    assert!(
        invalid.message.contains("invalid type"),
        "{}",
        invalid.message
    );
    assert_eq!(invalid.line, 1);
    assert_eq!(
        result.output.text,
        r#"{"city": "Recife", "celsius": "hot"}"#
    );
    assert_eq!(model.requests().len(), 1);
}

#[tokio::test]
async fn a_successful_retry_wins_over_the_fallback() {
    let model = ScriptedModel::new([
        text("It is hot."),
        text(r#"{"city": "Recife", "celsius": 30}"#),
    ]);

    let result = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            fallback(json!({"city": "?", "celsius": 0})).with_structured_retries(1),
        )
        .await
        .unwrap();

    assert_eq!(result.value.city, "Recife");
    assert!(result.invalid.is_none());
    assert_eq!(model.requests().len(), 2);
}

#[tokio::test]
async fn null_fallback_with_an_option_keeps_the_raw_text() {
    let model = ScriptedModel::new([text("It is hot in Recife.")]);

    let result = agent(&model)
        .generate_as::<Option<Weather>>("Weather?", fallback(serde_json::Value::Null))
        .await
        .unwrap();

    assert_eq!(result.value, None);
    assert!(result.invalid.is_some());
    assert_eq!(result.output.text, "It is hot in Recife.");
}

#[tokio::test]
async fn a_fallback_that_does_not_fit_the_type_fails_before_the_model_call() {
    let model = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    let err = agent(&model)
        .generate_as::<Weather>("Weather?", fallback(json!({"city": "?"})))
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(err.message().contains("fallback"), "{}", err.message());
    assert!(std::error::Error::source(&err).is_some());
    assert_eq!(model.requests().len(), 0, "no model call");
}

#[tokio::test]
async fn max_steps_fails_even_with_a_fallback() {
    let model = ScriptedModel::new([calls(&[("c1", "lookup", json!({}))])]);

    let err = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            fallback(json!({"city": "?", "celsius": 0})).with_max_steps(std::num::NonZeroU32::MIN),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Model);
    assert!(err.message().contains("max_steps"), "{}", err.message());
    assert_eq!(model.requests().len(), 1, "no retry, no fallback");
}

#[tokio::test]
async fn fallback_is_used_once_the_retries_are_spent() {
    let model = ScriptedModel::new([text("It is hot."), text(r#"{"city": "Recife"}"#)]);

    let result = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            fallback(json!({"city": "?", "celsius": 0})).with_structured_retries(1),
        )
        .await
        .unwrap();

    assert_eq!(result.value.city, "?");
    assert!(result.invalid.unwrap().message.contains("celsius"));
    assert_eq!(model.requests().len(), 2);
    let roles: Vec<Role> = result.output.messages.iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::Assistant, Role::User, Role::Assistant]);
}

fn structuring(model: &Arc<ScriptedModel>) -> StructuringModel {
    StructuringModel::from_arc(Arc::clone(model) as _)
}

#[tokio::test]
async fn a_structuring_model_turns_the_answer_into_the_value() {
    let main = ScriptedModel::new([text("It is 29 degrees in Recife.")]);
    let structurer = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    let result = agent(&main)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default().with_structuring_model(structuring(&structurer)),
        )
        .await
        .unwrap();

    assert_eq!(result.value.city, "Recife");
    assert!(result.invalid.is_none());
    assert_eq!(result.output.text, "It is 29 degrees in Recife.");
    assert_eq!(
        result.output.messages.len(),
        1,
        "structuring calls are not messages"
    );
    assert_eq!(result.output.usage().total(), 24, "both calls count");
    let main_requests = main.requests();
    assert_eq!(main_requests.len(), 1);
    assert!(
        main_requests[0].output_schema.is_none(),
        "the agent answers in prose"
    );
    let requests = structurer.requests();
    assert_eq!(requests.len(), 1);
    let request = &requests[0];
    assert_eq!(
        request.output_schema.as_ref().unwrap()["properties"]["celsius"]["type"],
        "number"
    );
    assert_eq!(request.tools.len(), 0, "no tools");
    assert_eq!(request.messages.len(), 1, "no history by default");
    assert!(
        request.messages[0]
            .text()
            .contains("It is 29 degrees in Recife.")
    );
    assert!(request.system.as_deref().unwrap().contains("JSON"));
}

#[tokio::test]
async fn a_structuring_model_can_see_the_conversation_as_text_and_its_own_instructions() {
    let main = ScriptedModel::new([
        calls(&[("c1", "lookup", json!({"city": "Recife"}))]),
        text("Hot."),
    ]);
    let structurer = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 31}"#)]);
    let agent = Agent::builder("structured")
        .model_arc(Arc::clone(&main) as _)
        .tool_arc(Echo::new("lookup"))
        .build()
        .unwrap();

    agent
        .generate_as::<Weather>(
            "Weather in Recife?",
            GenerateOptions::default().with_structuring_model(
                structuring(&structurer)
                    .with_input(StructuringInput::Conversation)
                    .with_instructions("Extract the weather."),
            ),
        )
        .await
        .unwrap();

    let request = &structurer.requests()[0];
    assert_eq!(request.system.as_deref(), Some("Extract the weather."));
    assert_eq!(request.messages.len(), 1, "one plain-text user message");
    let message = &request.messages[0];
    assert_eq!(message.role, Role::User);
    assert!(
        message.content.iter().all(|part| part.as_text().is_some()),
        "no tool parts: {message:?}"
    );
    let prompt = message.text();
    assert!(prompt.contains("user: Weather in Recife?"), "{prompt}");
    assert!(prompt.contains("[call to tool `lookup`"), "{prompt}");
    assert!(prompt.contains("[tool result:"), "{prompt}");
    assert_eq!(
        prompt.matches("Hot.").count(),
        1,
        "the answer is quoted once: {prompt}"
    );
}

#[tokio::test]
async fn a_structuring_model_is_retried_and_falls_back_to_instructions() {
    let main = ScriptedModel::new([text("29 degrees in Recife.")]);
    let structurer = ScriptedModel::rejecting_output_schema([
        text("Recife"),
        text(r#"{"city": "Recife", "celsius": 29}"#),
    ]);

    let result = agent(&main)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default().with_structuring_model(structuring(&structurer)),
        )
        .await
        .unwrap();

    assert_eq!(result.value.celsius, 29.0);
    assert_eq!(main.requests().len(), 1, "the agent's run is not repeated");
    let requests = structurer.requests();
    assert_eq!(requests.len(), 3, "rejected, invalid answer, retry");
    assert!(requests[1].output_schema.is_none());
    assert!(requests[1].system.as_deref().unwrap().contains("celsius"));
    assert_eq!(
        requests[2].messages.len(),
        3,
        "answer, invalid reply, correction"
    );
    assert!(requests[2].messages[2].text().contains("does not match"));
}

#[tokio::test]
async fn an_invalid_structured_answer_uses_the_fallback_or_fails() {
    let main = ScriptedModel::new([text("Hot."), text("Hot.")]);
    let structurer = ScriptedModel::new([text("no json"), text("still no json")]);
    let options = || {
        GenerateOptions::default()
            .with_structured_retries(0)
            .with_structuring_model(structuring(&structurer))
    };

    let result = agent(&main)
        .generate_as::<Weather>(
            "Weather?",
            options().with_on_invalid_output(OnInvalidOutput::Fallback(
                json!({"city": "?", "celsius": 0}),
            )),
        )
        .await
        .unwrap();
    assert_eq!(result.value.city, "?");
    assert!(result.invalid.is_some());

    let err = agent(&main)
        .generate_as::<Weather>("Weather?", options())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model);
    assert!(err.message().contains("still no json"), "{}", err.message());
}

#[tokio::test]
async fn native_injection_does_not_fall_back() {
    let model = ScriptedModel::rejecting_output_schema([text(r#"{"city": "X", "celsius": 1}"#)]);

    let err = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default().with_schema_injection(SchemaInjection::Native),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::Unsupported);
    assert_eq!(model.requests().len(), 1);
}

#[tokio::test]
async fn system_injection_with_a_compact_schema() {
    let model = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default()
                .with_schema_injection(SchemaInjection::System)
                .with_schema_format(SchemaFormat::Compact),
        )
        .await
        .unwrap();

    let request = &model.requests()[0];
    assert!(request.output_schema.is_none());
    let system = request.system.as_deref().unwrap();
    assert!(system.starts_with("Report the weather.\n\n"), "{system}");
    assert!(
        system.ends_with("{ celsius: number, city: string }"),
        "{system}"
    );
    assert!(!system.contains("properties"), "no JSON Schema: {system}");
}

#[tokio::test]
async fn last_user_message_injection_never_reaches_the_conversation() {
    let model = ScriptedModel::new([
        text("It is hot."),
        text(r#"{"city": "Recife", "celsius": 30}"#),
    ]);

    let result = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default().with_schema_injection(SchemaInjection::LastUserMessage),
        )
        .await
        .unwrap();

    let requests = model.requests();
    assert_eq!(requests[0].system.as_deref(), Some("Report the weather."));
    assert!(requests[0].output_schema.is_none());
    assert!(
        requests[0].messages[0]
            .text()
            .starts_with("Weather?\n\nAnswer with only")
    );
    // The retry: only the correction, now the last user message, carries the schema.
    assert_eq!(requests[1].messages[0].text(), "Weather?");
    assert!(requests[1].messages[2].text().contains("JSON Schema"));
    assert!(
        result
            .output
            .messages
            .iter()
            .all(|m| !m.text().contains("Answer with only")),
        "{:?}",
        result.output.messages
    );
}

#[tokio::test]
async fn a_structuring_model_follows_the_injection_mode() {
    let main = ScriptedModel::new([text("29 degrees in Recife.")]);
    let structurer = ScriptedModel::new([text(r#"{"city": "Recife", "celsius": 29}"#)]);

    agent(&main)
        .generate_as::<Weather>(
            "Weather?",
            GenerateOptions::default()
                .with_schema_injection(SchemaInjection::LastUserMessage)
                .with_structuring_model(structuring(&structurer)),
        )
        .await
        .unwrap();

    assert!(
        main.requests()[0].messages[0].text() == "Weather?",
        "the agent gets no schema"
    );
    let request = &structurer.requests()[0];
    assert!(request.output_schema.is_none());
    assert!(request.messages[0].text().contains("JSON Schema"));
}

fn with_lookup(model: &Arc<ScriptedModel>, tool: &'static str) -> Agent {
    Agent::builder("structured")
        .model_arc(Arc::clone(model) as _)
        .tool_arc(Echo::new(tool))
        .build()
        .unwrap()
}

fn final_answer_tool() -> GenerateOptions {
    GenerateOptions::default().with_schema_injection(SchemaInjection::FinalAnswerTool)
}

#[tokio::test]
async fn the_final_answer_tool_works_next_to_the_agents_tools() {
    let model = ScriptedModel::new([
        calls(&[("c1", "lookup", json!({"city": "Recife"}))]),
        calls(&[(
            "c2",
            "final_answer",
            json!({"city": "Recife", "celsius": 29}),
        )]),
    ]);

    let result = with_lookup(&model, "lookup")
        .generate_as::<Weather>("Weather?", final_answer_tool())
        .await
        .unwrap();

    assert_eq!(result.value.celsius, 29.0);
    let requests = model.requests();
    for request in &requests {
        assert!(request.output_schema.is_none());
        let names: Vec<&str> = request.tools.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(
            names,
            ["lookup", "final_answer"],
            "added per request, never kept"
        );
    }
    let roles: Vec<Role> = result.output.messages.iter().map(|m| m.role).collect();
    assert_eq!(
        roles,
        [Role::Assistant, Role::Tool, Role::Assistant, Role::Tool],
        "the final_answer call is closed by a tool result"
    );
    assert_eq!(result.output.steps.len(), 2);
}

#[tokio::test]
async fn other_calls_next_to_the_final_answer_do_not_run() {
    let model = ScriptedModel::new([calls(&[
        (
            "c1",
            "final_answer",
            json!({"city": "Recife", "celsius": 29}),
        ),
        ("c2", "lookup", json!({})),
    ])]);

    let result = with_lookup(&model, "lookup")
        .generate_as::<Weather>("Weather?", final_answer_tool())
        .await
        .unwrap();

    assert_eq!(result.value.city, "Recife");
    let results = &result.output.messages[1];
    let errors: Vec<bool> = results
        .content
        .iter()
        .filter_map(|part| match part {
            krusta_core::message::ContentPart::ToolResult { is_error, .. } => Some(*is_error),
            _ => None,
        })
        .collect();
    assert_eq!(errors, [false, true]);
    assert_eq!(model.requests().len(), 1);
}

#[tokio::test]
async fn invalid_final_answer_arguments_are_corrected() {
    let model = ScriptedModel::new([
        calls(&[("c1", "final_answer", json!({"city": "Recife"}))]),
        calls(&[(
            "c2",
            "final_answer",
            json!({"city": "Recife", "celsius": 30}),
        )]),
    ]);

    let result = agent(&model)
        .generate_as::<Weather>("Weather?", final_answer_tool())
        .await
        .unwrap();

    assert_eq!(result.value.celsius, 30.0);
    let retry = &model.requests()[1].messages;
    let roles: Vec<Role> = retry.iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::User, Role::Assistant, Role::Tool, Role::User]);
    assert!(retry[3].text().contains("celsius"), "{}", retry[3].text());
}

#[tokio::test]
async fn a_non_object_answer_is_wrapped_in_value() {
    let model = ScriptedModel::new([calls(&[("c1", "final_answer", json!({"value": [1, 2]}))])]);

    let result = agent(&model)
        .generate_as::<Vec<i64>>("Numbers?", final_answer_tool())
        .await
        .unwrap();

    assert_eq!(result.value, [1, 2]);
}

#[tokio::test]
async fn an_agent_tool_named_final_answer_is_rejected() {
    let model = ScriptedModel::new([text("{}")]);

    let err = with_lookup(&model, "final_answer")
        .generate_as::<Weather>("Weather?", final_answer_tool())
        .await
        .unwrap_err();

    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert_eq!(model.requests().len(), 0, "no model call");
}

#[tokio::test]
async fn a_structuring_model_can_answer_with_the_final_answer_tool() {
    let main = ScriptedModel::new([text("29 degrees in Recife.")]);
    let structurer = ScriptedModel::new([
        calls(&[("c1", "final_answer", json!({"city": "Recife"}))]),
        calls(&[(
            "c2",
            "final_answer",
            json!({"city": "Recife", "celsius": 29}),
        )]),
    ]);

    let result = agent(&main)
        .generate_as::<Weather>(
            "Weather?",
            final_answer_tool().with_structuring_model(structuring(&structurer)),
        )
        .await
        .unwrap();

    assert_eq!(result.value.celsius, 29.0);
    let requests = structurer.requests();
    assert_eq!(requests[0].tools.len(), 1);
    let roles: Vec<Role> = requests[1].messages.iter().map(|m| m.role).collect();
    assert_eq!(roles, [Role::User, Role::Assistant, Role::Tool, Role::User]);
}

#[tokio::test]
async fn the_final_answer_on_the_last_allowed_step_finishes() {
    let model = ScriptedModel::new([calls(&[(
        "c1",
        "final_answer",
        json!({"city": "Recife", "celsius": 29}),
    )])]);

    let result = agent(&model)
        .generate_as::<Weather>(
            "Weather?",
            final_answer_tool().with_max_steps(std::num::NonZeroU32::MIN),
        )
        .await
        .unwrap();

    assert_eq!(result.value.city, "Recife");
    assert_eq!(result.output.stop, krusta_agent::StopReason::Finished);
}

#[tokio::test]
async fn a_non_object_output_schema_is_wrapped_and_the_answer_unwrapped() {
    let model = ScriptedModel::new([text(r#"{"value": [1, 2]}"#), text("[3]")]);

    let result = agent(&model)
        .generate_as::<Vec<i64>>("Numbers?", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(result.value, [1, 2]);
    assert_eq!(
        result.output.text, r#"{"value": [1, 2]}"#,
        "the model's text"
    );
    let schema = model.requests()[0].output_schema.clone().unwrap();
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["required"], json!(["value"]));
    assert_eq!(schema["properties"]["value"]["type"], "array");

    let bare = agent(&model)
        .generate_as::<Vec<i64>>("Numbers?", GenerateOptions::default())
        .await
        .unwrap();
    assert_eq!(bare.value, [3], "a bare answer is used as it is");
}

#[tokio::test]
async fn instructions_are_never_wrapped() {
    let model = ScriptedModel::rejecting_output_schema([text(r#"{"value": [1]}"#), text("[1]")]);

    let result = agent(&model)
        .generate_as::<Vec<i64>>("Numbers?", GenerateOptions::default())
        .await
        .unwrap();

    assert_eq!(result.value, [1]);
    let requests = model.requests();
    assert_eq!(requests.len(), 3, "rejected, fallback, correction");
    let system = requests[1].system.clone().unwrap();
    assert!(!system.contains("\"value\""), "{system}");
    assert!(requests[1].output_schema.is_none());
}

#[tokio::test]
async fn a_structuring_model_gets_a_wrapped_schema_too() {
    let main = ScriptedModel::new([text("One and two.")]);
    let structurer = ScriptedModel::new([text(r#"{"value": [1, 2]}"#)]);

    let result = agent(&main)
        .generate_as::<Vec<i64>>(
            "Numbers?",
            GenerateOptions::default().with_structuring_model(structuring(&structurer)),
        )
        .await
        .unwrap();

    assert_eq!(result.value, [1, 2]);
    let schema = structurer.requests()[0].output_schema.clone().unwrap();
    assert_eq!(schema["properties"]["value"]["type"], "array");
}
