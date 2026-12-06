//! `Agent::generate_as`: schema sent to the model, parsing, retries and the fallback for
//! providers without `output_schema`.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod support;

use std::sync::Arc;

use krusta_agent::{Agent, GenerateOptions, OnInvalidOutput};
use krusta_core::ErrorCode;
use krusta_core::message::Role;
use serde::Deserialize;
use serde_json::json;
use support::{ScriptedModel, calls, text};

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
    assert!(retry[2].text().contains("not valid"), "{}", retry[2].text());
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
