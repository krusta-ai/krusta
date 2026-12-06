//! Structured output (`Agent::generate_as` and `stream_as`) against the real Anthropic and
//! OpenAI APIs.
//!
//! Ignored by default: they need network access and API keys, and they cost tokens. Run
//! them with
//!
//! ```sh
//! ANTHROPIC_API_KEY=... OPENAI_API_KEY=... \
//!     cargo test -p krusta-model-rig --test live_structured -- --ignored
//! ```
//!
//! `KRUSTA_LIVE_ANTHROPIC_MODEL` and `KRUSTA_LIVE_OPENAI_MODEL` choose the models (defaults
//! below). Answers are checked loosely (shape and obvious facts), since models vary.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests fail loudly on errors"
)]

use std::sync::Arc;

use futures_util::StreamExt;
use krusta_agent::{Agent, GenerateOptions, SchemaInjection, StructuredEvent, StructuringModel};
use krusta_core::connector::ModelProvider;
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Result, async_trait};
use krusta_model_rig::providers;
use serde::Deserialize;
use serde_json::{Value, json};

const ANTHROPIC_MODEL: &str = "claude-haiku-5-5";
const OPENAI_MODEL: &str = "gpt-5-mini";

fn anthropic() -> Arc<dyn ModelProvider> {
    let model =
        std::env::var("KRUSTA_LIVE_ANTHROPIC_MODEL").unwrap_or_else(|_| ANTHROPIC_MODEL.to_owned());
    Arc::new(providers::anthropic_from_env(model).expect("ANTHROPIC_API_KEY is set"))
}

fn openai() -> Arc<dyn ModelProvider> {
    let model =
        std::env::var("KRUSTA_LIVE_OPENAI_MODEL").unwrap_or_else(|_| OPENAI_MODEL.to_owned());
    Arc::new(providers::openai_from_env(model).expect("OPENAI_API_KEY is set"))
}

/// An object root: providers' native structured output (OpenAI's `strict` mode) needs one.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct Capitals {
    cities: Vec<City>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct City {
    /// The city's name.
    name: String,
    /// The state it is in, as a two-letter code.
    state: String,
}

/// Returns a fixed temperature, so the answer can be checked.
struct Temperature;

#[async_trait]
impl Tool for Temperature {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "temperature".try_into().unwrap(),
            description: "The current temperature of a city, in degrees Celsius.".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"city": {"type": "string"}},
                "required": ["city"]
            }),
            output_schema: None,
            requires_approval: false,
        }
    }

    async fn call(&self, _ctx: &ToolContext, _input: Value) -> Result<Value> {
        Ok(json!({"celsius": 31}))
    }
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
struct Reading {
    city: String,
    celsius: f64,
}

fn agent(model: Arc<dyn ModelProvider>) -> Agent {
    Agent::builder("live")
        .instructions("You are a concise assistant about Brazilian cities.")
        .model_arc(model)
        .tool(Temperature)
        .build()
        .unwrap()
}

async fn cities_as(model: Arc<dyn ModelProvider>, injection: SchemaInjection) {
    let result = agent(model)
        .generate_as::<Capitals>(
            "List the capitals of Pernambuco and Bahia.",
            GenerateOptions::default().with_schema_injection(injection),
        )
        .await
        .unwrap();
    let cities = &result.value.cities;
    assert_eq!(cities.len(), 2, "{cities:?}");
    let names: Vec<&str> = cities.iter().map(|c| c.name.as_str()).collect();
    assert!(names.contains(&"Recife"), "{names:?}");
    assert!(names.contains(&"Salvador"), "{names:?}");
    assert!(
        cities.iter().any(|c| c.name == "Recife" && c.state == "PE"),
        "{cities:?}"
    );
    assert!(result.invalid.is_none());
}

async fn tool_then_answer(model: Arc<dyn ModelProvider>, injection: SchemaInjection) {
    let result = agent(model)
        .generate_as::<Reading>(
            "What is the temperature in Recife right now? Use the tool.",
            GenerateOptions::default().with_schema_injection(injection),
        )
        .await
        .unwrap();
    assert!(
        result.value.city.starts_with("Recife"),
        "{}",
        result.value.city
    );
    assert!((result.value.celsius - 31.0).abs() < f64::EPSILON);
    assert!(result.output.steps.len() >= 2, "the tool ran first");
}

/// A root array, so each city is an `Element`. The schema goes in the instructions: native
/// structured output needs an object root.
async fn streamed_elements(model: Arc<dyn ModelProvider>) {
    let mut stream = agent(model).stream_as::<Vec<City>>(
        "List the capitals of Pernambuco, Bahia and Ceará.",
        GenerateOptions::default().with_schema_injection(SchemaInjection::System),
    );
    let mut elements = Vec::new();
    let mut partials = 0;
    let mut done = None;
    while let Some(event) = stream.next().await {
        match event {
            StructuredEvent::Partial(_) => partials += 1,
            StructuredEvent::Element { index, value } => elements.push((index, value)),
            StructuredEvent::Reset { .. } => elements.clear(),
            StructuredEvent::Done(result) => done = Some(result),
            _ => {}
        }
    }
    let value = done.expect("ends with Done").unwrap().value;
    assert_eq!(value.len(), 3);
    assert!(partials >= 1);
    let indexes: Vec<usize> = elements.iter().map(|(i, _)| *i).collect();
    assert_eq!(indexes, [0, 1, 2], "each element once, in order");
}

/// The same provider plays both parts: this checks the structuring path, not a second model.
async fn structured_by_another_model(model: Arc<dyn ModelProvider>) {
    let result = agent(Arc::clone(&model))
        .generate_as::<Reading>(
            "What is the temperature in Recife right now? Use the tool.",
            GenerateOptions::default().with_structuring_model(StructuringModel::from_arc(model)),
        )
        .await
        .unwrap();
    assert!(
        result.value.city.starts_with("Recife"),
        "{}",
        result.value.city
    );
    assert!((result.value.celsius - 31.0).abs() < f64::EPSILON);
}

#[tokio::test]
#[ignore = "live: needs ANTHROPIC_API_KEY and network"]
async fn anthropic_generate_as_in_every_injection_mode() {
    for injection in [
        SchemaInjection::Auto,
        SchemaInjection::System,
        SchemaInjection::LastUserMessage,
        SchemaInjection::FinalAnswerTool,
    ] {
        cities_as(anthropic(), injection).await;
    }
}

#[tokio::test]
#[ignore = "live: needs ANTHROPIC_API_KEY and network"]
async fn anthropic_tools_and_structured_output_in_one_run() {
    tool_then_answer(anthropic(), SchemaInjection::Auto).await;
    tool_then_answer(anthropic(), SchemaInjection::FinalAnswerTool).await;
    structured_by_another_model(anthropic()).await;
}

#[tokio::test]
#[ignore = "live: needs ANTHROPIC_API_KEY and network"]
async fn anthropic_stream_as_sends_each_element() {
    streamed_elements(anthropic()).await;
}

#[tokio::test]
#[ignore = "live: needs OPENAI_API_KEY and network"]
async fn openai_generate_as_in_every_injection_mode() {
    for injection in [
        SchemaInjection::Auto,
        SchemaInjection::Native,
        SchemaInjection::System,
        SchemaInjection::LastUserMessage,
        SchemaInjection::FinalAnswerTool,
    ] {
        cities_as(openai(), injection).await;
    }
}

#[tokio::test]
#[ignore = "live: needs OPENAI_API_KEY and network"]
async fn openai_tools_and_structured_output_in_one_run() {
    tool_then_answer(openai(), SchemaInjection::Auto).await;
    tool_then_answer(openai(), SchemaInjection::FinalAnswerTool).await;
    structured_by_another_model(openai()).await;
}

#[tokio::test]
#[ignore = "live: needs OPENAI_API_KEY and network"]
async fn openai_stream_as_sends_each_element() {
    streamed_elements(openai()).await;
}
