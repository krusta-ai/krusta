//! The model switch shared by Krusta's examples.
//!
//! Every example reads `KRUSTA_MODEL` through [`model_from_env`]:
//!
//! - `echo` (the default) is [`Echo`], a model that repeats the user's last message. It
//!   needs no API key, so an example runs anywhere, but it never calls a tool.
//! - `<provider>/<model>`, for example `anthropic/claude-sonnet-5-5`, is a real model
//!   through `krusta::models`. The provider is `anthropic`, `openai`, `gcp.gemini` or
//!   `ollama`, with the provider's API key in the environment
//!   (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY` or `GEMINI_API_KEY`; Ollama needs no key and
//!   reads its address from `OLLAMA_API_BASE_URL`).
//!
//! ```
//! use krusta::prelude::*;
//! use krusta_example_common::model;
//!
//! assert_eq!(model("echo")?.info().provider, "echo");
//! let error = model("claude").err().map(|error| error.code());
//! assert_eq!(error, Some(ErrorCode::InvalidInput));
//! // Gemini is `gcp.gemini`, its OpenTelemetry provider name.
//! let error = model("gemini/gemini-2.5-pro").err().map(|error| error.code());
//! assert_eq!(error, Some(ErrorCode::Unsupported));
//! # Ok::<(), Error>(())
//! ```
//!
//! The examples' tests use [`Scripted`] instead: a model that plays back a fixed list of
//! answers, so a test can make the agent call its tools without a real model.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use krusta::agent::AgentOutput;
use krusta::connector::{FinishReason, ModelInfo, ModelRequest, ModelResponse};
use krusta::id::ToolCallId;
use krusta::models::providers;
use krusta::prelude::*;
use krusta::run::Usage;
use krusta::serde_json::Value;

/// The environment variable that picks the model.
pub const MODEL_ENV: &str = "KRUSTA_MODEL";

/// The model named by `KRUSTA_MODEL`, or [`Echo`] when it is unset or empty.
///
/// Fails with `invalid_input` when the variable is not valid Unicode, and otherwise like
/// [`model`].
pub fn model_from_env() -> Result<Arc<dyn ModelProvider>> {
    let name = env_var(MODEL_ENV)?.unwrap_or_default();
    model(if name.is_empty() { "echo" } else { &name })
}

/// The trimmed value of the environment variable `name`; `None` when it is unset or
/// blank.
///
/// Fails with `invalid_input` when the value is not valid Unicode, instead of treating
/// it as unset.
pub fn env_var(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => {
            let value = value.trim();
            Ok((!value.is_empty()).then(|| value.to_owned()))
        }
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(err @ std::env::VarError::NotUnicode(_)) => {
            Err(Error::invalid_input(format!("{name} is not valid Unicode")).with_source(err))
        }
    }
}

/// The result of every tool call of a run, in order, as `(output, is_error)`.
///
/// ```
/// use krusta::prelude::*;
/// use krusta::serde_json::json;
/// use krusta_example_common::{Scripted, tool_results};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let model = Scripted::new([Scripted::call("missing", json!({}))?, Scripted::answer("ok")]);
/// let agent = Agent::builder("demo").model_arc(model).build()?;
/// let output = agent.generate("hi", GenerateOptions::default()).await?;
/// let results = tool_results(&output);
/// assert_eq!(results.len(), 1);
/// assert!(results[0].1, "an unknown tool is an error for the model");
/// # Ok(())
/// # }
/// ```
pub fn tool_results(output: &AgentOutput) -> Vec<(Value, bool)> {
    output
        .steps
        .iter()
        .filter_map(|step| step.tool_results.as_ref())
        .flat_map(|message| &message.content)
        .filter_map(|part| match part {
            ContentPart::ToolResult {
                output, is_error, ..
            } => Some((output.clone(), *is_error)),
            _ => None,
        })
        .collect()
}

/// The model called `name`: `echo`, or `<provider>/<model>`.
///
/// Fails with `invalid_input` when `name` has no `/` or the provider's API key is
/// missing, and with `unsupported` for a provider `krusta::models` cannot build from the
/// environment.
pub fn model(name: &str) -> Result<Arc<dyn ModelProvider>> {
    if name == "echo" {
        return Ok(Arc::new(Echo));
    }
    let (provider, model) = name.split_once('/').ok_or_else(|| {
        Error::invalid_input(format!(
            "{MODEL_ENV} `{name}` must be `echo` or `<provider>/<model>`, \
             for example `anthropic/claude-sonnet-5-5`"
        ))
    })?;
    let info = ModelInfo {
        provider: provider.to_owned(),
        model: model.to_owned(),
    };
    Ok(Arc::new(providers::from_env(&info)?))
}

/// A model that answers with the text of the user's last message. It never asks for a
/// tool, so it shows the plumbing of an example, not its tools.
#[derive(Debug, Clone, Copy, Default)]
pub struct Echo;

#[async_trait]
impl ModelProvider for Echo {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "echo".into(),
            model: "echo".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        let answer = request
            .messages
            .iter()
            .rev()
            .find(|message| message.role == Role::User)
            .map(Message::text)
            .unwrap_or_default();
        let words = u64::try_from(answer.split_whitespace().count()).unwrap_or(u64::MAX);
        Ok(ModelResponse {
            message: Message::assistant(answer),
            finish_reason: FinishReason::Stop,
            usage: Usage {
                input_tokens: words,
                output_tokens: words,
            },
        })
    }
}

/// A model that plays back fixed answers, in order, and records every request it gets.
///
/// ```
/// use krusta::prelude::*;
/// use krusta_example_common::Scripted;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let model = Scripted::new([Scripted::answer("Olá!")]);
/// let agent = Agent::builder("hello").model_arc(model.clone()).build()?;
/// let output = agent.generate("Oi", GenerateOptions::default()).await?;
/// assert_eq!(output.text, "Olá!");
/// assert_eq!(model.requests()?.len(), 1);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Default)]
pub struct Scripted {
    answers: Mutex<VecDeque<ModelResponse>>,
    requests: Mutex<Vec<ModelRequest>>,
}

impl Scripted {
    /// A model that gives `answers`, one per call, then fails with `internal`.
    pub fn new(answers: impl IntoIterator<Item = ModelResponse>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
        })
    }

    /// A final text answer.
    pub fn answer(text: &str) -> ModelResponse {
        ModelResponse {
            message: Message::assistant(text),
            finish_reason: FinishReason::Stop,
            usage: Usage::default(),
        }
    }

    /// An answer that asks for one tool, by its model-facing name.
    ///
    /// Fails with `invalid_input` when `tool` is not a valid tool name.
    pub fn call(tool: &str, arguments: Value) -> Result<ModelResponse> {
        let call = ContentPart::ToolCall {
            call_id: ToolCallId::generate(),
            name: ToolName::try_from(tool)?,
            arguments,
        };
        Ok(ModelResponse {
            message: Message::new(Role::Assistant, vec![call]),
            finish_reason: FinishReason::ToolCalls,
            usage: Usage::default(),
        })
    }

    /// Every request the model got so far.
    ///
    /// Fails with `internal` when a thread panicked while holding the record.
    pub fn requests(&self) -> Result<Vec<ModelRequest>> {
        self.requests
            .lock()
            .map(|requests| requests.clone())
            .map_err(poisoned)
    }
}

#[async_trait]
impl ModelProvider for Scripted {
    fn info(&self) -> ModelInfo {
        ModelInfo {
            provider: "scripted".into(),
            model: "scripted".into(),
        }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        self.requests
            .lock()
            .map_err(poisoned)?
            .push(request.clone());
        self.answers
            .lock()
            .map_err(poisoned)?
            .pop_front()
            .ok_or_else(|| Error::internal("the script has no answer left"))
    }
}

/// The error for a lock that a panicking thread left behind.
fn poisoned<T>(_: PoisonError<T>) -> Error {
    Error::internal("a scripted model's lock is poisoned")
}
