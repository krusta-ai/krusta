//! The model switch shared by Krusta's examples.
//!
//! Every example reads `KRUSTA_MODEL` through [`model_from_env`]:
//!
//! - `echo` (the default) is [`Echo`], a model that repeats the user's last message. It
//!   needs no API key, so an example runs anywhere, but it never calls a tool.
//! - `<provider>/<model>`, for example `anthropic/claude-sonnet-5-5`, is a real model
//!   through `krusta::models`, with the provider's API key in the environment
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
//! # Ok::<(), Error>(())
//! ```
//!
//! The examples' tests use [`Scripted`] instead: a model that plays back a fixed list of
//! answers, so a test can make the agent call its tools without a real model.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use krusta::connector::{FinishReason, ModelInfo, ModelRequest, ModelResponse};
use krusta::id::ToolCallId;
use krusta::models::providers;
use krusta::prelude::*;
use krusta::run::Usage;

/// The environment variable that picks the model.
pub const MODEL_ENV: &str = "KRUSTA_MODEL";

/// The model named by `KRUSTA_MODEL`, or [`Echo`] when it is unset or empty.
///
/// Fails like [`model`].
pub fn model_from_env() -> Result<Arc<dyn ModelProvider>> {
    let name = std::env::var(MODEL_ENV).unwrap_or_default();
    let name = name.trim();
    model(if name.is_empty() { "echo" } else { name })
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
    pub fn call(tool: &str, arguments: krusta::serde_json::Value) -> Result<ModelResponse> {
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
