//! The agent runtime of [Krusta](https://krusta.ai): [`Agent`], the tool loop, streaming
//! and structured output. Design: RFC 0004 (`docs/rfcs/0004-agent.md`).
//!
//! An [`Agent`] is a model with instructions and tools. A run sends the conversation to the
//! model; when the model asks for tools, the agent runs them (concurrently), sends the
//! results back and calls the model again, until it answers or `max_steps` model calls
//! were made.
//!
//! - [`Agent::generate`] runs to completion and returns an [`AgentOutput`].
//! - [`Agent::stream`] returns an [`AgentStream`] of
//!   [`RunEvent`](krusta_core::event::RunEvent)s (text deltas, tool calls and results).
//! - [`Agent::generate_as`] parses the answer into your own type ([`Structured`]).
//! - `Agent` implements [`AgentRunner`](krusta_core::runner::AgentRunner), so a server can
//!   run it.
//! - With [`AgentBuilder::memory`] (a [`krusta_memory::Memory`]), runs on a thread recall
//!   its history and save their messages.
//! - With [`AgentBuilder::traces`] (a
//!   [`TraceExporter`](krusta_core::connector::TraceExporter)), every run produces
//!   OpenTelemetry GenAI spans: `invoke_agent`, `chat` and `execute_tool`.
//!
//! # Example
//!
//! A scripted model stands in for a real provider (`krusta::models` has Anthropic, OpenAI
//! and others): it first asks for the `get_weather` tool, then answers with its result.
//!
//! ```
//! use krusta_agent::{Agent, GenerateOptions, StopReason};
//! use krusta_core::connector::{FinishReason, ModelInfo, ModelProvider, ModelRequest, ModelResponse};
//! use krusta_core::id::{ToolCallId, ToolName};
//! use krusta_core::message::{ContentPart, Message, Role};
//! use krusta_core::run::{RunStatus, Usage};
//! use krusta_core::tool::{ToolContext, TypedTool};
//! use krusta_core::Result;
//!
//! /// Asks for the weather, then reports the tool's answer.
//! struct Scripted;
//!
//! #[krusta_core::async_trait]
//! impl ModelProvider for Scripted {
//!     fn info(&self) -> ModelInfo {
//!         ModelInfo { provider: "fake".into(), model: "scripted".into() }
//!     }
//!
//!     async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
//!         let last = request.messages.last().expect("the agent always sends messages");
//!         let (content, finish_reason) = match &last.content[0] {
//!             ContentPart::ToolResult { output, .. } => (
//!                 vec![ContentPart::text(format!("It is {}°C in Recife.", output["celsius"]))],
//!                 FinishReason::Stop,
//!             ),
//!             _ => (
//!                 vec![ContentPart::ToolCall {
//!                     call_id: ToolCallId::try_from("call_1")?,
//!                     name: ToolName::from_static("get_weather"),
//!                     arguments: serde_json::json!({"city": "Recife"}),
//!                 }],
//!                 FinishReason::ToolCalls,
//!             ),
//!         };
//!         let usage = Usage { input_tokens: 10, output_tokens: 5 };
//!         Ok(ModelResponse { message: Message::new(Role::Assistant, content), finish_reason, usage })
//!     }
//! }
//!
//! #[derive(serde::Deserialize, schemars::JsonSchema)]
//! struct WeatherInput {
//!     city: String,
//! }
//!
//! #[derive(serde::Serialize, schemars::JsonSchema)]
//! struct WeatherOutput {
//!     celsius: f64,
//! }
//!
//! struct Weather;
//!
//! #[krusta_core::async_trait]
//! impl TypedTool for Weather {
//!     type Input = WeatherInput;
//!     type Output = WeatherOutput;
//!     const NAME: ToolName = ToolName::from_static("get_weather");
//!     const DESCRIPTION: &'static str = "Current temperature in a city.";
//!
//!     async fn run(&self, _ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
//!         Ok(WeatherOutput { celsius: if input.city == "Recife" { 29.0 } else { 20.0 } })
//!     }
//! }
//!
//! # tokio::runtime::Runtime::new()?.block_on(async {
//! let agent = Agent::builder("weather")
//!     .instructions("You report the weather.")
//!     .model(Scripted)
//!     .tool(Weather)
//!     .build()?;
//!
//! let output = agent.generate("Weather in Recife?", GenerateOptions::default()).await?;
//! assert_eq!(output.text, "It is 29.0°C in Recife.");
//! assert_eq!(output.stop, StopReason::Finished);
//! assert_eq!(output.steps.len(), 2); // tool call, then the answer
//! assert_eq!(output.run.status(), RunStatus::Completed);
//! assert_eq!(output.usage().total(), 30);
//! # Ok::<(), krusta_core::Error>(())
//! # })?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod agent;
mod input;
mod options;
mod output;
mod run_loop;
mod runner;
mod schema;
mod stream;
mod structured;
mod suspended;
mod trace;

pub use agent::{Agent, AgentBuilder, DEFAULT_MAX_PARALLEL_TOOLS, DEFAULT_MAX_STEPS};
pub use input::AgentInput;
<<<<<<< HEAD
pub use options::{
    GenerateOptions, OnInvalidOutput, SchemaFormat, SchemaInjection, StructuringInput,
    StructuringModel,
};
=======
pub use options::{GenerateOptions, OnInvalidOutput, StructuringInput, StructuringModel};
>>>>>>> origin/main
pub use output::{AgentOutput, InvalidAnswer, Step, StopReason, Structured};
pub use stream::AgentStream;
pub use suspended::{DEFAULT_MAX_SUSPENDED_RUNS, DEFAULT_SUSPENDED_RUN_TTL};

// Agents are shared between requests and streams are moved into server tasks: keep these
// bounds (RFC 0004).
const _: fn() = || {
    fn shareable<T: Send + Sync + Clone + 'static>() {}
    fn streamable<T: Send + Sync + Unpin + 'static>() {}
    shareable::<Agent>();
    streamable::<AgentStream>();
};
