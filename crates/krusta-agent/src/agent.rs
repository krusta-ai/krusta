//! [`Agent`] and [`AgentBuilder`].

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use krusta_core::connector::{ModelProvider, ModelSettings, TraceExporter};
use krusta_core::id::{AgentId, RunId};
use krusta_core::runner::RequestContext;
use krusta_core::tool::{Tool, ToolSpec};
use krusta_core::{Error, ErrorCode, Result};
use krusta_memory::Memory;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;

use crate::input::AgentInput;
use crate::options::GenerateOptions;
use crate::output::{AgentOutput, StopReason, Structured};
use crate::run_loop::{RunState, Sink};
use crate::stream::AgentStream;
use crate::structured;
use crate::trace::{RunTracer, SpanError};

/// Default for [`AgentBuilder::max_steps`].
pub const DEFAULT_MAX_STEPS: u32 = 10;

/// Default for [`AgentBuilder::max_parallel_tools`].
pub const DEFAULT_MAX_PARALLEL_TOOLS: usize = 8;

/// Builds the system instructions of a run from its [`RequestContext`].
type InstructionsFn = dyn Fn(&RequestContext) -> String + Send + Sync;

/// Where the system instructions come from.
#[derive(Clone)]
pub(crate) enum Instructions {
    /// No system instructions.
    None,
    /// The same text for every run.
    Static(String),
    /// Built per run from the request context.
    Dynamic(Arc<InstructionsFn>),
}

impl Instructions {
    /// The instructions for a run, `None` when empty.
    pub(crate) fn resolve(&self, context: &RequestContext) -> Option<String> {
        let text = match self {
            Self::None => return None,
            Self::Static(text) => text.clone(),
            Self::Dynamic(build) => build(context),
        };
        (!text.is_empty()).then_some(text)
    }
}

/// A tool with the spec read once at build time.
pub(crate) struct AgentTool {
    pub(crate) spec: ToolSpec,
    pub(crate) tool: Arc<dyn Tool>,
}

/// The configuration shared by every clone of an [`Agent`].
pub(crate) struct AgentConfig {
    pub(crate) id: AgentId,
    pub(crate) description: Option<String>,
    pub(crate) model: Arc<dyn ModelProvider>,
    pub(crate) instructions: Instructions,
    pub(crate) tools: Vec<AgentTool>,
    /// The specs of `tools`, in the same order, built once: each run copies them once
    /// (not once per model call).
    pub(crate) tool_specs: Vec<ToolSpec>,
    pub(crate) max_steps: u32,
    pub(crate) max_parallel_tools: usize,
    pub(crate) settings: ModelSettings,
    pub(crate) memory: Option<Memory>,
    pub(crate) traces: Option<Arc<dyn TraceExporter>>,
}

/// A model with instructions and tools, run in a loop until it answers.
///
/// Cheap to clone (an `Arc` inside) and `Send + Sync`: build it once and share it between
/// requests. See the [crate docs](crate) for an example.
///
/// Each run calls the model; when the answer asks for tools, the agent runs them
/// concurrently (at most [`max_parallel_tools`](AgentBuilder::max_parallel_tools) at a
/// time), appends one `tool` message with the results in call order, and calls the model
/// again, at most `max_steps` times. Tool failures (and calls to unknown tools) are sent
/// back to the model as error results; they never fail the run. Model failures do.
///
/// # Memory
///
/// With [`AgentBuilder::memory`], a run that has both a thread and a resource
/// ([`GenerateOptions::with_thread`], [`GenerateOptions::with_resource`]) first recalls the
/// thread's history (before any model call; a thread of another resource fails the run
/// with `not_found`), sends history + input + new messages to the model, and when the run
/// completes (including [`StopReason::MaxSteps`](crate::StopReason::MaxSteps)) saves the
/// input and every new message, in order. A run that fails saves nothing. A thread without
/// a resource is `invalid_input` when memory is configured; a resource without a thread
/// uses no memory. Without memory, nothing is recalled or saved.
///
/// # Tool errors
///
/// A tool error is sent to the model as `{"error": {"code", "message"}}`. For `internal`
/// and `backend` errors the message is replaced by a generic one (the code is kept), so
/// connection strings, paths and other internals of a failing tool do not reach the model
/// or the transcript. Tools that want the model to see a reason use another code, such as
/// `tool` or `invalid_input`.
#[derive(Clone)]
pub struct Agent {
    config: Arc<AgentConfig>,
}

impl fmt::Debug for Agent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tools: Vec<&str> = self
            .config
            .tools
            .iter()
            .map(|t| t.spec.name.as_str())
            .collect();
        f.debug_struct("Agent")
            .field("id", &self.config.id)
            .field("model", &self.config.model.info())
            .field("tools", &tools)
            .field("max_steps", &self.config.max_steps)
            .field("max_parallel_tools", &self.config.max_parallel_tools)
            .field("memory", &self.config.memory)
            .field("traces", &self.config.traces.is_some())
            .finish_non_exhaustive()
    }
}

impl Agent {
    /// Starts building an agent with id `id` (validated by [`AgentBuilder::build`]).
    pub fn builder(id: impl AsRef<str>) -> AgentBuilder {
        AgentBuilder::new(id.as_ref().to_owned())
    }

    /// The agent's id.
    pub fn id(&self) -> &AgentId {
        &self.config.id
    }

    /// What the agent does, for display.
    pub fn description(&self) -> Option<&str> {
        self.config.description.as_deref()
    }

    /// Specs of the tools the agent can call, in registration order.
    pub fn tools(&self) -> Vec<ToolSpec> {
        self.config.tool_specs.clone()
    }

    /// Maximum number of model calls per run.
    pub fn max_steps(&self) -> u32 {
        self.config.max_steps
    }

    /// Maximum number of tool calls of one step that run at the same time.
    pub fn max_parallel_tools(&self) -> usize {
        self.config.max_parallel_tools
    }

    /// The message history memory, if configured.
    pub fn memory(&self) -> Option<&Memory> {
        self.config.memory.as_ref()
    }

    /// Runs the agent to completion.
    ///
    /// Fails with `invalid_input` for empty input, `max_steps` of 0 or (with memory) a
    /// thread without a resource; with the memory's error (`not_found` for a thread of
    /// another resource) when recalling or saving the history fails; and with the model's
    /// error (usually `model`, `rate_limited` or `timeout`) when a model call fails.
    /// Reaching `max_steps` is not an error: see [`StopReason::MaxSteps`].
    ///
    /// [`StopReason::MaxSteps`]: crate::StopReason::MaxSteps
    pub async fn generate(
        &self,
        input: impl Into<AgentInput>,
        mut options: GenerateOptions,
    ) -> Result<AgentOutput> {
        let run_id = options.run_id.take().unwrap_or_else(RunId::generate);
        let mut state = RunState::new(
            Arc::clone(&self.config),
            run_id,
            input.into(),
            options,
            None,
        )?;
        let tracer = state.tracer();
        let result = async {
            let stop = state.run_steps(&Sink::Discard).await?;
            state.finish(stop).await
        }
        .await;
        end_trace(tracer, result.as_ref().err().map(SpanError::Run)).await;
        result
    }

    /// Runs the agent and streams its events.
    ///
    /// The stream yields [`RunEvent`](krusta_core::event::RunEvent)s and always ends with
    /// exactly one `RunFinished`; errors (including invalid input) become
    /// `RunFinished { status: failed }`. Dropping the stream cancels the run, including
    /// the model request in flight. See [`AgentStream`].
    ///
    /// ```
    /// # use krusta_agent::{Agent, GenerateOptions};
    /// # use krusta_core::connector::*;
    /// # use krusta_core::message::Message;
    /// # use krusta_core::run::Usage;
    /// # struct Hello;
    /// # #[krusta_core::async_trait]
    /// # impl ModelProvider for Hello {
    /// #     fn info(&self) -> ModelInfo {
    /// #         ModelInfo { provider: "fake".into(), model: "hello".into() }
    /// #     }
    /// #     async fn generate(&self, _: &ModelRequest) -> krusta_core::Result<ModelResponse> {
    /// #         Ok(ModelResponse {
    /// #             message: Message::assistant("Olá!"),
    /// #             finish_reason: FinishReason::Stop,
    /// #             usage: Usage::default(),
    /// #         })
    /// #     }
    /// # }
    /// use futures_util::StreamExt;
    /// use krusta_core::event::RunEvent;
    /// use krusta_core::run::RunStatus;
    ///
    /// # tokio::runtime::Runtime::new()?.block_on(async {
    /// let agent = Agent::builder("hello").model(Hello).build()?;
    /// let mut stream = agent.stream("Oi", GenerateOptions::default());
    /// let mut text = String::new();
    /// while let Some(event) = stream.next().await {
    ///     match event {
    ///         RunEvent::TextDelta { text: delta } => text.push_str(&delta),
    ///         RunEvent::RunFinished { status, .. } => assert_eq!(status, RunStatus::Completed),
    ///         _ => {}
    ///     }
    /// }
    /// assert_eq!(text, "Olá!");
    /// # Ok::<(), krusta_core::Error>(())
    /// # })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn stream(
        &self,
        input: impl Into<AgentInput>,
        mut options: GenerateOptions,
    ) -> AgentStream {
        let run_id = options.run_id.take().unwrap_or_else(RunId::generate);
        let state = RunState::new(
            Arc::clone(&self.config),
            run_id.clone(),
            input.into(),
            options,
            None,
        );
        AgentStream::new(run_id, state)
    }

    /// Runs the agent and parses its answer as `T`.
    ///
    /// The model receives the JSON Schema of `T` as `output_schema`. When the provider does
    /// not support it (`unsupported`), the schema is put into the system instructions
    /// instead. The last assistant text is parsed as JSON (a fenced ```` ```json ```` block is
    /// accepted). When it does not parse or does not match `T`, the agent tells the model
    /// what was wrong and asks again, up to [`GenerateOptions::structured_retries`] times;
    /// after that it fails with [`ErrorCode::Model`], with the parse error and the raw text
    /// (truncated) in the message.
    ///
    /// A loop that ends with [`StopReason::MaxSteps`](crate::StopReason::MaxSteps) has no
    /// final answer: it fails with [`ErrorCode::Model`] at once, without a retry.
    ///
    /// The fallback to schema-in-instructions happens at most once per run, on the first
    /// `unsupported` error of a request with `output_schema`, whatever the error's message
    /// says; a later `unsupported` fails the run.
    ///
    /// With memory, the history is saved only when a valid value was parsed.
    ///
    /// ```
    /// # use krusta_agent::{Agent, GenerateOptions};
    /// # use krusta_core::connector::*;
    /// # use krusta_core::message::Message;
    /// # use krusta_core::run::Usage;
    /// # struct Json;
    /// # #[krusta_core::async_trait]
    /// # impl ModelProvider for Json {
    /// #     fn info(&self) -> ModelInfo {
    /// #         ModelInfo { provider: "fake".into(), model: "json".into() }
    /// #     }
    /// #     async fn generate(&self, _: &ModelRequest) -> krusta_core::Result<ModelResponse> {
    /// #         Ok(ModelResponse {
    /// #             message: Message::assistant(r#"{"city": "Recife", "celsius": 29}"#),
    /// #             finish_reason: FinishReason::Stop,
    /// #             usage: Usage::default(),
    /// #         })
    /// #     }
    /// # }
    /// #[derive(serde::Deserialize, schemars::JsonSchema)]
    /// struct Weather {
    ///     city: String,
    ///     celsius: f64,
    /// }
    ///
    /// # tokio::runtime::Runtime::new()?.block_on(async {
    /// let agent = Agent::builder("weather").model(Json).build()?;
    /// let weather = agent
    ///     .generate_as::<Weather>("Weather in Recife?", GenerateOptions::default())
    ///     .await?
    ///     .value;
    /// assert_eq!(weather.city, "Recife");
    /// # Ok::<(), krusta_core::Error>(())
    /// # })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub async fn generate_as<T>(
        &self,
        input: impl Into<AgentInput>,
        mut options: GenerateOptions,
    ) -> Result<Structured<T>>
    where
        T: JsonSchema + DeserializeOwned,
    {
        let run_id = options.run_id.take().unwrap_or_else(RunId::generate);
        let mut retries = options.structured_retries;
        let mut state = RunState::new(
            Arc::clone(&self.config),
            run_id,
            input.into(),
            options,
            Some(structured::output_schema::<T>()),
        )?;
        let tracer = state.tracer();
        // The trace's error when the run's own error quotes the model's answer.
        let mut trace_error = None;
        let result = async {
            loop {
                let stop = state.run_steps(&Sink::Discard).await?;
                if stop == StopReason::MaxSteps {
                    return Err(Error::new(
                        ErrorCode::Model,
                        "the run reached max_steps without a final answer to parse",
                    ));
                }
                let text = state.last_text();
                match structured::parse::<T>(&text) {
                    Ok(value) => {
                        let output = state.finish(stop).await?;
                        return Ok(Structured { value, output });
                    }
                    Err(err) if retries > 0 => {
                        retries -= 1;
                        state.push_message(structured::retry_message(&err));
                    }
                    Err(err) => {
                        trace_error = Some(SpanError::InvalidOutput {
                            line: err.line(),
                            column: err.column(),
                        });
                        return Err(structured::invalid_output(err, &text));
                    }
                }
            }
        }
        .await;
        let run_error = result.as_ref().err().map(SpanError::Run);
        end_trace(tracer, trace_error.or(run_error)).await;
        result
    }

    pub(crate) fn config(&self) -> &Arc<AgentConfig> {
        &self.config
    }
}

/// Ends the run's trace with its outcome and exports its spans (no-op without tracing).
pub(crate) async fn end_trace(tracer: Option<Arc<RunTracer>>, error: Option<SpanError<'_>>) {
    if let Some(tracer) = tracer {
        tracer.end(error).await;
    }
}

/// Builds an [`Agent`]. Created by [`Agent::builder`].
///
/// ```
/// use krusta_agent::Agent;
///
/// // No model: `build` refuses instead of failing later.
/// let err = Agent::builder("support").build().unwrap_err();
/// assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
/// ```
#[must_use]
#[derive(Clone)]
pub struct AgentBuilder {
    id: String,
    description: Option<String>,
    model: Option<Arc<dyn ModelProvider>>,
    instructions: Instructions,
    tools: Vec<Arc<dyn Tool>>,
    max_steps: u32,
    max_parallel_tools: usize,
    settings: ModelSettings,
    memory: Option<Memory>,
    traces: Option<Arc<dyn TraceExporter>>,
}

impl fmt::Debug for AgentBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentBuilder")
            .field("id", &self.id)
            .field("model", &self.model.as_ref().map(ModelProvider::info))
            .field("tools", &self.tools.len())
            .field("max_steps", &self.max_steps)
            .field("max_parallel_tools", &self.max_parallel_tools)
            .field("memory", &self.memory)
            .field("traces", &self.traces.is_some())
            .finish_non_exhaustive()
    }
}

impl AgentBuilder {
    fn new(id: String) -> Self {
        Self {
            id,
            description: None,
            model: None,
            instructions: Instructions::None,
            tools: Vec::new(),
            max_steps: DEFAULT_MAX_STEPS,
            max_parallel_tools: DEFAULT_MAX_PARALLEL_TOOLS,
            settings: ModelSettings::default(),
            memory: None,
            traces: None,
        }
    }

    /// What the agent does, for display (Studio, `GET /v1/agents`).
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// The model. Required.
    pub fn model(self, model: impl ModelProvider + 'static) -> Self {
        self.model_arc(Arc::new(model))
    }

    /// The model, from a shared provider.
    pub fn model_arc(mut self, model: Arc<dyn ModelProvider>) -> Self {
        self.model = Some(model);
        self
    }

    /// System instructions, the same for every run.
    pub fn instructions(mut self, instructions: impl Into<String>) -> Self {
        self.instructions = Instructions::Static(instructions.into());
        self
    }

    /// System instructions built per run from the caller's [`RequestContext`], for example
    /// per tenant. Replaces [`instructions`](Self::instructions).
    ///
    /// ```
    /// # use krusta_agent::Agent;
    /// let builder = Agent::builder("support").instructions_fn(|ctx| {
    ///     format!("You help {}.", ctx.user_id.as_deref().unwrap_or("a guest"))
    /// });
    /// ```
    pub fn instructions_fn(
        mut self,
        build: impl Fn(&RequestContext) -> String + Send + Sync + 'static,
    ) -> Self {
        self.instructions = Instructions::Dynamic(Arc::new(build));
        self
    }

    /// Adds a tool.
    pub fn tool(self, tool: impl Tool + 'static) -> Self {
        self.tool_arc(Arc::new(tool))
    }

    /// Adds a shared tool.
    pub fn tool_arc(mut self, tool: Arc<dyn Tool>) -> Self {
        self.tools.push(tool);
        self
    }

    /// Adds several shared tools.
    pub fn tools(mut self, tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> Self {
        self.tools.extend(tools);
        self
    }

    /// Maximum number of model calls per run. Default 10; 0 is invalid.
    pub fn max_steps(mut self, max_steps: u32) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Maximum number of tool calls of one step that run at the same time. Default
    /// [`DEFAULT_MAX_PARALLEL_TOOLS`]; 0 is invalid.
    ///
    /// Calls beyond the cap wait for a running one to finish; results keep call order.
    pub fn max_parallel_tools(mut self, max_parallel_tools: usize) -> Self {
        self.max_parallel_tools = max_parallel_tools;
        self
    }

    /// Message history memory: runs with a thread and a resource recall the thread's
    /// history before calling the model and save their messages when they complete. See
    /// [`Agent`] (section Memory).
    pub fn memory(mut self, memory: Memory) -> Self {
        self.memory = Some(memory);
        self
    }

    /// Records OpenTelemetry-shaped trace spans of every run and sends them to `exporter`.
    /// Default: no tracing (and no tracing overhead).
    ///
    /// Each run produces one trace: a root `invoke_agent <agent id>` span
    /// ([`SpanKind::Agent`]) with the run id, the thread (as `gen_ai.conversation.id`) and
    /// the total token usage; one child `chat <model>` span ([`SpanKind::Model`]) per model
    /// call with the provider, the model and the call's usage; and one child
    /// `execute_tool <tool>` span ([`SpanKind::Tool`]) per tool call with the tool name and
    /// call id. Attribute keys are those of [`krusta_core::trace::attr`] (OpenTelemetry
    /// GenAI conventions). A failed model call, tool call or run gets
    /// [`SpanStatus::Error`] whose message names only the error code (`tool failed:
    /// invalid_input`, `model call failed: rate_limited`, `run failed: timeout`), never
    /// the error's own message: spans never carry model output or internals. The tool
    /// result the model sees keeps the full message. An invalid structured answer gives
    /// the root span `the model's answer does not match the output schema (line L, column
    /// C)`, a dropped run `cancelled`. Runs rejected before they start (invalid input) are
    /// not traced.
    ///
    /// **Export.** Spans are buffered per run and exported in one batch when the run ends
    /// (before a stream's `RunFinished`). Export errors are ignored: tracing never fails a
    /// run. A run that is dropped before it ends (a dropped [`AgentStream`] or `generate`
    /// future) closes its open spans with the error `cancelled` and exports them from a
    /// task spawned on the current Tokio runtime; without a runtime they are dropped.
    ///
    /// ```
    /// # use std::sync::Arc;
    /// # use krusta_agent::Agent;
    /// # use krusta_core::connector::TraceExporter;
    /// # use krusta_core::trace::SpanRecord;
    /// struct Stdout;
    ///
    /// #[krusta_core::async_trait]
    /// impl TraceExporter for Stdout {
    ///     async fn export(&self, spans: &[SpanRecord]) -> krusta_core::Result<()> {
    ///         let _ = spans; // send them to an OTLP endpoint, Krusta Observe, ...
    ///         Ok(())
    ///     }
    /// }
    ///
    /// let builder = Agent::builder("support").traces(Arc::new(Stdout));
    /// ```
    ///
    /// [`SpanKind::Agent`]: krusta_core::trace::SpanKind::Agent
    /// [`SpanKind::Model`]: krusta_core::trace::SpanKind::Model
    /// [`SpanKind::Tool`]: krusta_core::trace::SpanKind::Tool
    /// [`SpanStatus::Error`]: krusta_core::trace::SpanStatus::Error
    pub fn traces(mut self, exporter: Arc<dyn TraceExporter>) -> Self {
        self.traces = Some(exporter);
        self
    }

    /// Generation settings for every run.
    pub fn settings(mut self, settings: ModelSettings) -> Self {
        self.settings = settings;
        self
    }

    /// Checks the configuration and builds the agent.
    ///
    /// Fails with `invalid_input` when the id is invalid, the model is missing,
    /// `max_steps` or `max_parallel_tools` is 0, or two tools share a name.
    pub fn build(self) -> Result<Agent> {
        let id = AgentId::try_from(self.id)?;
        let model = self
            .model
            .ok_or_else(|| Error::invalid_input(format!("agent `{id}` needs a model")))?;
        if self.max_steps == 0 {
            return Err(Error::invalid_input(format!(
                "agent `{id}`: max_steps must be at least 1"
            )));
        }
        if self.max_parallel_tools == 0 {
            return Err(Error::invalid_input(format!(
                "agent `{id}`: max_parallel_tools must be at least 1"
            )));
        }
        let mut names = HashSet::new();
        let mut tools = Vec::with_capacity(self.tools.len());
        for tool in self.tools {
            let spec = tool.spec();
            if !names.insert(spec.name.clone()) {
                return Err(Error::invalid_input(format!(
                    "agent `{id}` has two tools named `{}`",
                    spec.name
                )));
            }
            tools.push(AgentTool { spec, tool });
        }
        let tool_specs = tools.iter().map(|t| t.spec.clone()).collect();
        Ok(Agent {
            config: Arc::new(AgentConfig {
                id,
                description: self.description,
                model,
                instructions: self.instructions,
                tools,
                tool_specs,
                max_steps: self.max_steps,
                max_parallel_tools: self.max_parallel_tools,
                settings: self.settings,
                memory: self.memory,
                traces: self.traces,
            }),
        })
    }
}
