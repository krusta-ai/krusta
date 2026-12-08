//! [`Agent`] and [`AgentBuilder`].

use std::collections::HashSet;
use std::fmt;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use krusta_core::connector::{ModelProvider, ModelSettings, TraceExporter};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, RunId, ToolName};
use krusta_core::online::{MAX_JOB_SCORERS, OnlineScorer, OnlineScoring};
use krusta_core::runner::RequestContext;
use krusta_core::tool::{Tool, ToolApprovalRequest, ToolApprovalResponse, ToolSpec};
use krusta_core::trace::SpanRecord;
use krusta_core::{Error, Result};
use krusta_memory::Memory;
use schemars::JsonSchema;
use serde::de::DeserializeOwned;

use crate::input::AgentInput;
use crate::online::{Pending, Scoring};
use crate::options::{GenerateOptions, OnInvalidOutput};
use crate::output::{AgentOutput, StopReason, Structured};
use crate::run_loop::{Finished, RunState, Sink};
use crate::schema::FINAL_ANSWER_TOOL;
use crate::stream::AgentStream;
use crate::structured::{self, OutputJob};
#[cfg(doc)]
use crate::structured_stream::StructuredEvent;
use crate::structured_stream::{StructuredSink, StructuredStream};
use crate::suspended::{DEFAULT_MAX_SUSPENDED_RUNS, DEFAULT_SUSPENDED_RUN_TTL, SuspendedRuns};
use crate::trace::{RunTracer, SpanError};

/// Default for [`AgentBuilder::max_steps`]: 10.
pub const DEFAULT_MAX_STEPS: NonZeroU32 = match NonZeroU32::new(10) {
    Some(steps) => steps,
    None => NonZeroU32::MIN,
};

/// Default for [`AgentBuilder::max_parallel_tools`]: 8.
pub const DEFAULT_MAX_PARALLEL_TOOLS: NonZeroUsize = match NonZeroUsize::new(8) {
    Some(max) => max,
    None => NonZeroUsize::MIN,
};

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
    pub(crate) max_steps: NonZeroU32,
    pub(crate) max_parallel_tools: NonZeroUsize,
    pub(crate) settings: ModelSettings,
    pub(crate) memory: Option<Memory>,
    pub(crate) traces: Option<Arc<dyn TraceExporter>>,
    /// Checks the caller's context before a run calls the model.
    pub(crate) context_check: Option<Arc<ContextCheck>>,
    /// Online scoring of the agent's completed runs (RFC 0017); `None` without scorers.
    pub(crate) online: Option<Scoring>,
}

/// Checks a run's [`RequestContext`]; set by [`AgentBuilder::context_values`].
pub(crate) type ContextCheck = dyn Fn(&RequestContext) -> Result<()> + Send + Sync;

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
///
/// # Tool approval
///
/// A call to a tool whose spec has
/// [`requires_approval`](krusta_core::tool::ToolSpec::requires_approval) (set by the tool,
/// or by [`AgentBuilder::require_approval`]) suspends the run before any call of that step
/// runs: [`generate`](Self::generate) returns with [`StopReason::Suspended`] and the calls
/// in [`AgentOutput::approval`], [`stream`](Self::stream) ends with a `suspended` event
/// whose payload is a [`ToolApprovalRequest`]. [`resume`](Self::resume) (or
/// [`resume_stream`](Self::resume_stream)) continues the run with a
/// [`ToolApprovalResponse`]: approved calls run, declined ones send the model an error
/// result (code `cancelled`) with the reason, and the loop goes on. Suspended runs are kept
/// in memory by the agent (and its clones), at most
/// [`max_suspended_runs`](AgentBuilder::max_suspended_runs) for at most
/// [`suspended_run_ttl`](AgentBuilder::suspended_run_ttl); they do not survive a restart.
///
/// ```
/// # use krusta_agent::{Agent, GenerateOptions, StopReason};
/// # use krusta_core::connector::*;
/// # use krusta_core::id::{ToolCallId, ToolName};
/// # use krusta_core::message::{ContentPart, Message, Role};
/// # use krusta_core::run::{RunStatus, Usage};
/// # use krusta_core::tool::{ToolApprovalResponse, ToolContext, TypedTool};
/// # use serde_json::json;
/// # struct Model;
/// # #[krusta_core::async_trait]
/// # impl ModelProvider for Model {
/// #     fn info(&self) -> ModelInfo {
/// #         ModelInfo { provider: "fake".into(), model: "fake".into() }
/// #     }
/// #     async fn generate(&self, request: &ModelRequest) -> krusta_core::Result<ModelResponse> {
/// #         let message = if request.messages.len() == 1 {
/// #             Message::new(Role::Assistant, vec![ContentPart::ToolCall {
/// #                 call_id: ToolCallId::try_from("call_1")?,
/// #                 name: ToolName::try_from("refund")?,
/// #                 arguments: json!({"order": "A1"}),
/// #             }])
/// #         } else {
/// #             Message::assistant("Refunded.")
/// #         };
/// #         Ok(ModelResponse { message, finish_reason: FinishReason::Stop, usage: Usage::default() })
/// #     }
/// # }
/// #[derive(serde::Deserialize, schemars::JsonSchema)]
/// struct RefundInput {
///     order: String,
/// }
///
/// struct Refund;
///
/// #[krusta_core::async_trait]
/// impl TypedTool for Refund {
///     type Input = RefundInput;
///     type Output = String;
///     const NAME: ToolName = ToolName::from_static("refund");
///     const DESCRIPTION: &'static str = "Refunds an order.";
///     const REQUIRES_APPROVAL: bool = true;
///
///     async fn run(&self, _: &ToolContext, input: RefundInput) -> krusta_core::Result<String> {
///         Ok(format!("order {} refunded", input.order))
///     }
/// }
///
/// # tokio::runtime::Runtime::new()?.block_on(async {
/// let agent = Agent::builder("support").model(Model).tool(Refund).build()?;
/// let output = agent.generate("Refund order A1", GenerateOptions::default()).await?;
/// assert_eq!(output.stop, StopReason::Suspended);
/// assert_eq!(output.run.status(), RunStatus::Suspended);
/// let approval = output.approval.as_ref().expect("waits for approval");
/// assert_eq!(approval.calls[0].arguments, json!({"order": "A1"}));
///
/// // Later, once a person approved:
/// let output = agent.resume(&output.run.id, ToolApprovalResponse::approve_all()).await?;
/// assert_eq!(output.text, "Refunded.");
/// # Ok::<(), krusta_core::Error>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Clone)]
pub struct Agent {
    config: Arc<AgentConfig>,
    suspended: Arc<SuspendedRuns>,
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
            .field("suspended", &self.suspended)
            .finish_non_exhaustive()
    }
}

impl Agent {
    /// Starts building an agent with id `id`.
    ///
    /// Takes an [`AgentId`] as is, or a `&str` or `String` that is validated here; an
    /// invalid id is reported by [`AgentBuilder::build`] (`invalid_input`), so the builder
    /// chain stays free of `?`. The bound is `Error: Into<Error>` rather than
    /// `Error = Error` because an `AgentId` converts into itself with
    /// [`Infallible`](std::convert::Infallible) as the error.
    ///
    /// ```
    /// use krusta_agent::Agent;
    /// use krusta_core::id::AgentId;
    ///
    /// let id = AgentId::try_from("support")?;
    /// let _ = Agent::builder(id);
    /// let _ = Agent::builder("support");
    /// let _ = Agent::builder(String::from("support"));
    ///
    /// let err = Agent::builder("not valid").build().unwrap_err();
    /// assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn builder(id: impl TryInto<AgentId, Error: Into<Error>>) -> AgentBuilder {
        AgentBuilder::new(id.try_into().map_err(Into::into))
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
    pub fn max_steps(&self) -> NonZeroU32 {
        self.config.max_steps
    }

    /// Maximum number of tool calls of one step that run at the same time.
    pub fn max_parallel_tools(&self) -> NonZeroUsize {
        self.config.max_parallel_tools
    }

    /// The message history memory, if configured.
    pub fn memory(&self) -> Option<&Memory> {
        self.config.memory.as_ref()
    }

    /// Runs the agent to completion.
    ///
    /// Fails with `invalid_input` for empty input or (with memory) a thread without a
    /// resource; with the memory's error (`not_found` for a thread of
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
            self.settle(state, stop)
        }
        .await;
        let result = match result {
            Ok(settled) => settled.finish().await,
            Err(err) => Err(err),
        };
        end_run(tracer, result).await
    }

    /// Continues a run suspended for tool approval (see [Tool approval](Self#tool-approval))
    /// and runs it until it completes or suspends again.
    ///
    /// Fails with `not_found` when this agent keeps no suspended run `run_id` (unknown,
    /// already resumed, or expired), and with `invalid_input` when `response` names a call
    /// that does not wait for approval or names one twice, and with `unsupported` when an
    /// entry approves edited `arguments` (not supported until RFC 0012's engine); in each
    /// case nothing changes and the run can still be resumed. Otherwise fails like [`generate`](Self::generate).
    ///
    /// The run leaves the agent's suspended runs as soon as the resume starts: dropping
    /// this future cancels the run (like dropping a [`generate`](Self::generate) future),
    /// and it can no longer be resumed.
    pub async fn resume(
        &self,
        run_id: &RunId,
        response: ToolApprovalResponse,
    ) -> Result<AgentOutput> {
        let mut state = self.suspended.take(run_id, &response)?;
        let result = state.resume_steps(&response, &Sink::Discard).await;
        // The resumed segment has its own trace, opened by `resume_steps`.
        let tracer = state.tracer();
        let result = match result.and_then(|stop| self.settle(state, stop)) {
            Ok(settled) => settled.finish().await,
            Err(err) => Err(err),
        };
        end_run(tracer, result).await
    }

    /// Like [`resume`](Self::resume), but streams the events of the resumed run. The stream
    /// starts with `TraceStarted` when the agent has a trace exporter, then the `ToolResult`
    /// events of the decided calls (no new `RunStarted`), and
    /// ends with `RunFinished` or another `suspended`.
    ///
    /// Fails before streaming, and without changing the run, with `not_found` or
    /// `invalid_input` like [`resume`](Self::resume). Dropping the stream cancels the run,
    /// which can then no longer be resumed.
    pub fn resume_stream(
        &self,
        run_id: &RunId,
        response: ToolApprovalResponse,
    ) -> Result<AgentStream> {
        let state = self.suspended.take(run_id, &response)?;
        Ok(AgentStream::resumed(
            run_id.clone(),
            state,
            response,
            Arc::clone(&self.suspended),
        ))
    }

    /// Drops a suspended run without resuming it, for example when its run was cancelled;
    /// `true` when the agent kept one. Its pending calls never run and nothing is saved.
    pub fn discard_suspended(&self, run_id: &RunId) -> bool {
        self.suspended.discard(run_id)
    }

    /// The calls a suspended run waits for, `None` when this agent keeps no suspended run
    /// `run_id`.
    pub fn pending_approval(&self, run_id: &RunId) -> Option<ToolApprovalRequest> {
        self.suspended.approval_request(run_id)
    }

    /// Ends a run segment that stopped with `stop`: a suspended run is kept for
    /// [`resume`](Self::resume), any other is finished by [`Settled::finish`].
    fn settle(&self, state: RunState, stop: StopReason) -> Result<Settled> {
        if stop != StopReason::Suspended {
            return Ok(Settled::Finish(Box::new(state), stop));
        }
        let mut state = state;
        state.suspend()?;
        let output = state.suspended_output();
        self.suspended.insert(state)?;
        Ok(Settled::Suspended(Box::new(output)))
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
        AgentStream::new(run_id, state, Arc::clone(&self.suspended))
    }

    /// Runs the agent and parses its answer as `T`.
    ///
    /// By default ([`SchemaInjection::Auto`](crate::SchemaInjection::Auto)) the model
    /// receives the JSON Schema of `T` as `output_schema`, and when the provider does not
    /// support it (`unsupported`), the schema is put into the system instructions instead;
    /// [`GenerateOptions::schema_injection`] and [`GenerateOptions::schema_format`] choose
    /// other ways. The last assistant text is parsed as JSON (a fenced ```` ```json ```` block is
    /// accepted). When it does not parse or does not match `T`, the agent tells the model
    /// what was wrong and asks again, up to [`GenerateOptions::structured_retries`] times;
    /// after that it fails with [`ErrorCode::Model`](krusta_core::ErrorCode::Model), with the parse error and the raw text
    /// (truncated) in the message.
    ///
    /// With [`OnInvalidOutput::Fallback`] the run completes instead: the value is the
    /// configured one and [`Structured::invalid`] holds the parse error. The fallback is
    /// deserialized into `T` before the first model call; one that does not fit `T` fails
    /// with [`ErrorCode::InvalidInput`](krusta_core::ErrorCode::InvalidInput) at once.
    ///
    /// A loop that ends with [`StopReason::MaxSteps`](crate::StopReason::MaxSteps) has no
    /// final answer: it fails with [`ErrorCode::Model`](krusta_core::ErrorCode::Model) at once, without a retry
    /// and without the fallback.
    ///
    /// In `Auto` mode the fallback to schema-in-instructions happens at most once per run,
    /// on the first `unsupported` error of a request with `output_schema`, whatever the
    /// error's message says; a later `unsupported` fails the run. Other modes never fall
    /// back.
    ///
    /// With memory, the history is saved only when the run completes (a parsed value or the
    /// fallback).
    ///
    /// With [`GenerateOptions::structuring`] the agent's model gets no `output_schema` and
    /// answers freely; once its run completes (and, with memory, is saved), the
    /// [`StructuringModel`](crate::StructuringModel) receives the final answer (and the
    /// run's conversation with
    /// [`StructuringInput::Conversation`](crate::StructuringInput::Conversation)) with the
    /// schema, sent the same way. Retries, the schema-in-instructions fallback and
    /// [`OnInvalidOutput`] then apply to the structuring calls; their usage is added to the
    /// run's, and they are not part of `output.messages`; with a fallback,
    /// [`Structured::invalid`] describes the structuring model's last reply, not
    /// `output.text`. A structuring failure fails `generate_as`, but the agent's run is
    /// already saved.
    ///
    /// A call to a tool that needs approval fails the run with `unsupported`: a structured
    /// run cannot be suspended yet. Use [`generate`](Self::generate) or
    /// [`stream`](Self::stream) with such tools.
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
        let (state, job) = self.prepare_structured::<T>(run_id, input.into(), options)?;
        run_structured(state, job, &Sink::Discard).await
    }

    /// Like [`generate_as`](Self::generate_as), but streams the run: its events, the
    /// answer as it is written and, for an array answer, each element once it is complete.
    ///
    /// The stream yields the events of [`stream`](Self::stream) as
    /// [`StructuredEvent::Run`] (except `RunFinished`), and ends with exactly one
    /// [`StructuredEvent::Done`] holding what `generate_as` would have returned. Options,
    /// schema modes, retries, the fallback and the structuring model work as in
    /// `generate_as`.
    ///
    /// Each model request's text is parsed leniently as it arrives (bare JSON, or the
    /// first fenced block): [`StructuredEvent::Partial`] carries the answer so far when it
    /// changed, and [`StructuredEvent::Element`] each completed element of a root array.
    /// Partials are [`Value`](serde_json::Value)s, not `T`, and are not validated. A
    /// request that ends with tool calls, is sent again, or answers with a `final_answer`
    /// call after writing text sends [`StructuredEvent::Reset`] (only when it sent partials)
    /// right before its assistant `Message` event; a `final_answer` call then sends its
    /// arguments as one `Partial` and every `Element` at once. A correction always sends
    /// `Reset` with the next attempt number (the first attempt is 1), after the failed
    /// request's events.
    ///
    /// With [`GenerateOptions::structuring`] the partials come from the structuring calls,
    /// which yield no run events except one `Run(Usage)` each; the agent's own text only
    /// appears as `Run(TextDelta)`.
    ///
    /// Invalid input (including a fallback that does not fit `T`) yields only
    /// `Done(Err(invalid_input))`. The trace is exported before `Done`. As with
    /// `generate_as`, a tool call that needs approval ends the stream with
    /// `Done(Err(unsupported))`. Like [`AgentStream`], the run makes progress only while
    /// the stream is polled, and dropping the stream cancels it.
    ///
    /// ```
    /// # use krusta_agent::{Agent, GenerateOptions, StructuredEvent};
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
    /// #             message: Message::assistant(r#"["Recife", "Olinda"]"#),
    /// #             finish_reason: FinishReason::Stop,
    /// #             usage: Usage::default(),
    /// #         })
    /// #     }
    /// # }
    /// use futures_util::StreamExt;
    ///
    /// # tokio::runtime::Runtime::new()?.block_on(async {
    /// let agent = Agent::builder("cities").model(Json).build()?;
    /// let mut stream = agent.stream_as::<Vec<String>>("Two cities?", GenerateOptions::default());
    /// let mut cities = Vec::new();
    /// while let Some(event) = stream.next().await {
    ///     match event {
    ///         StructuredEvent::Element { value, .. } => cities.push(value),
    ///         StructuredEvent::Done(result) => assert_eq!(result?.value.len(), 2),
    ///         _ => {}
    ///     }
    /// }
    /// assert_eq!(cities, ["Recife", "Olinda"]);
    /// # Ok::<(), krusta_core::Error>(())
    /// # })?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn stream_as<T>(
        &self,
        input: impl Into<AgentInput>,
        mut options: GenerateOptions,
    ) -> StructuredStream<T>
    where
        T: JsonSchema + DeserializeOwned + Send + 'static,
    {
        let run_id = options.run_id.take().unwrap_or_else(RunId::generate);
        let prepared = self.prepare_structured::<T>(run_id.clone(), input.into(), options);
        StructuredStream::new(run_id, move |tx| async move {
            let (state, job) = prepared?;
            let sink = Sink::Structured(StructuredSink::new(tx, !job.has_structuring_model()));
            sink.emit(RunEvent::RunStarted).await;
            state.announce_trace(&sink).await;
            run_structured(state, job, &sink).await
        })
    }

    /// Checks the options of a structured run and prepares it.
    fn prepare_structured<T>(
        &self,
        run_id: RunId,
        input: AgentInput,
        mut options: GenerateOptions,
    ) -> Result<(RunState, OutputJob<T>)>
    where
        T: JsonSchema + DeserializeOwned,
    {
        let fallback = match &options.on_invalid_output {
            OnInvalidOutput::Strict => None,
            OnInvalidOutput::Fallback(value) => {
                Some(serde_json::from_value::<T>(value.clone()).map_err(|err| {
                    Error::invalid_input(format!(
                        "agent `{}`: the fallback value does not match the output type",
                        self.config.id
                    ))
                    .with_source(err)
                })?)
            }
        };
        let mut job = OutputJob::new(&mut options, &input, fallback);
        if job.uses_final_answer_tool()
            && self
                .config
                .tool_specs
                .iter()
                .any(|spec| spec.name == FINAL_ANSWER_TOOL)
        {
            return Err(Error::invalid_input(format!(
                "agent `{}` has a tool named `{FINAL_ANSWER_TOOL}`, which \
                 SchemaInjection::FinalAnswerTool needs for itself",
                self.config.id
            )));
        }
        let state = RunState::new(
            Arc::clone(&self.config),
            run_id,
            input,
            options,
            job.agent_schema(),
        )?;
        job.tracer = state.tracer();
        Ok((state, job))
    }

    pub(crate) fn config(&self) -> &Arc<AgentConfig> {
        &self.config
    }

    pub(crate) fn suspended(&self) -> &Arc<SuspendedRuns> {
        &self.suspended
    }
}

/// The agent's online scoring, checked: scorers need a worker, at most
/// [`MAX_JOB_SCORERS`] of them, distinct by name. A worker without scorers does nothing.
fn online_scoring(
    agent: &AgentId,
    scorers: Vec<OnlineScorer>,
    worker: Option<Arc<dyn OnlineScoring>>,
) -> Result<Option<Scoring>> {
    if scorers.is_empty() {
        return Ok(None);
    }
    let Some(worker) = worker else {
        return Err(Error::invalid_input(format!(
            "agent `{agent}` has online scorers but no online_scoring worker"
        )));
    };
    if scorers.len() > MAX_JOB_SCORERS {
        return Err(Error::invalid_input(format!(
            "agent `{agent}` has {} online scorers; at most {MAX_JOB_SCORERS}",
            scorers.len()
        )));
    }
    let mut names = HashSet::new();
    if let Some(name) = scorers
        .iter()
        .map(OnlineScorer::name)
        .find(|name| !names.insert(*name))
    {
        return Err(Error::conflict(format!(
            "agent `{agent}` has two online scorers named `{name}`"
        )));
    }
    Ok(Some(Scoring { scorers, worker }))
}

/// How a run segment ended, from [`Agent::settle`].
enum Settled {
    /// Completed (or reached `max_steps`): history still to save and output to build.
    Finish(Box<RunState>, StopReason),
    /// Kept for a resume: the snapshot to return.
    Suspended(Box<AgentOutput>),
}

impl Settled {
    /// The run's output: saves the history and completes the run, or the suspended
    /// snapshot.
    async fn finish(self) -> Result<Finished> {
        match self {
            Self::Finish(state, stop) => state.finish(stop).await,
            Self::Suspended(output) => Ok(Finished {
                output: *output,
                scoring: None,
            }),
        }
    }
}

/// Runs a structured run to its end and ends its trace (shared by `generate_as` and
/// `stream_as`).
async fn run_structured<T>(
    state: RunState,
    mut job: OutputJob<T>,
    sink: &Sink,
) -> Result<Structured<T>>
where
    T: JsonSchema + DeserializeOwned,
{
    let result = structured_steps(state, &mut job, sink).await;
    let run_error = result.as_ref().err().map(SpanError::Run);
    let trace_error = job.trace_error.take();
    let tracer = job.tracer.take();
    let spans = end_trace(tracer.clone(), trace_error.or(run_error)).await;
    let (structured, scoring) = result?;
    if let Some(scoring) = scoring {
        scoring.hand_off(tracer.as_deref(), spans);
    }
    Ok(structured)
}

/// The loop of a structured run: the agent's steps, then parsing (with corrections) or
/// the structuring model.
async fn structured_steps<T>(
    mut state: RunState,
    job: &mut OutputJob<T>,
    sink: &Sink,
) -> Result<(Structured<T>, Option<Pending>)>
where
    T: JsonSchema + DeserializeOwned,
{
    loop {
        let stop = state.run_steps(sink).await?;
        if stop == StopReason::Suspended {
            return Err(Error::unsupported(
                "a structured run cannot wait for tool approval; use generate or stream",
            ));
        }
        if stop == StopReason::MaxSteps {
            return Err(Error::model(
                "the run reached max_steps without a final answer to parse",
            ));
        }
        if job.has_structuring_model() {
            let Finished {
                mut output,
                scoring,
            } = state.finish(stop).await?;
            let structured = match job.structure(&mut output, sink).await? {
                Ok(value) => Structured::parsed(value, output),
                Err((err, text)) => job.give_up(err, &text, output)?,
            };
            return Ok((structured, scoring));
        }
        let text = state.answer();
        let err = match structured::parse::<T>(&text) {
            Ok(value) => {
                let Finished { output, scoring } = state.finish(stop).await?;
                return Ok((Structured::parsed(value, output), scoring));
            }
            Err(err) => err,
        };
        if job.retries > 0 {
            job.retries -= 1;
            state.push_message(structured::retry_message(&err));
            sink.correction().await;
            continue;
        }
        if !job.has_fallback() {
            return Err(job.invalid(err, &text));
        }
        let Finished { output, scoring } = state.finish(stop).await?;
        return Ok((job.give_up(err, &text, output)?, scoring));
    }
}

/// Ends the run's trace with its outcome and exports its spans, which it returns (none
/// without tracing).
pub(crate) async fn end_trace(
    tracer: Option<Arc<RunTracer>>,
    error: Option<SpanError<'_>>,
) -> Vec<SpanRecord> {
    match tracer {
        Some(tracer) => tracer.end(error).await,
        None => Vec::new(),
    }
}

/// Ends the trace of a finished run segment, then hands a completed run that an online
/// scorer selected to the worker, with its spans (RFC 0017). Returns the output.
pub(crate) async fn end_run(
    tracer: Option<Arc<RunTracer>>,
    finished: Result<Finished>,
) -> Result<AgentOutput> {
    let spans = end_trace(tracer.clone(), finished.as_ref().err().map(SpanError::Run)).await;
    let Finished { output, scoring } = finished?;
    if let Some(scoring) = scoring {
        scoring.hand_off(tracer.as_deref(), spans);
    }
    Ok(output)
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
    /// The validated id, or why it is invalid (reported by `build`). The error is in an
    /// `Arc` because `Error` is not `Clone` and the builder is.
    id: std::result::Result<AgentId, Arc<Error>>,
    description: Option<String>,
    model: Option<Arc<dyn ModelProvider>>,
    instructions: Instructions,
    tools: Vec<Arc<dyn Tool>>,
    max_steps: NonZeroU32,
    max_parallel_tools: NonZeroUsize,
    settings: ModelSettings,
    memory: Option<Memory>,
    traces: Option<Arc<dyn TraceExporter>>,
    context_check: Option<Arc<ContextCheck>>,
    /// Tools named here need approval, whatever their spec says (checked by `build`).
    require_approval: Vec<std::result::Result<ToolName, Arc<Error>>>,
    max_suspended_runs: NonZeroUsize,
    suspended_run_ttl: Duration,
    online_scorers: Vec<OnlineScorer>,
    online_scoring: Option<Arc<dyn OnlineScoring>>,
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
            .field("context_check", &self.context_check.is_some())
            .field("require_approval", &self.require_approval)
            .field("max_suspended_runs", &self.max_suspended_runs)
            .field("suspended_run_ttl", &self.suspended_run_ttl)
            .field("online_scorers", &self.online_scorers)
            .field("online_scoring", &self.online_scoring)
            .finish_non_exhaustive()
    }
}

impl AgentBuilder {
    fn new(id: Result<AgentId>) -> Self {
        Self {
            id: id.map_err(Arc::new),
            description: None,
            model: None,
            instructions: Instructions::None,
            tools: Vec::new(),
            max_steps: DEFAULT_MAX_STEPS,
            max_parallel_tools: DEFAULT_MAX_PARALLEL_TOOLS,
            settings: ModelSettings::default(),
            memory: None,
            traces: None,
            context_check: None,
            require_approval: Vec::new(),
            max_suspended_runs: DEFAULT_MAX_SUSPENDED_RUNS,
            suspended_run_ttl: DEFAULT_SUSPENDED_RUN_TTL,
            online_scorers: Vec::new(),
            online_scoring: None,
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
    ///     let user = ctx.caller.principal.as_ref().and_then(|p| p.user_id());
    ///     let tenant = &ctx.caller.scope.tenant_id;
    ///     format!("You help {} of {tenant}.", user.map_or("a guest", |u| u.as_str()))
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

    /// Maximum number of model calls per run. Default [`DEFAULT_MAX_STEPS`] (10).
    pub fn max_steps(mut self, max_steps: NonZeroU32) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Maximum number of tool calls of one step that run at the same time. Default
    /// [`DEFAULT_MAX_PARALLEL_TOOLS`] (8).
    ///
    /// Calls beyond the cap wait for a running one to finish; results keep call order.
    pub fn max_parallel_tools(mut self, max_parallel_tools: NonZeroUsize) -> Self {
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
    /// **Sampling.** To export only some runs, wrap the exporter in a
    /// [`SampledExporter`](krusta_core::connector::SampledExporter) with a
    /// [`Sampler`](krusta_core::trace::Sampler) (always, never, a ratio of trace ids, or a
    /// custom closure).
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

    /// Requires the caller's free-form context
    /// [`values`](krusta_core::runner::RequestContext::values) to parse as `T`. A run whose
    /// values do not match fails with `invalid_input` before any model call (`generate`
    /// returns it, `stream` ends with `RunFinished { failed }`, `AgentRunner::start` returns
    /// it). Tools read the values with
    /// [`ToolContext::values_as`](krusta_core::tool::ToolContext::values_as).
    ///
    /// ```
    /// # use krusta_agent::Agent;
    /// #[derive(serde::Deserialize)]
    /// struct Values {
    ///     plan: String,
    /// }
    ///
    /// let builder = Agent::builder("support").context_values::<Values>();
    /// ```
    pub fn context_values<T: DeserializeOwned + 'static>(mut self) -> Self {
        self.context_check = Some(Arc::new(|context: &RequestContext| {
            context.values_as::<T>().map(|_| ())
        }));
        self
    }

    /// Makes every call of the tool `name` wait for a person's approval, also when its
    /// spec does not ask for it (for example an MCP tool). See
    /// [Tool approval](Agent#tool-approval).
    ///
    /// `build` fails with `invalid_input` when `name` is not a valid tool name or no tool
    /// of the agent has it.
    ///
    /// ```
    /// # use krusta_agent::Agent;
    /// let builder = Agent::builder("support").require_approval("delete_account");
    /// ```
    pub fn require_approval(mut self, name: impl TryInto<ToolName, Error: Into<Error>>) -> Self {
        self.require_approval
            .push(name.try_into().map_err(|err| Arc::new(err.into())));
        self
    }

    /// How many runs suspended for tool approval the agent keeps at once. Default
    /// [`DEFAULT_MAX_SUSPENDED_RUNS`](crate::DEFAULT_MAX_SUSPENDED_RUNS) (1,000). A run that
    /// would suspend beyond it fails with `rate_limited`; the model calls and tools of its
    /// earlier steps have already run by then. A run suspended under a run id the agent
    /// already keeps fails with `conflict`.
    pub fn max_suspended_runs(mut self, max: NonZeroUsize) -> Self {
        self.max_suspended_runs = max;
        self
    }

    /// How long a run suspended for tool approval can wait to be resumed. Default
    /// [`DEFAULT_SUSPENDED_RUN_TTL`](crate::DEFAULT_SUSPENDED_RUN_TTL) (24 hours). An
    /// expired run can no longer be resumed (`not_found`). `build` fails with
    /// `invalid_input` for zero.
    pub fn suspended_run_ttl(mut self, ttl: Duration) -> Self {
        self.suspended_run_ttl = ttl;
        self
    }

    /// Generation settings for every run.
    pub fn settings(mut self, settings: ModelSettings) -> Self {
        self.settings = settings;
        self
    }

    /// Grades a sample of the agent's completed runs with `scorer` (RFC 0017, online
    /// scoring), off the run's path: [`online_scoring`](Self::online_scoring) takes the
    /// runs. A run is selected when it is in the scorer's
    /// [`sample`](OnlineScorer::sample) and matches its filter; never a run of an
    /// experiment, and never one whose trace the [`traces`](Self::traces) exporter drops.
    ///
    /// [`build`](Self::build) fails with `invalid_input` for scorers without
    /// `online_scoring` or more than 100 of them, and with `conflict` for two scorers with
    /// one name.
    pub fn online_scorer(mut self, scorer: OnlineScorer) -> Self {
        self.online_scorers.push(scorer);
        self
    }

    /// The worker that scores the runs [`online_scorer`](Self::online_scorer)s select,
    /// such as `krusta_evals::OnlineWorker`. The agent hands each selected run over after
    /// it completes and its spans are exported, and never waits for it.
    pub fn online_scoring(mut self, worker: Arc<dyn OnlineScoring>) -> Self {
        self.online_scoring = Some(worker);
        self
    }

    /// Checks the configuration and builds the agent.
    ///
    /// Fails with `invalid_input` when the id given to [`Agent::builder`] is invalid, the
    /// model is missing, two tools share a name, a name given to
    /// [`require_approval`](Self::require_approval) is invalid or names no tool, or
    /// [`suspended_run_ttl`](Self::suspended_run_ttl) is zero, or the
    /// [online scorers](Self::online_scorer) have no worker or are more than 100; with
    /// `conflict` when two online scorers share a name.
    pub fn build(self) -> Result<Agent> {
        // A builder cloned before `build` shares the error: that copy keeps its code and
        // message but not its source.
        let id = self.id.map_err(|err| {
            Arc::try_unwrap(err)
                .unwrap_or_else(|shared| Error::new(shared.code(), shared.message()))
        })?;
        let model = self
            .model
            .ok_or_else(|| Error::invalid_input(format!("agent `{id}` needs a model")))?;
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
        for name in self.require_approval {
            let name = name.map_err(|err| Error::new(err.code(), err.message()))?;
            let tool = tools
                .iter_mut()
                .find(|t| t.spec.name == name)
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "agent `{id}` requires approval for `{name}`, but has no such tool"
                    ))
                })?;
            tool.spec.requires_approval = true;
        }
        if self.suspended_run_ttl.is_zero() {
            return Err(Error::invalid_input(format!(
                "agent `{id}`: suspended_run_ttl must be greater than zero"
            )));
        }
        let online = online_scoring(&id, self.online_scorers, self.online_scoring)?;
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
                context_check: self.context_check,
                online,
            }),
            suspended: Arc::new(SuspendedRuns::new(
                self.max_suspended_runs,
                self.suspended_run_ttl,
            )),
        })
    }
}
