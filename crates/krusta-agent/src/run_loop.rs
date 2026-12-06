//! The tool loop, shared by `generate`, `generate_as`, `stream` and `AgentRunner::start`.
//!
//! [`RunState::run_steps`] is the only implementation of the loop. Callers differ only in
//! the [`Sink`] they pass: `generate` discards events (and calls `ModelProvider::generate`),
//! `stream` sends them to a bounded channel (and calls `ModelProvider::stream`).

use std::sync::Arc;

use futures_util::StreamExt;
use krusta_core::connector::{ModelEvent, ModelProvider, ModelRequest, ModelResponse};
use krusta_core::event::RunEvent;
use krusta_core::id::{RunId, ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::tool::{Tool, ToolContext, ToolSpec};
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::agent::AgentConfig;
use crate::input::AgentInput;
use crate::options::GenerateOptions;
use crate::output::{AgentOutput, Step, StopReason};
use crate::structured;
use crate::trace::RunTracer;

/// Where the loop sends its events.
pub(crate) enum Sink {
    /// Nowhere: `generate` only needs the final output.
    Discard,
    /// A bounded channel read by an [`AgentStream`](crate::AgentStream).
    Channel(mpsc::Sender<RunEvent>),
}

impl Sink {
    /// Sends `event`, waiting while the channel is full (backpressure).
    pub(crate) async fn emit(&self, event: RunEvent) {
        if let Self::Channel(tx) = self {
            // Fails only when the receiver is gone, and then this future is being dropped
            // with it: nothing left to tell.
            let _ = tx.send(event).await;
        }
    }

    /// Like [`emit`](Self::emit), but builds the event only when it is sent: with
    /// [`Sink::Discard`] nothing is built (and nothing cloned).
    pub(crate) async fn emit_with(&self, event: impl FnOnce() -> RunEvent) {
        if let Self::Channel(tx) = self {
            // See `emit`.
            let _ = tx.send(event()).await;
        }
    }
}

/// Structured output requested by `generate_as`.
struct OutputSchema {
    schema: Value,
    /// `true` while the schema is sent as `ModelRequest::output_schema`; `false` after the
    /// provider answered `unsupported`, when it goes into the instructions instead.
    native: bool,
}

/// What the loop decided about one tool call before running it.
///
/// Every call goes through [`RunState::check_call`]. Today a call is either allowed or
/// rejected (unknown tool); tool approval adds `NeedsApproval` and policies add `Deny`
/// here, without touching the rest of the loop.
enum CallDecision {
    /// Run the tool.
    Allow(Arc<dyn Tool>),
    /// Do not run it; send this error back to the model as the result.
    Reject(Error),
}

/// One tool call taken from an assistant message.
struct Call {
    id: ToolCallId,
    name: ToolName,
    arguments: Value,
}

/// Everything one run needs, and what it produced so far.
pub(crate) struct RunState {
    config: Arc<AgentConfig>,
    model: Arc<dyn ModelProvider>,
    run: Run,
    system: Option<String>,
    settings: krusta_core::connector::ModelSettings,
    /// Moved into each [`ModelRequest`] and back after the call (see
    /// [`call_model`](Self::call_model)).
    tools: Vec<ToolSpec>,
    max_steps: u32,
    /// Recalled history, then the input, then every message the run created. Moved into
    /// each [`ModelRequest`] and back after the call, never cloned.
    conversation: Vec<Message>,
    /// Index of the first input message (the length of the recalled history).
    input_start: usize,
    /// Index of the first message the run created.
    new_start: usize,
    /// Where history is recalled from and saved to; `None` when the run uses no memory.
    memory: Option<krusta_memory::Memory>,
    /// Whether [`load_history`](Self::load_history) already ran.
    history_loaded: bool,
    steps: Vec<Step>,
    output: Option<OutputSchema>,
    /// Records trace spans; `None` when the agent has no trace exporter.
    tracer: Option<Arc<RunTracer>>,
}

impl RunState {
    /// Validates the input and options and prepares a `running` run.
    pub(crate) fn new(
        config: Arc<AgentConfig>,
        run_id: RunId,
        input: AgentInput,
        options: GenerateOptions,
        output_schema: Option<Value>,
    ) -> Result<Self> {
        let conversation = input.into_messages();
        if conversation.is_empty() {
            return Err(Error::invalid_input(format!(
                "agent `{}`: the input needs at least one message",
                config.id
            )));
        }
        let max_steps = options.max_steps.unwrap_or(config.max_steps);
        if max_steps == 0 {
            return Err(Error::invalid_input("max_steps must be at least 1"));
        }
        let memory = match (&config.memory, &options.thread_id, &options.resource_id) {
            (Some(_), Some(thread), None) => {
                return Err(Error::invalid_input(format!(
                    "agent `{}` has memory: thread `{thread}` needs a resource_id",
                    config.id
                )));
            }
            (Some(memory), Some(_), Some(_)) => Some(memory.clone()),
            _ => None,
        };
        let mut run = Run::for_agent(config.id.clone());
        run.id = run_id;
        run.thread_id = options.thread_id;
        run.resource_id = options.resource_id;
        run.transition(RunStatus::Running)?;
        let tracer = config
            .traces
            .as_ref()
            .map(|exporter| Arc::new(RunTracer::start(Arc::clone(exporter), &config.id, &run)));
        Ok(Self {
            tracer,
            model: options.model.unwrap_or_else(|| Arc::clone(&config.model)),
            system: config.instructions.resolve(&options.context),
            settings: options.settings.unwrap_or_else(|| config.settings.clone()),
            tools: config.tool_specs.clone(),
            input_start: 0,
            new_start: conversation.len(),
            conversation,
            memory,
            history_loaded: false,
            max_steps,
            run,
            steps: Vec::new(),
            output: output_schema.map(|schema| OutputSchema {
                schema,
                native: true,
            }),
            config,
        })
    }

    /// The run's tracer, to [`end`](RunTracer::end) it once the run's outcome is known
    /// (after [`finish`](Self::finish), which consumes the state). `None` without a trace
    /// exporter.
    pub(crate) fn tracer(&self) -> Option<Arc<RunTracer>> {
        self.tracer.clone()
    }

    /// Usage so far.
    pub(crate) fn usage(&self) -> Usage {
        self.run.usage
    }

    /// Text of the last assistant message, empty if there is none.
    pub(crate) fn last_text(&self) -> String {
        self.conversation[self.new_start..]
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .map(Message::text)
            .unwrap_or_default()
    }

    /// Appends a message created outside the loop (a structured-output correction).
    pub(crate) fn push_message(&mut self, message: Message) {
        self.conversation.push(message);
    }

    /// Recalls the thread's history and puts it before the input, once per run (later
    /// calls do nothing). Without memory it only marks the history as loaded.
    pub(crate) async fn load_history(&mut self) -> Result<()> {
        if self.history_loaded {
            return Ok(());
        }
        if let (Some(memory), Some(thread), Some(resource)) =
            (&self.memory, &self.run.thread_id, &self.run.resource_id)
        {
            let history = memory.recall(thread, resource).await?;
            let len = history.len();
            self.conversation.splice(0..0, history);
            self.input_start += len;
            self.new_start += len;
        }
        self.history_loaded = true;
        Ok(())
    }

    /// Saves the input and every new message to the thread, in order (with memory only).
    async fn save_history(&self) -> Result<()> {
        if let (Some(memory), Some(thread), Some(resource)) =
            (&self.memory, &self.run.thread_id, &self.run.resource_id)
        {
            memory
                .save(thread, resource, &self.conversation[self.input_start..])
                .await?;
        }
        Ok(())
    }

    /// Runs the tool loop for at most `max_steps` model calls, after loading the history.
    pub(crate) async fn run_steps(&mut self, sink: &Sink) -> Result<StopReason> {
        self.load_history().await?;
        for _ in 0..self.max_steps {
            let response = self.call_model(sink).await?;
            self.run.usage += response.usage;
            // After the call's deltas and tool calls, before its `Message`: a consumer that
            // stops here (or a cancelled run) still has the tokens of every finished call.
            sink.emit(RunEvent::Usage {
                usage: response.usage,
            })
            .await;
            let message = response.message;
            let calls = tool_calls(&message);
            sink.emit_with(|| RunEvent::Message {
                message: message.clone(),
            })
            .await;
            self.conversation.push(message.clone());
            let tool_results = if calls.is_empty() {
                None
            } else {
                let results = self.run_tools(calls, sink).await;
                sink.emit_with(|| RunEvent::Message {
                    message: results.clone(),
                })
                .await;
                self.conversation.push(results.clone());
                Some(results)
            };
            let finished = tool_results.is_none();
            self.steps.push(Step {
                message,
                tool_results,
                usage: response.usage,
                finish_reason: response.finish_reason,
            });
            if finished {
                return Ok(StopReason::Finished);
            }
        }
        Ok(StopReason::MaxSteps)
    }

    /// Saves the history (with memory), completes the run and builds the output. A failed
    /// save fails the run.
    pub(crate) async fn finish(mut self, stop: StopReason) -> Result<AgentOutput> {
        self.save_history().await?;
        self.run.transition(RunStatus::Completed)?;
        let text = self.last_text();
        let finish_reason = self
            .steps
            .last()
            .map_or(krusta_core::connector::FinishReason::Other, |step| {
                step.finish_reason
            });
        let messages = self.conversation.split_off(self.new_start);
        Ok(AgentOutput {
            run: self.run,
            messages,
            steps: self.steps,
            text,
            finish_reason,
            stop,
        })
    }

    /// One model call. Falls back to schema-in-instructions once per run when a request with
    /// `output_schema` fails with `unsupported` (any `unsupported` error, whatever its
    /// message).
    ///
    /// The conversation, the tool specs and the settings are moved into the request and
    /// taken back once the call returns, so a step costs no copy of the history. If the
    /// call's future is dropped they are lost, but so is the run: nothing reads them after.
    async fn call_model(&mut self, sink: &Sink) -> Result<ModelResponse> {
        let (system, output_schema) = self.prompt();
        let mut request = ModelRequest {
            system,
            messages: std::mem::take(&mut self.conversation),
            tools: std::mem::take(&mut self.tools),
            output_schema,
            settings: std::mem::take(&mut self.settings),
        };
        let mut result = self.send(&request, sink).await;
        if let Err(err) = &result
            && err.code() == ErrorCode::Unsupported
            && let Some(output) = self.output.as_mut().filter(|o| o.native)
        {
            output.native = false;
            (request.system, request.output_schema) = self.prompt();
            result = self.send(&request, sink).await;
        }
        self.conversation = request.messages;
        self.tools = request.tools;
        self.settings = request.settings;
        result
    }

    /// The system instructions and output schema of the next request.
    fn prompt(&self) -> (Option<String>, Option<Value>) {
        match &self.output {
            None => (self.system.clone(), None),
            Some(output) if output.native => (self.system.clone(), Some(output.schema.clone())),
            Some(output) => {
                let schema = structured::fallback_instructions(&output.schema);
                let system = match &self.system {
                    Some(system) => format!("{system}\n\n{schema}"),
                    None => schema,
                };
                (Some(system), None)
            }
        }
    }

    /// One model request, in a `chat` span when tracing.
    async fn send(&self, request: &ModelRequest, sink: &Sink) -> Result<ModelResponse> {
        let span = self
            .tracer
            .as_ref()
            .map(|tracer| (tracer, tracer.start_chat(&self.model.info())));
        let result = match sink {
            Sink::Discard => self.model.generate(request).await,
            Sink::Channel(_) => self.stream_model(request, sink).await,
        };
        if let Some((tracer, span)) = span {
            tracer.end_chat(&span, result.as_ref().map(|r| r.usage));
        }
        result
    }

    /// Streams one model answer, forwarding deltas and tool calls, and rebuilds the
    /// complete assistant message.
    async fn stream_model(&self, request: &ModelRequest, sink: &Sink) -> Result<ModelResponse> {
        let mut events = self.model.stream(request).await?;
        let mut parts: Vec<ContentPart> = Vec::new();
        while let Some(event) = events.next().await {
            match event? {
                ModelEvent::TextDelta { text } => {
                    sink.emit(RunEvent::TextDelta { text: text.clone() }).await;
                    match parts.last_mut() {
                        Some(ContentPart::Text { text: last }) => last.push_str(&text),
                        _ => parts.push(ContentPart::Text { text }),
                    }
                }
                ModelEvent::ReasoningDelta { text } => {
                    sink.emit(RunEvent::ReasoningDelta { text: text.clone() })
                        .await;
                    match parts.last_mut() {
                        Some(ContentPart::Reasoning { text: last }) => last.push_str(&text),
                        _ => parts.push(ContentPart::Reasoning { text }),
                    }
                }
                ModelEvent::ToolCall {
                    call_id,
                    name,
                    arguments,
                } => {
                    sink.emit(RunEvent::ToolCall {
                        call_id: call_id.clone(),
                        name: name.clone(),
                        arguments: arguments.clone(),
                    })
                    .await;
                    parts.push(ContentPart::ToolCall {
                        call_id,
                        name,
                        arguments,
                    });
                }
                ModelEvent::Finish {
                    finish_reason,
                    usage,
                } => {
                    return Ok(ModelResponse {
                        message: Message::new(Role::Assistant, parts),
                        finish_reason,
                        usage,
                    });
                }
                // Event kinds added later carry nothing this version can use.
                _ => {}
            }
        }
        Err(Error::new(
            ErrorCode::Model,
            "the model stream ended without a finish event",
        ))
    }

    /// Runs the calls concurrently, at most `max_parallel_tools` at a time (no spawn: the
    /// futures are polled together), and returns one `tool` message with the results in
    /// call order.
    async fn run_tools(&self, calls: Vec<Call>, sink: &Sink) -> Message {
        let results: Vec<ContentPart> =
            futures_util::stream::iter(calls.into_iter().map(|call| self.run_tool(call)))
                .buffered(self.config.max_parallel_tools)
                .collect()
                .await;
        for part in &results {
            if let ContentPart::ToolResult {
                call_id,
                output,
                is_error,
            } = part
            {
                sink.emit_with(|| RunEvent::ToolResult {
                    call_id: call_id.clone(),
                    output: output.clone(),
                    is_error: *is_error,
                })
                .await;
            }
        }
        Message::new(Role::Tool, results)
    }

    async fn run_tool(&self, call: Call) -> ContentPart {
        let span = self
            .tracer
            .as_ref()
            .map(|tracer| (tracer, tracer.start_tool(&call.name, &call.id)));
        let result = match self.check_call(&call) {
            CallDecision::Allow(tool) => {
                let mut ctx = ToolContext::new(self.run.id.clone(), call.id.clone());
                ctx.thread_id.clone_from(&self.run.thread_id);
                ctx.resource_id.clone_from(&self.run.resource_id);
                tool.call(&ctx, call.arguments).await
            }
            CallDecision::Reject(err) => Err(err),
        };
        if let Some((tracer, span)) = span {
            tracer.end_tool(&span, result.as_ref().err());
        }
        let (output, is_error) = match result {
            Ok(output) => (output, false),
            Err(err) => (error_output(&err), true),
        };
        ContentPart::ToolResult {
            call_id: call.id,
            output,
            is_error,
        }
    }

    /// The single place where a call is checked before it runs. See [`CallDecision`].
    fn check_call(&self, call: &Call) -> CallDecision {
        let Some(tool) = self.config.tools.iter().find(|t| t.spec.name == call.name) else {
            let known: Vec<&str> = self.tools.iter().map(|t| t.name.as_str()).collect();
            return CallDecision::Reject(Error::new(
                ErrorCode::NotFound,
                format!(
                    "unknown tool `{}`; available tools: [{}]",
                    call.name,
                    known.join(", ")
                ),
            ));
        };
        CallDecision::Allow(Arc::clone(&tool.tool))
    }
}

/// The tool calls of an assistant message, in order.
fn tool_calls(message: &Message) -> Vec<Call> {
    message
        .content
        .iter()
        .filter_map(|part| match part {
            ContentPart::ToolCall {
                call_id,
                name,
                arguments,
            } => Some(Call {
                id: call_id.clone(),
                name: name.clone(),
                arguments: arguments.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// What the model sees when a call fails: `{"error": {"code", "message"}}`, the same shape
/// as HTTP error bodies.
///
/// `internal` and `backend` messages often hold internals (hosts, paths, queries): the model
/// gets a generic message with the code instead.
fn error_output(err: &Error) -> Value {
    json!({"error": {"code": err.code().as_str(), "message": tool_error_message(err)}})
}

/// The message of a tool error as the model sees it: generic for
/// `internal` and `backend`, whose messages often hold internals.
fn tool_error_message(err: &Error) -> &str {
    match err.code() {
        ErrorCode::Internal => "the tool failed (internal error)",
        ErrorCode::Backend => "the tool failed (backend error)",
        _ => err.message(),
    }
}
