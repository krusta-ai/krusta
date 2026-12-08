//! The tool loop, shared by `generate`, `generate_as`, `stream` and `AgentRunner::start`.
//!
//! [`RunState::run_steps`] is the only implementation of the loop. Callers differ only in
//! the [`Sink`] they pass: `generate` discards events (and calls `ModelProvider::generate`),
//! `stream` sends them to a bounded channel (and calls `ModelProvider::stream`).

use std::num::NonZeroU32;
use std::sync::Arc;

use futures_util::StreamExt;
use krusta_core::cancel::{CancelOnDrop, CancellationToken};
use krusta_core::connector::{
    FinishReason, ModelEvent, ModelProvider, ModelRequest, ModelResponse, ModelSettings,
};
use krusta_core::dataset::{MockDecision, MockResult, MockSet};
use krusta_core::event::RunEvent;
use krusta_core::experiment::ExperimentRef;
use krusta_core::id::{RunId, ToolCallId, ToolName};
use krusta_core::message::{ContentPart, Message, Role};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::RequestContext;
use krusta_core::tool::{
    PendingToolCall, Tool, ToolApprovalRequest, ToolApprovalResponse, ToolContext, ToolSpec,
};
use krusta_core::trace::TraceId;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use crate::agent::AgentConfig;
use crate::input::AgentInput;
use crate::online::Pending;
use crate::options::GenerateOptions;
use crate::output::{AgentOutput, Step, StopReason};
use crate::schema::{self, Applied, SchemaPrompt};
use crate::structured_stream::StructuredSink;
use crate::trace::RunTracer;

/// Where the loop sends its events.
pub(crate) enum Sink {
    /// Nowhere: `generate` only needs the final output.
    Discard,
    /// A bounded channel read by an [`AgentStream`](crate::AgentStream).
    Channel(mpsc::Sender<RunEvent>),
    /// A [`StructuredStream`](crate::StructuredStream), which also gets the partial answers.
    Structured(StructuredSink),
}

impl Sink {
    /// Sends `event`, waiting while the channel is full (backpressure).
    pub(crate) async fn emit(&self, event: RunEvent) {
        match self {
            Self::Discard => {}
            Self::Channel(tx) => {
                // Fails only when the receiver is gone, and then this future is being
                // dropped with it: nothing left to tell.
                let _ = tx.send(event).await;
            }
            Self::Structured(sink) => sink.run(event).await,
        }
    }

    /// Like [`emit`](Self::emit), but builds the event only when it is sent: with
    /// [`Sink::Discard`] nothing is built (and nothing cloned).
    pub(crate) async fn emit_with(&self, event: impl FnOnce() -> RunEvent) {
        if !matches!(self, Self::Discard) {
            self.emit(event()).await;
        }
    }

    /// Whether model requests are streamed (`false` for `generate`).
    pub(crate) fn streams(&self) -> bool {
        !matches!(self, Self::Discard)
    }

    /// A model request ended with `message` (before its `Message` or `Usage` event): see
    /// [`StructuredSink::end_request`].
    pub(crate) async fn end_request(&self, message: &Message, schema: Option<&SchemaPrompt>) {
        if let Self::Structured(sink) = self {
            sink.end_request(message, schema).await;
        }
    }

    /// A model request is about to be sent with `schema` applied: see
    /// [`StructuredSink::start_request`].
    pub(crate) fn start_request(&self, schema: Option<&SchemaPrompt>) {
        if let Self::Structured(sink) = self {
            sink.start_request(schema);
        }
    }

    /// The model request is sent again (`Auto` falls back to the instructions).
    pub(crate) async fn resent(&self) {
        if let Self::Structured(sink) = self {
            sink.resent().await;
        }
    }

    /// A structured-output correction starts a new attempt.
    pub(crate) async fn correction(&self) {
        if let Self::Structured(sink) = self {
            sink.correction().await;
        }
    }

    /// The sink of a run's structuring calls: only the structured stream gets their
    /// partials and `Usage`.
    pub(crate) fn for_structuring(&self) -> Self {
        match self {
            Self::Structured(sink) => Self::Structured(sink.for_structuring()),
            Self::Discard | Self::Channel(_) => Self::Discard,
        }
    }
}

/// What the loop decided about one tool call before running it.
///
/// Every call goes through [`RunState::check_call`]: it is allowed, rejected (unknown
/// tool) or needs a person's approval. Policies will add `Deny` here, without touching the
/// rest of the loop.
enum CallDecision {
    /// Run the tool.
    Allow(Arc<dyn Tool>),
    /// Do not run it; send this error back to the model as the result.
    Reject(Error),
    /// Run it only once a person approved it: the run suspends first.
    NeedsApproval(Arc<dyn Tool>),
    /// Do not run it; the client provided its result when it approved the call.
    Provided(Value),
}

/// A step whose tool calls wait for approval: the model answered, its assistant message is
/// in the conversation, and no call of the step ran yet.
struct PendingStep {
    /// The assistant message with the calls.
    message: Message,
    /// Every call of the step, in call order (not only those that need approval).
    calls: Vec<Call>,
    usage: Usage,
    finish_reason: FinishReason,
    /// Model calls left in the run's budget after this step.
    remaining: u32,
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
    settings: ModelSettings,
    /// Moved into each [`ModelRequest`] and back after the call (see
    /// [`call_model`](Self::call_model)).
    tools: Vec<ToolSpec>,
    max_steps: NonZeroU32,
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
    /// Structured output requested by `generate_as`.
    output: Option<SchemaPrompt>,
    /// Records trace spans; `None` when the agent has no trace exporter.
    tracer: Option<Arc<RunTracer>>,
    /// Set while the run is suspended for tool approval.
    pending: Option<PendingStep>,
    /// The caller's context, shared with every tool call.
    request: Arc<RequestContext>,
    /// Cancels the tools' token when the run is dropped (finished, failed or cancelled).
    cancel: CancelOnDrop,
    /// Recorded tool results that serve this run's calls (RFC 0017, an experiment item).
    mocks: Option<Arc<MockSet>>,
}

/// A completed run: its output and, when an online scorer selected it, the hand-off that
/// waits for its spans.
pub(crate) struct Finished {
    pub(crate) output: AgentOutput,
    pub(crate) scoring: Option<Pending>,
}

impl RunState {
    /// Validates the input and options and prepares a `running` run.
    pub(crate) fn new(
        config: Arc<AgentConfig>,
        run_id: RunId,
        input: AgentInput,
        options: GenerateOptions,
        output: Option<SchemaPrompt>,
    ) -> Result<Self> {
        let conversation = input.into_messages();
        if conversation.is_empty() {
            return Err(Error::invalid_input(format!(
                "agent `{}`: the input needs at least one message",
                config.id
            )));
        }
        // Lost content would reach the model and only fail when memory saves it, after the
        // tools ran (rule 15: no state changes on invalid input).
        conversation.iter().try_for_each(Message::check_not_lost)?;
        if let Some(validate) = &config.context_check {
            validate(&options.context)?;
        }
        let max_steps = options.max_steps.unwrap_or(config.max_steps);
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
        // Memory and the run live in the caller's tenant (RFC 0011).
        run.tenant_id = options.context.caller.scope.tenant_id.clone();
        run.transition(RunStatus::Running)?;
        let tracer = config
            .traces
            .as_ref()
            .map(|exporter| Arc::new(RunTracer::start(Arc::clone(exporter), &config.id, &run)));
        record_trace(&mut run, tracer.as_deref());
        Ok(Self {
            tracer,
            model: options.model.unwrap_or_else(|| Arc::clone(&config.model)),
            system: config.instructions.resolve(&options.context),
            request: Arc::new(options.context),
            cancel: CancelOnDrop::new(CancellationToken::new()),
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
            output,
            config,
            pending: None,
            mocks: None,
        })
    }

    /// Serves the run's tool calls from `mocks` and records the experiment item the run
    /// belongs to (RFC 0017, "Tool mocks"). A run with either never suspends: a call that
    /// needs approval fails it instead, since resuming re-decides the pending calls
    /// without the mocks.
    pub(crate) fn serve_experiment(
        &mut self,
        mocks: Option<Arc<MockSet>>,
        experiment: Option<ExperimentRef>,
    ) {
        self.mocks = mocks;
        self.run.experiment = experiment;
    }

    /// The run record as it is now.
    pub(crate) fn run(&self) -> &Run {
        &self.run
    }

    /// The id of the run's current trace, `None` without tracing.
    fn trace_id(&self) -> Option<TraceId> {
        self.tracer.as_ref().map(|tracer| tracer.trace_id().clone())
    }

    /// Sends [`RunEvent::TraceStarted`] for the current segment, when it is traced: right
    /// after `RunStarted`, and by [`resume_steps`](Self::resume_steps) for a resumed
    /// segment.
    pub(crate) async fn announce_trace(&self, sink: &Sink) {
        if let (Some(trace_id), Some(root_span_id)) = (&self.run.trace_id, &self.run.root_span_id) {
            sink.emit(RunEvent::TraceStarted {
                trace_id: trace_id.clone(),
                root_span_id: root_span_id.clone(),
            })
            .await;
        }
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

    /// The answer to parse for `generate_as`: the `final_answer` tool's arguments when the
    /// last assistant message called it, otherwise [`last_text`](Self::last_text).
    pub(crate) fn answer(&self) -> String {
        self.conversation[self.new_start..]
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .and_then(|m| self.output.as_ref()?.final_answer(m))
            .unwrap_or_else(|| {
                let text = self.last_text();
                match &self.output {
                    Some(output) => output.unwrap_answer(text),
                    None => text,
                }
            })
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
            let history = memory.recall(&self.run.tenant_id, thread, resource).await?;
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
                .save(
                    &self.run.tenant_id,
                    thread,
                    resource,
                    &self.conversation[self.input_start..],
                )
                .await?;
        }
        Ok(())
    }

    /// Runs the tool loop for at most `max_steps` model calls, after loading the history.
    ///
    /// Returns [`StopReason::Suspended`] when a tool call needs approval: then no call of
    /// that step ran, and [`resume_steps`](Self::resume_steps) continues the run.
    pub(crate) async fn run_steps(&mut self, sink: &Sink) -> Result<StopReason> {
        self.load_history().await?;
        self.steps_loop(self.max_steps.get(), sink).await
    }

    /// At most `budget` model calls, each followed by its tool calls.
    async fn steps_loop(&mut self, budget: u32, sink: &Sink) -> Result<StopReason> {
        for used in 1..=budget {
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
            sink.end_request(&message, self.output.as_ref()).await;
            sink.emit_with(|| RunEvent::Message {
                message: message.clone(),
            })
            .await;
            self.conversation.push(message.clone());
            if self
                .output
                .as_ref()
                .is_some_and(SchemaPrompt::answers_with_tool)
                && calls
                    .iter()
                    .any(|call| call.name == schema::FINAL_ANSWER_TOOL)
            {
                // The answer is the `final_answer` call: close the step without running
                // tools, with results that keep the transcript valid.
                let results = schema::final_answer_results(&message);
                sink.emit_with(|| RunEvent::Message {
                    message: results.clone(),
                })
                .await;
                self.conversation.push(results.clone());
                self.steps.push(Step {
                    message,
                    tool_results: Some(results),
                    usage: response.usage,
                    finish_reason: response.finish_reason,
                });
                return Ok(StopReason::Finished);
            }
            if calls.is_empty() {
                self.steps.push(Step {
                    message,
                    tool_results: None,
                    usage: response.usage,
                    finish_reason: response.finish_reason,
                });
                return Ok(StopReason::Finished);
            }
            let decided = self.decide(calls)?;
            if decided
                .iter()
                .any(|(_, decision)| matches!(decision, CallDecision::NeedsApproval(_)))
            {
                self.pending = Some(PendingStep {
                    message,
                    calls: decided.into_iter().map(|(call, _)| call).collect(),
                    usage: response.usage,
                    finish_reason: response.finish_reason,
                    remaining: budget - used,
                });
                return Ok(StopReason::Suspended);
            }
            self.finish_step(
                message,
                decided,
                response.usage,
                response.finish_reason,
                sink,
            )
            .await;
        }
        Ok(StopReason::MaxSteps)
    }

    /// Runs the decided calls of a step, appends the `tool` message and records the step.
    async fn finish_step(
        &mut self,
        message: Message,
        decided: Vec<(Call, CallDecision)>,
        usage: Usage,
        finish_reason: FinishReason,
        sink: &Sink,
    ) {
        let results = self.run_tools(decided, sink).await;
        sink.emit_with(|| RunEvent::Message {
            message: results.clone(),
        })
        .await;
        self.conversation.push(results.clone());
        self.steps.push(Step {
            message,
            tool_results: Some(results),
            usage,
            finish_reason,
        });
    }

    /// The calls that wait for approval, `None` unless the run is suspended.
    pub(crate) fn approval_request(&self) -> Option<ToolApprovalRequest> {
        let pending = self.pending.as_ref()?;
        let calls = pending
            .calls
            .iter()
            .filter(|call| matches!(self.check_call(call), CallDecision::NeedsApproval(_)))
            .map(|call| PendingToolCall {
                call_id: call.id.clone(),
                name: call.name.clone(),
                arguments: call.arguments.clone(),
                reason: None,
            })
            .collect();
        Some(ToolApprovalRequest { calls })
    }

    /// Checks that `response` decides the pending calls of this suspended run, without
    /// changing anything: `invalid_input` when an entry of `calls` names a call that does
    /// not wait for approval, names a call twice, declines a call and gives its output, or
    /// gives edited arguments with an output or a decline; `unsupported` for edited
    /// arguments (RFC 0012, Phase 4); `conflict` when the run is not
    /// suspended.
    pub(crate) fn check_approval(&self, response: &ToolApprovalResponse) -> Result<()> {
        let request = self.approval_request().ok_or_else(|| {
            Error::conflict(format!("run `{}` is not waiting for approval", self.run.id))
        })?;
        response.check(&request)
    }

    /// Marks the run `suspended`. Call after [`run_steps`](Self::run_steps) or
    /// [`resume_steps`](Self::resume_steps) returned [`StopReason::Suspended`].
    pub(crate) fn suspend(&mut self) -> Result<()> {
        self.run.transition(RunStatus::Suspended)
    }

    /// Continues a suspended run: runs the pending step's calls (approved ones run,
    /// declined ones return an error result with the reason), then the rest of the loop.
    /// Call [`check_approval`](Self::check_approval) first.
    pub(crate) async fn resume_steps(
        &mut self,
        response: &ToolApprovalResponse,
        sink: &Sink,
    ) -> Result<StopReason> {
        let pending = self.pending.take().ok_or_else(|| {
            Error::conflict(format!("run `{}` is not waiting for approval", self.run.id))
        })?;
        self.run.transition(RunStatus::Running)?;
        if let Some(exporter) = &self.config.traces {
            self.tracer = Some(Arc::new(RunTracer::start(
                Arc::clone(exporter),
                &self.config.id,
                &self.run,
            )));
            record_trace(&mut self.run, self.tracer.as_deref());
            self.announce_trace(sink).await;
        }
        let decided = pending
            .calls
            .into_iter()
            .map(|call| {
                let decision = match self.check_call(&call) {
                    CallDecision::NeedsApproval(tool) => approve(tool, &call, response),
                    decision => decision,
                };
                (call, decision)
            })
            .collect();
        self.finish_step(
            pending.message,
            decided,
            pending.usage,
            pending.finish_reason,
            sink,
        )
        .await;
        if pending.remaining == 0 {
            return Ok(StopReason::MaxSteps);
        }
        self.steps_loop(pending.remaining, sink).await
    }

    /// A snapshot of the run while it is suspended: the run, the messages and steps so
    /// far, and the calls that wait for approval.
    pub(crate) fn suspended_output(&self) -> AgentOutput {
        AgentOutput {
            run: self.run.clone(),
            messages: self.conversation[self.new_start..].to_vec(),
            steps: self.steps.clone(),
            text: self.last_text(),
            finish_reason: self
                .pending
                .as_ref()
                .map_or(FinishReason::ToolCalls, |p| p.finish_reason),
            stop: StopReason::Suspended,
            approval: self.approval_request(),
            trace_id: self.trace_id(),
        }
    }

    /// Saves the history (with memory), completes the run and builds the output. A failed
    /// save fails the run.
    pub(crate) async fn finish(mut self, stop: StopReason) -> Result<Finished> {
        self.save_history().await?;
        self.run.transition(RunStatus::Completed)?;
        let text = self.last_text();
        let finish_reason = self
            .steps
            .last()
            .map_or(FinishReason::Other, |step| step.finish_reason);
        let messages = self.conversation.split_off(self.new_start);
        let trace_id = self.trace_id();
        // What remains of the conversation is the input the run started from.
        let scoring = self.config.online.as_ref().and_then(|online| {
            online.select(
                &self.config.id,
                &self.run,
                &self.request,
                std::mem::take(&mut self.conversation),
                &messages,
            )
        });
        Ok(Finished {
            output: AgentOutput {
                run: self.run,
                messages,
                steps: self.steps,
                text,
                finish_reason,
                stop,
                approval: None,
                trace_id,
            },
            scoring,
        })
    }

    /// One model call. With structured output, the schema goes in as the run's
    /// [`SchemaPrompt`] says; in `Auto` mode a request with `output_schema` that fails with
    /// `unsupported` (any `unsupported` error, whatever its message) is sent again once with
    /// the schema in the instructions, which the rest of the run keeps.
    ///
    /// The conversation, the tool specs and the settings are moved into the request and
    /// taken back once the call returns, so a step costs no copy of the history. If the
    /// call's future is dropped they are lost, but so is the run: nothing reads them after.
    /// Schema instructions put into the last user message are taken out again before the
    /// conversation is taken back.
    async fn call_model(&mut self, sink: &Sink) -> Result<ModelResponse> {
        let mut request = ModelRequest {
            system: self.system.clone(),
            messages: std::mem::take(&mut self.conversation),
            tools: std::mem::take(&mut self.tools),
            output_schema: None,
            settings: std::mem::take(&mut self.settings),
        };
        let system = self.system.as_deref();
        let mut inline = self
            .output
            .as_ref()
            .map_or_else(Applied::default, |output| {
                output.apply(system, &mut request)
            });
        sink.start_request(self.output.as_ref());
        let mut result = self.send(&request, sink).await;
        if let Err(err) = &result
            && err.code() == ErrorCode::Unsupported
            && let Some(output) = self.output.as_mut()
            && output.fall_back()
        {
            SchemaPrompt::restore(&mut request, inline);
            inline = output.apply(self.system.as_deref(), &mut request);
            sink.resent().await;
            sink.start_request(Some(output));
            result = self.send(&request, sink).await;
        }
        SchemaPrompt::restore(&mut request, inline);
        self.conversation = request.messages;
        self.tools = request.tools;
        self.settings = request.settings;
        result
    }

    /// One model request, in a `chat` span when tracing.
    async fn send(&self, request: &ModelRequest, sink: &Sink) -> Result<ModelResponse> {
        let span = self
            .tracer
            .as_ref()
            .map(|tracer| (tracer, tracer.start_chat(&self.model.info())));
        let result = if sink.streams() {
            stream_model(self.model.as_ref(), request, sink).await
        } else {
            self.model.generate(request).await
        };
        if let Some((tracer, span)) = span {
            tracer.end_chat(&span, result.as_ref().map(|r| r.usage));
        }
        result
    }

    /// Runs the calls concurrently, at most `max_parallel_tools` at a time (no spawn: the
    /// futures are polled together), and returns one `tool` message with the results in
    /// call order.
    async fn run_tools(&self, calls: Vec<(Call, CallDecision)>, sink: &Sink) -> Message {
        let results: Vec<ContentPart> = futures_util::stream::iter(
            calls
                .into_iter()
                .map(|(call, decision)| self.run_tool(call, decision)),
        )
        .buffered(self.config.max_parallel_tools.get())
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

    async fn run_tool(&self, call: Call, decision: CallDecision) -> ContentPart {
        let span = self
            .tracer
            .as_ref()
            .map(|tracer| (tracer, tracer.start_tool(&call.name, &call.id)));
        let result = match decision {
            CallDecision::Allow(tool) => {
                let mut ctx = ToolContext::new(self.run.id.clone(), call.id.clone());
                ctx.thread_id.clone_from(&self.run.thread_id);
                ctx.resource_id.clone_from(&self.run.resource_id);
                ctx.agent_id = Some(self.config.id.clone());
                ctx.request = Arc::clone(&self.request);
                ctx.cancellation = self.cancel.token().clone();
                tool.call(&ctx, call.arguments).await
            }
            CallDecision::Reject(err) => Err(err),
            CallDecision::Provided(output) => Ok(output),
            // Unreachable: a step with such a call suspends before running any call.
            CallDecision::NeedsApproval(_) => Err(Error::internal(format!(
                "tool `{}` ran without approval",
                call.name
            ))),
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

    /// Decides every call of one model response, in order, before any runs: checks it,
    /// serves it from the run's mocks, and fails a run with mocks or an experiment that
    /// would wait.
    fn decide(&self, calls: Vec<Call>) -> Result<Vec<(Call, CallDecision)>> {
        let decided = calls
            .into_iter()
            .map(|call| {
                let decision = self.check_call(&call);
                (call, decision)
            })
            .collect();
        let decided = self.serve_mocks(decided)?;
        if (self.mocks.is_some() || self.run.experiment.is_some())
            && let Some((call, _)) = decided
                .iter()
                .find(|(_, decision)| matches!(decision, CallDecision::NeedsApproval(_)))
        {
            return Err(self.refuse_wait(&call.name));
        }
        Ok(decided)
    }

    /// Serves the calls of one model response from the run's mocks, in the order the
    /// response lists them, before any runs (RFC 0017): after argument validation, a
    /// mocked call gets its recorded result and neither runs nor asks for approval, a
    /// call the set allows to run live keeps its decision, and a call the set refuses
    /// fails the run with `mock_failed`. Without mocks the decisions are unchanged.
    fn serve_mocks(&self, decided: Vec<(Call, CallDecision)>) -> Result<Vec<(Call, CallDecision)>> {
        let Some(mocks) = &self.mocks else {
            return Ok(decided);
        };
        decided
            .into_iter()
            .map(|(call, decision)| {
                let tool = match &decision {
                    CallDecision::Allow(tool) | CallDecision::NeedsApproval(tool) => {
                        Arc::clone(tool)
                    }
                    CallDecision::Reject(_) | CallDecision::Provided(_) => {
                        return Ok((call, decision));
                    }
                };
                if let Err(err) = tool.check_input(&call.arguments) {
                    return Ok((call, CallDecision::Reject(err)));
                }
                let served = match mocks.take(&call.name, &call.arguments) {
                    MockDecision::Mocked(MockResult::Output { output }) => {
                        CallDecision::Provided(output)
                    }
                    MockDecision::Mocked(MockResult::Error { message }) => {
                        CallDecision::Reject(Error::tool(message))
                    }
                    MockDecision::RunLive => decision,
                    MockDecision::Fail(failure) => return Err(Error::mock_failed(failure.message)),
                    // `MockSet` never serves an unreadable result, and this version knows
                    // every decision it makes.
                    _ => {
                        return Err(Error::internal(format!(
                            "a mock of `{}` returned a decision this version cannot serve",
                            call.name
                        )));
                    }
                };
                Ok((call, served))
            })
            .collect()
    }

    /// The error that fails a run with mocks or an experiment whose call of `tool` needs
    /// approval: such a run never waits (RFC 0017). Recorded in the mocks, when the run has
    /// them, so the experiment sees `wait_in_experiment`.
    fn refuse_wait(&self, tool: &ToolName) -> Error {
        let message = match &self.mocks {
            Some(mocks) => mocks.refuse_wait(tool).message,
            None => format!("`{tool}` needs approval, and an experiment run never waits"),
        };
        Error::unsupported(message)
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
        if tool.spec.requires_approval {
            // Never ask a person about a call the tool would refuse (RFC 0004, #521).
            if let Err(err) = tool.tool.check_input(&call.arguments) {
                return CallDecision::Reject(err);
            }
            CallDecision::NeedsApproval(Arc::clone(&tool.tool))
        } else {
            CallDecision::Allow(Arc::clone(&tool.tool))
        }
    }
}

/// Streams one model answer, forwarding deltas and tool calls, and rebuilds the
/// complete assistant message.
pub(crate) async fn stream_model(
    model: &dyn ModelProvider,
    request: &ModelRequest,
    sink: &Sink,
) -> Result<ModelResponse> {
    let mut events = model.stream(request).await?;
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
    Err(Error::model(
        "the model stream ended without a finish event",
    ))
}

/// Records the trace of the segment `tracer` opened on `run` (RFC 0017): both ids, or
/// neither without tracing.
fn record_trace(run: &mut Run, tracer: Option<&RunTracer>) {
    run.trace_id = tracer.map(|tracer| tracer.trace_id().clone());
    run.root_span_id = tracer.map(|tracer| tracer.root_span_id().clone());
}

/// The decision for a call that needed approval, from a person's `response`.
fn approve(tool: Arc<dyn Tool>, call: &Call, response: &ToolApprovalResponse) -> CallDecision {
    let entry = response.calls.iter().find(|entry| entry.call_id == call.id);
    let (approved, reason) = entry.map_or((response.approved, &response.reason), |entry| {
        (entry.approved, &entry.reason)
    });
    if approved {
        return match entry.and_then(|entry| entry.output.clone()) {
            Some(output) => CallDecision::Provided(output),
            None => CallDecision::Allow(tool),
        };
    }
    let message = match reason.as_deref().map(str::trim) {
        Some(reason) if !reason.is_empty() => {
            format!("a person declined this call of `{}`: {reason}", call.name)
        }
        _ => format!("a person declined this call of `{}`", call.name),
    };
    CallDecision::Reject(Error::new(ErrorCode::Cancelled, message))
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
