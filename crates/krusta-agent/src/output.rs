//! What a run returns: [`AgentOutput`], [`Step`], [`StopReason`], [`Structured`],
//! [`InvalidAnswer`].

use krusta_core::connector::FinishReason;
use krusta_core::message::Message;
use krusta_core::run::{Run, Usage};
use krusta_core::tool::ToolApprovalRequest;
use krusta_core::trace::TraceId;

/// Why the tool loop stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StopReason {
    /// The model answered without asking for a tool.
    Finished,
    /// The run used `max_steps` model calls and the last one still asked for tools. Not an
    /// error: the run is `completed` and the tools of the last step did run, so the
    /// transcript stays valid for a follow-up run.
    MaxSteps,
    /// A tool call needs a person's approval (see
    /// [`ToolSpec::requires_approval`](krusta_core::tool::ToolSpec::requires_approval)). The
    /// run is `suspended`, no call of the last step ran yet, and
    /// [`AgentOutput::approval`] lists the calls to decide. Continue it with
    /// [`Agent::resume`](crate::Agent::resume).
    Suspended,
}

/// One model call and the tool calls it asked for.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Step {
    /// The assistant message of this step (text, reasoning, tool calls).
    pub message: Message,
    /// The `tool` message with one result per tool call, in call order. `None` when the
    /// model asked for no tool.
    pub tool_results: Option<Message>,
    /// Tokens used by this model call.
    pub usage: Usage,
    /// Why the model stopped.
    pub finish_reason: FinishReason,
}

/// The result of [`Agent::generate`](crate::Agent::generate).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AgentOutput {
    /// The run record: `completed` (or `suspended`, see [`StopReason::Suspended`]), with
    /// usage summed over every model call.
    pub run: Run,
    /// Messages created by the run, in order: assistant and tool messages (and, for
    /// `generate_as` retries, the user messages that asked for a correction). The input
    /// is not included.
    pub messages: Vec<Message>,
    /// Every model call, in order. While the run is suspended, the pending step is not
    /// here yet (its tool calls have no results), although its assistant message is in
    /// [`messages`](Self::messages) and its usage in [`run`](Self::run).
    pub steps: Vec<Step>,
    /// Text of the last assistant message. Empty when it has no text (for example after
    /// [`StopReason::MaxSteps`]).
    pub text: String,
    /// Why the last model call stopped.
    pub finish_reason: FinishReason,
    /// Why the tool loop stopped.
    pub stop: StopReason,
    /// The calls that wait for approval when [`stop`](Self::stop) is
    /// [`StopReason::Suspended`]; `None` otherwise.
    pub approval: Option<ToolApprovalRequest>,
    /// Trace of the run, to link to it in a tracing backend. `None` when the agent has no
    /// trace exporter ([`AgentBuilder::traces`](crate::AgentBuilder::traces)). Set even if
    /// the exporter drops the spans or fails to export them (export errors never fail the
    /// run).
    ///
    /// A run that resumes after approval ([`Agent::resume`](crate::Agent::resume)) opens a
    /// new trace for the resumed segment, with the same `krusta.run.id` attribute: the
    /// output of `resume` carries that segment's trace id.
    pub trace_id: Option<TraceId>,
}

impl AgentOutput {
    /// Total token usage of the run.
    pub fn usage(&self) -> Usage {
        self.run.usage
    }
}

/// The result of [`Agent::generate_as`](crate::Agent::generate_as): the parsed value (or
/// the configured fallback, see [`invalid`](Self::invalid)) and the run that produced it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Structured<T> {
    /// The answer, parsed; or the configured fallback when [`invalid`](Self::invalid) is
    /// `Some`.
    pub value: T,
    /// The agent's run. `output.text` is the agent's last answer, also when it was not
    /// used. With a [`StructuringModel`](crate::StructuringModel) it is the prose answer
    /// that was structured; the structuring model's replies are not part of the output.
    pub output: AgentOutput,
    /// `Some` when the last answer to parse did not match the output type and
    /// [`value`](Self::value) is the [`OnInvalidOutput::Fallback`](crate::OnInvalidOutput::Fallback)
    /// value; `None` when it is the model's answer. That answer is the agent's last answer
    /// (`output.text`) or, with a [`StructuringModel`](crate::StructuringModel), the
    /// structuring model's last reply, which `output` does not hold.
    pub invalid: Option<InvalidAnswer>,
}

impl<T> Structured<T> {
    /// A result whose value is the model's answer.
    pub(crate) fn parsed(value: T, output: AgentOutput) -> Self {
        Self {
            value,
            output,
            invalid: None,
        }
    }
}

/// Why the last answer to parse (the agent's, or the structuring model's when one is set)
/// was not used as the value of a [`Structured`] result.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct InvalidAnswer {
    /// The parse error (invalid JSON, or a mismatch with the output type). It can quote
    /// parts of the model's answer (`invalid type: string "hot"`): treat it like the answer
    /// before logging it.
    pub message: String,
    /// Line where parsing stopped (1-based; 0 when the error has no position).
    pub line: usize,
    /// Column where parsing stopped (1-based; 0 when the error has no position).
    pub column: usize,
}

impl InvalidAnswer {
    /// Builds an `InvalidAnswer` from a parse error.
    pub(crate) fn from_parse_error(err: &serde_json::Error) -> Self {
        Self {
            message: err.to_string(),
            line: err.line(),
            column: err.column(),
        }
    }
}
