//! Events streamed while a run executes.
//!
//! This is the format of the HTTP API's Server-Sent Events stream and of the Rust
//! `Stream` returned by agents. Every event is wrapped in an [`EventEnvelope`] with a
//! per-run sequence number, so a client that loses the connection can resume with
//! `Last-Event-ID: <seq>` and receive exactly the events it missed.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::ErrorBody;
use crate::id::{RunId, ToolCallId, ToolName};
use crate::message::Message;
use crate::run::{AgentVersion, RunStatus, Usage};
use crate::trace::{SpanId, TraceId};

/// Something that happened during a run.
///
/// On the wire the variant is the `type` field: `{"type": "text_delta", "text": "Ol"}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunEvent {
    /// The run started executing.
    RunStarted,
    /// A chunk of the model's text answer.
    TextDelta {
        /// Text to append.
        text: String,
    },
    /// A chunk of the model's exposed reasoning.
    ReasoningDelta {
        /// Text to append.
        text: String,
    },
    /// The model asked to call a tool. Sent once the arguments are complete.
    ToolCall {
        /// Call id.
        call_id: ToolCallId,
        /// Tool name.
        name: ToolName,
        /// Arguments.
        arguments: Value,
    },
    /// A tool finished.
    ToolResult {
        /// Call id.
        call_id: ToolCallId,
        /// Output, or error description when `is_error`.
        output: Value,
        /// Whether the tool failed.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        is_error: bool,
    },
    /// One model call finished and used these tokens. Sent once per call, so the sum of
    /// every `usage` event is the run's usage so far (a cancelled run keeps it).
    Usage {
        /// Tokens of this one model call, not a running total.
        usage: Usage,
    },
    /// A message is complete: an assistant turn, or the results of its tool calls.
    ///
    /// Sent after the deltas and tool events that built it, so clients that only want
    /// final messages can ignore everything else.
    Message {
        /// The complete message.
        message: Message,
    },
    /// The run paused and waits to be resumed. Ends the current stream; after a resume the
    /// run continues with the next `seq` (sequence numbers never restart).
    Suspended {
        /// Why, for display.
        reason: String,
        /// Data the resumer needs (for example the tool call awaiting approval).
        #[serde(default, skip_serializing_if = "Value::is_null")]
        payload: Value,
    },
    /// The run reached a terminal status. Always the last event of the run; a stream may
    /// also end earlier at `suspended` and continue after a resume.
    RunFinished {
        /// Final status: `completed`, `failed` or `cancelled`.
        status: RunStatus,
        /// Total usage.
        usage: Usage,
        /// Set when `status` is `failed`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<ErrorBody>,
    },
    /// A journal step starts (RFC 0012). The events it produces (deltas, tool events)
    /// follow, so a client knows which output belongs to which step.
    StepStarted {
        /// The step's position in the run's journal. Not the envelope's `seq`, which
        /// numbers events.
        step_seq: u64,
        /// What the step is.
        kind: StepEventKind,
    },
    /// A step is attempted again after its worker stopped. The events of the failed
    /// attempt were already sent: drop what was shown since the matching
    /// [`StepStarted`](Self::StepStarted).
    StepRetracted {
        /// The step's position in the run's journal.
        step_seq: u64,
    },
    /// The run resumed on another version of its agent.
    AgentVersionChanged {
        /// The version that ran before.
        from: AgentVersion,
        /// The version that runs now.
        to: AgentVersion,
    },
    /// The run's segment is traced: its trace and root `invoke_agent` span (RFC 0017).
    /// Sent after `RunStarted`, and again first when a resumed segment opens its own trace
    /// (RFC 0004). Feedback on the run is attached to this span.
    TraceStarted {
        /// The segment's trace.
        trace_id: TraceId,
        /// Its root `invoke_agent` span.
        root_span_id: SpanId,
    },
    /// An event type added by a newer version of the protocol. Never sent by this
    /// version; clients skip it.
    #[serde(other)]
    Unknown,
}

/// What a journal step is, in a [`RunEvent::StepStarted`] event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepEventKind {
    /// A model call.
    ModelCall,
    /// A tool call.
    ToolCall,
    /// A durable wait.
    Wait,
    /// A kind added by a newer version.
    #[serde(other)]
    Unknown,
}

/// A [`RunEvent`] with its position in the run's stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EventEnvelope {
    /// Run the event belongs to.
    pub run_id: RunId,
    /// Position in the stream, starting at 0, without gaps.
    pub seq: u64,
    /// The event. Its fields are flattened into the envelope on the wire.
    #[serde(flatten)]
    pub event: RunEvent,
}

impl RunEvent {
    /// The event's wire name: the value of its `type` field, such as `"text_delta"`.
    ///
    /// Lets transports label an event (for example the SSE `event:` line) without
    /// serializing it first.
    ///
    /// ```
    /// use krusta_core::event::RunEvent;
    ///
    /// let event = RunEvent::TextDelta { text: "Ol".into() };
    /// assert_eq!(event.type_name(), "text_delta");
    /// ```
    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::RunStarted => "run_started",
            Self::TextDelta { .. } => "text_delta",
            Self::ReasoningDelta { .. } => "reasoning_delta",
            Self::ToolCall { .. } => "tool_call",
            Self::ToolResult { .. } => "tool_result",
            Self::Usage { .. } => "usage",
            Self::Message { .. } => "message",
            Self::Suspended { .. } => "suspended",
            Self::RunFinished { .. } => "run_finished",
            Self::StepStarted { .. } => "step_started",
            Self::StepRetracted { .. } => "step_retracted",
            Self::AgentVersionChanged { .. } => "agent_version_changed",
            Self::TraceStarted { .. } => "trace_started",
            Self::Unknown => "unknown",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn envelope_is_flat_on_the_wire() {
        let env = EventEnvelope {
            run_id: RunId::try_from("run_1").unwrap(),
            seq: 3,
            event: RunEvent::TextDelta { text: "Ol".into() },
        };
        let value = serde_json::to_value(&env).unwrap();
        assert_eq!(
            value,
            json!({"run_id": "run_1", "seq": 3, "type": "text_delta", "text": "Ol"})
        );
        let back: EventEnvelope = serde_json::from_value(value).unwrap();
        assert_eq!(back, env);
    }

    #[test]
    fn message_event_wire_format() {
        let message = Message::assistant("Oi");
        let event = RunEvent::Message {
            message: message.clone(),
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "message");
        assert_eq!(value["message"]["role"], "assistant");
        let back: RunEvent = serde_json::from_value(value).unwrap();
        assert_eq!(back, RunEvent::Message { message });
    }

    #[test]
    fn usage_event_wire_format() {
        let event = RunEvent::Usage {
            usage: Usage {
                input_tokens: 3,
                output_tokens: 2,
            },
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            json!({"type": "usage", "usage": {"input_tokens": 3, "output_tokens": 2}})
        );
        assert_eq!(serde_json::from_value::<RunEvent>(value).unwrap(), event);
    }

    #[test]
    fn step_events_wire_format() {
        let event = RunEvent::StepStarted {
            step_seq: 7,
            kind: StepEventKind::ModelCall,
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            json!({"type": "step_started", "step_seq": 7, "kind": "model_call"})
        );
        assert_eq!(serde_json::from_value::<RunEvent>(value).unwrap(), event);

        let from = AgentVersion::of(&json!({"model": "a"}));
        let to = AgentVersion::of(&json!({"model": "b"}));
        let event = RunEvent::AgentVersionChanged {
            from: from.clone(),
            to: to.clone(),
        };
        assert_eq!(
            serde_json::to_value(&event).unwrap(),
            json!({"type": "agent_version_changed", "from": from.as_str(), "to": to.as_str()})
        );
        assert_eq!(
            serde_json::to_value(RunEvent::StepRetracted { step_seq: 2 }).unwrap(),
            json!({"type": "step_retracted", "step_seq": 2})
        );

        let newer: RunEvent = serde_json::from_value(
            json!({"type": "step_started", "step_seq": 1, "kind": "sub_run"}),
        )
        .unwrap();
        assert_eq!(
            newer,
            RunEvent::StepStarted {
                step_seq: 1,
                kind: StepEventKind::Unknown
            }
        );
    }

    #[test]
    fn unknown_event_types_do_not_fail() {
        let env: EventEnvelope = serde_json::from_value(
            json!({"run_id": "run_1", "seq": 4, "type": "from_the_future", "extra": 1}),
        )
        .unwrap();
        assert_eq!(env.event, RunEvent::Unknown);
    }

    #[test]
    fn type_name_matches_the_wire_type() {
        let call_id = ToolCallId::try_from("call_1").unwrap();
        let events = [
            RunEvent::RunStarted,
            RunEvent::TextDelta { text: "a".into() },
            RunEvent::ReasoningDelta { text: "b".into() },
            RunEvent::ToolCall {
                call_id: call_id.clone(),
                name: ToolName::try_from("search").unwrap(),
                arguments: json!({}),
            },
            RunEvent::ToolResult {
                call_id,
                output: json!(1),
                is_error: false,
            },
            RunEvent::Usage {
                usage: Usage::default(),
            },
            RunEvent::Message {
                message: Message::assistant("Oi"),
            },
            RunEvent::Suspended {
                reason: "approval".into(),
                payload: Value::Null,
            },
            RunEvent::RunFinished {
                status: RunStatus::Completed,
                usage: Usage::default(),
                error: None,
            },
            RunEvent::TraceStarted {
                trace_id: TraceId::from_u128(1),
                root_span_id: SpanId::from_u64(2),
            },
            RunEvent::StepStarted {
                step_seq: 0,
                kind: StepEventKind::ToolCall,
            },
            RunEvent::StepRetracted { step_seq: 0 },
            RunEvent::AgentVersionChanged {
                from: AgentVersion::of(&json!({"model": "a"})),
                to: AgentVersion::of(&json!({"model": "b"})),
            },
            RunEvent::Unknown,
        ];
        for event in events {
            let value = serde_json::to_value(&event).unwrap();
            assert_eq!(value["type"], event.type_name(), "{event:?}");
        }
    }
}
