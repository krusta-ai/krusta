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
use crate::run::{RunStatus, Usage};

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
    /// An event type added by a newer version of the protocol. Never sent by this
    /// version; clients skip it.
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
    fn unknown_event_types_do_not_fail() {
        let env: EventEnvelope = serde_json::from_value(
            json!({"run_id": "run_1", "seq": 4, "type": "from_the_future", "extra": 1}),
        )
        .unwrap();
        assert_eq!(env.event, RunEvent::Unknown);
    }
}
