//! Request and response bodies of the HTTP API v1 (`spec/openapi/v1.yaml`).
//!
//! The server (`krusta-server`), the Rust client (`krusta-client`) and the generated
//! TypeScript client all use these shapes. Like every wire type they are exported to
//! `spec/schemas/` by `cargo xtask schema`; the `OpenAPI` document references those files.
//!
//! Lists are returned as [`Page`](crate::page::Page): `{"items": [...], "next_cursor": "..."}`.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::{Error, Result};
use crate::id::{AgentId, ResourceId, RunId, ThreadId};
use crate::message::{ContentPart, Message, Role};
use crate::run::Run;
use crate::tool::ToolSpec;
use crate::trace::{SpanRecord, SpanStatus, UnixNanos};

/// Value of [`HealthResponse::status`]. A closed set with one member today, so clients can
/// match on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HealthStatus {
    /// The server is up and answering.
    Ok,
}

/// Body of `GET /v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HealthResponse {
    /// Always `ok` when the server answers.
    pub status: HealthStatus,
    /// Wire contract version the server speaks, [`WIRE_VERSION`](crate::WIRE_VERSION).
    pub wire_version: String,
}

impl Default for HealthResponse {
    fn default() -> Self {
        Self {
            status: HealthStatus::Ok,
            wire_version: crate::WIRE_VERSION.to_owned(),
        }
    }
}

/// An agent registered in the app, as listed by `GET /v1/agents`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentInfo {
    /// Agent id, used in `/v1/agents/{agent_id}/runs`.
    pub id: AgentId,
    /// What the agent does, for display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Tools the agent can call.
    #[serde(default)]
    pub tools: Vec<ToolSpec>,
}

/// A message sent by a client. The server assigns `id` and `created_at`.
///
/// Parts of type `unknown` are rejected: their content was lost when an older reader parsed
/// them, so they must never be stored.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InputMessage {
    /// Author. Clients normally send `user`.
    pub role: Role,
    /// Ordered parts.
    pub content: Vec<ContentPart>,
    /// Free-form application data.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl InputMessage {
    /// A user message with one text part.
    pub fn user(text: impl Into<String>) -> Self {
        Self {
            role: Role::User,
            content: vec![ContentPart::text(text)],
            metadata: Map::new(),
        }
    }

    /// Turns the input into a stored [`Message`] with a new id and the current time.
    ///
    /// Fails with `invalid_input` when a part is [`ContentPart::Unknown`].
    ///
    /// ```
    /// use krusta_core::api::InputMessage;
    ///
    /// let msg = InputMessage::user("Olá").into_message().unwrap();
    /// assert_eq!(msg.text(), "Olá");
    /// ```
    pub fn into_message(self) -> Result<Message> {
        if self
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::Unknown))
        {
            return Err(Error::invalid_input(
                "message contains a content part of unknown type",
            ));
        }
        let mut message = Message::new(self.role, self.content);
        message.metadata = self.metadata;
        Ok(message)
    }
}

/// Body of `POST /v1/agents/{agent_id}/runs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CreateRunRequest {
    /// New input for the agent, usually one user message.
    pub messages: Vec<InputMessage>,
    /// Conversation to continue. Created when it does not exist yet, which then needs
    /// `resource_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Owner of the thread and of the agent's memory.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<ResourceId>,
}

/// Response of `POST /v1/agents/{agent_id}/runs` without streaming: the finished (or
/// suspended) run and the messages the agent produced.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunResult {
    /// The run, in a terminal or `suspended` status.
    pub run: Run,
    /// Messages produced during the run (assistant and tool messages), in order.
    pub messages: Vec<Message>,
}

/// Body of `POST /v1/runs/{run_id}/resume`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResumeRunRequest {
    /// Data for the suspended step, for example `{"approved": true}` for a tool approval.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub payload: Value,
}

/// One trace in `GET /v1/traces`, newest first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TraceSummary {
    /// 32 lowercase hex characters.
    pub trace_id: String,
    /// Name of the root span.
    pub name: String,
    /// Start of the root span.
    pub start_time_unix_nano: UnixNanos,
    /// End of the root span.
    pub end_time_unix_nano: UnixNanos,
    /// Status of the root span.
    pub status: SpanStatus,
    /// Number of spans in the trace.
    pub span_count: u32,
    /// Agent that produced the trace, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// Run that produced the trace, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
}

/// Body of `GET /v1/traces/{trace_id}`: every span of one trace, ordered by start time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TraceDetail {
    /// 32 lowercase hex characters.
    pub trace_id: String,
    /// The spans.
    pub spans: Vec<SpanRecord>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn health_wire_format() {
        assert_eq!(
            serde_json::to_value(HealthResponse::default()).unwrap(),
            json!({"status": "ok", "wire_version": "v1"})
        );
    }

    #[test]
    fn unknown_parts_are_rejected() {
        let input: InputMessage = serde_json::from_value(
            json!({"role": "user", "content": [{"type": "from_the_future"}]}),
        )
        .unwrap();
        let err = input.into_message().unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
    }

    #[test]
    fn create_run_request_minimal() {
        let req: CreateRunRequest = serde_json::from_value(
            json!({"messages": [{"role": "user", "content": [{"type": "text", "text": "Oi"}]}]}),
        )
        .unwrap();
        assert_eq!(req.messages, vec![InputMessage::user("Oi")]);
        assert!(req.thread_id.is_none());
    }
}
