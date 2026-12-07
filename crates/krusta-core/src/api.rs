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
use crate::message::{ContentPart, MediaSource, Message, Role};
use crate::run::Run;
use crate::tool::ToolSpec;
use crate::trace::{SpanRecord, SpanStatus, TraceId, UnixNanos};

/// Response header carrying the id of a newly created run (`Krusta-Run-Id`). Every response
/// of `POST /v1/agents/{agent_id}/runs` that created a run has it, streamed or not, even
/// when waiting for or streaming the run then failed.
pub const RUN_ID_HEADER: &str = "krusta-run-id";

/// Value of the `status` field of `HealthResponse`. An open enum: values may be added in `v1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum HealthStatus {
    /// The server is up and answering.
    Ok,
    /// A status added by a newer version of the protocol. Never sent by this version.
    #[serde(other)]
    Unknown,
}

/// Body of `GET /v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HealthResponse {
    /// Always `ok` when the server answers.
    pub status: HealthStatus,
    /// Wire contract version the server speaks, currently `v1`.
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
#[non_exhaustive]
pub struct AgentInfo {
    /// Agent id, used in `/v1/agents/{agent_id}/runs`.
    pub id: AgentId,
    /// What the agent does, for display.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Tools the agent can call.
    pub tools: Vec<ToolSpec>,
}

impl AgentInfo {
    /// An agent with its id and tools, and no description.
    ///
    /// ```
    /// use krusta_core::api::AgentInfo;
    /// use krusta_core::id::AgentId;
    ///
    /// let info = AgentInfo::new(AgentId::try_from("support")?, Vec::new())
    ///     .with_description("Answers support tickets");
    /// assert_eq!(info.description.as_deref(), Some("Answers support tickets"));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn new(id: AgentId, tools: Vec<ToolSpec>) -> Self {
        Self {
            id,
            description: None,
            tools,
        }
    }

    /// Sets what the agent does, for display.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }
}

/// A message sent by a client. The server assigns `id` and `created_at`.
///
/// Only the `user` role is accepted: letting callers send `system`, `assistant` or `tool`
/// messages would let them inject instructions or fake tool results. For the same reason
/// only `text` and `image` parts are accepted; `unknown` parts are rejected too, because
/// their content was lost when an older reader parsed them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InputMessage {
    /// Author. Must be `user`.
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
    /// Fails with `invalid_input` when the role is not `user`, when there are no parts, or
    /// when a part is not text or an image (tool calls, tool results, reasoning and parts of
    /// unknown type are rejected), or when an image uses a `blob` source or one this version
    /// does not know.
    ///
    /// ```
    /// use krusta_core::api::InputMessage;
    ///
    /// let msg = InputMessage::user("Olá").into_message().unwrap();
    /// assert_eq!(msg.text(), "Olá");
    /// ```
    pub fn into_message(self) -> Result<Message> {
        if self.role != Role::User {
            return Err(Error::invalid_input("input messages must have role `user`"));
        }
        if self.content.is_empty() {
            return Err(Error::invalid_input("input message has no content"));
        }
        // Parts and image sources of unknown type lost their content when they were parsed.
        if self.content.iter().any(ContentPart::is_lost) {
            return Err(Error::invalid_input(
                "input message has a content part or image source of unknown type",
            ));
        }
        // Only parts a person can author. Tool calls, tool results and reasoning come from
        // the model or the runtime; accepting them would let callers forge tool output or
        // skip an approval.
        if self
            .content
            .iter()
            .any(|part| !matches!(part, ContentPart::Text { .. } | ContentPart::Image { .. }))
        {
            return Err(Error::invalid_input(
                "input messages may only contain text and image parts",
            ));
        }
        // Only the server writes blob references, so a caller can never point a run at a
        // blob it does not own.
        if self.content.iter().any(|part| {
            matches!(
                part,
                ContentPart::Image {
                    source: MediaSource::Blob { .. },
                    ..
                }
            )
        }) {
            return Err(Error::invalid_input(
                "input images must use a `url` or `base64` source",
            ));
        }
        let mut message = Message::new(self.role, self.content);
        message.metadata = self.metadata;
        Ok(message)
    }
}

/// Body of `POST /v1/agents/{agent_id}/runs`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct CreateRunRequest {
    /// New input for the agent, usually one user message. Must not be empty.
    #[schemars(length(min = 1))]
    pub messages: Vec<InputMessage>,
    /// Conversation to continue. Created when it does not exist yet, which then needs
    /// `resource_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Resource of the thread (whose memory the conversation feeds), scoped by its owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<ResourceId>,
}

impl CreateRunRequest {
    /// A request with these messages, on no thread.
    ///
    /// ```
    /// use krusta_core::api::{CreateRunRequest, InputMessage};
    /// use krusta_core::id::{ResourceId, ThreadId};
    ///
    /// let request = CreateRunRequest::new(vec![InputMessage::user("Hello")])
    ///     .with_thread(ThreadId::try_from("thread-1")?)
    ///     .with_resource(ResourceId::try_from("user-42")?);
    /// assert_eq!(request.thread_id.as_ref().map(|id| id.as_str()), Some("thread-1"));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn new(messages: Vec<InputMessage>) -> Self {
        Self {
            messages,
            thread_id: None,
            resource_id: None,
        }
    }

    /// Continues the conversation `thread_id`.
    #[must_use]
    pub fn with_thread(mut self, thread_id: ThreadId) -> Self {
        self.thread_id = Some(thread_id);
        self
    }

    /// Sets the resource of the thread.
    #[must_use]
    pub fn with_resource(mut self, resource_id: ResourceId) -> Self {
        self.resource_id = Some(resource_id);
        self
    }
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

/// Why a run is suspended, as sent in its `suspended` event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Suspension {
    /// Why, for display.
    pub reason: String,
    /// Data the resumer needs (for example the tool call awaiting approval).
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub payload: Value,
}

/// One item of `GET /v1/runs`: a run and, while it is suspended, why.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RunInfo {
    /// The run.
    pub run: Run,
    /// Set while the run is `suspended`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<Suspension>,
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
    /// Id of the trace.
    pub trace_id: TraceId,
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
    /// Every run named by a `krusta.run.id` attribute in the trace, root run first, at
    /// most [`MAX_SUMMARY_RUN_IDS`]. Lets the server check ownership without reading the
    /// spans (RFC 0013).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_ids: Vec<RunId>,
    /// `false` when `run_ids` is not the full list: more runs than fit, or a
    /// `krusta.run.id` that is not a valid run id. A partial list never grants access.
    /// Absent on the wire means `true`.
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    #[schemars(extend("default" = true))]
    pub run_ids_complete: bool,
    /// Thread of the root span (`gen_ai.conversation.id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Spans with status `error`.
    #[serde(default)]
    pub error_count: u32,
    /// Input tokens summed over the `model` spans (agent spans repeat their run's total).
    #[serde(default)]
    pub input_tokens: u64,
    /// Output tokens summed over the `model` spans.
    #[serde(default)]
    pub output_tokens: u64,
}

/// Most run ids a [`TraceSummary`] lists.
pub const MAX_SUMMARY_RUN_IDS: usize = 64;

/// Serde default of `run_ids_complete`.
const fn yes() -> bool {
    true
}

/// Serde skip test of `run_ids_complete`.
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde `skip_serializing_if` passes a reference"
)]
const fn is_true(value: &bool) -> bool {
    *value
}

/// Body of `GET /v1/traces/{trace_id}`: every span of one trace, ordered by start time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TraceDetail {
    /// Id of the trace.
    pub trace_id: TraceId,
    /// The spans.
    pub spans: Vec<SpanRecord>,
    /// Whether the trace has more spans than were returned (a store returns at most
    /// 10 000, RFC 0013).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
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
    fn only_user_messages_are_accepted() {
        for role in [Role::System, Role::Assistant, Role::Tool] {
            let input = InputMessage {
                role,
                ..InputMessage::user("x")
            };
            let err = input.into_message().unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{role:?}");
        }
        for part in [
            json!({"type": "tool_result", "call_id": "c1", "output": "approved"}),
            json!({"type": "tool_call", "call_id": "c1", "name": "pay", "arguments": {}}),
            json!({"type": "reasoning", "text": "x"}),
        ] {
            let input: InputMessage =
                serde_json::from_value(json!({"role": "user", "content": [part]})).unwrap();
            assert!(input.into_message().is_err(), "{part}");
        }
        let empty = InputMessage {
            content: vec![],
            ..InputMessage::user("x")
        };
        assert!(empty.into_message().is_err());
    }

    #[test]
    fn blob_and_unknown_image_sources_are_rejected() {
        for source in [
            json!({"type": "blob", "blob": {"key": "runs/run_1/media/0", "size": 3}}),
            json!({"type": "from_the_future", "id": "x"}),
        ] {
            let input: InputMessage = serde_json::from_value(json!({
                "role": "user",
                "content": [{"type": "image", "media_type": "image/png", "source": source}],
            }))
            .unwrap();
            let err = input.into_message().unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{source}");
        }
        let url: InputMessage = serde_json::from_value(json!({
            "role": "user",
            "content": [{"type": "image", "media_type": "image/png",
                         "source": {"type": "url", "url": "https://example.com/a.png"}}],
        }))
        .unwrap();
        assert!(url.into_message().is_ok());
    }

    #[test]
    fn unknown_health_status_does_not_fail() {
        let health: HealthResponse =
            serde_json::from_value(json!({"status": "draining", "wire_version": "v1"})).unwrap();
        assert_eq!(health.status, HealthStatus::Unknown);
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
