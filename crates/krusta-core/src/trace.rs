//! Trace data model, aligned with OpenTelemetry and its GenAI semantic conventions.
//!
//! Krusta emits spans through the `tracing` ecosystem and exports them over OTLP, so any
//! OpenTelemetry backend works. [`SpanRecord`] is the neutral, serializable form used by
//! [`TraceExporter`](crate::connector::TraceExporter) implementations and by Krusta Observe.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// What a span represents. Maps to the `krusta.span.kind` attribute.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SpanKind {
    /// A whole agent run (`invoke_agent` in GenAI conventions).
    Agent,
    /// One call to a model (`chat` / `generate_content`).
    Model,
    /// One tool execution (`execute_tool`).
    Tool,
    /// A whole workflow run.
    Workflow,
    /// One workflow step.
    Step,
    /// Anything else the application records.
    Custom,
}

/// Outcome of a span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum SpanStatus {
    /// Not set (the default in OpenTelemetry).
    Unset,
    /// Succeeded.
    Ok,
    /// Failed.
    Error {
        /// Error description.
        message: String,
    },
}

/// A finished span.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SpanRecord {
    /// 32 lowercase hex characters (16 bytes), as in OpenTelemetry.
    pub trace_id: String,
    /// 16 lowercase hex characters (8 bytes).
    pub span_id: String,
    /// Parent span, absent for the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<String>,
    /// Span name, for example `chat claude-sonnet-5-5`.
    pub name: String,
    /// What the span represents.
    pub kind: SpanKind,
    /// Start, nanoseconds since the Unix epoch.
    pub start_time_unix_nano: u64,
    /// End, nanoseconds since the Unix epoch.
    pub end_time_unix_nano: u64,
    /// Outcome.
    pub status: SpanStatus,
    /// Attributes. Keys follow OpenTelemetry conventions; see [`attr`].
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
}

/// Attribute keys used by Krusta.
///
/// `gen_ai.*` keys come from the OpenTelemetry GenAI semantic conventions, so any tool
/// that understands them (Langfuse, Datadog, LangSmith, ...) reads Krusta traces.
/// `krusta.*` keys are Krusta's own.
pub mod attr {
    /// Operation name, for example `chat`, `execute_tool`, `invoke_agent`.
    pub const GEN_AI_OPERATION_NAME: &str = "gen_ai.operation.name";
    /// Model provider, for example `anthropic`.
    pub const GEN_AI_PROVIDER_NAME: &str = "gen_ai.provider.name";
    /// Requested model.
    pub const GEN_AI_REQUEST_MODEL: &str = "gen_ai.request.model";
    /// Input tokens.
    pub const GEN_AI_USAGE_INPUT_TOKENS: &str = "gen_ai.usage.input_tokens";
    /// Output tokens.
    pub const GEN_AI_USAGE_OUTPUT_TOKENS: &str = "gen_ai.usage.output_tokens";
    /// Agent name.
    pub const GEN_AI_AGENT_NAME: &str = "gen_ai.agent.name";
    /// Tool name.
    pub const GEN_AI_TOOL_NAME: &str = "gen_ai.tool.name";
    /// Tool call id.
    pub const GEN_AI_TOOL_CALL_ID: &str = "gen_ai.tool.call.id";
    /// Conversation (thread) id.
    pub const GEN_AI_CONVERSATION_ID: &str = "gen_ai.conversation.id";
    /// Krusta run id.
    pub const KRUSTA_RUN_ID: &str = "krusta.run.id";
    /// Krusta span kind, see [`SpanKind`](super::SpanKind).
    pub const KRUSTA_SPAN_KIND: &str = "krusta.span.kind";
}
