//! Trace data model, aligned with OpenTelemetry and its GenAI semantic conventions.
//!
//! Krusta emits spans through the `tracing` ecosystem and exports them over OTLP, so any
//! OpenTelemetry backend works. [`SpanRecord`] is the neutral, serializable form used by
//! [`TraceExporter`](crate::connector::TraceExporter) implementations and by Krusta Observe.

use std::borrow::Cow;
use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Nanoseconds since the Unix epoch, sent on the wire as a **decimal string**.
///
/// Current times (about 1.7e18 ns) are far above 2^53, the largest integer a JSON number
/// keeps exactly in JavaScript, so a plain number would be silently corrupted by
/// `JSON.parse`. OTLP/JSON encodes these fields as strings for the same reason.
///
/// ```
/// use krusta_core::trace::UnixNanos;
///
/// let t = UnixNanos(1_733_000_000_000_000_001);
/// assert_eq!(serde_json::to_string(&t).unwrap(), r#""1733000000000000001""#);
/// assert_eq!(serde_json::from_str::<UnixNanos>(r#""1733000000000000001""#).unwrap(), t);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct UnixNanos(pub u64);

impl From<UnixNanos> for String {
    fn from(value: UnixNanos) -> String {
        value.0.to_string()
    }
}

impl TryFrom<String> for UnixNanos {
    type Error = crate::Error;
    fn try_from(value: String) -> crate::Result<Self> {
        // `u64::from_str` accepts a leading `+`; the wire format does not.
        if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
            return Err(crate::Error::invalid_input(format!(
                "nanosecond timestamp must be a decimal string, got {value:?}"
            )));
        }
        value.parse().map(Self).map_err(|_| {
            crate::Error::invalid_input(format!("timestamp {value:?} is out of range"))
        })
    }
}

impl fmt::Display for UnixNanos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl JsonSchema for UnixNanos {
    fn schema_name() -> Cow<'static, str> {
        "UnixNanos".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9]{1,20}$",
            "description": "Nanoseconds since the Unix epoch, as a decimal string (a JSON number would lose precision)."
        })
    }
}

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
    /// Anything else the application records, and kinds added by newer versions.
    #[serde(other)]
    Custom,
}

impl SpanKind {
    /// The wire name of the kind, as in JSON and in the `krusta.span.kind` attribute.
    ///
    /// ```
    /// use krusta_core::trace::SpanKind;
    /// assert_eq!(SpanKind::Tool.as_str(), "tool");
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Model => "model",
            Self::Tool => "tool",
            Self::Workflow => "workflow",
            Self::Step => "step",
            Self::Custom => "custom",
        }
    }
}

impl fmt::Display for SpanKind {
    /// Writes the wire name, as [`SpanKind::as_str`].
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Outcome of a span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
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
    pub start_time_unix_nano: UnixNanos,
    /// End, nanoseconds since the Unix epoch.
    pub end_time_unix_nano: UnixNanos,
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn span_kind_as_str_matches_serde() {
        for kind in [
            SpanKind::Agent,
            SpanKind::Model,
            SpanKind::Tool,
            SpanKind::Workflow,
            SpanKind::Step,
            SpanKind::Custom,
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), json!(kind.as_str()));
            assert_eq!(kind.to_string(), kind.as_str());
        }
    }

    #[test]
    fn span_times_are_strings_on_the_wire() {
        let span = SpanRecord {
            trace_id: "0af7651916cd43dd8448eb211c80319c".into(),
            span_id: "b7ad6b7169203331".into(),
            parent_span_id: None,
            name: "chat".into(),
            kind: SpanKind::Model,
            start_time_unix_nano: UnixNanos(1_733_000_000_000_000_001),
            end_time_unix_nano: UnixNanos(1_733_000_000_500_000_000),
            status: SpanStatus::Error {
                message: "boom".into(),
            },
            attributes: Map::new(),
        };
        let value = serde_json::to_value(&span).unwrap();
        assert_eq!(value["start_time_unix_nano"], json!("1733000000000000001"));
        assert_eq!(value["status"], json!({"type": "error", "message": "boom"}));
        assert_eq!(serde_json::from_value::<SpanRecord>(value).unwrap(), span);
    }

    #[test]
    fn rejects_non_decimal_nanos() {
        for bad in ["", "+1", "-1", "1e9", "99999999999999999999"] {
            assert!(UnixNanos::try_from(bad.to_owned()).is_err(), "{bad}");
        }
    }

    #[test]
    fn unknown_span_kind_reads_as_custom() {
        assert_eq!(
            serde_json::from_value::<SpanKind>(json!("retrieval")).unwrap(),
            SpanKind::Custom
        );
    }
}
