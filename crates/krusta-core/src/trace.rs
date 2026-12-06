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
        value.parse().map(Self).map_err(|err| {
            crate::Error::invalid_input(format!("timestamp {value:?} is out of range"))
                .with_source(err)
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

/// Defines a fixed-length, lowercase-hex OpenTelemetry id.
macro_rules! define_hex_id {
    (
        $(#[$meta:meta])*
        $name:ident, $kind:literal, $len:literal, $int:ty, $from_int:ident
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            #[doc = concat!("Number of hex characters in a ", $kind, " id.")]
            pub const LEN: usize = $len;

            #[doc = concat!("Builds the id from its numeric value, as ", stringify!($len), " lowercase hex characters.")]
            #[must_use]
            pub fn $from_int(value: $int) -> Self {
                Self(format!("{value:0width$x}", width = $len))
            }

            /// The id as a string slice.
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = crate::Error;
            fn try_from(value: String) -> crate::Result<Self> {
                let valid = value.len() == $len
                    && value.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
                if !valid {
                    return Err(crate::Error::invalid_input(concat!(
                        $kind, " id must be ", stringify!($len), " lowercase hex characters"
                    )));
                }
                Ok(Self(value))
            }
        }

        impl TryFrom<&str> for $name {
            type Error = crate::Error;
            fn try_from(value: &str) -> crate::Result<Self> {
                Self::try_from(value.to_owned())
            }
        }

        impl std::str::FromStr for $name {
            type Err = crate::Error;
            fn from_str(value: &str) -> crate::Result<Self> {
                Self::try_from(value)
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl JsonSchema for $name {
            fn schema_name() -> Cow<'static, str> {
                stringify!($name).into()
            }

            fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
                schemars::json_schema!({
                    "type": "string",
                    "pattern": concat!("^[0-9a-f]{", stringify!($len), "}$"),
                    "description": concat!("OpenTelemetry ", $kind, " id: ", stringify!($len), " lowercase hex characters.")
                })
            }
        }
    };
}

define_hex_id!(
    /// Identifies a trace: 32 lowercase hex characters (16 bytes), as in OpenTelemetry.
    ///
    /// ```
    /// use krusta_core::trace::TraceId;
    ///
    /// let id = TraceId::try_from("0af7651916cd43dd8448eb211c80319c").unwrap();
    /// assert_eq!(id.as_str().len(), TraceId::LEN);
    /// assert!(TraceId::try_from("0AF7651916CD43DD8448EB211C80319C").is_err());
    /// assert_eq!(TraceId::from_u128(255).as_str(), "000000000000000000000000000000ff");
    /// ```
    TraceId,
    "trace",
    32,
    u128,
    from_u128
);

define_hex_id!(
    /// Identifies a span inside a trace: 16 lowercase hex characters (8 bytes).
    ///
    /// ```
    /// use krusta_core::trace::SpanId;
    ///
    /// let id: SpanId = "b7ad6b7169203331".parse().unwrap();
    /// assert_eq!(id.to_string(), "b7ad6b7169203331");
    /// assert!("b7ad".parse::<SpanId>().is_err());
    /// assert_eq!(SpanId::from_u64(1).as_str(), "0000000000000001");
    /// ```
    SpanId,
    "span",
    16,
    u64,
    from_u64
);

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
    /// Trace the span belongs to.
    pub trace_id: TraceId,
    /// The span's own id.
    pub span_id: SpanId,
    /// Parent span, absent for the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<SpanId>,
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
    /// `true` on a structured-output run that completed with its configured fallback value
    /// instead of the model's answer.
    pub const KRUSTA_OUTPUT_FALLBACK: &str = "krusta.output.fallback";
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
            trace_id: TraceId::try_from("0af7651916cd43dd8448eb211c80319c").unwrap(),
            span_id: SpanId::try_from("b7ad6b7169203331").unwrap(),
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

    #[test]
    fn hex_ids_reject_wrong_length_case_and_characters() {
        let good = "0af7651916cd43dd8448eb211c80319c";
        assert!(TraceId::try_from(good).is_ok());
        for bad in [
            "",
            &good[..31],
            &format!("{good}0"),
            &good.to_uppercase(),
            &good.replace('a', "g"),
        ] {
            assert!(TraceId::try_from(bad).is_err(), "{bad}");
        }
        assert!(SpanId::try_from("b7ad6b7169203331").is_ok());
        assert!(
            SpanId::try_from(good).is_err(),
            "a trace id is not a span id"
        );
        let err = serde_json::from_value::<SpanRecord>(json!({
            "trace_id": "nope", "span_id": "b7ad6b7169203331", "name": "x", "kind": "model",
            "start_time_unix_nano": "1", "end_time_unix_nano": "2", "status": {"type": "ok"}
        }));
        assert!(err.is_err(), "invalid ids are rejected when reading spans");
    }

    #[test]
    fn hex_ids_from_integers_are_zero_padded() {
        assert_eq!(TraceId::from_u128(u128::MAX).as_str(), "f".repeat(32));
        assert_eq!(SpanId::from_u64(0xab).as_str(), "00000000000000ab");
    }
}
