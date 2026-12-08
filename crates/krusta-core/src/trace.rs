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
    /// Tenant of the run (RFC 0011), on every span of a run. A span without it belongs to
    /// the tenant `default`.
    pub const KRUSTA_TENANT_ID: &str = "krusta.tenant.id";
    /// Krusta span kind, see [`SpanKind`](super::SpanKind).
    pub const KRUSTA_SPAN_KIND: &str = "krusta.span.kind";
    /// `true` on a structured-output run that completed with its configured fallback value
    /// instead of the model's answer.
    pub const KRUSTA_OUTPUT_FALLBACK: &str = "krusta.output.fallback";
}

/// Probability of keeping a trace, from 0 (none) to 1 (all). Built with `TryFrom<f64>`.
///
/// ```
/// use krusta_core::trace::SampleRatio;
///
/// let ratio = SampleRatio::try_from(0.25)?;
/// assert_eq!(ratio.get(), 0.25);
/// assert!(SampleRatio::try_from(1.5).is_err());
/// assert!(SampleRatio::try_from(f64::NAN).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct SampleRatio(f64);

impl SampleRatio {
    /// The ratio, in `0.0..=1.0`.
    #[must_use]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl TryFrom<f64> for SampleRatio {
    type Error = crate::Error;
    fn try_from(value: f64) -> crate::Result<Self> {
        if (0.0..=1.0).contains(&value) {
            Ok(Self(value))
        } else {
            Err(crate::Error::invalid_input(format!(
                "sample ratio must be between 0 and 1, got {value}"
            )))
        }
    }
}

/// What a [`Sampler`] knows about a trace when it decides.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct SamplingContext<'a> {
    /// The trace being decided.
    pub trace_id: &'a TraceId,
    /// The trace's root span, with its attributes (for an agent run: agent name, run id,
    /// conversation id, usage), when the batch holds it. The agent always exports the root
    /// in the same batch as its children.
    pub root: Option<&'a SpanRecord>,
}

impl<'a> SamplingContext<'a> {
    /// A context for `trace_id` with its root span, if known.
    #[must_use]
    pub const fn new(trace_id: &'a TraceId, root: Option<&'a SpanRecord>) -> Self {
        Self { trace_id, root }
    }
}

/// A custom sampling decision. Implemented for every
/// `Fn(&SamplingContext<'_>) -> bool + Send + Sync`.
///
/// The decision should depend only on the context. A sampler that reads
/// [`root`](SamplingContext::root) must handle `None` (a batch without the root span), and
/// keeps whole traces only when the root arrives with its spans, as it does for the agent's
/// batches (one per run).
pub trait ShouldSample: Send + Sync {
    /// `true` keeps the trace.
    fn should_sample(&self, context: &SamplingContext<'_>) -> bool;
}

impl<F> ShouldSample for F
where
    F: Fn(&SamplingContext<'_>) -> bool + Send + Sync,
{
    fn should_sample(&self, context: &SamplingContext<'_>) -> bool {
        self(context)
    }
}

/// Which traces are kept. Use it with
/// [`SampledExporter`](crate::connector::SampledExporter).
///
/// Every decision is deterministic per trace: [`Sampler::Ratio`] looks only at the trace
/// id, so the spans of one trace are kept or dropped together, whatever batch they arrive
/// in.
///
/// ```
/// use krusta_core::trace::{Sampler, SamplingContext, TraceId, attr};
///
/// let id = TraceId::from_u128(7);
/// let context = SamplingContext::new(&id, None);
/// assert!(Sampler::AlwaysOn.should_sample(&context));
/// assert!(!Sampler::AlwaysOff.should_sample(&context));
///
/// let ratio = Sampler::ratio(0.1)?;
/// assert_eq!(ratio.should_sample(&context), ratio.should_sample(&context));
///
/// // Keep only the runs of the `billing` agent.
/// let custom = Sampler::custom(|context: &SamplingContext<'_>| {
///     context.root.is_some_and(|root| {
///         root.attributes.get(attr::GEN_AI_AGENT_NAME).and_then(|v| v.as_str())
///             == Some("billing")
///     })
/// });
/// assert!(!custom.should_sample(&context));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub enum Sampler {
    /// Keeps every trace.
    AlwaysOn,
    /// Drops every trace.
    AlwaysOff,
    /// Keeps this share of traces, chosen by trace id.
    Ratio(SampleRatio),
    /// Asks the application.
    Custom(std::sync::Arc<dyn ShouldSample>),
}

impl Default for Sampler {
    /// [`Sampler::AlwaysOn`].
    fn default() -> Self {
        Self::AlwaysOn
    }
}

impl fmt::Debug for Sampler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlwaysOn => f.write_str("AlwaysOn"),
            Self::AlwaysOff => f.write_str("AlwaysOff"),
            Self::Ratio(ratio) => f.debug_tuple("Ratio").field(&ratio.get()).finish(),
            Self::Custom(_) => f.write_str("Custom(..)"),
        }
    }
}

impl Sampler {
    /// [`Sampler::Ratio`] from a number. Fails with `invalid_input` outside `0.0..=1.0`.
    pub fn ratio(ratio: f64) -> crate::Result<Self> {
        SampleRatio::try_from(ratio).map(Self::Ratio)
    }

    /// [`Sampler::Custom`] from a closure or any [`ShouldSample`].
    #[must_use]
    pub fn custom(sampler: impl ShouldSample + 'static) -> Self {
        Self::Custom(std::sync::Arc::new(sampler))
    }

    /// Reads the standard `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` variables.
    ///
    /// `always_on`, `always_off` and `traceidratio` (with the ratio in
    /// `OTEL_TRACES_SAMPLER_ARG`, default 1) map to the variants of the same name. Krusta
    /// runs start their own trace, so the `parentbased_*` samplers behave like their root
    /// sampler. Unset or empty keeps [`Sampler::AlwaysOn`].
    ///
    /// Names are read case-insensitively. Fails with `invalid_input` for a malformed ratio,
    /// and with `unsupported` for another sampler name (`jaeger_remote`, ...): unlike the
    /// OpenTelemetry specification, which warns and falls back, an invalid setting is never
    /// replaced silently.
    pub fn from_env() -> crate::Result<Self> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// [`from_env`](Self::from_env) over any variable lookup.
    fn from_vars(get: impl Fn(&str) -> Option<String>) -> crate::Result<Self> {
        let var = |name: &str| get(name).filter(|v| !v.trim().is_empty());
        let Some(name) = var("OTEL_TRACES_SAMPLER") else {
            return Ok(Self::AlwaysOn);
        };
        match name.trim().to_ascii_lowercase().as_str() {
            "always_on" | "parentbased_always_on" => Ok(Self::AlwaysOn),
            "always_off" | "parentbased_always_off" => Ok(Self::AlwaysOff),
            "traceidratio" | "parentbased_traceidratio" => {
                let Some(arg) = var("OTEL_TRACES_SAMPLER_ARG") else {
                    return Ok(Self::Ratio(SampleRatio(1.0)));
                };
                let ratio = arg.trim().parse::<f64>().map_err(|err| {
                    crate::Error::invalid_input(
                        "OTEL_TRACES_SAMPLER_ARG must be a number between 0 and 1",
                    )
                    .with_source(err)
                })?;
                Self::ratio(ratio)
            }
            other => Err(crate::Error::unsupported(format!(
                "OTEL_TRACES_SAMPLER={other} is not supported; use always_on, always_off or \
                 traceidratio"
            ))),
        }
    }

    /// Whether the trace in `context` is kept.
    #[must_use]
    pub fn should_sample(&self, context: &SamplingContext<'_>) -> bool {
        match self {
            Self::AlwaysOn => true,
            Self::AlwaysOff => false,
            Self::Ratio(ratio) => ratio_keeps(*ratio, context.trace_id),
            Self::Custom(custom) => custom.should_sample(context),
        }
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Sampler>();
    assert_send_sync::<SampleRatio>();
};

/// The `TraceIdRatioBased` rule of the OpenTelemetry Rust and Go SDKs: the last 8 bytes of
/// the trace id, as a big-endian number shifted right by one, are below `ratio * 2^63`.
pub(crate) fn ratio_keeps(ratio: SampleRatio, trace_id: &TraceId) -> bool {
    // Validated ids are 32 hex characters, so the last 16 always parse.
    let low = trace_id
        .as_str()
        .get(TraceId::LEN - 16..)
        .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        .unwrap_or(0);
    ratio_keeps_bits(ratio, low)
}

/// The comparison of [`ratio_keeps`] on 64 bits taken from an id: `bits` shifted right by
/// one is below `ratio * 2^63`. Online scoring uses it for runs without a trace.
pub(crate) fn ratio_keeps_bits(ratio: SampleRatio, bits: u64) -> bool {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss,
        reason = "the product is in 0..=2^63, and a ratio needs no more precision"
    )]
    let bound = (ratio.get() * (1_u64 << 63) as f64) as u64;
    (bits >> 1) < bound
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

    fn sampled(sampler: &Sampler, n: u128) -> bool {
        sampler.should_sample(&SamplingContext::new(&TraceId::from_u128(n), None))
    }

    #[test]
    fn ratio_keeps_about_its_share_and_is_deterministic() {
        let sampler = Sampler::ratio(0.25).unwrap();
        // Spread the ids over the whole low half, like random ids.
        let kept = (0..10_000_u128)
            .filter(|n| {
                sampled(
                    &sampler,
                    n.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835),
                )
            })
            .count();
        assert!((2_200..2_800).contains(&kept), "{kept}");
        for n in 0..100 {
            assert_eq!(sampled(&sampler, n), sampled(&sampler, n));
        }
        assert!((0..1000).all(|n| sampled(&Sampler::ratio(1.0).unwrap(), n)));
        let none = Sampler::ratio(0.0).unwrap();
        assert!(!(0..1000_u128).any(|n| sampled(
            &none,
            n.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835)
        )));
    }

    #[test]
    fn ratio_matches_the_opentelemetry_rust_rule() {
        let half = Sampler::ratio(0.5).unwrap();
        // Same last 8 bytes, different first 8: same decision.
        assert_eq!(sampled(&half, 5), sampled(&half, 5 | (9 << 64)));
        assert!(sampled(&half, 0), "0 is below every positive bound");
        // Last 8 bytes 0x8000_0000_0000_0000: shifted, 2^62, exactly the bound of 0.5.
        let at_bound = 0x8000_0000_0000_0000_u128;
        assert!(!sampled(&half, at_bound));
        assert!(sampled(&Sampler::ratio(0.500_001).unwrap(), at_bound));
        assert!(sampled(&half, at_bound - 2), "just below the bound");
        assert!(!sampled(&half, u128::from(u64::MAX)));
    }

    #[test]
    fn sampler_from_env() {
        let read = |vars: &[(&str, &str)]| {
            let vars: Vec<(String, String)> = vars
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            Sampler::from_vars(|name| vars.iter().find(|(k, _)| k == name).map(|(_, v)| v.clone()))
        };
        assert!(matches!(read(&[]).unwrap(), Sampler::AlwaysOn));
        assert!(matches!(
            read(&[("OTEL_TRACES_SAMPLER", "parentbased_always_off")]).unwrap(),
            Sampler::AlwaysOff
        ));
        assert!(matches!(
            read(&[("OTEL_TRACES_SAMPLER", " ALWAYS_OFF ")]).unwrap(),
            Sampler::AlwaysOff
        ));
        let Sampler::Ratio(ratio) = read(&[
            ("OTEL_TRACES_SAMPLER", "traceidratio"),
            ("OTEL_TRACES_SAMPLER_ARG", "0.1"),
        ])
        .unwrap() else {
            panic!("expected a ratio");
        };
        assert!((ratio.get() - 0.1).abs() < f64::EPSILON);
        let Sampler::Ratio(ratio) = read(&[("OTEL_TRACES_SAMPLER", "traceidratio")]).unwrap()
        else {
            panic!("expected a ratio");
        };
        assert!((ratio.get() - 1.0).abs() < f64::EPSILON);
        for arg in ["2", "-0.1", "half"] {
            let err = read(&[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", arg),
            ])
            .unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput, "{arg}");
        }
        let err = read(&[("OTEL_TRACES_SAMPLER", "jaeger_remote")]).unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::Unsupported);
    }

    #[test]
    fn custom_sampler_sees_the_root() {
        let sampler = Sampler::custom(|ctx: &SamplingContext<'_>| ctx.root.is_some());
        assert!(!sampled(&sampler, 1));
        assert_eq!(format!("{sampler:?}"), "Custom(..)");
    }

    #[test]
    fn hex_ids_from_integers_are_zero_padded() {
        assert_eq!(TraceId::from_u128(u128::MAX).as_str(), "f".repeat(32));
        assert_eq!(SpanId::from_u64(0xab).as_str(), "00000000000000ab");
    }
}
