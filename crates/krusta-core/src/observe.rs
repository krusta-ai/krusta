//! Query, aggregation and retention types of Krusta Observe (RFC 0013).
//!
//! The events exporters receive ([`ObserveEvent`], RFC 0015) live here too.
//!
//! [`TraceStore`](crate::connector::TraceStore) reads traces and spans with a
//! [`TraceFilter`] or a [`SpanFilter`] and aggregates spans with an [`AggregateQuery`].
//! The log, metric, score and dataset stores of later RFCs reuse [`TimeRange`],
//! [`AttributeFilter`], [`Dimension`], [`Measure`] and [`RetentionPolicy`].
//!
//! Every value here is valid once built: keys, texts, lists and ranges check their limits
//! in `TryFrom` (or `new`), so a store never sees an invalid query. The request-only enums
//! ([`FilterOp`], [`StatusFilter`], [`Dimension`], [`Measure`], [`NumericAgg`]) have no
//! `#[serde(other)]` fallback on purpose: a variant the server does not know fails with
//! `invalid_input` instead of matching everything.
//!
//! For the same reason every request type refuses a field it does not know, at any depth
//! (RFC 0013, "Trace and span filters"); result types stay open to new fields.

mod event;

pub use event::{ObserveEvent, SpanStart, SpanUpdate};

use std::borrow::Cow;
use std::fmt;
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::error::{Error, Result};
use crate::id::{AgentId, RunId, ThreadId, ToolName};

mod eval;
pub mod sql;

use crate::trace::{SpanKind, TraceId, UnixNanos};
pub(crate) use eval::{AggregateInput, Buckets, aggregate_inputs};
pub use eval::{aggregate, check_write, summarize, trace_root};

/// Largest time or duration in a filter, in nanoseconds: SQL backends store them as
/// signed 64-bit integers (year 2262).
pub const MAX_NANOS: u64 = i64::MAX as u64;
/// Most kinds in [`SpanFilter::kinds`].
pub const MAX_KINDS: usize = 16;
/// Longest [`AttributeKey`] and [`FilterText`], in bytes.
pub const MAX_FILTER_TEXT_LEN: usize = 256;
/// Most attribute conditions in one [`SpanFilter`].
pub const MAX_ATTRIBUTE_FILTERS: usize = 20;
/// Most values in one [`FilterOp::In`].
pub const MAX_IN_VALUES: usize = 100;
/// Most dimensions in one [`AggregateQuery`].
pub const MAX_DIMENSIONS: usize = 3;
/// Most measures in one [`AggregateQuery`].
pub const MAX_MEASURES: usize = 10;
/// Most rows one [`AggregateQuery`] may produce (buckets times groups).
pub const MAX_AGGREGATE_ROWS: u64 = 10_000;
/// Longest time range of an [`AggregateQuery`]: 400 days, in nanoseconds.
pub const MAX_AGGREGATE_RANGE_NANOS: u64 = 400 * 24 * 3600 * 1_000_000_000;
/// Narrowest bucket of an [`AggregateQuery`]: one second, in milliseconds.
pub const MIN_BUCKET_MS: u64 = 1000;
/// Widest bucket of an [`AggregateQuery`]: 31 days, in milliseconds.
pub const MAX_BUCKET_MS: u64 = 31 * 24 * 3600 * 1000;
/// Groups an [`AggregateQuery`] returns when it sets no `limit`.
pub const DEFAULT_AGGREGATE_LIMIT: u32 = 100;
/// Most groups an [`AggregateQuery`] may ask for.
pub const MAX_AGGREGATE_LIMIT: u32 = 1000;

/// A span attribute key: 1 to 256 bytes of `[A-Za-z0-9_.-]`.
///
/// Keys are flat: `gen_ai.usage.input_tokens` is one key, not a path. SQL backends bind
/// the key as a parameter and never put it in the query text.
///
/// ```
/// use krusta_core::observe::AttributeKey;
///
/// let key = AttributeKey::try_from("gen_ai.request.model")?;
/// assert_eq!(key.as_str(), "gen_ai.request.model");
/// assert!(AttributeKey::try_from("").is_err());
/// assert!(AttributeKey::try_from("a'b").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct AttributeKey(String);

impl AttributeKey {
    /// The key as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for AttributeKey {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        let valid_char = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-');
        if value.is_empty() || value.len() > MAX_FILTER_TEXT_LEN {
            return Err(Error::invalid_input(format!(
                "an attribute key holds 1 to {MAX_FILTER_TEXT_LEN} bytes, got {}",
                value.len()
            )));
        }
        if !value.bytes().all(valid_char) {
            return Err(Error::invalid_input(format!(
                "an attribute key holds only letters, digits, '_', '.' and '-', got {value:?}"
            )));
        }
        Ok(Self(value))
    }
}

impl TryFrom<&str> for AttributeKey {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl From<AttributeKey> for String {
    fn from(value: AttributeKey) -> String {
        value.0
    }
}

impl fmt::Display for AttributeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl JsonSchema for AttributeKey {
    fn schema_name() -> Cow<'static, str> {
        "AttributeKey".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[A-Za-z0-9_.-]{1,256}$",
            "description": "A span attribute key (flat, not a path)."
        })
    }
}

/// A string in a filter: 1 to 256 bytes.
///
/// ```
/// use krusta_core::observe::FilterText;
///
/// assert_eq!(FilterText::try_from("timeout")?.as_str(), "timeout");
/// assert!(FilterText::try_from("").is_err());
/// assert!(FilterText::try_from("x".repeat(257)).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FilterText(String);

impl FilterText {
    /// The text as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for FilterText {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        if value.is_empty() || value.len() > MAX_FILTER_TEXT_LEN {
            return Err(Error::invalid_input(format!(
                "a filter text holds 1 to {MAX_FILTER_TEXT_LEN} bytes, got {}",
                value.len()
            )));
        }
        Ok(Self(value))
    }
}

impl TryFrom<&str> for FilterText {
    type Error = Error;
    fn try_from(value: &str) -> Result<Self> {
        Self::try_from(value.to_owned())
    }
}

impl From<FilterText> for String {
    fn from(value: FilterText) -> String {
        value.0
    }
}

impl JsonSchema for FilterText {
    fn schema_name() -> Cow<'static, str> {
        "FilterText".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": 256,
            "description": "A string in a filter, 1 to 256 bytes (maxLength counts characters; the server counts UTF-8 bytes)."
        })
    }
}

/// A span duration in nanoseconds, a decimal string on the wire like [`UnixNanos`] (a
/// `u64` does not fit a JSON number in JavaScript). A separate type, so a duration is
/// never passed where a point in time is expected.
///
/// ```
/// use krusta_core::observe::DurationNanos;
///
/// let d = DurationNanos(1_500_000_000);
/// assert_eq!(serde_json::to_string(&d)?, r#""1500000000""#);
/// assert_eq!(serde_json::from_str::<DurationNanos>(r#""1500000000""#)?, d);
/// assert!(serde_json::from_str::<DurationNanos>("1500000000").is_err());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct DurationNanos(pub u64);

impl From<DurationNanos> for String {
    fn from(value: DurationNanos) -> String {
        value.0.to_string()
    }
}

impl TryFrom<String> for DurationNanos {
    type Error = Error;
    fn try_from(value: String) -> Result<Self> {
        let parsed = (!value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
            .then(|| value.parse::<u64>().ok())
            .flatten()
            .filter(|nanos| *nanos <= MAX_NANOS);
        parsed.map(Self).ok_or_else(|| {
            Error::invalid_input(format!(
                "a duration is a decimal string of nanoseconds up to {MAX_NANOS}, got {value:?}"
            ))
        })
    }
}

impl fmt::Display for DurationNanos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl JsonSchema for DurationNanos {
    fn schema_name() -> Cow<'static, str> {
        "DurationNanos".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^[0-9]{1,20}$",
            "description": "A duration in nanoseconds, as a decimal string (a JSON number would lose precision)."
        })
    }
}

/// A half-open time range `[start, end)` on span start times. Either end may be open,
/// except in an [`AggregateQuery`], which needs both.
///
/// ```
/// use krusta_core::observe::TimeRange;
/// use krusta_core::trace::UnixNanos;
///
/// let range = TimeRange::new(Some(UnixNanos(10)), Some(UnixNanos(20)))?;
/// assert!(range.contains(UnixNanos(10)));
/// assert!(!range.contains(UnixNanos(20)));
/// assert!(TimeRange::new(Some(UnixNanos(20)), Some(UnixNanos(10))).is_err());
/// assert!(TimeRange::all().contains(UnixNanos(0)));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "TimeRangeWire", into = "TimeRangeWire")]
pub struct TimeRange {
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
}

/// Wire form of [`TimeRange`].
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "TimeRange")]
struct TimeRangeWire {
    /// Inclusive start, nanoseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start_unix_nano: Option<UnixNanos>,
    /// Exclusive end, nanoseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    end_unix_nano: Option<UnixNanos>,
}

impl TimeRange {
    /// A range; `start` must be before `end` when both are set, and neither may be above
    /// [`MAX_NANOS`].
    ///
    /// # Errors
    ///
    /// `invalid_input` when `start >= end` or an end is above [`MAX_NANOS`].
    pub fn new(start: Option<UnixNanos>, end: Option<UnixNanos>) -> Result<Self> {
        if let Some(t) = [start, end].into_iter().flatten().find(|t| t.0 > MAX_NANOS) {
            return Err(Error::invalid_input(format!(
                "a time in a filter is at most {MAX_NANOS} nanoseconds, got {t}"
            )));
        }
        if let (Some(start), Some(end)) = (start, end)
            && start >= end
        {
            return Err(Error::invalid_input(format!(
                "a time range must start before it ends, got {start} to {end}"
            )));
        }
        Ok(Self { start, end })
    }

    /// The range with both ends open.
    #[must_use]
    pub const fn all() -> Self {
        Self {
            start: None,
            end: None,
        }
    }

    /// Inclusive start.
    #[must_use]
    pub const fn start(&self) -> Option<UnixNanos> {
        self.start
    }

    /// Exclusive end.
    #[must_use]
    pub const fn end(&self) -> Option<UnixNanos> {
        self.end
    }

    /// Whether both ends are open.
    #[must_use]
    pub const fn is_all(&self) -> bool {
        self.start.is_none() && self.end.is_none()
    }

    /// Whether `t` is in the range.
    #[must_use]
    pub fn contains(&self, t: UnixNanos) -> bool {
        self.start.is_none_or(|s| t >= s) && self.end.is_none_or(|e| t < e)
    }
}

impl TryFrom<TimeRangeWire> for TimeRange {
    type Error = Error;
    fn try_from(wire: TimeRangeWire) -> Result<Self> {
        Self::new(wire.start_unix_nano, wire.end_unix_nano)
    }
}

impl From<TimeRange> for TimeRangeWire {
    fn from(range: TimeRange) -> Self {
        Self {
            start_unix_nano: range.start,
            end_unix_nano: range.end,
        }
    }
}

/// A list with a minimum and maximum length, checked on construction.
///
/// ```
/// use krusta_core::observe::BoundedVec;
///
/// let two: BoundedVec<u8, 1, 2> = vec![1, 2].try_into()?;
/// assert_eq!(two.as_slice(), &[1, 2]);
/// assert!(BoundedVec::<u8, 1, 2>::try_from(vec![]).is_err());
/// assert!(BoundedVec::<u8, 1, 2>::try_from(vec![1, 2, 3]).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "Vec<T>", into = "Vec<T>")]
#[serde(bound(
    serialize = "T: Serialize + Clone",
    deserialize = "T: Deserialize<'de>"
))]
pub struct BoundedVec<T, const MIN: usize, const MAX: usize>(Vec<T>);

impl<T, const MIN: usize, const MAX: usize> BoundedVec<T, MIN, MAX> {
    /// Wraps `items` that the caller already checked against `MIN` and `MAX`.
    pub(crate) fn from_vec(items: Vec<T>) -> Self {
        debug_assert!((MIN..=MAX).contains(&items.len()));
        Self(items)
    }

    /// The items.
    #[must_use]
    pub fn as_slice(&self) -> &[T] {
        &self.0
    }

    /// The items, by value.
    #[must_use]
    pub fn into_vec(self) -> Vec<T> {
        self.0
    }

    /// Number of items.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether there are no items (only possible when `MIN` is 0).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates over the items.
    pub fn iter(&self) -> std::slice::Iter<'_, T> {
        self.0.iter()
    }
}

impl<T, const MAX: usize> Default for BoundedVec<T, 0, MAX> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<T, const MIN: usize, const MAX: usize> TryFrom<Vec<T>> for BoundedVec<T, MIN, MAX> {
    type Error = Error;
    fn try_from(items: Vec<T>) -> Result<Self> {
        if items.len() < MIN || items.len() > MAX {
            return Err(Error::invalid_input(format!(
                "expected {MIN} to {MAX} items, got {}",
                items.len()
            )));
        }
        Ok(Self(items))
    }
}

impl<T, const MIN: usize, const MAX: usize> From<BoundedVec<T, MIN, MAX>> for Vec<T> {
    fn from(value: BoundedVec<T, MIN, MAX>) -> Self {
        value.0
    }
}

impl<'a, T, const MIN: usize, const MAX: usize> IntoIterator for &'a BoundedVec<T, MIN, MAX> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<T: JsonSchema, const MIN: usize, const MAX: usize> JsonSchema for BoundedVec<T, MIN, MAX> {
    fn inline_schema() -> bool {
        true
    }

    fn schema_name() -> Cow<'static, str> {
        format!("BoundedVec_{}_{MIN}_{MAX}", T::schema_name()).into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let items = generator.subschema_for::<T>();
        schemars::json_schema!({
            "type": "array",
            "items": items,
            "minItems": MIN,
            "maxItems": MAX,
        })
    }
}

/// A JSON scalar an attribute filter compares with. Numbers compare as `f64` in every
/// backend, so `1` equals `1.0`; comparisons are type-strict otherwise (`"1"` is not `1`).
///
/// ```
/// use krusta_core::observe::ScalarValue;
///
/// let v: ScalarValue = serde_json::from_str(r#""ok""#)?;
/// assert!(matches!(v, ScalarValue::String(_)));
/// assert!(matches!(serde_json::from_str::<ScalarValue>("1.5")?, ScalarValue::Number(_)));
/// assert!(serde_json::from_str::<ScalarValue>("[1]").is_err());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum ScalarValue {
    /// A boolean.
    Bool(bool),
    /// A number.
    Number(serde_json::Number),
    /// A string of 1 to 256 bytes.
    String(FilterText),
}

/// A value in an aggregation result: a JSON scalar of any length, or `null` when the
/// span had no value for the dimension.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum GroupValue {
    /// A boolean.
    Bool(bool),
    /// A number.
    Number(serde_json::Number),
    /// A string.
    String(String),
}

impl GroupValue {
    /// The group of a number (RFC 0013): numbers that are equal as `f64` are one group,
    /// written as an integer when the value is integral and below 9e15 in magnitude (so
    /// `1.0` is written `1`), and as the `f64` otherwise. `None` for NaN and infinities,
    /// which JSON cannot hold. Every backend writes number groups with this function, so
    /// their answers agree.
    ///
    /// ```
    /// use krusta_core::observe::GroupValue;
    ///
    /// assert_eq!(GroupValue::number(1.0), Some(GroupValue::Number(1.into())));
    /// assert_eq!(GroupValue::number(-0.0), GroupValue::number(0.0));
    /// let large = GroupValue::number(9_007_199_254_740_993_u64 as f64);
    /// assert_eq!(large, GroupValue::number(9_007_199_254_740_992.0));
    /// assert_eq!(GroupValue::number(f64::NAN), None);
    /// ```
    #[must_use]
    pub fn number(value: f64) -> Option<Self> {
        if value.fract() == 0.0 && value.abs() < 9.0e15 {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "integral and below 2^53, so exact"
            )]
            let integer = value as i64;
            return Some(Self::Number(integer.into()));
        }
        serde_json::Number::from_f64(value).map(Self::Number)
    }
}

/// A condition on an attribute value. Tagged with `type`.
///
/// ```
/// use krusta_core::observe::FilterOp;
///
/// let op: FilterOp = serde_json::from_str(r#"{"type":"gte","value":2}"#)?;
/// assert_eq!(op, FilterOp::Gte { value: 2.0 });
/// assert!(serde_json::from_str::<FilterOp>(r#"{"type":"in","values":[]}"#).is_err());
/// assert!(serde_json::from_str::<FilterOp>(r#"{"type":"regex"}"#).is_err());
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum FilterOp {
    /// The attribute is present.
    Exists,
    /// The attribute is absent.
    Missing,
    /// Equal to the value.
    Eq {
        /// The value.
        value: ScalarValue,
    },
    /// Present and not equal to the value.
    Ne {
        /// The value.
        value: ScalarValue,
    },
    /// Equal to one of 1 to 100 values.
    In {
        /// The values.
        values: BoundedVec<ScalarValue, 1, MAX_IN_VALUES>,
    },
    /// A number greater than the value. Spans whose attribute is not a number never match.
    /// The value must be finite (JSON cannot carry anything else); stores answer
    /// `invalid_input` for NaN or an infinity built in Rust.
    Gt {
        /// The value.
        value: f64,
    },
    /// A number greater than or equal to the value.
    Gte {
        /// The value.
        value: f64,
    },
    /// A number less than the value.
    Lt {
        /// The value.
        value: f64,
    },
    /// A number less than or equal to the value.
    Lte {
        /// The value.
        value: f64,
    },
    /// A string that contains the text (case-sensitive; `%` and `_` are plain characters).
    Contains {
        /// The text.
        text: FilterText,
    },
}

/// A condition on one span attribute.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttributeFilter {
    /// The attribute.
    pub key: AttributeKey,
    /// The condition.
    pub op: FilterOp,
}

/// Status of a span, as a filter value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StatusFilter {
    /// Status `unset`.
    Unset,
    /// Status `ok`.
    Ok,
    /// Status `error`.
    Error,
}

/// Conditions on spans. Every set field must hold. The default matches every span.
///
/// ```
/// use krusta_core::observe::SpanFilter;
/// use krusta_core::trace::SpanKind;
///
/// let filter: SpanFilter = serde_json::from_str(r#"{"kinds":["model"],"status":"error"}"#)?;
/// assert_eq!(filter.kinds, vec![SpanKind::Model]);
/// // Unknown kinds are refused, not read as `custom`.
/// assert!(serde_json::from_str::<SpanFilter>(r#"{"kinds":["teleport"]}"#).is_err());
/// // So are unknown fields: a misspelled condition must not match every span.
/// assert!(serde_json::from_str::<SpanFilter>(r#"{"agant_id":"support"}"#).is_err());
/// assert_eq!(serde_json::to_string(&SpanFilter::default())?, "{}");
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpanFilter {
    /// Start time of the span.
    #[serde(default, skip_serializing_if = "TimeRange::is_all")]
    pub time: TimeRange,
    /// Any of up to 16 kinds; empty means any kind. Names the server does not know are
    /// refused (`custom` is a known name).
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "known_kinds"
    )]
    #[schemars(with = "BoundedVec<SpanKind, 0, MAX_KINDS>")]
    pub kinds: Vec<SpanKind>,
    /// Status of the span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StatusFilter>,
    /// Exact span name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<FilterText>,
    /// Trace of the span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// `gen_ai.agent.name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    /// `gen_ai.request.model`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<FilterText>,
    /// `gen_ai.provider.name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<FilterText>,
    /// `gen_ai.tool.name`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<ToolName>,
    /// `krusta.run.id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// `gen_ai.conversation.id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Minimum duration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_duration_nano: Option<DurationNanos>,
    /// Up to 20 attribute conditions.
    #[serde(default, skip_serializing_if = "BoundedVec::is_empty")]
    pub attributes: BoundedVec<AttributeFilter, 0, MAX_ATTRIBUTE_FILTERS>,
}

/// Reads span kinds, refusing names the server does not know instead of reading them as
/// [`SpanKind::Custom`].
fn known_kinds<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<SpanKind>, D::Error> {
    let names = Vec::<String>::deserialize(deserializer)?;
    if names.len() > MAX_KINDS {
        return Err(serde::de::Error::custom(format!(
            "a filter names at most {MAX_KINDS} span kinds"
        )));
    }
    // Read through serde so kinds added to `SpanKind` are known here without a list to
    // keep in sync; a name that came back as another kind (the `custom` fallback) is unknown.
    names
        .iter()
        .map(|name| {
            let kind: SpanKind = serde_json::from_value(serde_json::Value::String(name.clone()))
                .map_err(serde::de::Error::custom)?;
            if kind.as_str() == name {
                Ok(kind)
            } else {
                Err(serde::de::Error::custom(format!(
                    "unknown span kind {name:?}"
                )))
            }
        })
        .collect()
}

/// Conditions on traces: the root span must match `root` and, when set, some span of the
/// trace must match `has_span`.
///
/// `root.run_id` matches the root span's own run; use `has_span` for "any span of run X".
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TraceFilter {
    /// Conditions on the root span.
    #[serde(default)]
    pub root: SpanFilter,
    /// A condition some span of the trace must meet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_span: Option<SpanFilter>,
}

/// A percentile from 1 to 99.
///
/// ```
/// use krusta_core::observe::Percentile;
///
/// assert_eq!(Percentile::try_from(95)?.get(), 95);
/// assert!(Percentile::try_from(0).is_err());
/// assert!(Percentile::try_from(100).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "u8", into = "u8")]
pub struct Percentile(u8);

impl Percentile {
    /// The percentile.
    #[must_use]
    pub const fn get(self) -> u8 {
        self.0
    }
}

impl TryFrom<u8> for Percentile {
    type Error = Error;
    fn try_from(value: u8) -> Result<Self> {
        if (1..=99).contains(&value) {
            Ok(Self(value))
        } else {
            Err(Error::invalid_input(format!(
                "a percentile is 1 to 99, got {value}"
            )))
        }
    }
}

impl From<Percentile> for u8 {
    fn from(value: Percentile) -> u8 {
        value.0
    }
}

impl JsonSchema for Percentile {
    fn schema_name() -> Cow<'static, str> {
        "Percentile".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({ "type": "integer", "minimum": 1, "maximum": 99 })
    }
}

/// How the numbers of a group are combined. Tagged with `type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum NumericAgg {
    /// Sum.
    Sum,
    /// Arithmetic mean.
    Avg,
    /// Smallest value.
    Min,
    /// Largest value.
    Max,
    /// Nearest-rank percentile: the smallest value with at least `p`% of the values at or
    /// below it.
    Percentile {
        /// Which percentile.
        p: Percentile,
    },
}

/// A grouping key of an aggregation. Tagged with `type`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum Dimension {
    /// `gen_ai.agent.name`.
    Agent,
    /// `gen_ai.request.model`.
    Model,
    /// `gen_ai.provider.name`.
    Provider,
    /// `gen_ai.tool.name`.
    Tool,
    /// Span kind.
    Kind,
    /// Span status.
    Status,
    /// Span name.
    Name,
    /// Any attribute; values that are not scalars group as `null`.
    Attribute {
        /// The attribute.
        key: AttributeKey,
    },
}

/// A number computed over the spans of a group. Tagged with `type`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    deny_unknown_fields,
    remote = "Self"
)]
#[non_exhaustive]
pub enum Measure {
    /// Spans in the group.
    Count,
    /// Spans with status `error`.
    ErrorCount,
    /// Span duration in nanoseconds.
    Duration {
        /// How to combine.
        agg: NumericAgg,
    },
    /// `gen_ai.usage.input_tokens` over `model` spans only (agent spans repeat their
    /// run's total).
    InputTokens {
        /// How to combine.
        agg: NumericAgg,
    },
    /// `gen_ai.usage.output_tokens` over `model` spans only.
    OutputTokens {
        /// How to combine.
        agg: NumericAgg,
    },
    /// A numeric attribute; spans without a number there are left out of this measure.
    Attribute {
        /// The attribute.
        key: AttributeKey,
        /// How to combine.
        agg: NumericAgg,
    },
}

impl Measure {
    /// How the measure combines its numbers: [`NumericAgg::Sum`] for the counts, the
    /// chosen `agg` otherwise.
    ///
    /// ```
    /// use krusta_core::observe::{Measure, NumericAgg};
    ///
    /// assert_eq!(Measure::ErrorCount.agg(), NumericAgg::Sum);
    /// assert_eq!(Measure::Duration { agg: NumericAgg::Max }.agg(), NumericAgg::Max);
    /// ```
    #[must_use]
    pub const fn agg(&self) -> NumericAgg {
        match self {
            Self::Count | Self::ErrorCount => NumericAgg::Sum,
            Self::Duration { agg }
            | Self::InputTokens { agg }
            | Self::OutputTokens { agg }
            | Self::Attribute { agg, .. } => *agg,
        }
    }
}

/// An aggregation: spans matching `filter` in `time`, grouped by `group_by`, measured by
/// `measures`, optionally split into time buckets aligned at multiples of `bucket_ms`
/// since the Unix epoch.
///
/// Built with [`AggregateQuery::new`] and its setters, or read from JSON; both check the
/// limits of RFC 0013.
///
/// ```
/// use krusta_core::observe::{AggregateQuery, Dimension, Measure, TimeRange};
/// use krusta_core::trace::UnixNanos;
///
/// let day = 86_400_000_000_000;
/// let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(day)))?;
/// let query = AggregateQuery::new(time, vec![Measure::Count, Measure::ErrorCount])?
///     .with_group_by(vec![Dimension::Agent])?
///     .with_bucket_ms(Some(3_600_000))?;
/// assert_eq!(query.limit(), 100);
///
/// // An open range would scan the whole store.
/// assert!(AggregateQuery::new(TimeRange::all(), vec![Measure::Count]).is_err());
/// // 24 hourly buckets times 1000 groups is more than 10 000 rows.
/// assert!(query.with_limit(Some(1000)).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "AggregateQueryWire", into = "AggregateQueryWire")]
pub struct AggregateQuery {
    time: TimeRange,
    filter: SpanFilter,
    group_by: Vec<Dimension>,
    measures: Vec<Measure>,
    bucket_ms: Option<u64>,
    limit: u32,
}

/// Wire form of [`AggregateQuery`].
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(rename = "AggregateQuery")]
struct AggregateQueryWire {
    /// Required on both ends; at most 400 days long.
    time: TimeRange,
    /// Which spans; its `time` must be empty.
    #[serde(default)]
    filter: SpanFilter,
    /// 0 to 3 dimensions.
    #[serde(default, skip_serializing_if = "BoundedVec::is_empty")]
    group_by: BoundedVec<Dimension, 0, MAX_DIMENSIONS>,
    /// 1 to 10 measures.
    measures: BoundedVec<Measure, 1, MAX_MEASURES>,
    /// Bucket width in milliseconds (1 second to 31 days). Absent: one bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1000, max = 2_678_400_000_u64))]
    bucket_ms: Option<u64>,
    /// Groups returned at most, by the first measure descending (1 to 1000, default 100).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 1000))]
    limit: Option<u32>,
}

impl AggregateQuery {
    /// An aggregation over `time` (both ends set, at most 400 days) with 1 to 10
    /// `measures`, every span, no grouping, one bucket and the default limit.
    ///
    /// # Errors
    ///
    /// `invalid_input` when a limit of RFC 0013 is broken.
    pub fn new(time: TimeRange, measures: Vec<Measure>) -> Result<Self> {
        Self::check(Self {
            time,
            filter: SpanFilter::default(),
            group_by: Vec::new(),
            measures,
            bucket_ms: None,
            limit: DEFAULT_AGGREGATE_LIMIT,
        })
    }

    /// Restricts the spans. `filter.time` must be empty: `time` is the only range.
    ///
    /// # Errors
    ///
    /// `invalid_input` when `filter.time` is set.
    pub fn with_filter(self, filter: SpanFilter) -> Result<Self> {
        Self::check(Self { filter, ..self })
    }

    /// Groups by 0 to 3 dimensions.
    ///
    /// # Errors
    ///
    /// `invalid_input` for more than 3.
    pub fn with_group_by(self, group_by: Vec<Dimension>) -> Result<Self> {
        Self::check(Self { group_by, ..self })
    }

    /// Splits into buckets of `bucket_ms` milliseconds, or one bucket for `None`.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside 1 second to 31 days, or above 10 000 rows.
    pub fn with_bucket_ms(self, bucket_ms: Option<u64>) -> Result<Self> {
        Self::check(Self { bucket_ms, ..self })
    }

    /// Returns at most `limit` groups (1 to 1000), or 100 for `None`.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside 1 to 1000, or above 10 000 rows.
    pub fn with_limit(self, limit: Option<u32>) -> Result<Self> {
        Self::check(Self {
            limit: limit.unwrap_or(DEFAULT_AGGREGATE_LIMIT),
            ..self
        })
    }

    /// The time range, both ends set.
    #[must_use]
    pub const fn time(&self) -> &TimeRange {
        &self.time
    }

    /// Which spans.
    #[must_use]
    pub const fn filter(&self) -> &SpanFilter {
        &self.filter
    }

    /// The dimensions, in order.
    #[must_use]
    pub fn group_by(&self) -> &[Dimension] {
        &self.group_by
    }

    /// The measures, in order.
    #[must_use]
    pub fn measures(&self) -> &[Measure] {
        &self.measures
    }

    /// The bucket width in milliseconds, if any.
    #[must_use]
    pub const fn bucket_ms(&self) -> Option<u64> {
        self.bucket_ms
    }

    /// The most groups returned.
    #[must_use]
    pub const fn limit(&self) -> u32 {
        self.limit
    }

    /// Checks every limit; the one place they are enforced.
    fn check(query: Self) -> Result<Self> {
        let (Some(start), Some(end)) = (query.time.start(), query.time.end()) else {
            return Err(Error::invalid_input(
                "an aggregation needs both ends of its time range",
            ));
        };
        let span = end.0 - start.0;
        if span > MAX_AGGREGATE_RANGE_NANOS {
            return Err(Error::invalid_input(
                "an aggregation covers at most 400 days",
            ));
        }
        if !query.filter.time.is_all() {
            return Err(Error::invalid_input(
                "set the aggregation's time range in `time`, not in `filter.time`",
            ));
        }
        if query.group_by.len() > MAX_DIMENSIONS {
            return Err(Error::invalid_input(format!(
                "an aggregation groups by at most {MAX_DIMENSIONS} dimensions"
            )));
        }
        if query.measures.is_empty() || query.measures.len() > MAX_MEASURES {
            return Err(Error::invalid_input(format!(
                "an aggregation has 1 to {MAX_MEASURES} measures"
            )));
        }
        if !(1..=MAX_AGGREGATE_LIMIT).contains(&query.limit) {
            return Err(Error::invalid_input(format!(
                "an aggregation limit is 1 to {MAX_AGGREGATE_LIMIT}"
            )));
        }
        let buckets = match query.bucket_ms {
            None => 1,
            Some(ms) if (MIN_BUCKET_MS..=MAX_BUCKET_MS).contains(&ms) => {
                bucket_count(start.0, end.0, ms * 1_000_000)
            }
            Some(_) => {
                return Err(Error::invalid_input("a bucket is 1 second to 31 days wide"));
            }
        };
        let groups = if query.group_by.is_empty() {
            1
        } else {
            u64::from(query.limit)
        };
        if buckets.saturating_mul(groups) > MAX_AGGREGATE_ROWS {
            return Err(Error::invalid_input(format!(
                "an aggregation returns at most {MAX_AGGREGATE_ROWS} rows; this one could return {buckets} buckets times {groups} groups"
            )));
        }
        Ok(query)
    }
}

/// Buckets aligned at multiples of `width` (nanoseconds) that `[start, end)` touches.
fn bucket_count(start: u64, end: u64, width: u64) -> u64 {
    let first = start / width;
    let last = (end - 1) / width;
    last - first + 1
}

impl TryFrom<AggregateQueryWire> for AggregateQuery {
    type Error = Error;
    fn try_from(wire: AggregateQueryWire) -> Result<Self> {
        Self::check(Self {
            time: wire.time,
            filter: wire.filter,
            group_by: wire.group_by.into_vec(),
            measures: wire.measures.into_vec(),
            bucket_ms: wire.bucket_ms,
            limit: wire.limit.unwrap_or(DEFAULT_AGGREGATE_LIMIT),
        })
    }
}

impl From<AggregateQuery> for AggregateQueryWire {
    fn from(query: AggregateQuery) -> Self {
        Self {
            time: query.time,
            filter: query.filter,
            group_by: BoundedVec(query.group_by),
            measures: BoundedVec(query.measures),
            bucket_ms: query.bucket_ms,
            limit: Some(query.limit),
        }
    }
}

/// The answer to an [`AggregateQuery`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AggregateResult {
    /// One row per group and bucket, by bucket start, then by the first measure
    /// descending.
    pub rows: Vec<AggregateRow>,
    /// Whether groups beyond `limit` were left out.
    #[serde(default)]
    pub truncated: bool,
}

/// Items per page when a query body names no `limit`.
pub const DEFAULT_QUERY_LIMIT: u32 = 50;

const fn default_query_limit() -> u32 {
    DEFAULT_QUERY_LIMIT
}

/// The body of `POST /v1/traces/query` (RFC 0013, "HTTP routes"): the traces whose root
/// matches `filter`, a page at a time. `limit` is 1 to
/// [`MAX_PAGE_SIZE`](crate::page::MAX_PAGE_SIZE), [`DEFAULT_QUERY_LIMIT`] when absent;
/// the server answers `invalid_input` outside that range.
///
/// ```
/// use krusta_core::observe::{StatusFilter, TraceQueryRequest};
///
/// let body: TraceQueryRequest =
///     serde_json::from_str(r#"{"filter":{"root":{"status":"error"}},"limit":10}"#)?;
/// assert_eq!(body.filter.root.status, Some(StatusFilter::Error));
/// assert_eq!(body.cursor, None);
/// assert_eq!(serde_json::from_str::<TraceQueryRequest>("{}")?.limit, 50);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TraceQueryRequest {
    /// Conditions on the traces; empty matches every trace.
    #[serde(default)]
    pub filter: TraceFilter,
    /// Items per page.
    #[serde(default = "default_query_limit")]
    #[schemars(range(min = 1, max = crate::page::MAX_PAGE_SIZE))]
    pub limit: u32,
    /// `next_cursor` of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl Default for TraceQueryRequest {
    fn default() -> Self {
        Self {
            filter: TraceFilter::default(),
            limit: DEFAULT_QUERY_LIMIT,
            cursor: None,
        }
    }
}

/// The body of `POST /v1/spans/query` (RFC 0013, "HTTP routes"): the spans that match
/// `filter`, across traces, a page at a time. `limit` is as in [`TraceQueryRequest`].
///
/// ```
/// use krusta_core::observe::SpanQueryRequest;
/// use krusta_core::trace::SpanKind;
///
/// let body: SpanQueryRequest = serde_json::from_str(r#"{"filter":{"kinds":["tool"]}}"#)?;
/// assert_eq!(body.filter.kinds, vec![SpanKind::Tool]);
/// assert_eq!(body.limit, 50);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SpanQueryRequest {
    /// Conditions on the spans; empty matches every span.
    #[serde(default)]
    pub filter: SpanFilter,
    /// Items per page.
    #[serde(default = "default_query_limit")]
    #[schemars(range(min = 1, max = crate::page::MAX_PAGE_SIZE))]
    pub limit: u32,
    /// `next_cursor` of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl Default for SpanQueryRequest {
    fn default() -> Self {
        Self {
            filter: SpanFilter::default(),
            limit: DEFAULT_QUERY_LIMIT,
            cursor: None,
        }
    }
}

/// One group in one bucket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AggregateRow {
    /// Bucket start in milliseconds since the Unix epoch; absent without buckets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_start_ms: Option<i64>,
    /// One value per dimension, in order; `null` when the span had no value.
    pub group: Vec<Option<GroupValue>>,
    /// One value per measure, in order; `null` when no span had a value.
    pub values: Vec<Option<f64>>,
}

/// How long traces are kept. A configuration value, not a wire type.
///
/// ```
/// use std::time::Duration;
/// use krusta_core::observe::RetentionPolicy;
///
/// let week = RetentionPolicy::new(Duration::from_secs(7 * 86_400))?;
/// assert_eq!(week.max_age(), Duration::from_secs(7 * 86_400));
/// assert!(RetentionPolicy::new(Duration::ZERO).is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RetentionPolicy {
    max_age: Duration,
}

impl RetentionPolicy {
    /// Keeps traces for `max_age`.
    ///
    /// # Errors
    ///
    /// `invalid_input` for zero.
    pub fn new(max_age: Duration) -> Result<Self> {
        if max_age.is_zero() {
            return Err(Error::invalid_input("a retention period must not be zero"));
        }
        Ok(Self { max_age })
    }

    /// How long traces are kept.
    #[must_use]
    pub const fn max_age(&self) -> Duration {
        self.max_age
    }
}

/// Implements `Serialize` and `Deserialize` for a request enum tagged with `type` whose
/// derives are generated with `#[serde(remote = "Self")]`, reading it with [`read_closed`].
macro_rules! closed_tagged_enum {
    ($($name:ident),+) => {$(
        impl ::serde::Serialize for $name {
            fn serialize<S: ::serde::Serializer>(
                &self,
                serializer: S,
            ) -> ::core::result::Result<S::Ok, S::Error> {
                Self::serialize(self, serializer)
            }
        }

        impl<'de> ::serde::Deserialize<'de> for $name {
            fn deserialize<D: ::serde::Deserializer<'de>>(
                deserializer: D,
            ) -> ::core::result::Result<Self, D::Error> {
                $crate::observe::read_closed(deserializer, Self::deserialize)
            }
        }
    )+};
}

closed_tagged_enum!(FilterOp, NumericAgg, Dimension, Measure);
pub(crate) use closed_tagged_enum;

/// Reads a request enum tagged with `type`, refusing a key beside the tag of a unit
/// variant (`{"type": "exists", "value": 1}`). `deny_unknown_fields` refuses unknown keys
/// of the variants that have fields, but serde reads a unit variant of an internally
/// tagged enum without looking at the other keys, so the value is written back and a key
/// it does not hold is refused.
pub(crate) fn read_closed<'de, D, T>(
    deserializer: D,
    read: fn(serde_json::Value) -> Result<T, serde_json::Error>,
) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Serialize,
{
    use serde::de::Error as _;

    let given = serde_json::Value::deserialize(deserializer)?;
    let keys: Vec<String> = match &given {
        serde_json::Value::Object(map) => map.keys().cloned().collect(),
        _ => Vec::new(),
    };
    let value = read(given).map_err(D::Error::custom)?;
    if let Ok(serde_json::Value::Object(kept)) = serde_json::to_value(&value)
        && let Some(key) = keys.iter().find(|key| !kept.contains_key(key.as_str()))
    {
        return Err(D::Error::unknown_field(key, &["type"]));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn day_range() -> TimeRange {
        TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(86_400_000_000_000))).unwrap()
    }

    /// The error of reading `body` as `T`, which must fail.
    fn refusal<T: serde::de::DeserializeOwned + fmt::Debug>(body: serde_json::Value) -> String {
        serde_json::from_value::<T>(body).unwrap_err().to_string()
    }

    #[test]
    fn query_types_refuse_unknown_fields_at_every_level() {
        let time = json!({"start_unix_nano": "0", "end_unix_nano": "86400000000000"});
        // A misspelled condition is refused, naming the field, instead of matching
        // everything (#791).
        let cases = [
            refusal::<TraceQueryRequest>(json!({"filter": {"root": {"agant_id": "x"}}})),
            refusal::<TraceQueryRequest>(json!({"filter": {"roots": {}}})),
            refusal::<TraceQueryRequest>(json!({"limit": 5, "page": 2})),
            refusal::<TraceQueryRequest>(json!({"filter": {"has_span": {"stauts": "error"}}})),
            refusal::<SpanQueryRequest>(json!({"filter": {"time": {"start": "1"}}})),
            refusal::<SpanQueryRequest>(
                json!({"filter": {"attributes": [{"key": "a", "op": {"type": "exists"}, "not": true}]}}),
            ),
            refusal::<SpanQueryRequest>(
                json!({"filter": {"attributes": [{"key": "a", "op": {"type": "eq", "value": 1, "negate": true}}]}}),
            ),
            refusal::<SpanQueryRequest>(
                json!({"filter": {"attributes": [{"key": "a", "op": {"type": "exists", "value": 1}}]}}),
            ),
            refusal::<AggregateQuery>(
                json!({"time": time, "measures": [{"type": "count"}], "groupby": []}),
            ),
            refusal::<AggregateQuery>(
                json!({"time": time, "measures": [{"type": "count", "agg": {"type": "sum"}}]}),
            ),
            refusal::<AggregateQuery>(
                json!({"time": time, "measures": [{"type": "duration", "agg": {"type": "max", "p": 95}}]}),
            ),
            refusal::<AggregateQuery>(
                json!({"time": time, "measures": [{"type": "count"}], "group_by": [{"type": "agent", "key": "a"}]}),
            ),
            refusal::<AggregateQuery>(
                json!({"time": time, "measures": [{"type": "count"}], "filter": {"agant_id": "x"}}),
            ),
        ];
        for message in cases {
            assert!(message.contains("unknown field"), "{message}");
        }
        assert!(
            refusal::<TraceQueryRequest>(json!({"filter": {"root": {"agant_id": "x"}}}))
                .contains("`agant_id`")
        );
    }

    #[test]
    fn query_types_still_read_every_known_field() {
        let body = json!({
            "filter": {
                "root": {
                    "time": {"start_unix_nano": "1", "end_unix_nano": "2"},
                    "kinds": ["agent"], "status": "ok", "name": "n", "agent_id": "support",
                    "model": "m", "provider": "p", "tool": "t", "run_id": "r",
                    "thread_id": "th", "min_duration_nano": "5",
                    "attributes": [{"key": "a", "op": {"type": "exists"}}]
                },
                "has_span": {"status": "error"}
            },
            "limit": 10,
            "cursor": "c"
        });
        let request: TraceQueryRequest = serde_json::from_value(body.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap(), body);
        let query = json!({
            "time": {"start_unix_nano": "0", "end_unix_nano": "86400000000000"},
            "filter": {"status": "error"},
            "group_by": [{"type": "attribute", "key": "a"}],
            "measures": [{"type": "attribute", "key": "b", "agg": {"type": "percentile", "p": 95}}],
            "bucket_ms": 3_600_000,
            "limit": 10
        });
        let read: AggregateQuery = serde_json::from_value(query.clone()).unwrap();
        assert_eq!(serde_json::to_value(&read).unwrap(), query);
    }

    #[test]
    fn time_range_wire_round_trip() {
        let range = day_range();
        let value = serde_json::to_value(range).unwrap();
        assert_eq!(
            value,
            json!({"start_unix_nano": "0", "end_unix_nano": "86400000000000"})
        );
        assert_eq!(serde_json::from_value::<TimeRange>(value).unwrap(), range);
        assert!(
            serde_json::from_value::<TimeRange>(
                json!({"start_unix_nano": "5", "end_unix_nano": "5"})
            )
            .is_err()
        );
    }

    #[test]
    fn span_filter_limits() {
        let too_many: Vec<_> = (0..=MAX_ATTRIBUTE_FILTERS)
            .map(|i| json!({"key": format!("k{i}"), "op": {"type": "exists"}}))
            .collect();
        assert!(serde_json::from_value::<SpanFilter>(json!({"attributes": too_many})).is_err());
        assert!(serde_json::from_value::<SpanFilter>(json!({"name": ""})).is_err());
        assert!(serde_json::from_value::<SpanFilter>(json!({"kinds": ["custom"]})).is_ok());
        let kinds = vec!["model"; MAX_KINDS + 1];
        assert!(serde_json::from_value::<SpanFilter>(json!({"kinds": kinds})).is_err());
    }

    #[test]
    fn filter_values_are_capped_but_results_are_not() {
        let long = "x".repeat(MAX_FILTER_TEXT_LEN + 1);
        assert!(serde_json::from_value::<ScalarValue>(json!(long)).is_err());
        assert!(serde_json::from_value::<GroupValue>(json!(long)).is_ok());
    }

    #[test]
    fn aggregate_query_wire_checks_limits() {
        let ok = json!({
            "time": {"start_unix_nano": "0", "end_unix_nano": "86400000000000"},
            "measures": [{"type": "duration", "agg": {"type": "percentile", "p": 95}}],
            "group_by": [{"type": "attribute", "key": "gen_ai.request.model"}],
        });
        let query: AggregateQuery = serde_json::from_value(ok.clone()).unwrap();
        assert_eq!(query.limit(), DEFAULT_AGGREGATE_LIMIT);

        let mut bad = ok.clone();
        bad["filter"] = json!({"time": {"start_unix_nano": "1"}});
        assert!(serde_json::from_value::<AggregateQuery>(bad).is_err());

        let mut bad = ok.clone();
        bad["measures"] = json!([]);
        assert!(serde_json::from_value::<AggregateQuery>(bad).is_err());

        let mut bad = ok;
        bad["measures"] = json!([{"type": "duration", "agg": {"type": "percentile", "p": 100}}]);
        assert!(serde_json::from_value::<AggregateQuery>(bad).is_err());
    }

    #[test]
    fn times_above_i64_are_refused() {
        assert!(TimeRange::new(Some(UnixNanos(MAX_NANOS + 1)), None).is_err());
        assert!(TimeRange::new(None, Some(UnixNanos(MAX_NANOS))).is_ok());
        assert!(serde_json::from_value::<DurationNanos>(json!(MAX_NANOS.to_string())).is_ok());
        assert!(
            serde_json::from_value::<DurationNanos>(json!((MAX_NANOS + 1).to_string())).is_err()
        );
        assert!(serde_json::from_value::<DurationNanos>(json!("+1")).is_err());
    }

    #[test]
    fn buckets_align_to_the_epoch() {
        // [30m, 90m) with hourly buckets touches the buckets of hour 0 and hour 1.
        let hour = 3_600_000_000_000;
        assert_eq!(bucket_count(hour / 2, hour + hour / 2, hour), 2);
        assert_eq!(bucket_count(0, hour, hour), 1);
    }

    #[test]
    fn range_longer_than_400_days_is_refused() {
        let time = TimeRange::new(
            Some(UnixNanos(0)),
            Some(UnixNanos(MAX_AGGREGATE_RANGE_NANOS + 1)),
        )
        .unwrap();
        assert!(AggregateQuery::new(time, vec![Measure::Count]).is_err());
        assert!(AggregateQuery::new(day_range(), vec![Measure::Count]).is_ok());
    }
}
