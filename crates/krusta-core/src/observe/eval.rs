//! The meaning of filters, summaries and aggregations, in Rust (RFC 0013).
//!
//! `MemoryTraceStore` uses these functions directly; SQL backends compute the same things
//! in SQL, and `krusta_testkit::trace_store` compares them against these functions, so
//! every backend answers alike (rule 34).

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value};

use super::{
    AggregateQuery, AggregateResult, AggregateRow, AttributeFilter, Dimension, FilterOp,
    GroupValue, MAX_NANOS, Measure, NumericAgg, ScalarValue, SpanFilter, StatusFilter, TraceFilter,
};
use crate::api::{MAX_SUMMARY_RUN_IDS, TraceSummary};
use crate::connector::MAX_WRITE_SPANS;
use crate::error::{Error, Result};
use crate::id::{AgentId, RunId, TenantId, ThreadId};
use crate::trace::{SpanKind, SpanRecord, SpanStatus, attr};

/// Checks a `TraceStore::write_spans` call before anything is written: at most
/// [`MAX_WRITE_SPANS`] spans, times up to [`MAX_NANOS`], and every `krusta.tenant.id`
/// attribute equal to `tenant`.
///
/// # Errors
///
/// `invalid_input` for too many spans or a time out of range; `internal` for a span of
/// another tenant (or a tenant attribute that is not a string), as every tenant mismatch
/// on a write (RFC 0011).
///
/// ```
/// use krusta_core::id::TenantId;
/// use krusta_core::observe::check_write;
///
/// assert!(check_write(&TenantId::local(), &[]).is_ok());
/// ```
pub fn check_write(tenant: &TenantId, spans: &[SpanRecord]) -> Result<()> {
    if spans.len() > MAX_WRITE_SPANS {
        return Err(Error::invalid_input(format!(
            "a trace store write takes at most {MAX_WRITE_SPANS} spans, got {}",
            spans.len()
        )));
    }
    for span in spans {
        if span.start_time_unix_nano.0 > MAX_NANOS || span.end_time_unix_nano.0 > MAX_NANOS {
            return Err(Error::invalid_input(format!(
                "span {} has a time above {MAX_NANOS} nanoseconds",
                span.span_id
            )));
        }
        match span.attributes.get(attr::KRUSTA_TENANT_ID) {
            None => {}
            Some(Value::String(t)) if t == tenant.as_str() => {}
            Some(other) => {
                return Err(Error::internal(format!(
                    "span {} carries tenant {other} but was written under tenant {tenant}",
                    span.span_id
                )));
            }
        }
    }
    Ok(())
}

/// A string attribute.
fn attr_str<'a>(attributes: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    attributes.get(key).and_then(Value::as_str)
}

/// A number attribute, as `f64`.
fn attr_f64(attributes: &Map<String, Value>, key: &str) -> Option<f64> {
    attributes.get(key).and_then(Value::as_f64)
}

/// A non-negative integer attribute.
fn attr_u64(attributes: &Map<String, Value>, key: &str) -> u64 {
    attributes.get(key).and_then(Value::as_u64).unwrap_or(0)
}

fn duration_nanos(span: &SpanRecord) -> u64 {
    span.end_time_unix_nano
        .0
        .saturating_sub(span.start_time_unix_nano.0)
}

fn status_matches(filter: StatusFilter, status: &SpanStatus) -> bool {
    matches!(
        (filter, status),
        (StatusFilter::Unset, SpanStatus::Unset)
            | (StatusFilter::Ok, SpanStatus::Ok)
            | (StatusFilter::Error, SpanStatus::Error { .. })
    )
}

/// Type-strict equality; numbers compare as `f64`.
fn scalar_eq(value: &Value, scalar: &ScalarValue) -> bool {
    match (value, scalar) {
        (Value::Bool(a), ScalarValue::Bool(b)) => a == b,
        (Value::Number(a), ScalarValue::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::String(a), ScalarValue::String(b)) => a == b.as_str(),
        _ => false,
    }
}

fn number_matches(value: Option<&Value>, test: impl Fn(f64) -> bool) -> bool {
    value.and_then(Value::as_f64).is_some_and(test)
}

impl FilterOp {
    /// Whether the condition holds for an attribute value (`None` when absent).
    ///
    /// ```
    /// use krusta_core::observe::FilterOp;
    /// use serde_json::json;
    ///
    /// let op: FilterOp = serde_json::from_value(json!({"type": "eq", "value": 1}))?;
    /// assert!(op.matches(Some(&json!(1.0))));
    /// assert!(!op.matches(Some(&json!("1"))));
    /// assert!(!op.matches(None));
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    #[must_use]
    pub fn matches(&self, value: Option<&Value>) -> bool {
        let present = value.filter(|v| !v.is_null());
        match self {
            Self::Exists => present.is_some(),
            Self::Missing => present.is_none(),
            Self::Eq { value: scalar } => present.is_some_and(|v| scalar_eq(v, scalar)),
            Self::Ne { value: scalar } => present.is_some_and(|v| !scalar_eq(v, scalar)),
            Self::In { values } => {
                present.is_some_and(|v| values.iter().any(|scalar| scalar_eq(v, scalar)))
            }
            Self::Gt { value: x } => number_matches(present, |n| n > *x),
            Self::Gte { value: x } => number_matches(present, |n| n >= *x),
            Self::Lt { value: x } => number_matches(present, |n| n < *x),
            Self::Lte { value: x } => number_matches(present, |n| n <= *x),
            Self::Contains { text } => present
                .and_then(Value::as_str)
                .is_some_and(|s| s.contains(text.as_str())),
        }
    }

    /// Checks what JSON cannot carry but Rust can: a numeric comparison with NaN or an
    /// infinity.
    fn check(&self) -> Result<()> {
        match self {
            Self::Gt { value } | Self::Gte { value } | Self::Lt { value } | Self::Lte { value }
                if !value.is_finite() =>
            {
                Err(Error::invalid_input(format!(
                    "a numeric filter needs a finite number, got {value}"
                )))
            }
            _ => Ok(()),
        }
    }
}

impl AttributeFilter {
    /// Whether the condition holds for a span's attributes.
    #[must_use]
    pub fn matches(&self, attributes: &Map<String, Value>) -> bool {
        self.op.matches(attributes.get(self.key.as_str()))
    }
}

impl SpanFilter {
    /// Checks the limits JSON enforces but Rust construction may skip: finite numbers in
    /// numeric comparisons and at most [`MAX_KINDS`](super::MAX_KINDS) kinds. Stores call
    /// it before running a query.
    ///
    /// # Errors
    ///
    /// `invalid_input` when a limit is broken.
    pub fn check(&self) -> Result<()> {
        if self.kinds.len() > super::MAX_KINDS {
            return Err(Error::invalid_input(format!(
                "a filter names at most {} span kinds",
                super::MAX_KINDS
            )));
        }
        self.attributes.iter().try_for_each(|a| a.op.check())
    }

    /// Whether `span` meets every condition.
    ///
    /// ```
    /// use krusta_core::observe::SpanFilter;
    /// use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};
    ///
    /// let span = SpanRecord {
    ///     trace_id: TraceId::from_u128(1),
    ///     span_id: SpanId::from_u64(1),
    ///     parent_span_id: None,
    ///     name: "chat".into(),
    ///     kind: SpanKind::Model,
    ///     start_time_unix_nano: UnixNanos(10),
    ///     end_time_unix_nano: UnixNanos(20),
    ///     status: SpanStatus::Ok,
    ///     attributes: Default::default(),
    /// };
    /// assert!(SpanFilter::default().matches(&span));
    /// let tools = SpanFilter { kinds: vec![SpanKind::Tool], ..SpanFilter::default() };
    /// assert!(!tools.matches(&span));
    /// ```
    #[must_use]
    pub fn matches(&self, span: &SpanRecord) -> bool {
        let a = &span.attributes;
        let eq = |key: &str, want: Option<&str>| want.is_none_or(|w| attr_str(a, key) == Some(w));
        self.time.contains(span.start_time_unix_nano)
            && (self.kinds.is_empty() || self.kinds.contains(&span.kind))
            && self.status.is_none_or(|s| status_matches(s, &span.status))
            && self.name.as_ref().is_none_or(|n| span.name == n.as_str())
            && self.trace_id.as_ref().is_none_or(|t| *t == span.trace_id)
            && eq(
                attr::GEN_AI_AGENT_NAME,
                self.agent_id.as_ref().map(AgentId::as_str),
            )
            && eq(
                attr::GEN_AI_REQUEST_MODEL,
                self.model.as_ref().map(super::FilterText::as_str),
            )
            && eq(
                attr::GEN_AI_PROVIDER_NAME,
                self.provider.as_ref().map(super::FilterText::as_str),
            )
            && eq(
                attr::GEN_AI_TOOL_NAME,
                self.tool.as_ref().map(crate::id::ToolName::as_str),
            )
            && eq(attr::KRUSTA_RUN_ID, self.run_id.as_ref().map(RunId::as_str))
            && eq(
                attr::GEN_AI_CONVERSATION_ID,
                self.thread_id.as_ref().map(ThreadId::as_str),
            )
            && self
                .min_duration_nano
                .is_none_or(|min| duration_nanos(span) >= min.0)
            && self.attributes.iter().all(|f| f.matches(a))
    }
}

impl TraceFilter {
    /// Checks both span filters, as [`SpanFilter::check`].
    ///
    /// # Errors
    ///
    /// `invalid_input` when a limit is broken.
    pub fn check(&self) -> Result<()> {
        self.root.check()?;
        self.has_span.as_ref().map_or(Ok(()), SpanFilter::check)
    }

    /// Whether a trace matches: its root (see [`trace_root`]) meets `root` and, when set,
    /// some span meets `has_span`. A trace with no spans never matches.
    #[must_use]
    pub fn matches(&self, spans: &[SpanRecord]) -> bool {
        trace_root(spans).is_some_and(|root| self.root.matches(root))
            && self
                .has_span
                .as_ref()
                .is_none_or(|f| spans.iter().any(|s| f.matches(s)))
    }
}

/// The root of a trace, from its spans in the order they were written: the earliest span
/// without a parent, or the earliest span when every span has one; on a tie the span
/// written first stays.
#[must_use]
pub fn trace_root(spans: &[SpanRecord]) -> Option<&SpanRecord> {
    // `min_by_key` keeps the first of equal elements, which is the tie rule.
    spans
        .iter()
        .min_by_key(|s| (s.parent_span_id.is_some(), s.start_time_unix_nano))
}

/// The summary of a trace, from its spans in the order they were written, or `None` for
/// no spans.
///
/// `agent_id`, `run_id` and `thread_id` come from the root, or for `agent_id` and
/// `run_id` from the earliest span that has one when the root does not. `run_ids` lists
/// the root's run first, then the others by start time; it holds at most
/// [`MAX_SUMMARY_RUN_IDS`] and `run_ids_complete` is `false` when one was left out or
/// was not a valid run id. Tokens are summed over `model` spans only.
#[must_use]
pub fn summarize(spans: &[SpanRecord]) -> Option<TraceSummary> {
    let root = trace_root(spans)?;
    let mut by_start: Vec<&SpanRecord> = spans.iter().collect();
    by_start.sort_by(|a, b| {
        (a.start_time_unix_nano, &a.span_id).cmp(&(b.start_time_unix_nano, &b.span_id))
    });
    // The first valid value: an invalid one on the root falls back to a later span.
    let first_valid = |key: &'static str| {
        std::iter::once(root)
            .chain(by_start.iter().copied())
            .filter_map(move |s| attr_str(&s.attributes, key))
    };

    let mut run_ids = Vec::new();
    let mut seen = HashSet::new();
    let mut complete = true;
    for span in std::iter::once(root).chain(by_start.iter().copied()) {
        let Some(raw) = span.attributes.get(attr::KRUSTA_RUN_ID) else {
            continue;
        };
        let Some(id) = raw.as_str().and_then(|r| RunId::try_from(r).ok()) else {
            complete = false;
            continue;
        };
        if seen.insert(id.clone()) {
            if run_ids.len() < MAX_SUMMARY_RUN_IDS {
                run_ids.push(id);
            } else {
                complete = false;
            }
        }
    }

    let model_spans = || spans.iter().filter(|s| s.kind == SpanKind::Model);
    Some(TraceSummary {
        trace_id: root.trace_id.clone(),
        name: root.name.clone(),
        start_time_unix_nano: root.start_time_unix_nano,
        end_time_unix_nano: root.end_time_unix_nano,
        status: root.status.clone(),
        span_count: u32::try_from(spans.len()).unwrap_or(u32::MAX),
        agent_id: first_valid(attr::GEN_AI_AGENT_NAME).find_map(|a| AgentId::try_from(a).ok()),
        run_id: first_valid(attr::KRUSTA_RUN_ID).find_map(|r| RunId::try_from(r).ok()),
        run_ids,
        run_ids_complete: complete,
        thread_id: attr_str(&root.attributes, attr::GEN_AI_CONVERSATION_ID)
            .and_then(|t| ThreadId::try_from(t).ok()),
        error_count: u32::try_from(
            spans
                .iter()
                .filter(|s| matches!(s.status, SpanStatus::Error { .. }))
                .count(),
        )
        .unwrap_or(u32::MAX),
        input_tokens: model_spans()
            .map(|s| attr_u64(&s.attributes, attr::GEN_AI_USAGE_INPUT_TOKENS))
            .fold(0, u64::saturating_add),
        output_tokens: model_spans()
            .map(|s| attr_u64(&s.attributes, attr::GEN_AI_USAGE_OUTPUT_TOKENS))
            .fold(0, u64::saturating_add),
    })
}

fn group_value(value: Option<&Value>) -> Option<GroupValue> {
    match value? {
        Value::Bool(b) => Some(GroupValue::Bool(*b)),
        // `as_f64` is always `Some` without serde_json's `arbitrary_precision`.
        Value::Number(n) => n.as_f64().and_then(GroupValue::number),
        Value::String(s) => Some(GroupValue::String(s.clone())),
        _ => None,
    }
}

fn dimension_value(dimension: &Dimension, span: &SpanRecord) -> Option<GroupValue> {
    let text = |s: &str| Some(GroupValue::String(s.to_owned()));
    let a = &span.attributes;
    match dimension {
        Dimension::Agent => group_value(a.get(attr::GEN_AI_AGENT_NAME)),
        Dimension::Model => group_value(a.get(attr::GEN_AI_REQUEST_MODEL)),
        Dimension::Provider => group_value(a.get(attr::GEN_AI_PROVIDER_NAME)),
        Dimension::Tool => group_value(a.get(attr::GEN_AI_TOOL_NAME)),
        Dimension::Kind => text(span.kind.as_str()),
        Dimension::Status => text(match span.status {
            SpanStatus::Unset => "unset",
            SpanStatus::Ok => "ok",
            SpanStatus::Error { .. } => "error",
        }),
        Dimension::Name => text(&span.name),
        Dimension::Attribute { key } => group_value(a.get(key.as_str())),
    }
}

/// The number a measure reads from a span, or `None` when the span does not count for it.
fn measure_input(measure: &Measure, span: &SpanRecord) -> Option<f64> {
    let model = span.kind == SpanKind::Model;
    #[expect(
        clippy::cast_precision_loss,
        reason = "durations above 2^53 ns (104 days) lose sub-microsecond precision, which aggregates do not need"
    )]
    match measure {
        Measure::Count => Some(1.0),
        Measure::ErrorCount => Some(f64::from(u8::from(matches!(
            span.status,
            SpanStatus::Error { .. }
        )))),
        Measure::Duration { .. } => Some(duration_nanos(span) as f64),
        Measure::InputTokens { .. } => model
            .then(|| attr_f64(&span.attributes, attr::GEN_AI_USAGE_INPUT_TOKENS))
            .flatten(),
        Measure::OutputTokens { .. } => model
            .then(|| attr_f64(&span.attributes, attr::GEN_AI_USAGE_OUTPUT_TOKENS))
            .flatten(),
        Measure::Attribute { key, .. } => attr_f64(&span.attributes, key.as_str()),
    }
}

/// Combines the numbers of one group; `None` for no numbers.
fn combine(agg: NumericAgg, values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "a group holds far fewer than 2^53 values"
    )]
    let n = values.len() as f64;
    Some(match agg {
        NumericAgg::Sum => values.iter().sum(),
        NumericAgg::Avg => values.iter().sum::<f64>() / n,
        NumericAgg::Min => values.iter().copied().fold(f64::INFINITY, f64::min),
        NumericAgg::Max => values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        NumericAgg::Percentile { p } => {
            values.sort_by(f64::total_cmp);
            // Nearest rank: the smallest value with at least p% of the values at or below it.
            let rank = (usize::from(p.get()) * values.len()).div_ceil(100);
            values[rank.saturating_sub(1)]
        }
    })
}

/// A group key as JSON text, to tell groups apart.
fn key_text(key: &[Option<GroupValue>]) -> String {
    serde_json::to_string(key).unwrap_or_default()
}

/// Orders group keys value by value: `null` last, booleans before numbers before
/// strings, numbers by value and strings bytewise. Score aggregation promises this order
/// for groups tied on the first measure (RFC 0017); for spans it is this
/// implementation's choice (RFC 0013 leaves it open).
fn by_group(a: &[Option<GroupValue>], b: &[Option<GroupValue>]) -> Ordering {
    fn rank(value: &GroupValue) -> u8 {
        match value {
            GroupValue::Bool(_) => 0,
            GroupValue::Number(_) => 1,
            GroupValue::String(_) => 2,
        }
    }
    let value = |a: &GroupValue, b: &GroupValue| match (a, b) {
        (GroupValue::Bool(x), GroupValue::Bool(y)) => x.cmp(y),
        (GroupValue::Number(x), GroupValue::Number(y)) => {
            // `as_f64` is always `Some` without serde_json's `arbitrary_precision`.
            let number = |n: &serde_json::Number| n.as_f64().unwrap_or(f64::NAN);
            number(x).total_cmp(&number(y))
        }
        (GroupValue::String(x), GroupValue::String(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => rank(a).cmp(&rank(b)),
    };
    a.iter()
        .zip(b)
        .map(|pair| match pair {
            (Some(x), Some(y)) => value(x, y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => Ordering::Equal,
        })
        .find(|o| o.is_ne())
        // Keys equal by value but told apart as groups (`1` and `1.0` in span
        // attributes) keep a stable order.
        .unwrap_or_else(|| key_text(a).cmp(&key_text(b)))
}

/// Orders by the first measure, highest first and `null` last, then by group key.
pub(crate) fn by_first_measure(
    a: (&[Option<f64>], &[Option<GroupValue>]),
    b: (&[Option<f64>], &[Option<GroupValue>]),
) -> Ordering {
    let first = |v: &[Option<f64>]| v.first().copied().flatten();
    match (first(a.0), first(b.0)) {
        (Some(x), Some(y)) => y.total_cmp(&x),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
    .then_with(|| by_group(a.1, b.1))
}

/// One record to aggregate with [`aggregate_inputs`]: a span (RFC 0013) or a score
/// (RFC 0017).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AggregateInput {
    /// One value per dimension, `None` where the record has none.
    pub(crate) group: Vec<Option<GroupValue>>,
    /// When it happened, in the unit of [`Buckets::width`].
    pub(crate) time: u64,
    /// The number each measure reads, `None` when the record does not count for it.
    pub(crate) values: Vec<Option<f64>>,
}

/// How [`aggregate_inputs`] splits groups into time buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Buckets {
    /// A bucket's width in the unit of [`AggregateInput::time`]; not zero.
    pub(crate) width: u64,
    /// The same width in milliseconds, for `bucket_start_ms`.
    pub(crate) ms: u64,
}

/// Combines each measure over a set of records.
fn measure_all(aggs: &[NumericAgg], inputs: &[AggregateInput]) -> Vec<Option<f64>> {
    aggs.iter()
        .enumerate()
        .map(|(i, agg)| {
            let mut values: Vec<f64> = inputs
                .iter()
                .filter_map(|input| input.values.get(i).copied().flatten())
                .collect();
            combine(*agg, &mut values)
        })
        .collect()
}

/// A group of an aggregation with its totals over the whole range.
struct Ranked {
    group: Vec<Option<GroupValue>>,
    inputs: Vec<AggregateInput>,
    totals: Vec<Option<f64>>,
}

/// The shared steps of RFC 0013's aggregation, for any record already filtered: groups by
/// [`AggregateInput::group`], keeps the top `limit` groups over the whole range by the
/// first measure (highest first, `null` last, ties by [`by_group`]), then splits them into
/// buckets aligned at multiples of the width, one row per group and bucket that holds
/// records. Rows are ordered by bucket, then like the groups. `aggs` has one entry per
/// measure, in the order of [`AggregateInput::values`].
pub(crate) fn aggregate_inputs(
    inputs: impl IntoIterator<Item = AggregateInput>,
    aggs: &[NumericAgg],
    limit: u32,
    buckets: Option<Buckets>,
) -> AggregateResult {
    let mut groups: HashMap<String, Vec<AggregateInput>> = HashMap::new();
    for input in inputs {
        groups
            .entry(key_text(&input.group))
            .or_default()
            .push(input);
    }

    let mut ranked: Vec<Ranked> = groups
        .into_values()
        .filter_map(|inputs| {
            let group = inputs.first()?.group.clone();
            Some(Ranked {
                totals: measure_all(aggs, &inputs),
                group,
                inputs,
            })
        })
        .collect();
    ranked.sort_by(|a, b| by_first_measure((&a.totals, &a.group), (&b.totals, &b.group)));
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let truncated = ranked.len() > limit;
    ranked.truncate(limit);

    let Some(Buckets { width, ms }) = buckets else {
        let rows = ranked
            .into_iter()
            .map(|r| AggregateRow {
                bucket_start_ms: None,
                group: r.group,
                values: r.totals,
            })
            .collect();
        return AggregateResult { rows, truncated };
    };

    let width = width.max(1);
    let mut rows: Vec<AggregateRow> = Vec::new();
    for Ranked { group, inputs, .. } in ranked {
        let mut by_bucket: BTreeMap<u64, Vec<AggregateInput>> = BTreeMap::new();
        for input in inputs {
            by_bucket.entry(input.time / width).or_default().push(input);
        }
        for (index, inputs) in by_bucket {
            let start_ms = i64::try_from(index.saturating_mul(ms)).unwrap_or(i64::MAX);
            rows.push(AggregateRow {
                bucket_start_ms: Some(start_ms),
                group: group.clone(),
                values: measure_all(aggs, &inputs),
            });
        }
    }
    rows.sort_by(|a, b| {
        a.bucket_start_ms
            .cmp(&b.bucket_start_ms)
            .then_with(|| by_first_measure((&a.values, &a.group), (&b.values, &b.group)))
    });
    AggregateResult { rows, truncated }
}

/// Aggregates spans as RFC 0013 defines it: the spans in `query.time()` that match
/// `query.filter()`, grouped by `query.group_by()`, with the top `query.limit()` groups
/// chosen over the whole range by the first measure (highest first, `null` last, then by
/// group key), split into buckets aligned at multiples of `bucket_ms` since the epoch.
/// Rows are ordered by bucket, then by the first measure and group key.
#[must_use]
pub fn aggregate<'a>(
    spans: impl IntoIterator<Item = &'a SpanRecord>,
    query: &AggregateQuery,
) -> AggregateResult {
    let inputs = spans
        .into_iter()
        .filter(|span| {
            query.time().contains(span.start_time_unix_nano) && query.filter().matches(span)
        })
        .map(|span| AggregateInput {
            group: query
                .group_by()
                .iter()
                .map(|d| dimension_value(d, span))
                .collect(),
            time: span.start_time_unix_nano.0,
            values: query
                .measures()
                .iter()
                .map(|m| measure_input(m, span))
                .collect(),
        });
    let aggs: Vec<NumericAgg> = query.measures().iter().map(Measure::agg).collect();
    let buckets = query.bucket_ms().map(|ms| Buckets {
        width: ms.saturating_mul(1_000_000),
        ms,
    });
    aggregate_inputs(inputs, &aggs, query.limit(), buckets)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::{Percentile, TimeRange};
    use crate::trace::{SpanId, TraceId, UnixNanos};
    use serde_json::json;

    fn span(id: u64, parent: Option<u64>, start: u64, end: u64) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(1),
            span_id: SpanId::from_u64(id),
            parent_span_id: parent.map(SpanId::from_u64),
            name: format!("s{id}"),
            kind: SpanKind::Custom,
            start_time_unix_nano: UnixNanos(start),
            end_time_unix_nano: UnixNanos(end),
            status: SpanStatus::Ok,
            attributes: Map::new(),
        }
    }

    #[test]
    fn root_prefers_spans_without_a_parent_then_the_first_written() {
        let spans = [
            span(1, Some(9), 0, 1),
            span(2, None, 5, 6),
            span(3, None, 5, 6),
        ];
        assert_eq!(trace_root(&spans).map(|s| s.name.as_str()), Some("s2"));
        let orphans = [span(1, Some(9), 3, 4), span(2, Some(9), 1, 2)];
        assert_eq!(trace_root(&orphans).map(|s| s.name.as_str()), Some("s2"));
    }

    #[test]
    fn tied_groups_order_by_value() {
        let number = |n: u64| Some(GroupValue::Number(n.into()));
        let text = |s: &str| Some(GroupValue::String(s.to_owned()));
        let mut keys = vec![
            vec![None],
            vec![text("a")],
            vec![number(10)],
            vec![text("a b")],
            vec![number(9)],
            vec![Some(GroupValue::Bool(true))],
            vec![Some(GroupValue::Bool(false))],
        ];
        keys.sort_by(|a, b| by_group(a, b));
        assert_eq!(
            keys,
            vec![
                vec![Some(GroupValue::Bool(false))],
                vec![Some(GroupValue::Bool(true))],
                vec![number(9)],
                vec![number(10)],
                vec![text("a")],
                vec![text("a b")],
                vec![None],
            ],
            "booleans, numbers by value, strings bytewise, null last"
        );
        let float = serde_json::Number::from_f64(1.0).map(GroupValue::Number);
        assert_ne!(
            by_group(&[number(1)], &[float]),
            Ordering::Equal,
            "groups equal by value keep a stable order"
        );
    }

    #[test]
    fn percentile_is_nearest_rank() {
        let measure = |p| Measure::Duration {
            agg: NumericAgg::Percentile {
                p: Percentile::try_from(p).unwrap(),
            },
        };
        let mut values = [5.0, 1.0, 4.0, 2.0, 3.0];
        assert_eq!(combine(measure(50).agg(), &mut values), Some(3.0));
        assert_eq!(combine(measure(1).agg(), &mut values), Some(1.0));
        assert_eq!(combine(measure(99).agg(), &mut values), Some(5.0));
        assert_eq!(combine(measure(50).agg(), &mut []), None);
    }

    #[test]
    fn buckets_and_limit() {
        let ms = 1_000_000;
        let mut spans = Vec::new();
        for (i, (start, model)) in [(0, "a"), (1500, "a"), (1600, "b"), (500, "c")]
            .into_iter()
            .enumerate()
        {
            let mut s = span(i as u64 + 1, None, start * ms, (start + 10) * ms);
            s.attributes
                .insert(attr::GEN_AI_REQUEST_MODEL.into(), json!(model));
            spans.push(s);
        }
        let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(2000 * ms))).unwrap();
        let query = AggregateQuery::new(time, vec![Measure::Count])
            .unwrap()
            .with_group_by(vec![Dimension::Model])
            .unwrap()
            .with_bucket_ms(Some(1000))
            .unwrap()
            .with_limit(Some(2))
            .unwrap();
        let result = aggregate(&spans, &query);
        assert!(result.truncated, "three models, limit two");
        let rows: Vec<_> = result
            .rows
            .iter()
            .map(|r| (r.bucket_start_ms, r.group.clone(), r.values.clone()))
            .collect();
        let s = |m: &str| vec![Some(GroupValue::String(m.into()))];
        // Top two over the whole range: a (2), then b and c tie at 1 and b sorts first.
        assert_eq!(
            rows,
            vec![
                (Some(0), s("a"), vec![Some(1.0)]),
                (Some(1000), s("a"), vec![Some(1.0)]),
                (Some(1000), s("b"), vec![Some(1.0)]),
            ]
        );
    }

    #[test]
    fn numbers_group_by_value_and_tokens_count_model_spans() {
        let mut spans = Vec::new();
        for (i, (retries, kind)) in [
            (json!(1), SpanKind::Model),
            (json!(1.0), SpanKind::Model),
            (json!("1"), SpanKind::Tool),
        ]
        .into_iter()
        .enumerate()
        {
            let mut s = span(i as u64 + 1, None, 10, 20);
            s.kind = kind;
            s.attributes.insert("retries".into(), retries);
            s.attributes
                .insert(attr::GEN_AI_USAGE_INPUT_TOKENS.into(), json!(5));
            spans.push(s);
        }
        let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(100))).unwrap();
        let query = AggregateQuery::new(
            time,
            vec![
                Measure::Count,
                Measure::InputTokens {
                    agg: NumericAgg::Sum,
                },
            ],
        )
        .unwrap()
        .with_group_by(vec![Dimension::Attribute {
            key: crate::observe::AttributeKey::try_from("retries").unwrap(),
        }])
        .unwrap();
        let rows = aggregate(&spans, &query).rows;
        let row = |g: GroupValue| {
            rows.iter()
                .find(|r| r.group == vec![Some(g.clone())])
                .map(|r| r.values.clone())
        };
        assert_eq!(rows.len(), 2, "1 and 1.0 are one group, \"1\" another");
        assert_eq!(
            row(GroupValue::Number(1.into())),
            Some(vec![Some(2.0), Some(10.0)])
        );
        assert_eq!(
            row(GroupValue::String("1".into())),
            Some(vec![Some(1.0), None]),
            "tool spans carry no token measure"
        );
    }

    #[test]
    fn write_checks_tenant_and_times() {
        let tenant = TenantId::local();
        let mut s = span(1, None, 0, 1);
        s.attributes
            .insert(attr::KRUSTA_TENANT_ID.into(), json!("other"));
        assert_eq!(
            check_write(&tenant, &[s]).unwrap_err().code(),
            crate::ErrorCode::Internal
        );
        let late = span(1, None, 0, MAX_NANOS + 1);
        assert_eq!(
            check_write(&tenant, &[late]).unwrap_err().code(),
            crate::ErrorCode::InvalidInput
        );
    }
}
