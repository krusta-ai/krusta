//! Online scoring (RFC 0017, "Online scoring"): scorers that grade a sample of an agent's
//! production runs, off the run's path.
//!
//! An [`OnlineScorer`] pairs a [`Scorer`] with the share of runs it grades
//! ([`SampleRatio`]) and, optionally, an [`EligibilityFilter`] over the run's context.
//! The sample is drawn from the trace id, with the rule of
//! [`Sampler::Ratio`](crate::trace::Sampler::Ratio), so two scorers at the same rate grade
//! the same runs. When a run finishes, the agent hands the work to a worker (in process,
//! or through a [`Queue`](crate::connector::Queue) as an [`OnlineScoreJob`]) and never
//! waits for it. Stored traces are scored again with a backfill
//! ([`BackfillRequest`], [`BackfillResponse`]).
//!
//! ```
//! use krusta_core::online::{EligibilityFilter, FilterField};
//! use serde_json::json;
//!
//! // Runs of paying customers in Brazil, read from the request context.
//! let filter = EligibilityFilter::And {
//!     filters: vec![
//!         EligibilityFilter::Eq {
//!             field: FilterField::try_from("context.plan")?,
//!             value: json!("pro"),
//!         },
//!         EligibilityFilter::In {
//!             field: FilterField::try_from("context.country")?,
//!             values: vec![json!("BR")],
//!         },
//!     ],
//! };
//! filter.validate()?;
//! assert_eq!(serde_json::to_value(&filter)?["filters"][0]["field"], "context.plan");
//!
//! // `gt` compares numbers: an id is never one.
//! let bad = EligibilityFilter::Gt {
//!     field: FilterField::try_from("thread_id")?,
//!     value: 3.0,
//! };
//! assert!(bad.validate().is_err());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};
use crate::id::{AgentId, RunId, ScorerName, TenantId};
use crate::observe::TraceFilter;
use crate::score::Scorer;
use crate::trace::{SampleRatio, SpanId, TraceId};

/// Deepest nesting of an [`EligibilityFilter`]: a filter with no children has depth 1.
pub const MAX_FILTER_DEPTH: usize = 8;

/// Most filters in one `and` or `or`, and most values in one `in`.
pub const MAX_FILTER_ITEMS: usize = 100;

/// Longest key of a `context.<key>` field, in characters.
pub const MAX_CONTEXT_KEY_LEN: usize = 128;

/// Largest [`EligibilityFilter`], serialized as JSON, in bytes.
pub const MAX_FILTER_BYTES: usize = 16 * 1024;

/// Most scorers one [`OnlineScoreJob`] runs.
pub const MAX_JOB_SCORERS: usize = 100;

/// Most jobs one [`BackfillRequest`] may enqueue.
pub const MAX_BACKFILL_JOBS: u32 = 10_000;

/// What an [`EligibilityFilter`] reads from a run. On the wire a string: `tenant_id`,
/// `project_id`, `agent_id`, `thread_id`, `resource_id`, `user_id`, or `context.<key>` for
/// a value of the run's [`RequestContext`](crate::runner::RequestContext)`::values`. The
/// key is flat, not a path: `context.a.b` reads the key `a.b`. Its length is counted in
/// characters (Unicode scalar values).
///
/// ```
/// use krusta_core::online::FilterField;
///
/// let field = FilterField::try_from("context.plan")?;
/// assert_eq!(field.context_key(), Some("plan"));
/// assert_eq!(field.to_string(), "context.plan");
/// assert!(FilterField::try_from("plan").is_err());
/// assert!(FilterField::try_from("context.").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct FilterField(Field);

/// The fields a filter reads; see [`FilterField`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Field {
    TenantId,
    ProjectId,
    AgentId,
    ThreadId,
    ResourceId,
    UserId,
    /// A value of `RequestContext::values`, by key.
    Context(String),
}

impl FilterField {
    /// Whether the field is one of the run's ids, which are strings.
    #[must_use]
    pub fn is_id(&self) -> bool {
        !matches!(self.0, Field::Context(_))
    }

    /// The key of a `context.<key>` field; `None` for an id.
    #[must_use]
    pub fn context_key(&self) -> Option<&str> {
        match &self.0 {
            Field::Context(key) => Some(key),
            _ => None,
        }
    }

    /// The field as written on the wire.
    #[must_use]
    pub fn as_str(&self) -> Cow<'_, str> {
        match &self.0 {
            Field::TenantId => "tenant_id".into(),
            Field::ProjectId => "project_id".into(),
            Field::AgentId => "agent_id".into(),
            Field::ThreadId => "thread_id".into(),
            Field::ResourceId => "resource_id".into(),
            Field::UserId => "user_id".into(),
            Field::Context(key) => format!("context.{key}").into(),
        }
    }
}

impl fmt::Display for FilterField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_str())
    }
}

impl TryFrom<&str> for FilterField {
    type Error = Error;

    /// `invalid_input` for an unknown field, or a `context.<key>` whose key is empty,
    /// longer than [`MAX_CONTEXT_KEY_LEN`] characters or holds a control character.
    fn try_from(value: &str) -> Result<Self> {
        let field = match value {
            "tenant_id" => Field::TenantId,
            "project_id" => Field::ProjectId,
            "agent_id" => Field::AgentId,
            "thread_id" => Field::ThreadId,
            "resource_id" => Field::ResourceId,
            "user_id" => Field::UserId,
            other => {
                let key = other.strip_prefix("context.").ok_or_else(|| {
                    Error::invalid_input(format!(
                        "unknown filter field `{other}`: use tenant_id, project_id, \
                         agent_id, thread_id, resource_id, user_id or context.<key>"
                    ))
                })?;
                if key.is_empty()
                    || key.chars().count() > MAX_CONTEXT_KEY_LEN
                    || key.chars().any(char::is_control)
                {
                    return Err(Error::invalid_input(format!(
                        "a context key is 1 to {MAX_CONTEXT_KEY_LEN} characters with no \
                         control characters, got `{key}`"
                    )));
                }
                Field::Context(key.to_owned())
            }
        };
        Ok(Self(field))
    }
}

impl TryFrom<String> for FilterField {
    type Error = Error;

    fn try_from(value: String) -> Result<Self> {
        Self::try_from(value.as_str())
    }
}

impl From<FilterField> for String {
    fn from(field: FilterField) -> Self {
        field.as_str().into_owned()
    }
}

impl JsonSchema for FilterField {
    fn schema_name() -> Cow<'static, str> {
        "FilterField".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^(tenant_id|project_id|agent_id|thread_id|resource_id|user_id|context\\.[^\\x00-\\x1f\\x7f-\\x9f]{1,128})$",
            "description": "What a filter reads: an id of the run, or `context.<key>` for a value of its request context."
        })
    }
}

/// A predicate over a run's ids and request context, which decides whether an
/// [`OnlineScorer`] grades the run. Tagged by `type` on the wire.
///
/// Check it with [`validate`](Self::validate) (an [`OnlineScorer`] does when it is
/// built). When a run is checked, a field the run does not have makes its comparison
/// false, `ne` included (so `ne` differs from `not` of `eq` on a missing field); `exists`
/// tests for one. `eq`, `ne` and `in` compare JSON values, numbers by value (`1` equals
/// `1.0`); the ids are strings, so on an id field they take strings only. The order
/// comparisons (`gt`, `gte`, `lt`, `lte`) read numbers, so they apply to `context.<key>`
/// fields only, and a value that is not a number makes them false.
///
/// A filter is written by the application, so a key a variant does not have is refused
/// when it is read, like a mistyped field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum EligibilityFilter {
    /// The field equals `value`.
    Eq {
        /// What is compared.
        field: FilterField,
        /// The value it must equal.
        value: Value,
    },
    /// The field exists and differs from `value`.
    Ne {
        /// What is compared.
        field: FilterField,
        /// The value it must differ from.
        value: Value,
    },
    /// The field is a number greater than `value`.
    Gt {
        /// What is compared; a `context.<key>` field.
        field: FilterField,
        /// The bound, a finite number.
        value: f64,
    },
    /// The field is a number greater than or equal to `value`.
    Gte {
        /// What is compared; a `context.<key>` field.
        field: FilterField,
        /// The bound, a finite number.
        value: f64,
    },
    /// The field is a number less than `value`.
    Lt {
        /// What is compared; a `context.<key>` field.
        field: FilterField,
        /// The bound, a finite number.
        value: f64,
    },
    /// The field is a number less than or equal to `value`.
    Lte {
        /// What is compared; a `context.<key>` field.
        field: FilterField,
        /// The bound, a finite number.
        value: f64,
    },
    /// The field equals one of `values` (1 to [`MAX_FILTER_ITEMS`]).
    In {
        /// What is compared.
        field: FilterField,
        /// The values it may equal.
        values: Vec<Value>,
    },
    /// The run has the field.
    Exists {
        /// What must be present.
        field: FilterField,
    },
    /// Every filter matches (1 to [`MAX_FILTER_ITEMS`] filters).
    And {
        /// The filters.
        filters: Vec<EligibilityFilter>,
    },
    /// Some filter matches (1 to [`MAX_FILTER_ITEMS`] filters).
    Or {
        /// The filters.
        filters: Vec<EligibilityFilter>,
    },
    /// The filter does not match.
    Not {
        /// The filter.
        filter: Box<EligibilityFilter>,
    },
    /// A filter added by a newer version. [`validate`](Self::validate) refuses it.
    #[serde(other)]
    Unknown,
}

impl EligibilityFilter {
    /// `invalid_input` for an order comparison on an id field or with a bound that is not
    /// finite, a value that is not a string compared with an id field, an empty or
    /// oversized `and`, `or` or `in`, a nesting deeper than [`MAX_FILTER_DEPTH`], a filter
    /// larger than [`MAX_FILTER_BYTES`] of JSON, or an [`Unknown`](Self::Unknown) filter.
    pub fn validate(&self) -> Result<()> {
        self.check(1)?;
        crate::dataset::check_size("eligibility filter", self, MAX_FILTER_BYTES)
    }

    fn check(&self, depth: usize) -> Result<()> {
        if depth > MAX_FILTER_DEPTH {
            return Err(Error::invalid_input(format!(
                "an eligibility filter nests at most {MAX_FILTER_DEPTH} levels"
            )));
        }
        match self {
            Self::Eq { field, value } | Self::Ne { field, value } => check_value(field, value),
            Self::Exists { .. } => Ok(()),
            Self::Gt { field, value }
            | Self::Gte { field, value }
            | Self::Lt { field, value }
            | Self::Lte { field, value } => check_order(field, *value),
            Self::In { field, values } => {
                check_count(&format!("`in` on {field}"), values.len())?;
                values
                    .iter()
                    .try_for_each(|value| check_value(field, value))
            }
            Self::And { filters } | Self::Or { filters } => {
                check_count("`and` and `or`", filters.len())?;
                filters
                    .iter()
                    .try_for_each(|filter| filter.check(depth + 1))
            }
            Self::Not { filter } => filter.check(depth + 1),
            Self::Unknown => Err(Error::invalid_input("unknown eligibility filter type")),
        }
    }
}

fn check_value(field: &FilterField, value: &Value) -> Result<()> {
    if field.is_id() && !value.is_string() {
        return Err(Error::invalid_input(format!(
            "`{field}` is an id, a string: comparing it with {value} never matches"
        )));
    }
    Ok(())
}

fn check_order(field: &FilterField, value: f64) -> Result<()> {
    if field.is_id() {
        return Err(Error::invalid_input(format!(
            "`{field}` is an id, not a number: order comparisons apply to context.<key> \
             fields"
        )));
    }
    if !value.is_finite() {
        return Err(Error::invalid_input(format!(
            "the bound for `{field}` must be a finite number"
        )));
    }
    Ok(())
}

fn check_count(what: &str, count: usize) -> Result<()> {
    check_count_up_to(what, count, MAX_FILTER_ITEMS)
}

fn check_count_up_to(what: &str, count: usize, max: usize) -> Result<()> {
    if (1..=max).contains(&count) {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "{what} takes 1 to {max} items, got {count}"
        )))
    }
}

/// A scorer that grades a sample of an agent's production runs. Not a wire type: build it
/// with [`new`](Self::new) and [`with_filter`](Self::with_filter), and attach it to an
/// agent.
///
/// ```
/// use std::sync::Arc;
///
/// use krusta_core::online::{EligibilityFilter, FilterField, OnlineScorer};
/// use krusta_core::score::{Score, ScoreDirection, ScoreInput, ScoreResult, ScoreValue, Scorer, ScorerInfo, ScorerKind};
/// use krusta_core::id::ScorerName;
/// use krusta_core::trace::SampleRatio;
///
/// struct Polite(ScorerInfo);
///
/// #[async_trait::async_trait]
/// impl Scorer for Polite {
///     fn info(&self) -> &ScorerInfo {
///         &self.0
///     }
///     async fn score(&self, _input: &ScoreInput) -> krusta_core::Result<ScoreResult> {
///         let value = ScoreValue::try_from(1.0)?;
///         Ok(ScoreResult::Scored(Score::new(self.0.name.clone(), value, self.0.direction, self.0.kind)))
///     }
/// }
///
/// let info = ScorerInfo::new(
///     ScorerName::try_from("polite")?,
///     ScoreDirection::HigherIsBetter,
///     ScorerKind::Code,
///     "Says please.",
/// );
/// let online = OnlineScorer::new(Arc::new(Polite(info)), SampleRatio::try_from(0.1)?)
///     .with_filter(EligibilityFilter::Exists { field: FilterField::try_from("user_id")? })?;
/// assert_eq!(online.name().as_str(), "polite");
/// assert_eq!(online.sample().get(), 0.1);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Clone)]
pub struct OnlineScorer {
    scorer: Arc<dyn Scorer>,
    sample: SampleRatio,
    filter: Option<EligibilityFilter>,
}

impl OnlineScorer {
    /// Grades the share `sample` of the agent's runs with `scorer`.
    #[must_use]
    pub fn new(scorer: Arc<dyn Scorer>, sample: SampleRatio) -> Self {
        Self {
            scorer,
            sample,
            filter: None,
        }
    }

    /// Grades only the runs that match `filter`; `invalid_input` when it does not
    /// [`validate`](EligibilityFilter::validate).
    pub fn with_filter(mut self, filter: EligibilityFilter) -> Result<Self> {
        filter.validate()?;
        self.filter = Some(filter);
        Ok(self)
    }

    /// The scorer.
    #[must_use]
    pub fn scorer(&self) -> &Arc<dyn Scorer> {
        &self.scorer
    }

    /// The scorer's name.
    #[must_use]
    pub fn name(&self) -> &ScorerName {
        &self.scorer.info().name
    }

    /// The share of runs graded.
    #[must_use]
    pub const fn sample(&self) -> SampleRatio {
        self.sample
    }

    /// The runs graded, when not all of them.
    #[must_use]
    pub const fn filter(&self) -> Option<&EligibilityFilter> {
        self.filter.as_ref()
    }
}

impl fmt::Debug for OnlineScorer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnlineScorer")
            .field("scorer", &self.name())
            .field("sample", &self.sample.get())
            .field("filter", &self.filter)
            .finish()
    }
}

/// The work of grading one finished run, sent through a
/// [`Queue`](crate::connector::Queue) when one is configured. It carries ids only: the
/// worker reads the run's messages (and spans, when traced) in `tenant_id` and writes the
/// scores there. Check it with [`validate`](Self::validate); the worker does before it
/// runs a job.
///
/// Jobs written by a newer release are read back by older workers, so a field added
/// later is optional, and unknown fields are ignored. Its JSON Schema is in
/// `spec/schemas/`, for workers in other languages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct OnlineScoreJob {
    /// The run's tenant.
    pub tenant_id: TenantId,
    /// The run.
    pub run_id: RunId,
    /// The run's trace and root span, which the scores point at; absent for a run
    /// without tracing, whose scores point at the run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace: Option<JobTrace>,
    /// The agent that ran.
    pub agent_id: AgentId,
    /// The scorers to run, each an `OnlineScorer` of that agent: 1 to
    /// [`MAX_JOB_SCORERS`], distinct.
    pub scorers: Vec<ScorerName>,
}

/// Where in a trace an [`OnlineScoreJob`]'s run is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct JobTrace {
    /// The run's trace.
    pub trace_id: TraceId,
    /// The run's root span in that trace.
    pub root_span_id: SpanId,
}

impl JobTrace {
    /// The run's place in `trace_id`.
    #[must_use]
    pub const fn new(trace_id: TraceId, root_span_id: SpanId) -> Self {
        Self {
            trace_id,
            root_span_id,
        }
    }
}

impl OnlineScoreJob {
    /// The job of grading `run_id` with `scorers`.
    #[must_use]
    pub fn new(
        tenant_id: TenantId,
        run_id: RunId,
        trace: Option<JobTrace>,
        agent_id: AgentId,
        scorers: Vec<ScorerName>,
    ) -> Self {
        Self {
            tenant_id,
            run_id,
            trace,
            agent_id,
            scorers,
        }
    }

    /// `invalid_input` for no scorer, more than [`MAX_JOB_SCORERS`], or one named twice.
    pub fn validate(&self) -> Result<()> {
        check_count_up_to(
            "an online score job's scorers",
            self.scorers.len(),
            MAX_JOB_SCORERS,
        )?;
        let mut seen = std::collections::HashSet::new();
        if let Some(twice) = self.scorers.iter().find(|name| !seen.insert(*name)) {
            return Err(Error::invalid_input(format!(
                "scorer `{twice}` is named twice in an online score job"
            )));
        }
        Ok(())
    }
}

/// Body of `POST /v1/scorers/{name}/backfill`: scores the runs of stored traces again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BackfillRequest {
    /// The traces whose runs are scored, newest first (RFC 0013).
    #[serde(default)]
    pub filter: TraceFilter,
    /// Most jobs to enqueue, 1 to [`MAX_BACKFILL_JOBS`]. A trace's jobs are enqueued
    /// together, so the last trace may pass it by at most 63.
    #[schemars(range(min = 1, max = 10_000))]
    pub limit: u32,
    /// The `next_cursor` of the previous response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl BackfillRequest {
    /// A request for at most `limit` jobs over the traces that match `filter`.
    #[must_use]
    pub fn new(filter: TraceFilter, limit: u32) -> Self {
        Self {
            filter,
            limit,
            cursor: None,
        }
    }

    /// `invalid_input` for a `limit` outside 1 to [`MAX_BACKFILL_JOBS`].
    pub fn validate(&self) -> Result<()> {
        if (1..=MAX_BACKFILL_JOBS).contains(&self.limit) {
            Ok(())
        } else {
            Err(Error::invalid_input(format!(
                "a backfill enqueues 1 to {MAX_BACKFILL_JOBS} jobs, got a limit of {}",
                self.limit
            )))
        }
    }
}

/// Answer of `POST /v1/scorers/{name}/backfill`: what was enqueued and what was skipped.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct BackfillResponse {
    /// Jobs enqueued, one per run.
    pub enqueued: u64,
    /// Runs of an experiment, never scored online.
    pub skipped_experiment: u64,
    /// Runs stored without a root span, whose scores would point at nothing.
    pub skipped_no_root_span: u64,
    /// Runs of an agent whose filter for this scorer reads `context.<key>`, which is not
    /// stored.
    pub skipped_context_filter: u64,
    /// Traces that list only some of their runs (RFC 0013 keeps at most 64); their listed
    /// runs were enqueued.
    pub partial_traces: u64,
    /// The cursor of the last trace finished; absent when no trace is left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<OnlineScorer>();
    assert_send_sync::<EligibilityFilter>();
};

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn field(name: &str) -> FilterField {
        FilterField::try_from(name).unwrap()
    }

    fn exists(name: &str) -> EligibilityFilter {
        EligibilityFilter::Exists { field: field(name) }
    }

    #[test]
    fn fields_round_trip_as_strings() {
        for name in [
            "tenant_id",
            "project_id",
            "agent_id",
            "thread_id",
            "resource_id",
            "user_id",
            "context.plan",
            "context.a.b",
        ] {
            let parsed = field(name);
            assert_eq!(serde_json::to_value(&parsed).unwrap(), json!(name));
            let back: FilterField = serde_json::from_value(json!(name)).unwrap();
            assert_eq!(back, parsed);
        }
        // The key's length is counted in characters, not bytes.
        let longest = format!("context.{}", "é".repeat(MAX_CONTEXT_KEY_LEN));
        assert_eq!(
            field(&longest).context_key().map(|k| k.chars().count()),
            Some(MAX_CONTEXT_KEY_LEN)
        );
        let too_long = format!("context.{}", "é".repeat(MAX_CONTEXT_KEY_LEN + 1));
        for bad in [
            "",
            "plan",
            "context.",
            "context.\u{85}",
            "context.\n",
            too_long.as_str(),
            "Tenant_id",
        ] {
            assert!(FilterField::try_from(bad).is_err(), "{bad:?}");
            assert!(serde_json::from_value::<FilterField>(json!(bad)).is_err());
        }
    }

    #[test]
    fn filters_read_their_wire_form() {
        let filter: EligibilityFilter = serde_json::from_value(json!({
            "type": "or",
            "filters": [
                {"type": "gte", "field": "context.score", "value": 0.5},
                {"type": "not", "filter": {"type": "exists", "field": "user_id"}},
                {"type": "in", "field": "agent_id", "values": ["support", "billing"]},
            ],
        }))
        .unwrap();
        filter.validate().unwrap();
        let unknown: EligibilityFilter =
            serde_json::from_value(json!({"type": "matches", "field": "user_id"})).unwrap();
        assert_eq!(unknown, EligibilityFilter::Unknown);
        assert!(unknown.validate().is_err());
        // A key the variant does not have is a mistake: refused.
        let extra = json!({"type": "exists", "field": "user_id", "value": 3});
        assert!(serde_json::from_value::<EligibilityFilter>(extra).is_err());
    }

    #[test]
    fn invalid_filters_are_refused() {
        let nested =
            (1..MAX_FILTER_DEPTH).fold(exists("user_id"), |inner, _| EligibilityFilter::Not {
                filter: Box::new(inner),
            });
        nested.validate().unwrap();
        let too_deep = EligibilityFilter::Not {
            filter: Box::new(nested),
        };
        let cases = [
            too_deep,
            EligibilityFilter::Gt {
                field: field("thread_id"),
                value: 1.0,
            },
            EligibilityFilter::Lte {
                field: field("context.score"),
                value: f64::NAN,
            },
            EligibilityFilter::And { filters: vec![] },
            EligibilityFilter::Or {
                filters: vec![exists("user_id"); MAX_FILTER_ITEMS + 1],
            },
            EligibilityFilter::In {
                field: field("agent_id"),
                values: vec![],
            },
            EligibilityFilter::In {
                field: field("context.plan"),
                values: vec![json!("pro"); MAX_FILTER_ITEMS + 1],
            },
            EligibilityFilter::In {
                field: field("agent_id"),
                values: vec![json!("support"), json!(5)],
            },
            EligibilityFilter::Eq {
                field: field("tenant_id"),
                value: json!(5),
            },
            EligibilityFilter::Ne {
                field: field("user_id"),
                value: json!(null),
            },
            EligibilityFilter::Eq {
                field: field("context.blob"),
                value: json!("x".repeat(MAX_FILTER_BYTES)),
            },
            EligibilityFilter::And {
                filters: vec![EligibilityFilter::Unknown],
            },
        ];
        for filter in cases {
            assert_eq!(
                filter.validate().unwrap_err().code(),
                crate::ErrorCode::InvalidInput,
                "{filter:?}"
            );
        }
    }

    #[test]
    fn values_of_context_fields_may_be_any_json() {
        EligibilityFilter::Eq {
            field: field("context.tier"),
            value: json!(3),
        }
        .validate()
        .unwrap();
        EligibilityFilter::In {
            field: field("context.flags"),
            values: vec![json!(true), json!(null), json!({"a": 1})],
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn jobs_need_distinct_scorers() {
        let job = |names: &[&str]| {
            OnlineScoreJob::new(
                TenantId::local(),
                RunId::try_from("run_1").unwrap(),
                None,
                AgentId::try_from("support").unwrap(),
                names
                    .iter()
                    .map(|n| ScorerName::try_from(*n).unwrap())
                    .collect(),
            )
        };
        job(&["polite", "helpful"]).validate().unwrap();
        assert!(job(&[]).validate().is_err());
        assert!(job(&["polite", "polite"]).validate().is_err());
        let many: Vec<String> = (0..=MAX_JOB_SCORERS).map(|i| format!("s{i}")).collect();
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        assert!(job(&many).validate().is_err());
        // A job of a newer release, with a field this one does not know, still reads.
        let newer = json!({
            "tenant_id": "default",
            "run_id": "run_1",
            "agent_id": "support",
            "scorers": ["polite"],
            "priority": 3,
        });
        let read: OnlineScoreJob = serde_json::from_value(newer).unwrap();
        assert_eq!(read.trace, None);
    }

    #[test]
    fn backfill_limits_are_checked() {
        let mut request = BackfillRequest::new(TraceFilter::default(), 1);
        request.validate().unwrap();
        for limit in [0, MAX_BACKFILL_JOBS + 1] {
            request.limit = limit;
            assert!(request.validate().is_err(), "{limit}");
        }
        request.limit = MAX_BACKFILL_JOBS;
        request.validate().unwrap();
        // Unknown fields are a mistake, not a newer client: refused.
        let typo = serde_json::from_value::<BackfillRequest>(json!({"limit": 5, "limt": 6}));
        assert!(typo.is_err());
    }
}
