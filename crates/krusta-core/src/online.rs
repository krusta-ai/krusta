//! Online scoring (RFC 0017, "Online scoring"): scorers that grade a sample of an agent's
//! production runs, off the run's path.
//!
//! An [`OnlineScorer`] pairs a [`Scorer`] with the share of runs it grades
//! ([`SampleRatio`]) and, optionally, an [`EligibilityFilter`] over the run's context.
//! The sample is drawn from the trace id, with the rule of
//! [`Sampler::Ratio`](crate::trace::Sampler::Ratio), so two scorers at the same rate grade
//! the same runs. When a run finishes, the agent hands the work to an in-process worker
//! ([`OnlineScoring`]) and never waits for it. [`OnlineScoreJob`], [`BackfillRequest`] and
//! [`BackfillResponse`] are the contract of the queue path and of re-scoring stored
//! traces, which come once runs' messages are stored with their spans (RFC 0014's content
//! capture); no worker reads them yet.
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
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::id::{AgentId, ProjectId, ResourceId, RunId, ScorerName, TenantId, ThreadId, UserId};
use crate::message::Message;
use crate::observe::TraceFilter;
use crate::run::Run;
use crate::runner::RequestContext;
use crate::score::Scorer;
use crate::trace::{SampleRatio, SpanId, SpanRecord, TraceId, ratio_keeps, ratio_keeps_bits};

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
/// a value of the run's [`RequestContext`]`::values`. The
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

    /// Whether `facts` match. A field the run does not have (a context key that is not
    /// there, or any `context.<key>` when the context is not known) makes a comparison
    /// false; `exists` is true for a key whose value is `null`. An
    /// [`Unknown`](Self::Unknown) filter matches nothing.
    ///
    /// ```
    /// use krusta_core::id::AgentId;
    /// use krusta_core::online::{EligibilityFilter, FilterField, RunFacts};
    /// use krusta_core::runner::RequestContext;
    /// use serde_json::json;
    ///
    /// let mut context = RequestContext::default();
    /// context.values.insert("tier".into(), json!(3));
    /// let agent = AgentId::try_from("support")?;
    /// let facts = RunFacts::from_context(&context, &agent);
    ///
    /// let filter = EligibilityFilter::Gte { field: FilterField::try_from("context.tier")?, value: 2.0 };
    /// assert!(filter.matches(&facts));
    /// let filter = EligibilityFilter::Eq { field: FilterField::try_from("context.tier")?, value: json!(3.0) };
    /// assert!(filter.matches(&facts), "numbers compare by value");
    /// let filter = EligibilityFilter::Ne { field: FilterField::try_from("thread_id")?, value: json!("t1") };
    /// assert!(!filter.matches(&facts), "no thread: false");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    #[must_use]
    pub fn matches(&self, facts: &RunFacts<'_>) -> bool {
        match self {
            Self::Eq { field, value } => facts.get(field).is_some_and(|v| json_eq(&v, value)),
            Self::Ne { field, value } => facts.get(field).is_some_and(|v| !json_eq(&v, value)),
            Self::Gt { field, value } => facts.number(field).is_some_and(|v| v > *value),
            Self::Gte { field, value } => facts.number(field).is_some_and(|v| v >= *value),
            Self::Lt { field, value } => facts.number(field).is_some_and(|v| v < *value),
            Self::Lte { field, value } => facts.number(field).is_some_and(|v| v <= *value),
            Self::In { field, values } => facts
                .get(field)
                .is_some_and(|v| values.iter().any(|value| json_eq(&v, value))),
            Self::Exists { field } => facts.get(field).is_some(),
            Self::And { filters } => filters.iter().all(|filter| filter.matches(facts)),
            Self::Or { filters } => filters.iter().any(|filter| filter.matches(facts)),
            Self::Not { filter } => !filter.matches(facts),
            Self::Unknown => false,
        }
    }

    /// Whether the filter reads a `context.<key>` field anywhere. A backfill skips the
    /// runs such a filter selects, since request contexts are not stored.
    #[must_use]
    pub fn reads_context(&self) -> bool {
        match self {
            Self::Eq { field, .. }
            | Self::Ne { field, .. }
            | Self::Gt { field, .. }
            | Self::Gte { field, .. }
            | Self::Lt { field, .. }
            | Self::Lte { field, .. }
            | Self::In { field, .. }
            | Self::Exists { field } => !field.is_id(),
            Self::And { filters } | Self::Or { filters } => {
                filters.iter().any(EligibilityFilter::reads_context)
            }
            Self::Not { filter } => filter.reads_context(),
            Self::Unknown => false,
        }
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

/// JSON equality with numbers compared by value, so `1` equals `1.0`, at any depth.
fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => number_eq(x, y),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| json_eq(x, y))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(key, x)| y.get(key).is_some_and(|y| json_eq(x, y)))
        }
        _ => a == b,
    }
}

/// Two integers compare exactly (`2^53 + 1` is not `2^53`); with a float on either side,
/// as `f64`.
fn number_eq(x: &serde_json::Number, y: &serde_json::Number) -> bool {
    if let (Some(x), Some(y)) = (x.as_i64(), y.as_i64()) {
        return x == y;
    }
    if let (Some(x), Some(y)) = (x.as_u64(), y.as_u64()) {
        return x == y;
    }
    if (x.is_i64() || x.is_u64()) && (y.is_i64() || y.is_u64()) {
        // One is negative and the other is above `i64::MAX`.
        return false;
    }
    x.as_f64().zip(y.as_f64()).is_some_and(|(x, y)| x == y)
}

/// What an [`EligibilityFilter`] reads about one run: its ids and, when known, the values
/// of its request context. Build it with [`from_context`](Self::from_context) for a run
/// that just finished, or [`new`](Self::new) and the `with_*` methods for a stored run,
/// whose context is not known.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct RunFacts<'a> {
    /// The run's tenant.
    pub tenant_id: &'a TenantId,
    /// Its project, if any.
    pub project_id: Option<&'a ProjectId>,
    /// The agent that ran.
    pub agent_id: &'a AgentId,
    /// Its thread, if any.
    pub thread_id: Option<&'a ThreadId>,
    /// Its resource, if any.
    pub resource_id: Option<&'a ResourceId>,
    /// The user it ran for, if any.
    pub user_id: Option<&'a UserId>,
    /// `RequestContext::values`; `None` when not known, so every `context.<key>` is
    /// missing.
    pub values: Option<&'a Map<String, Value>>,
}

impl<'a> RunFacts<'a> {
    /// A run of `agent_id` in `tenant_id`, with nothing else known.
    #[must_use]
    pub const fn new(tenant_id: &'a TenantId, agent_id: &'a AgentId) -> Self {
        Self {
            tenant_id,
            project_id: None,
            agent_id,
            thread_id: None,
            resource_id: None,
            user_id: None,
            values: None,
        }
    }

    /// A run of `agent_id` for the caller of `context`: its tenant, project and user,
    /// and its values.
    #[must_use]
    pub fn from_context(context: &'a RequestContext, agent_id: &'a AgentId) -> Self {
        let caller = &context.caller;
        Self {
            project_id: caller.scope.project_id.as_ref(),
            user_id: caller.principal.as_ref().and_then(|p| p.user_id()),
            values: Some(&context.values),
            ..Self::new(&caller.scope.tenant_id, agent_id)
        }
    }

    /// With the run's request context values; `None` when they are not known.
    #[must_use]
    pub const fn with_values(mut self, values: Option<&'a Map<String, Value>>) -> Self {
        self.values = values;
        self
    }

    /// With the run's project.
    #[must_use]
    pub const fn with_project(mut self, project_id: Option<&'a ProjectId>) -> Self {
        self.project_id = project_id;
        self
    }

    /// With the run's thread.
    #[must_use]
    pub const fn with_thread(mut self, thread_id: Option<&'a ThreadId>) -> Self {
        self.thread_id = thread_id;
        self
    }

    /// With the run's resource.
    #[must_use]
    pub const fn with_resource(mut self, resource_id: Option<&'a ResourceId>) -> Self {
        self.resource_id = resource_id;
        self
    }

    /// With the user the run was for.
    #[must_use]
    pub const fn with_user(mut self, user_id: Option<&'a UserId>) -> Self {
        self.user_id = user_id;
        self
    }

    /// The value of `field`, an id as a JSON string; `None` when the run lacks it.
    fn get(&self, field: &FilterField) -> Option<Cow<'a, Value>> {
        let id = |id: Option<&str>| id.map(|id| Cow::Owned(Value::String(id.to_owned())));
        match &field.0 {
            Field::TenantId => id(Some(self.tenant_id.as_str())),
            Field::ProjectId => id(self.project_id.map(ProjectId::as_str)),
            Field::AgentId => id(Some(self.agent_id.as_str())),
            Field::ThreadId => id(self.thread_id.map(ThreadId::as_str)),
            Field::ResourceId => id(self.resource_id.map(ResourceId::as_str)),
            Field::UserId => id(self.user_id.map(UserId::as_str)),
            Field::Context(key) => self.values?.get(key).map(Cow::Borrowed),
        }
    }

    /// The value of `field` when it is a number.
    fn number(&self, field: &FilterField) -> Option<f64> {
        self.get(field)?.as_f64()
    }
}

/// Whether a run is in the share `ratio` of the sample: drawn from its trace id with the
/// rule of [`Sampler::Ratio`](crate::trace::Sampler::Ratio), or, for a run without a
/// trace, from the first 8 bytes of the SHA-256 of its run id (read as a big-endian
/// number). Pass `None` only when the app has no tracing: a run whose trace the app's
/// trace sampler dropped is not scored at all, so the caller checks that first.
/// Deterministic, so scorers at the same rate grade the same runs, and a scorer at a
/// higher rate grades those and more.
///
/// ```
/// use krusta_core::id::RunId;
/// use krusta_core::online::sampled;
/// use krusta_core::trace::{SampleRatio, TraceId};
///
/// let run = RunId::try_from("run_1")?;
/// let trace = TraceId::try_from("0af7651916cd43dd8448eb211c80319c")?;
/// let all = SampleRatio::try_from(1.0)?;
/// let none = SampleRatio::try_from(0.0)?;
/// assert!(sampled(all, Some(&trace), &run));
/// assert!(!sampled(none, None, &run));
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[must_use]
pub fn sampled(ratio: SampleRatio, trace_id: Option<&TraceId>, run_id: &RunId) -> bool {
    if let Some(trace_id) = trace_id {
        return ratio_keeps(ratio, trace_id);
    }
    let digest = Sha256::digest(run_id.as_str().as_bytes());
    let mut first = [0_u8; 8];
    first.copy_from_slice(&digest[..8]);
    ratio_keeps_bits(ratio, u64::from_be_bytes(first))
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

    /// Whether this scorer grades the run: it is in the [`sampled`] share and matches the
    /// filter, if any. The caller has already checked that the run's trace was kept, if
    /// it has one.
    #[must_use]
    pub fn selects(
        &self,
        facts: &RunFacts<'_>,
        trace_id: Option<&TraceId>,
        run_id: &RunId,
    ) -> bool {
        sampled(self.sample, trace_id, run_id)
            && self
                .filter
                .as_ref()
                .is_none_or(|filter| filter.matches(facts))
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

/// The work of grading one finished run, to send through a
/// [`Queue`](crate::connector::Queue) (RFC 0017, online scoring rule 4; no worker sends
/// or reads it yet, since runs' messages are not stored until RFC 0014's content
/// capture). It carries ids only: the worker reads the run's messages (and spans, when
/// traced) in `tenant_id` and writes the scores there. Check it with
/// [`validate`](Self::validate); the worker does before it runs a job.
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
    #[schemars(length(min = 1, max = MAX_JOB_SCORERS), extend("uniqueItems" = true))]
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

/// Body of `POST /v1/scorers/{name}/backfill`: scores the runs of stored traces again. The
/// route comes with content capture (RFC 0017, online scoring rule 6).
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
/// The route comes with content capture (RFC 0017, online scoring rule 6).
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

/// Checks a set of online scorers, for an agent or an [`OnlineRun`]: 1 to
/// [`MAX_JOB_SCORERS`] of them (`invalid_input` otherwise), distinct by name (`conflict`
/// otherwise; a queued [`OnlineScoreJob`] read from the wire answers `invalid_input` for
/// the same fault, since there it is the sender's input).
pub fn check_scorer_set(scorers: &[OnlineScorer]) -> Result<()> {
    check_count_up_to("a set of online scorers", scorers.len(), MAX_JOB_SCORERS)?;
    let mut names = std::collections::HashSet::new();
    match scorers
        .iter()
        .map(OnlineScorer::name)
        .find(|name| !names.insert(*name))
    {
        Some(repeated) => Err(Error::conflict(format!(
            "online scorer `{repeated}` is given twice"
        ))),
        None => Ok(()),
    }
}

/// A finished run handed to online scoring (RFC 0017, rule 1), with the scorers that
/// selected it. Not a wire type: it stays in the process. The agent builds it once the run
/// completed, its spans were exported, and at least one of its [`OnlineScorer`]s
/// [`selects`](OnlineScorer::selects) it.
///
/// For a run that was suspended and resumed, the trace and root span ids are those of its
/// last segment, while the messages are the whole run's: its input (the thread's history
/// included) and every message it added, in both segments.
#[derive(Debug, Clone)]
pub struct OnlineRun {
    run: Run,
    messages: Vec<Message>,
    spans: Vec<SpanRecord>,
    scorers: Vec<OnlineScorer>,
}

impl OnlineRun {
    /// A run to score with `scorers`: `invalid_input` when there are none or more than
    /// [`MAX_JOB_SCORERS`], `conflict` when two share a name.
    ///
    /// `messages` is the conversation the scorers read: the run's input, then its new
    /// messages. `spans` are the run's spans as exported, empty without tracing.
    pub fn new(
        run: Run,
        messages: Vec<Message>,
        spans: Vec<SpanRecord>,
        scorers: Vec<OnlineScorer>,
    ) -> Result<Self> {
        check_scorer_set(&scorers)?;
        Ok(Self {
            run,
            messages,
            spans,
            scorers,
        })
    }

    /// The run, with its ids, its trace and root span ids (when traced) and its owner.
    #[must_use]
    pub const fn run(&self) -> &Run {
        &self.run
    }

    /// The conversation the scorers read: the run's input, then its new messages.
    #[must_use]
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// The run's spans, as exported; empty without tracing.
    #[must_use]
    pub fn spans(&self) -> &[SpanRecord] {
        &self.spans
    }

    /// The scorers that selected the run: 1 to [`MAX_JOB_SCORERS`], distinct by name.
    #[must_use]
    pub fn scorers(&self) -> &[OnlineScorer] {
        &self.scorers
    }

    /// The parts, in the order of [`new`](Self::new).
    #[must_use]
    pub fn into_parts(self) -> (Run, Vec<Message>, Vec<SpanRecord>, Vec<OnlineScorer>) {
        (self.run, self.messages, self.spans, self.scorers)
    }
}

/// What became of a run handed to [`OnlineScoring::submit`]. A variant added later is a
/// run that was not taken: treat it like [`Full`](Self::Full).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
#[non_exhaustive]
pub enum Handoff {
    /// The worker took the run; it is scored later, off the run's path.
    Accepted,
    /// The worker's queue is full: the run is dropped, and counted. Nothing waits.
    Full,
    /// The worker has shut down: the run is dropped.
    Closed,
}

/// Takes finished runs to score, off the run's path (RFC 0017, rule 1). The agent calls
/// [`submit`](Self::submit) after a run completes; `krusta-evals` has the worker.
///
/// Contract: `submit` never waits (no lock held across I/O, no `await`) and never fails
/// the run: a full or closed worker answers [`Handoff::Full`] or [`Handoff::Closed`] and
/// drops the run.
///
/// ```
/// use std::sync::Mutex;
///
/// use krusta_core::online::{Handoff, OnlineRun, OnlineScoring};
///
/// /// Keeps the runs, for a test.
/// #[derive(Debug, Default)]
/// struct Collect(Mutex<Vec<OnlineRun>>);
///
/// impl OnlineScoring for Collect {
///     fn submit(&self, run: OnlineRun) -> Handoff {
///         match self.0.lock() {
///             Ok(mut runs) => {
///                 runs.push(run);
///                 Handoff::Accepted
///             }
///             Err(_) => Handoff::Closed,
///         }
///     }
/// }
/// ```
pub trait OnlineScoring: Send + Sync + fmt::Debug {
    /// Hands `run` over, without waiting.
    fn submit(&self, run: OnlineRun) -> Handoff;
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<OnlineScorer>();
    assert_send_sync::<EligibilityFilter>();
    assert_send_sync::<OnlineRun>();
    assert_send_sync::<std::sync::Arc<dyn OnlineScoring>>();
};

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::score::{
        ScoreDirection, ScoreInput, ScoreResult, ScoreValue, ScorerInfo, ScorerKind,
    };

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

    struct Always(ScorerInfo);
    #[async_trait::async_trait]
    impl Scorer for Always {
        fn info(&self) -> &ScorerInfo {
            &self.0
        }
        async fn score(&self, _: &ScoreInput) -> Result<ScoreResult> {
            Ok(self.0.score(ScoreValue::ONE).into())
        }
    }

    fn facts_with<'a>(
        tenant: &'a TenantId,
        agent: &'a AgentId,
        values: Option<&'a Map<String, Value>>,
    ) -> RunFacts<'a> {
        RunFacts::new(tenant, agent).with_values(values)
    }

    fn eq(name: &str, value: Value) -> EligibilityFilter {
        EligibilityFilter::Eq {
            field: field(name),
            value,
        }
    }

    /// Calls `check` with a run of `support` in `acme` on thread `t1`, with context values.
    fn with_facts(check: impl FnOnce(&RunFacts<'_>)) {
        let tenant = TenantId::try_from("acme").unwrap();
        let agent = AgentId::try_from("support").unwrap();
        let thread = ThreadId::try_from("t1").unwrap();
        let values = json!({"tier": 3, "plan": "pro", "gone": null, "tags": [1, {"a": 2}]});
        let values = values.as_object().unwrap();
        let facts = facts_with(&tenant, &agent, Some(values)).with_thread(Some(&thread));
        check(&facts);
    }

    #[test]
    fn comparisons_read_ids_and_context() {
        with_facts(|facts| {
            let yes = [
                eq("tenant_id", json!("acme")),
                eq("agent_id", json!("support")),
                eq("thread_id", json!("t1")),
                eq("context.tier", json!(3.0)),
                eq("context.tags", json!([1.0, {"a": 2.0}])),
                EligibilityFilter::Ne {
                    field: field("context.plan"),
                    value: json!("free"),
                },
                EligibilityFilter::Gt {
                    field: field("context.tier"),
                    value: 2.5,
                },
                EligibilityFilter::Gte {
                    field: field("context.tier"),
                    value: 3.0,
                },
                EligibilityFilter::Lt {
                    field: field("context.tier"),
                    value: 4.0,
                },
                EligibilityFilter::Lte {
                    field: field("context.tier"),
                    value: 3.0,
                },
                EligibilityFilter::In {
                    field: field("context.plan"),
                    values: vec![json!("x"), json!("pro")],
                },
                exists("context.gone"),
                EligibilityFilter::Not {
                    filter: Box::new(exists("user_id")),
                },
                EligibilityFilter::And {
                    filters: vec![exists("context.tier"), exists("thread_id")],
                },
                EligibilityFilter::Or {
                    filters: vec![exists("project_id"), exists("thread_id")],
                },
            ];
            for filter in yes {
                assert!(filter.matches(facts), "{filter:?}");
            }
        });
    }

    #[test]
    fn comparisons_on_other_or_missing_values_are_false() {
        with_facts(|facts| {
            let no = [
                eq("tenant_id", json!("other")),
                eq("context.tier", json!("3")),
                eq("context.tags", json!([1, {"a": 2, "b": 3}])),
                EligibilityFilter::Ne {
                    field: field("project_id"),
                    value: json!("p"),
                },
                EligibilityFilter::Ne {
                    field: field("context.missing"),
                    value: json!(1),
                },
                EligibilityFilter::Gt {
                    field: field("context.tier"),
                    value: 3.0,
                },
                EligibilityFilter::Lt {
                    field: field("context.plan"),
                    value: 9.0,
                },
                EligibilityFilter::Gte {
                    field: field("context.missing"),
                    value: 0.0,
                },
                EligibilityFilter::In {
                    field: field("context.plan"),
                    values: vec![json!("x")],
                },
                exists("resource_id"),
                exists("context.missing"),
                EligibilityFilter::And {
                    filters: vec![exists("context.tier"), exists("user_id")],
                },
                EligibilityFilter::Or {
                    filters: vec![exists("project_id"), exists("user_id")],
                },
                EligibilityFilter::Unknown,
            ];
            for filter in no {
                assert!(!filter.matches(facts), "{filter:?}");
            }
        });
    }

    #[test]
    fn large_integers_compare_exactly() {
        assert!(json_eq(
            &json!(9_007_199_254_740_993_u64),
            &json!(9_007_199_254_740_993_u64)
        ));
        assert!(!json_eq(
            &json!(9_007_199_254_740_993_u64),
            &json!(9_007_199_254_740_992_u64)
        ));
        assert!(!json_eq(&json!(u64::MAX), &json!(-1)));
        assert!(json_eq(&json!(-3), &json!(-3.0)));
        assert!(json_eq(&json!(u64::MAX), &json!(u64::MAX)));
    }

    #[test]
    fn unknown_context_matches_no_context_field() {
        let tenant = TenantId::try_from("acme").unwrap();
        let agent = AgentId::try_from("support").unwrap();
        let facts = facts_with(&tenant, &agent, None);
        assert!(!exists("context.tier").matches(&facts));
        let filter = EligibilityFilter::Not {
            filter: Box::new(exists("context.tier")),
        };
        assert!(filter.matches(&facts), "not of a missing field is true");
    }

    #[test]
    fn facts_from_context_take_the_caller() {
        let user = UserId::try_from("ana").unwrap();
        let mut context = RequestContext::for_user(user);
        context.values.insert("plan".into(), json!("pro"));
        let agent = AgentId::try_from("support").unwrap();
        let facts = RunFacts::from_context(&context, &agent);
        assert!(eq("user_id", json!("ana")).matches(&facts));
        assert!(eq("tenant_id", json!(context.caller.scope.tenant_id.as_str())).matches(&facts));
        assert!(eq("context.plan", json!("pro")).matches(&facts));
    }

    #[test]
    fn reads_context_finds_context_fields_at_any_depth() {
        assert!(!exists("thread_id").reads_context());
        assert!(exists("context.a").reads_context());
        let nested = EligibilityFilter::Not {
            filter: Box::new(EligibilityFilter::Or {
                filters: vec![exists("thread_id"), eq("context.a", json!(1))],
            }),
        };
        assert!(nested.reads_context());
        assert!(
            !EligibilityFilter::And {
                filters: vec![exists("agent_id")]
            }
            .reads_context()
        );
    }

    #[test]
    fn sampling_is_deterministic_and_nested() {
        let half = SampleRatio::try_from(0.5).unwrap();
        let tenth = SampleRatio::try_from(0.1).unwrap();
        let runs: Vec<RunId> = (0..2000)
            .map(|i| RunId::try_from(format!("run_{i}")).unwrap())
            .collect();
        let kept = runs.iter().filter(|run| sampled(half, None, run)).count();
        assert!(
            (800..1200).contains(&kept),
            "about half without a trace: {kept}"
        );
        for run in &runs {
            assert_eq!(sampled(half, None, run), sampled(half, None, run));
            if sampled(tenth, None, run) {
                assert!(sampled(half, None, run), "a lower rate keeps a subset");
            }
        }
        // Fixed vectors, so other languages can check the rule: the first 8 bytes of the
        // SHA-256 of `run_1` are 0x37ddff8ee13f1e57 (0.2182 of 2^64), of `run_2`
        // 0xd7cb4b25c8f391d8 (0.8429).
        let ratio = |r: f64| SampleRatio::try_from(r).unwrap();
        let run_1 = RunId::try_from("run_1").unwrap();
        let run_2 = RunId::try_from("run_2").unwrap();
        assert!(sampled(ratio(0.22), None, &run_1));
        assert!(!sampled(ratio(0.21), None, &run_1));
        assert!(sampled(ratio(0.85), None, &run_2));
        assert!(!sampled(ratio(0.84), None, &run_2));
        // With a trace, the decision is the trace sampler's, whatever the run id.
        let trace = TraceId::try_from("0af7651916cd43dd8448eb211c80319c").unwrap();
        let sampler = crate::trace::Sampler::Ratio(half);
        let expected = sampler.should_sample(&crate::trace::SamplingContext::new(&trace, None));
        assert!(
            runs.iter()
                .all(|run| sampled(half, Some(&trace), run) == expected)
        );
    }

    fn always(name: &str) -> OnlineScorer {
        let info = ScorerInfo::new(
            ScorerName::try_from(name).unwrap(),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "always 1",
        );
        OnlineScorer::new(Arc::new(Always(info)), SampleRatio::try_from(1.0).unwrap())
    }

    #[test]
    fn online_runs_need_distinct_scorers() {
        let run = || Run::for_agent(AgentId::try_from("support").unwrap());
        let made = |scorers| OnlineRun::new(run(), Vec::new(), Vec::new(), scorers);
        let err = made(Vec::new()).unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::InvalidInput);
        let err = made(vec![always("a"), always("b"), always("a")]).unwrap_err();
        assert_eq!(err.code(), crate::error::ErrorCode::Conflict);
        let too_many = (0..=MAX_JOB_SCORERS)
            .map(|i| always(&format!("s{i}")))
            .collect();
        assert_eq!(
            made(too_many).unwrap_err().code(),
            crate::error::ErrorCode::InvalidInput
        );
        let ok = made(vec![always("a"), always("b")]).unwrap();
        let names: Vec<&str> = ok.scorers().iter().map(|s| s.name().as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        let (_, messages, spans, scorers) = ok.into_parts();
        assert!(messages.is_empty() && spans.is_empty());
        assert_eq!(scorers.len(), 2);
    }

    #[test]
    fn scorers_select_sampled_matching_runs() {
        let tenant = TenantId::try_from("acme").unwrap();
        let agent = AgentId::try_from("support").unwrap();
        let facts = RunFacts::new(&tenant, &agent);
        let run = RunId::try_from("run_1").unwrap();
        let all = SampleRatio::try_from(1.0).unwrap();
        let info = ScorerInfo::new(
            ScorerName::try_from("always").unwrap(),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
            "always 1",
        );
        let scorer: Arc<dyn Scorer> = Arc::new(Always(info));
        let plain = OnlineScorer::new(Arc::clone(&scorer), all);
        assert!(plain.selects(&facts, None, &run));
        let filtered = plain
            .clone()
            .with_filter(eq("agent_id", json!("other")))
            .unwrap();
        assert!(!filtered.selects(&facts, None, &run));
        let none = OnlineScorer::new(scorer, SampleRatio::try_from(0.0).unwrap());
        assert!(!none.selects(&facts, None, &run));
    }
}
