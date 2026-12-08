//! Experiments: one run of a target over a dataset version, scored item by item
//! (RFC 0017, "Experiments").
//!
//! An [`Experiment`] runs its [`ExperimentTarget`] on every item of a dataset version
//! and stores one [`ItemResult`] per item; observers and the event stream see its
//! [`ExperimentEvent`]s, and an [`ExperimentComparison`] sets 2 to 10 experiments side by
//! side. [`ExperimentRef`] names the item a run belongs to, and [`ItemFailure`] says why
//! an item failed. These are the types; the store and the runner build on them.
//!
//! ```
//! use krusta_core::experiment::{ItemFailure, ItemFailureKind};
//!
//! let failure = ItemFailure::new(ItemFailureKind::ToolNotMocked, "`search` has no mock");
//! let json = serde_json::to_value(&failure)?;
//! assert_eq!(json["kind"]["type"], "tool_not_mocked");
//! # Ok::<(), serde_json::Error>(())
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::dataset::{
    DatasetVersion, MAX_NAME_CHARS, MAX_PURGED_TRACE_IDS, ToolMockReport, UnmockedToolPolicy,
    check_size,
};
use crate::error::{Error, ErrorCode, Result};
use crate::id::{
    AgentId, DatasetId, DatasetItemId, ExperimentId, RunId, ScorerName, TenantId, WorkerId,
};
use crate::page::{Page, PageRequest};
use crate::run::{AgentVersion, Usage};
use crate::score::{ScoreDirection, ScoreResult};
use crate::time::Timestamp;
use crate::trace::TraceId;

mod compare;

pub use compare::check_compared;

/// The experiment item a run belongs to. Stored on the run, so recovery skips it, online
/// scoring ignores it, and the trace shows where it came from.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ExperimentRef {
    /// The experiment.
    pub experiment_id: ExperimentId,
    /// The dataset item the run is for.
    pub item_id: DatasetItemId,
}

impl ExperimentRef {
    /// The run of `item_id` in `experiment_id`.
    pub fn new(experiment_id: ExperimentId, item_id: DatasetItemId) -> Self {
        Self {
            experiment_id,
            item_id,
        }
    }
}

/// Why an experiment item failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemFailure {
    /// What went wrong.
    pub kind: ItemFailureKind,
    /// A message for people: names the tool or the hook, never a secret.
    pub message: String,
}

impl ItemFailure {
    /// A failure of `kind`.
    pub fn new(kind: ItemFailureKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

/// What made an experiment item fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemFailureKind {
    /// The target returned an error (`code` says which).
    Target {
        /// The error's code.
        code: ErrorCode,
    },
    /// A call's arguments matched no unused mock of its tool.
    MockMismatch,
    /// Every mock of the tool was used.
    MockExhausted,
    /// The tool has no mock and unmocked tools are denied.
    ToolNotMocked,
    /// The attempt ran past the item timeout.
    Timeout,
    /// A `before_each` or `after_each` hook failed.
    Hook,
    /// The target calls tools but cannot serve mocks, and the item needs them.
    MocksUnsupported,
    /// The run tried to wait (an approval, a sleep, a signal) during an experiment.
    WaitInExperiment,
    /// A kind added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ItemFailureKind {
    /// Whether the failure comes from the item's
    /// [`MockSet`](crate::dataset::MockSet) (`mock_mismatch`, `mock_exhausted` or
    /// `tool_not_mocked`). A run that stopped on one failed with
    /// [`ErrorCode::MockFailed`]; an unreadable mock fails the item before any run.
    /// Running the item again gives the same answer, so it is never retried.
    ///
    /// ```
    /// use krusta_core::experiment::ItemFailureKind;
    ///
    /// assert!(ItemFailureKind::MockExhausted.is_mock_failure());
    /// assert!(!ItemFailureKind::Timeout.is_mock_failure());
    /// ```
    pub const fn is_mock_failure(self) -> bool {
        matches!(
            self,
            Self::MockMismatch | Self::MockExhausted | Self::ToolNotMocked
        )
    }
}

/// Most scorers an experiment names.
pub const MAX_EXPERIMENT_SCORERS: usize = 20;
/// Most experiments one comparison reads: a baseline and up to 9 others.
pub const MAX_COMPARED_EXPERIMENTS: usize = 10;
/// Most items of one comparison page.
pub const MAX_COMPARISON_ITEMS: u32 = 100;
/// Largest serialized [`CreateExperimentRequest`] (its metadata included): 256 KiB.
pub const MAX_EXPERIMENT_REQUEST_BYTES: usize = 256 * 1024;

/// One run of a target over a dataset version, scored item by item.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct Experiment {
    /// The tenant the experiment lives in.
    pub tenant_id: TenantId,
    /// Unique id in the tenant.
    pub id: ExperimentId,
    /// Display name, for example `support-v2 on sonnet`; 1 to 200 characters.
    pub name: String,
    /// The dataset it runs on.
    pub dataset_id: DatasetId,
    /// The dataset version it runs on, fixed when it starts.
    pub dataset_version: DatasetVersion,
    /// What runs on each item.
    pub target: ExperimentTarget,
    /// Scorers applied to every item (unless the item narrows them).
    pub scorers: Vec<ScorerName>,
    /// Limits and policies.
    pub config: ExperimentConfig,
    /// Where it is in its life.
    pub status: ExperimentStatus,
    /// Set by a cancel request: the owning server cancels the running items and starts
    /// no new one.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancel_requested: bool,
    /// Why it failed; set exactly when `status` is `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ExperimentError>,
    /// Counters and aggregates, updated as items finish.
    #[serde(default)]
    pub summary: ExperimentSummary,
    /// Anything the caller attached.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// Creation time.
    pub created_at: Timestamp,
    /// When it moved to `running`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    /// When it reached a terminal status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
}

impl Experiment {
    /// A `pending` experiment created now from `request`, in `tenant`, on
    /// `dataset_version` (the request's, or the dataset's latest version). Call
    /// [`CreateExperimentRequest::validate`] first.
    ///
    /// ```
    /// use krusta_core::dataset::DatasetVersion;
    /// use krusta_core::experiment::{CreateExperimentRequest, Experiment, ExperimentStatus, ExperimentTarget};
    /// use krusta_core::id::{AgentId, DatasetId, ExperimentId, ScorerName, TenantId};
    ///
    /// let request = CreateExperimentRequest::new(
    ///     "support-v2",
    ///     DatasetId::try_from("ds_1")?,
    ///     ExperimentTarget::agent(AgentId::try_from("support")?),
    ///     vec![ScorerName::try_from("exact_match")?],
    /// );
    /// request.validate()?;
    /// let experiment = Experiment::from_request(
    ///     TenantId::local(),
    ///     ExperimentId::generate(),
    ///     request,
    ///     DatasetVersion::FIRST,
    /// );
    /// assert_eq!(experiment.status, ExperimentStatus::Pending);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn from_request(
        tenant_id: TenantId,
        id: ExperimentId,
        request: CreateExperimentRequest,
        dataset_version: DatasetVersion,
    ) -> Self {
        Self {
            tenant_id,
            id,
            name: request.name,
            dataset_id: request.dataset_id,
            dataset_version,
            target: request.target,
            scorers: request.scorers,
            config: request.config.unwrap_or_default(),
            status: ExperimentStatus::Pending,
            cancel_requested: false,
            error: None,
            summary: ExperimentSummary::default(),
            metadata: request.metadata,
            created_at: Timestamp::now(),
            started_at: None,
            finished_at: None,
        }
    }
}

impl Experiment {
    /// Applies a move to `to` at `now`, already checked with [`check_transition`]: sets
    /// `started_at` on the move to `running`, `finished_at` on the move to a terminal
    /// status, and `error` on the move to `failed` (ignored otherwise). Every
    /// [`ExperimentStore`](crate::connector::ExperimentStore) changes the record with it.
    ///
    /// ```
    /// # use krusta_core::dataset::DatasetVersion;
    /// # use krusta_core::experiment::{CreateExperimentRequest, Experiment, ExperimentTarget};
    /// # use krusta_core::id::{AgentId, DatasetId, ExperimentId, ScorerName, TenantId};
    /// use krusta_core::experiment::ExperimentStatus;
    /// use krusta_core::time::Timestamp;
    ///
    /// # let request = CreateExperimentRequest::new(
    /// #     "baseline",
    /// #     DatasetId::try_from("ds_1")?,
    /// #     ExperimentTarget::agent(AgentId::try_from("support")?),
    /// #     vec![ScorerName::try_from("exact_match")?],
    /// # );
    /// # let mut experiment = Experiment::from_request(TenantId::local(), ExperimentId::generate(), request, DatasetVersion::FIRST);
    /// experiment.apply_transition(ExperimentStatus::Running, None, Timestamp(5));
    /// assert_eq!((experiment.status, experiment.started_at), (ExperimentStatus::Running, Some(Timestamp(5))));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn apply_transition(
        &mut self,
        to: ExperimentStatus,
        error: Option<ExperimentError>,
        now: Timestamp,
    ) {
        self.status = to;
        match to {
            ExperimentStatus::Running => self.started_at = Some(now),
            ExperimentStatus::Failed => {
                self.error = error;
                self.finished_at = Some(now);
            }
            ExperimentStatus::Completed | ExperimentStatus::Cancelled => {
                self.finished_at = Some(now);
            }
            // `check_transition` admits no move to these.
            ExperimentStatus::Pending | ExperimentStatus::Unknown => {}
        }
    }
}

/// What an experiment runs on each item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentTarget {
    /// An agent of the app.
    Agent {
        /// The agent.
        agent_id: AgentId,
        /// The agent version that ran (RFC 0012), once known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<AgentVersion>,
    },
    /// A workflow (Phase 4). Accepted on the wire; running it answers `unsupported`.
    Workflow {
        /// The workflow.
        workflow_id: String,
    },
    /// A scorer, to calibrate it: each item's `input` is a `ScoreInput` and its
    /// `ground_truth` the score a person gave.
    Scorer {
        /// The scorer under calibration.
        scorer: ScorerName,
    },
    /// Code that is not registered in the app (a closure in `cargo test`), named by the
    /// caller.
    Custom {
        /// The caller's name for it.
        name: String,
    },
    /// A target added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ExperimentTarget {
    /// An agent target whose version is not known yet.
    pub fn agent(agent_id: AgentId) -> Self {
        Self::Agent {
            agent_id,
            version: None,
        }
    }

    /// `invalid_input` for an `unknown` target, or a workflow id or custom name that is
    /// empty or longer than 200 characters.
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Agent { .. } | Self::Scorer { .. } => Ok(()),
            Self::Workflow { workflow_id: name } | Self::Custom { name } => {
                check_name("a target name", name)
            }
            Self::Unknown => Err(Error::invalid_input("unknown experiment target type")),
        }
    }
}

/// Limits and policies of an experiment. Build it with [`ExperimentConfig::builder`],
/// which refuses values out of range; read from the wire, check it with
/// [`validate`](Self::validate).
///
/// ```
/// use std::time::Duration;
/// use krusta_core::experiment::ExperimentConfig;
///
/// let config = ExperimentConfig::builder()
///     .concurrency(8)
///     .item_timeout(Duration::from_secs(120))
///     .build()?;
/// assert_eq!(config.item_timeout_ms, 120_000);
/// assert!(ExperimentConfig::builder().concurrency(0).build().is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
#[non_exhaustive]
pub struct ExperimentConfig {
    /// Items running at once. 1 to 64, default 4.
    pub concurrency: u32,
    /// Time for one attempt of the target on one item. 1 second to 1 hour, default 5
    /// minutes.
    pub item_timeout_ms: u64,
    /// Time for one scorer on one item, counted separately, so a slow judge never fails
    /// a target that finished. 1 second to 10 minutes, default 60 seconds.
    pub scorer_timeout_ms: u64,
    /// Time for each hook call. 1 second to 10 minutes, default 60 seconds.
    pub hook_timeout_ms: u64,
    /// Extra attempts for an item whose target failed with a retryable error. 0 to 5,
    /// default 1. Never retried: mock failures, an attempt that ran past
    /// `item_timeout_ms`, cancellation, an attempt that made a live tool call, and any
    /// attempt of a target that calls tools without serving mocks (nothing says whether
    /// it ran one).
    pub max_retries: u32,
    /// Default for items that do not set their own.
    pub unmocked_tool_policy: UnmockedToolPolicy,
    /// What is stored for each item.
    pub persistence: Persistence,
}

const SECOND_MS: u64 = 1000;
const MINUTE_MS: u64 = 60 * SECOND_MS;

impl Default for ExperimentConfig {
    fn default() -> Self {
        Self {
            concurrency: 4,
            item_timeout_ms: 5 * MINUTE_MS,
            scorer_timeout_ms: MINUTE_MS,
            hook_timeout_ms: MINUTE_MS,
            max_retries: 1,
            unmocked_tool_policy: UnmockedToolPolicy::Deny,
            persistence: Persistence::Full,
        }
    }
}

impl ExperimentConfig {
    /// A builder starting from the defaults.
    pub fn builder() -> ExperimentConfigBuilder {
        ExperimentConfigBuilder(Self::default())
    }

    /// `invalid_input` naming the first value out of range, or for an `unknown`
    /// `unmocked_tool_policy` or `persistence` (those stand only for values read back
    /// from a newer version).
    pub fn validate(&self) -> Result<()> {
        check_range("concurrency", self.concurrency.into(), 1, 64)?;
        check_range(
            "item_timeout_ms",
            self.item_timeout_ms,
            SECOND_MS,
            60 * MINUTE_MS,
        )?;
        check_range(
            "scorer_timeout_ms",
            self.scorer_timeout_ms,
            SECOND_MS,
            10 * MINUTE_MS,
        )?;
        check_range(
            "hook_timeout_ms",
            self.hook_timeout_ms,
            SECOND_MS,
            10 * MINUTE_MS,
        )?;
        check_range("max_retries", self.max_retries.into(), 0, 5)?;
        if self.unmocked_tool_policy == UnmockedToolPolicy::Unknown {
            return Err(Error::invalid_input("unknown unmocked_tool_policy"));
        }
        if self.persistence == Persistence::Unknown {
            return Err(Error::invalid_input("unknown persistence"));
        }
        Ok(())
    }
}

/// Builds an [`ExperimentConfig`]; [`build`](Self::build) checks every value.
#[derive(Debug, Clone)]
#[must_use]
pub struct ExperimentConfigBuilder(ExperimentConfig);

impl ExperimentConfigBuilder {
    /// Items running at once: 1 to 64.
    pub fn concurrency(mut self, concurrency: u32) -> Self {
        self.0.concurrency = concurrency;
        self
    }

    /// Time for one attempt of the target on one item: 1 second to 1 hour.
    pub fn item_timeout(mut self, timeout: Duration) -> Self {
        self.0.item_timeout_ms = millis(timeout);
        self
    }

    /// Time for one scorer on one item: 1 second to 10 minutes.
    pub fn scorer_timeout(mut self, timeout: Duration) -> Self {
        self.0.scorer_timeout_ms = millis(timeout);
        self
    }

    /// Time for each hook call: 1 second to 10 minutes.
    pub fn hook_timeout(mut self, timeout: Duration) -> Self {
        self.0.hook_timeout_ms = millis(timeout);
        self
    }

    /// Extra attempts for a retryable failure: 0 to 5.
    pub fn max_retries(mut self, retries: u32) -> Self {
        self.0.max_retries = retries;
        self
    }

    /// What tools without mocks do, for items that do not say.
    pub fn unmocked_tool_policy(mut self, policy: UnmockedToolPolicy) -> Self {
        self.0.unmocked_tool_policy = policy;
        self
    }

    /// What is stored for each item.
    pub fn persistence(mut self, persistence: Persistence) -> Self {
        self.0.persistence = persistence;
        self
    }

    /// The config, or `invalid_input` naming the first value out of range.
    pub fn build(self) -> Result<ExperimentConfig> {
        self.0.validate()?;
        Ok(self.0)
    }
}

/// Whole milliseconds; a duration too long for `u64` saturates, which `validate` then
/// refuses as out of range.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn check_range(field: &str, value: u64, min: u64, max: u64) -> Result<()> {
    if (min..=max).contains(&value) {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "`{field}` is {min} to {max}, not {value}"
        )))
    }
}

fn check_name(what: &str, name: &str) -> Result<()> {
    if (1..=MAX_NAME_CHARS).contains(&name.chars().count()) {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "{what} is 1 to {MAX_NAME_CHARS} characters"
        )))
    }
}

/// What an experiment stores for each item.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Persistence {
    /// Output, scores, trace link and mock report.
    #[default]
    Full,
    /// Status and scores (value and label only: no `reason` and no `details`, and a
    /// `not_scorable` reason reads "redacted"), no output. The trace link stays.
    ScoresOnly,
    /// A mode added by a newer version: acts as `scores_only`.
    #[serde(other)]
    Unknown,
}

impl Persistence {
    /// Whether outputs and score reasons are stored. Only `full` stores them; `unknown`
    /// stores less, never more.
    pub const fn keeps_output(self) -> bool {
        matches!(self, Self::Full)
    }
}

/// Where an experiment is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentStatus {
    /// Created, not started yet.
    Pending,
    /// Items are running.
    Running,
    /// Every item ran.
    Completed,
    /// It stopped on an error (see [`Experiment::error`]).
    Failed,
    /// It was cancelled.
    Cancelled,
    /// A status added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ExperimentStatus {
    /// Whether nothing moves it any more. `unknown` counts as terminal, so this version
    /// never runs or changes an experiment it cannot read.
    pub const fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending | Self::Running)
    }

    /// The wire name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }
}

/// Why an experiment failed: recovery's "server stopped", a hook error, a target that
/// cannot run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ExperimentError {
    /// What kind of error.
    pub code: ErrorCode,
    /// A message for people.
    pub message: String,
}

impl ExperimentError {
    /// An error with `code`.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl From<&Error> for ExperimentError {
    fn from(err: &Error) -> Self {
        Self::new(err.code(), err.message())
    }
}

/// Counters and aggregates of an experiment, updated as items finish.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
#[non_exhaustive]
pub struct ExperimentSummary {
    /// Items in the experiment.
    pub total: u64,
    /// Items whose target finished.
    pub completed: u64,
    /// Items that failed.
    pub failed: u64,
    /// Items cancelled.
    pub cancelled: u64,
    /// Per scorer, over the items it scored.
    pub scores: BTreeMap<ScorerName, ScoreAggregate>,
    /// Tokens used by the targets.
    pub usage: Usage,
    /// Wall time so far.
    pub duration_ms: u64,
}

/// One scorer's results over an experiment's items.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
#[non_exhaustive]
pub struct ScoreAggregate {
    /// Items with a value.
    pub count: u64,
    /// Items the scorer could not score.
    pub not_scorable: u64,
    /// Mean value; `None` when `count` is 0 (never NaN on the wire).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean: Option<f64>,
    /// Lowest value; `None` when `count` is 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    /// Highest value; `None` when `count` is 0.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}

impl ScoreAggregate {
    /// The aggregate of `results` (one scorer's results over items): values of `scored`
    /// results count, `not_scorable` ones are counted apart, and results of a type this
    /// version cannot read are skipped like `not_scorable`.
    ///
    /// ```
    /// use krusta_core::experiment::ScoreAggregate;
    /// use krusta_core::id::ScorerName;
    /// use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
    ///
    /// let name = ScorerName::from_static("exact_match");
    /// let score = |value| {
    ///     let direction = ScoreDirection::HigherIsBetter;
    ///     ScoreResult::Scored(Score::new(name.clone(), value, direction, ScorerKind::Code))
    /// };
    /// let results = [
    ///     score(ScoreValue::ONE),
    ///     score(ScoreValue::ZERO),
    ///     ScoreResult::not_scorable(name.clone(), "no answer"),
    /// ];
    /// let aggregate = ScoreAggregate::of(&results);
    /// assert_eq!((aggregate.count, aggregate.not_scorable), (2, 1));
    /// assert_eq!(aggregate.mean, Some(0.5));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn of<'a>(results: impl IntoIterator<Item = &'a ScoreResult>) -> Self {
        let mut tally = ScoreTally::default();
        for result in results {
            tally.add(result);
        }
        tally.aggregate()
    }
}

/// A [`ScoreAggregate`] built one result at a time, for a runner that does not keep every
/// result in memory: [`add`](Self::add) each result, read
/// [`aggregate`](Self::aggregate) at any point.
///
/// ```
/// use krusta_core::experiment::{ScoreAggregate, ScoreTally};
/// use krusta_core::id::ScorerName;
/// use krusta_core::score::{Score, ScoreDirection, ScoreResult, ScoreValue, ScorerKind};
///
/// let name = ScorerName::from_static("exact_match");
/// let direction = ScoreDirection::HigherIsBetter;
/// let results = [
///     ScoreResult::Scored(Score::new(name.clone(), ScoreValue::ONE, direction, ScorerKind::Code)),
///     ScoreResult::not_scorable(name, "no answer"),
/// ];
/// let mut tally = ScoreTally::default();
/// results.iter().for_each(|result| tally.add(result));
/// assert_eq!(tally.aggregate(), ScoreAggregate::of(&results));
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct ScoreTally {
    aggregate: ScoreAggregate,
    sum: f64,
}

impl ScoreTally {
    /// Counts one result: a `scored` value counts, any other result counts as
    /// `not_scorable`.
    pub fn add(&mut self, result: &ScoreResult) {
        let aggregate = &mut self.aggregate;
        match result {
            ScoreResult::Scored(score) => {
                let value = score.value.get();
                aggregate.count += 1;
                self.sum += value;
                aggregate.min = Some(aggregate.min.map_or(value, |min| min.min(value)));
                aggregate.max = Some(aggregate.max.map_or(value, |max| max.max(value)));
            }
            ScoreResult::NotScorable(_) | ScoreResult::Unknown => aggregate.not_scorable += 1,
        }
    }

    /// The aggregate of the results added so far.
    pub fn aggregate(&self) -> ScoreAggregate {
        let mut aggregate = self.aggregate.clone();
        if aggregate.count > 0 {
            #[expect(
                clippy::cast_precision_loss,
                reason = "an item count far below 2^52 converts exactly"
            )]
            let count = aggregate.count as f64;
            aggregate.mean = Some(self.sum / count);
        }
        aggregate
    }
}

/// The result of one item of an experiment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemResult {
    /// The experiment.
    pub experiment_id: ExperimentId,
    /// The item.
    pub item_id: DatasetItemId,
    /// The item revision that ran.
    pub item_version: DatasetVersion,
    /// How the item ended.
    pub status: ItemStatus,
    /// The target's output (for an agent: its final messages). Absent with
    /// `scores_only` persistence or when the target failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    /// Why the item failed, with status `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<ItemFailure>,
    /// One result per scorer of the item, `not_scorable` included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scores: Vec<ScoreResult>,
    /// Attempts made, from 1.
    pub attempts: u32,
    /// Set by the store on every write: the experiment's next sequence number, from 1.
    /// The SSE event id of the result.
    #[serde(default)]
    pub seq: u64,
    /// The run of the last attempt, for an agent target.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// The trace of the last attempt, when traced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// Which mocks were used, for a target that serves them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_mocks: Option<ToolMockReport>,
    /// Tokens used by the target.
    #[serde(default)]
    pub usage: Usage,
    /// Wall time of the item, every attempt and its scorers included.
    pub duration_ms: u64,
}

impl ItemResult {
    /// A result of `item_id` in `experiment_id` with no output, scores or links yet.
    pub fn new(
        experiment_id: ExperimentId,
        item_id: DatasetItemId,
        item_version: DatasetVersion,
        status: ItemStatus,
    ) -> Self {
        Self {
            experiment_id,
            item_id,
            item_version,
            status,
            output: None,
            failure: None,
            scores: Vec::new(),
            attempts: 1,
            seq: 0,
            run_id: None,
            trace_id: None,
            tool_mocks: None,
            usage: Usage::default(),
            duration_ms: 0,
        }
    }

    /// A copy without `output`, which is never cloned (comparisons leave it out).
    pub(crate) fn without_output(&self) -> Self {
        Self {
            experiment_id: self.experiment_id.clone(),
            item_id: self.item_id.clone(),
            item_version: self.item_version,
            status: self.status,
            output: None,
            failure: self.failure.clone(),
            scores: self.scores.clone(),
            attempts: self.attempts,
            seq: self.seq,
            run_id: self.run_id.clone(),
            trace_id: self.trace_id.clone(),
            tool_mocks: self.tool_mocks.clone(),
            usage: self.usage,
            duration_ms: self.duration_ms,
        }
    }
}

/// How an item of an experiment ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemStatus {
    /// The target finished, whatever its scores.
    Completed,
    /// The target or a hook failed (see [`ItemResult::failure`]).
    Failed,
    /// The experiment was cancelled while the item ran.
    Cancelled,
    /// A status added by a newer version.
    #[serde(other)]
    Unknown,
}

/// An experiment's lifecycle, sent to observers and on the experiment's event stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentEvent {
    /// The experiment started.
    ExperimentStarted {
        /// The experiment, `running`.
        experiment: Box<Experiment>,
    },
    /// An attempt of an item started.
    ItemStarted {
        /// The item.
        item_id: DatasetItemId,
        /// The attempt, from 1.
        attempt: u32,
    },
    /// An item finished.
    ItemCompleted {
        /// Its result.
        result: Box<ItemResult>,
    },
    /// The experiment reached a terminal status.
    ExperimentFinished {
        /// The experiment.
        experiment: Box<Experiment>,
    },
    /// Events an observer missed because its channel was full.
    Dropped {
        /// How many.
        count: u64,
    },
    /// An event added by a newer version.
    #[serde(other)]
    Unknown,
}

/// Body of the request that starts an experiment on the server.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct CreateExperimentRequest {
    /// Display name, 1 to 200 characters.
    pub name: String,
    /// The dataset to run on.
    pub dataset_id: DatasetId,
    /// Default: the dataset's latest version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_version: Option<DatasetVersion>,
    /// What runs on each item. The server runs `agent` and `scorer` targets.
    pub target: ExperimentTarget,
    /// 1 to 20 distinct scorers.
    pub scorers: Vec<ScorerName>,
    /// Default: [`ExperimentConfig::default`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<ExperimentConfig>,
    /// Anything to keep with the experiment.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl CreateExperimentRequest {
    /// A request with the latest dataset version, default config and no metadata.
    pub fn new(
        name: impl Into<String>,
        dataset_id: DatasetId,
        target: ExperimentTarget,
        scorers: Vec<ScorerName>,
    ) -> Self {
        Self {
            name: name.into(),
            dataset_id,
            dataset_version: None,
            target,
            scorers,
            config: None,
            metadata: Map::new(),
        }
    }

    /// `invalid_input` for a name of 0 or more than 200 characters, an invalid target,
    /// 0 or more than 20 scorers or one named twice, a config value out of range, or a
    /// request larger than 256 KiB.
    pub fn validate(&self) -> Result<()> {
        check_name("an experiment name", &self.name)?;
        self.target.validate()?;
        if !(1..=MAX_EXPERIMENT_SCORERS).contains(&self.scorers.len()) {
            return Err(Error::invalid_input(format!(
                "an experiment has 1 to {MAX_EXPERIMENT_SCORERS} scorers"
            )));
        }
        let mut seen = BTreeSet::new();
        if let Some(twice) = self.scorers.iter().find(|name| !seen.insert(*name)) {
            return Err(Error::invalid_input(format!(
                "scorer `{twice}` is named twice"
            )));
        }
        if let Some(config) = &self.config {
            config.validate()?;
        }
        check_size("experiment request", self, MAX_EXPERIMENT_REQUEST_BYTES)
    }
}

/// Body of the request that compares experiments: a baseline and 1 to 9 others of the
/// same dataset, with one page of items.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct CompareExperimentsRequest {
    /// The experiment the others are compared with.
    pub baseline: ExperimentId,
    /// 1 to 9 other experiments, distinct, without the baseline.
    pub experiments: Vec<ExperimentId>,
    /// Items per page, 1 to 100; default 100.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// The `next_cursor` of the previous page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

impl CompareExperimentsRequest {
    /// Compares `experiments` with `baseline`, first page.
    pub fn new(baseline: ExperimentId, experiments: Vec<ExperimentId>) -> Self {
        Self {
            baseline,
            experiments,
            limit: None,
            cursor: None,
        }
    }

    /// `invalid_input` for 0 or more than 9 other experiments, one named twice or the
    /// baseline among them, or a limit outside 1 to 100.
    pub fn validate(&self) -> Result<()> {
        check_compared(&self.baseline, &self.experiments)?;
        if let Some(limit) = self.limit {
            check_range("limit", limit.into(), 1, MAX_COMPARISON_ITEMS.into())?;
        }
        Ok(())
    }

    /// The page this request reads.
    pub fn page(&self) -> PageRequest {
        PageRequest {
            limit: self.limit.unwrap_or(MAX_COMPARISON_ITEMS),
            cursor: self.cursor.clone(),
        }
    }
}

/// A comparison of 2 to 10 experiments on the same dataset, against the first one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ExperimentComparison {
    /// The experiment the others are compared with.
    pub baseline: ExperimentId,
    /// Every experiment, baseline first, in request order.
    pub experiments: Vec<Experiment>,
    /// Per scorer present in the baseline: each experiment's aggregate and its
    /// difference from the baseline.
    pub scorers: Vec<ScorerComparison>,
    /// Per item present in any experiment, by item id; one page of at most 100, whose
    /// results carry no `output`.
    pub items: Page<ItemComparison>,
}

/// One scorer across the compared experiments. Every list has one entry per
/// experiment, in the order of [`ExperimentComparison::experiments`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ScorerComparison {
    /// The scorer.
    pub scorer: ScorerName,
    /// Which way is better, from the first score of the scorer found, baseline results
    /// first; `unknown` (or no score at all) counts no item as improved or regressed.
    pub direction: ScoreDirection,
    /// `None` when an experiment did not use the scorer.
    pub aggregates: Vec<Option<ScoreAggregate>>,
    /// Mean minus the baseline's mean; `None` when either mean is `None`.
    pub mean_delta: Vec<Option<f64>>,
    /// Items better than in the baseline. An item counts only where both the baseline and
    /// the experiment have a value for the scorer (not `not_scorable`, not missing); the
    /// baseline's own entry compares it with itself, so it counts each item with a value
    /// as unchanged.
    pub improved: Vec<u64>,
    /// Items worse than in the baseline.
    pub regressed: Vec<u64>,
    /// Items within 1e-9 of the baseline.
    pub unchanged: Vec<u64>,
}

/// One item across the compared experiments.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ItemComparison {
    /// The item.
    pub item_id: DatasetItemId,
    /// In the order of [`ExperimentComparison::experiments`]; `None` when the experiment
    /// did not run the item.
    pub results: Vec<Option<ItemResult>>,
}

/// Most results one [`item_results_since`](crate::connector::ExperimentStore::item_results_since)
/// call returns, and most experiments one
/// [`list_lapsed_experiments`](crate::connector::ExperimentStore::list_lapsed_experiments)
/// call lists.
pub const MAX_EXPERIMENT_BATCH: u32 = 1000;

/// Checks a move of an experiment's status, for every
/// [`ExperimentStore`](crate::connector::ExperimentStore): `invalid_input` unless the move
/// is one of `pending` to `running`, `pending` or `running` to `failed` or `cancelled`,
/// and `running` to `completed`, or when `to` is `failed` without an `error`.
///
/// ```
/// use krusta_core::experiment::{ExperimentError, ExperimentStatus, check_transition};
/// use krusta_core::ErrorCode;
///
/// check_transition(ExperimentStatus::Pending, ExperimentStatus::Running, None)?;
/// assert!(check_transition(ExperimentStatus::Completed, ExperimentStatus::Running, None).is_err());
/// assert!(check_transition(ExperimentStatus::Running, ExperimentStatus::Failed, None).is_err());
/// let error = ExperimentError::new(ErrorCode::Timeout, "server stopped");
/// check_transition(ExperimentStatus::Running, ExperimentStatus::Failed, Some(&error))?;
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn check_transition(
    from: ExperimentStatus,
    to: ExperimentStatus,
    error: Option<&ExperimentError>,
) -> Result<()> {
    use ExperimentStatus::{Cancelled, Completed, Failed, Pending, Running};
    let allowed = matches!(
        (from, to),
        (Pending, Running | Failed | Cancelled) | (Running, Completed | Failed | Cancelled)
    );
    if !allowed {
        return Err(Error::invalid_input(format!(
            "an experiment cannot move from `{}` to `{}`",
            from.as_str(),
            to.as_str()
        )));
    }
    if to == Failed && error.is_none() {
        return Err(Error::invalid_input(
            "an experiment moved to `failed` needs an error",
        ));
    }
    Ok(())
}

/// `invalid_input` unless `limit` is 1 to [`MAX_EXPERIMENT_BATCH`].
pub fn check_experiment_limit(limit: u32) -> Result<()> {
    check_range("limit", limit.into(), 1, MAX_EXPERIMENT_BATCH.into())
}

/// The lease that one server holds on a running experiment.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExperimentLease {
    /// The experiment.
    pub experiment_id: ExperimentId,
    /// The worker that holds it.
    pub owner: WorkerId,
    /// When it lapses, by the store's clock.
    pub expires_at: Timestamp,
}

impl ExperimentLease {
    /// A lease of `experiment_id` held by `owner` until `expires_at`.
    pub fn new(experiment_id: ExperimentId, owner: WorkerId, expires_at: Timestamp) -> Self {
        Self {
            experiment_id,
            owner,
            expires_at,
        }
    }
}

/// What [`claim_experiment`](crate::connector::ExperimentStore::claim_experiment) did.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExperimentClaimOutcome {
    /// The caller now holds this lease.
    Claimed(ExperimentLease),
    /// Another worker holds this live lease; nothing changed.
    Held(ExperimentLease),
    /// The experiment is terminal; nothing changed.
    Finished,
}

/// The run trace ids of the item results that
/// [`purge_item_results`](crate::connector::ExperimentStore::purge_item_results) deleted.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PurgedResults {
    /// At most [`MAX_PURGED_TRACE_IDS`], sorted and distinct.
    pub trace_ids: Vec<TraceId>,
    /// Whether more ids existed than were returned.
    pub truncated: bool,
}

impl PurgedResults {
    /// `trace_ids`, sorted, distinct and cut at [`MAX_PURGED_TRACE_IDS`].
    pub fn new(trace_ids: impl IntoIterator<Item = TraceId>) -> Self {
        let mut trace_ids: Vec<TraceId> = trace_ids.into_iter().collect();
        trace_ids.sort_unstable();
        trace_ids.dedup();
        let truncated = trace_ids.len() > MAX_PURGED_TRACE_IDS;
        trace_ids.truncate(MAX_PURGED_TRACE_IDS);
        Self {
            trace_ids,
            truncated,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn failure_kinds_use_their_wire_names() -> Result<(), serde_json::Error> {
        let cases = [
            (
                ItemFailureKind::Target {
                    code: ErrorCode::Timeout,
                },
                json!({"type": "target", "code": "timeout"}),
            ),
            (
                ItemFailureKind::MockMismatch,
                json!({"type": "mock_mismatch"}),
            ),
            (
                ItemFailureKind::MockExhausted,
                json!({"type": "mock_exhausted"}),
            ),
            (
                ItemFailureKind::ToolNotMocked,
                json!({"type": "tool_not_mocked"}),
            ),
            (ItemFailureKind::Timeout, json!({"type": "timeout"})),
            (ItemFailureKind::Hook, json!({"type": "hook"})),
            (
                ItemFailureKind::MocksUnsupported,
                json!({"type": "mocks_unsupported"}),
            ),
            (
                ItemFailureKind::WaitInExperiment,
                json!({"type": "wait_in_experiment"}),
            ),
        ];
        for (kind, wire) in cases {
            assert_eq!(serde_json::to_value(kind)?, wire);
            assert_eq!(serde_json::from_value::<ItemFailureKind>(wire)?, kind);
        }
        Ok(())
    }

    #[test]
    fn unknown_failure_kinds_read_as_unknown() -> Result<(), serde_json::Error> {
        let kind: ItemFailureKind = serde_json::from_value(json!({"type": "from_the_future"}))?;
        assert_eq!(kind, ItemFailureKind::Unknown);
        Ok(())
    }

    fn scorer(name: &'static str) -> ScorerName {
        ScorerName::from_static(name)
    }

    fn request() -> Result<CreateExperimentRequest, crate::Error> {
        Ok(CreateExperimentRequest::new(
            "support-v2",
            DatasetId::try_from("ds_1")?,
            ExperimentTarget::agent(AgentId::try_from("support")?),
            vec![scorer("exact_match")],
        ))
    }

    #[test]
    fn config_bounds_are_inclusive_and_checked() {
        let ok = [
            ExperimentConfig::builder().concurrency(1),
            ExperimentConfig::builder().concurrency(64),
            ExperimentConfig::builder().item_timeout(Duration::from_secs(1)),
            ExperimentConfig::builder().item_timeout(Duration::from_secs(3600)),
            ExperimentConfig::builder().scorer_timeout(Duration::from_secs(600)),
            ExperimentConfig::builder().hook_timeout(Duration::from_secs(1)),
            ExperimentConfig::builder().scorer_timeout(Duration::from_secs(1)),
            ExperimentConfig::builder().hook_timeout(Duration::from_secs(600)),
            ExperimentConfig::builder().max_retries(0),
            ExperimentConfig::builder().max_retries(5),
        ];
        for builder in ok {
            assert!(builder.clone().build().is_ok(), "{builder:?}");
        }
        let bad = [
            ExperimentConfig::builder().concurrency(0),
            ExperimentConfig::builder().concurrency(65),
            ExperimentConfig::builder().item_timeout(Duration::from_millis(999)),
            ExperimentConfig::builder().item_timeout(Duration::from_secs(3601)),
            ExperimentConfig::builder().item_timeout(Duration::MAX),
            ExperimentConfig::builder().scorer_timeout(Duration::from_secs(601)),
            ExperimentConfig::builder().scorer_timeout(Duration::from_millis(999)),
            ExperimentConfig::builder().hook_timeout(Duration::ZERO),
            ExperimentConfig::builder().hook_timeout(Duration::from_secs(601)),
            ExperimentConfig::builder().max_retries(6),
            ExperimentConfig::builder().unmocked_tool_policy(UnmockedToolPolicy::Unknown),
            ExperimentConfig::builder().persistence(Persistence::Unknown),
        ];
        for builder in bad {
            let err = builder.clone().build().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{builder:?}");
        }
    }

    #[test]
    fn configs_read_missing_fields_as_defaults() -> Result<(), serde_json::Error> {
        let config: ExperimentConfig = serde_json::from_value(json!({"concurrency": 8}))?;
        assert_eq!(config.concurrency, 8);
        assert_eq!(config.item_timeout_ms, 300_000);
        assert_eq!(config.max_retries, 1);
        assert_eq!(config.unmocked_tool_policy, UnmockedToolPolicy::Deny);
        assert_eq!(config.persistence, Persistence::Full);
        // Out of range on the wire is caught by `validate`, never clamped.
        let wide: ExperimentConfig = serde_json::from_value(json!({"concurrency": 1000}))?;
        assert_eq!(wide.concurrency, 1000);
        assert!(wide.validate().is_err());
        Ok(())
    }

    #[test]
    fn unknown_wire_values_fail_closed() -> Result<(), serde_json::Error> {
        let persistence: Persistence = serde_json::from_value(json!("everything"))?;
        assert_eq!(persistence, Persistence::Unknown);
        assert!(!persistence.keeps_output());
        assert!(Persistence::Full.keeps_output());
        assert!(!Persistence::ScoresOnly.keeps_output());

        let target: ExperimentTarget = serde_json::from_value(json!({"type": "remote"}))?;
        assert_eq!(target, ExperimentTarget::Unknown);
        assert!(target.validate().is_err());
        Ok(())
    }

    #[test]
    fn statuses_use_their_wire_names_and_unknown_is_terminal() -> Result<(), serde_json::Error> {
        let status: ExperimentStatus = serde_json::from_value(json!("paused"))?;
        assert!(status.is_terminal());
        assert_eq!(status.as_str(), "unknown");
        for (status, name) in [
            (ExperimentStatus::Pending, "pending"),
            (ExperimentStatus::Running, "running"),
        ] {
            assert_eq!(status.as_str(), name);
            assert_eq!(serde_json::to_value(status)?, json!(name));
        }
        assert!(!ExperimentStatus::Pending.is_terminal());
        assert!(!ExperimentStatus::Running.is_terminal());
        for status in [
            ExperimentStatus::Completed,
            ExperimentStatus::Failed,
            ExperimentStatus::Cancelled,
        ] {
            assert!(status.is_terminal());
            assert_eq!(serde_json::to_value(status)?, json!(status.as_str()));
        }

        Ok(())
    }

    #[test]
    fn targets_use_tagged_wire_shapes() -> Result<(), Box<dyn std::error::Error>> {
        let agent = ExperimentTarget::agent(AgentId::try_from("support")?);
        assert_eq!(
            serde_json::to_value(&agent)?,
            json!({"type": "agent", "agent_id": "support"})
        );
        let scorer_target = ExperimentTarget::Scorer {
            scorer: scorer("judge"),
        };
        assert_eq!(
            serde_json::to_value(&scorer_target)?,
            json!({"type": "scorer", "scorer": "judge"})
        );
        let custom = ExperimentTarget::Custom {
            name: String::new(),
        };
        assert!(custom.validate().is_err());
        let workflow = ExperimentTarget::Workflow {
            workflow_id: "w".repeat(201),
        };
        assert!(workflow.validate().is_err());
        Ok(())
    }

    #[test]
    fn create_requests_are_validated() -> Result<(), crate::Error> {
        request()?.validate()?;

        let mut longest = request()?;
        longest.name = "n".repeat(200);
        longest.scorers = (0..20)
            .map(|n| ScorerName::try_from(format!("s{n}")))
            .collect::<Result<_, _>>()?;
        longest.target = ExperimentTarget::Custom {
            name: "c".repeat(200),
        };
        longest.validate()?;
        let mut long_name = request()?;
        long_name.name = "n".repeat(201);
        assert!(long_name.validate().is_err());
        let wire_unknown: CreateExperimentRequest = serde_json::from_value(json!({
            "name": "x", "dataset_id": "ds_1", "target": {"type": "agent", "agent_id": "a"},
            "scorers": ["s"], "config": {"persistence": "none"}
        }))
        .map_err(|err| crate::Error::invalid_input("bad json").with_source(err))?;
        assert!(wire_unknown.validate().is_err());

        let mut empty_name = request()?;
        empty_name.name = String::new();
        let mut no_scorer = request()?;
        no_scorer.scorers.clear();
        let mut too_many = request()?;
        too_many.scorers = (0..21)
            .map(|n| ScorerName::try_from(format!("s{n}")))
            .collect::<Result<_, _>>()?;
        let mut twice = request()?;
        twice.scorers.push(scorer("exact_match"));
        let mut bad_config = request()?;
        bad_config.config = Some(ExperimentConfig {
            max_retries: 9,
            ..ExperimentConfig::default()
        });
        let mut huge = request()?;
        huge.metadata.insert(
            "blob".into(),
            json!("x".repeat(MAX_EXPERIMENT_REQUEST_BYTES)),
        );
        let mut unknown = request()?;
        unknown.target = ExperimentTarget::Unknown;
        for bad in [
            empty_name, no_scorer, too_many, twice, bad_config, huge, unknown,
        ] {
            let err = bad.validate().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
        }
        Ok(())
    }

    #[test]
    fn experiments_start_pending_with_the_request() -> Result<(), Box<dyn std::error::Error>> {
        let mut request = request()?;
        request.metadata.insert("team".into(), json!("support"));
        let experiment = Experiment::from_request(
            TenantId::local(),
            ExperimentId::try_from("exp_1")?,
            request,
            DatasetVersion::FIRST,
        );
        assert_eq!(experiment.status, ExperimentStatus::Pending);
        assert_eq!(experiment.config, ExperimentConfig::default());
        assert_eq!(experiment.metadata["team"], "support");
        let wire = serde_json::to_value(&experiment)?;
        assert!(wire.get("cancel_requested").is_none());
        assert!(wire.get("error").is_none());
        let back: Experiment = serde_json::from_value(wire)?;
        assert_eq!(back, experiment);
        Ok(())
    }

    #[test]
    fn comparisons_name_distinct_experiments() -> Result<(), crate::Error> {
        let id = |n: u32| ExperimentId::try_from(format!("exp_{n}"));
        let ok = CompareExperimentsRequest::new(id(0)?, vec![id(1)?, id(2)?]);
        ok.validate()?;
        assert_eq!(ok.page().limit, MAX_COMPARISON_ITEMS);

        let none = CompareExperimentsRequest::new(id(0)?, Vec::new());
        let ten_others =
            CompareExperimentsRequest::new(id(0)?, (1..=10).map(id).collect::<Result<_, _>>()?);
        let repeated = CompareExperimentsRequest::new(id(0)?, vec![id(1)?, id(1)?]);
        let baseline_again = CompareExperimentsRequest::new(id(0)?, vec![id(0)?]);
        let mut big_page = CompareExperimentsRequest::new(id(0)?, vec![id(1)?]);
        big_page.limit = Some(101);
        let mut empty_page = CompareExperimentsRequest::new(id(0)?, vec![id(1)?]);
        empty_page.limit = Some(0);
        for bad in [
            none,
            ten_others,
            repeated,
            baseline_again,
            big_page,
            empty_page,
        ] {
            let err = bad.validate().unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{bad:?}");
        }
        let nine_others =
            CompareExperimentsRequest::new(id(0)?, (1..=9).map(id).collect::<Result<_, _>>()?);
        nine_others.validate()?;
        for limit in [1, 100] {
            let mut page = CompareExperimentsRequest::new(id(0)?, vec![id(1)?]);
            page.limit = Some(limit);
            page.cursor = Some("dsi_9".into());
            page.validate()?;
            assert_eq!(
                page.page(),
                PageRequest {
                    limit,
                    cursor: Some("dsi_9".into())
                }
            );
        }
        Ok(())
    }

    #[test]
    fn aggregates_skip_unscorable_results_and_never_hold_nan() {
        let empty = ScoreAggregate::of(&[]);
        assert_eq!(empty, ScoreAggregate::default());
        assert_eq!(
            serde_json::to_value(&empty).ok(),
            Some(json!({"count": 0, "not_scorable": 0}))
        );

        let name = scorer("exact_match");
        let score = |value: f64| {
            ScoreResult::Scored(crate::score::Score::new(
                name.clone(),
                crate::score::ScoreValue::try_from(value).unwrap(),
                ScoreDirection::HigherIsBetter,
                crate::score::ScorerKind::Code,
            ))
        };
        let results = [
            score(0.25),
            ScoreResult::Unknown,
            score(0.75),
            ScoreResult::not_scorable(name.clone(), "no answer"),
        ];
        let aggregate = ScoreAggregate::of(&results);
        assert_eq!((aggregate.count, aggregate.not_scorable), (2, 2));
        assert_eq!(aggregate.mean, Some(0.5));
        assert_eq!((aggregate.min, aggregate.max), (Some(0.25), Some(0.75)));
    }

    #[test]
    fn events_and_results_use_their_wire_shapes() -> Result<(), Box<dyn std::error::Error>> {
        let mut result = ItemResult::new(
            ExperimentId::try_from("exp_1")?,
            DatasetItemId::try_from("dsi_1")?,
            DatasetVersion::FIRST,
            ItemStatus::Failed,
        );
        result.failure = Some(ItemFailure::new(ItemFailureKind::MockExhausted, "used up"));
        result.seq = 3;
        let event = ExperimentEvent::ItemCompleted {
            result: Box::new(result.clone()),
        };
        let wire = serde_json::to_value(&event)?;
        assert_eq!(wire["type"], "item_completed");
        assert_eq!(wire["result"]["status"], "failed");
        assert_eq!(wire["result"]["failure"]["kind"]["type"], "mock_exhausted");
        assert!(wire["result"].get("output").is_none());
        assert_eq!(serde_json::from_value::<ExperimentEvent>(wire)?, event);

        let started = ExperimentEvent::ItemStarted {
            item_id: DatasetItemId::try_from("dsi_1")?,
            attempt: 2,
        };
        assert_eq!(
            serde_json::to_value(&started)?,
            json!({"type": "item_started", "item_id": "dsi_1", "attempt": 2})
        );
        let unknown: ExperimentEvent = serde_json::from_value(json!({"type": "later"}))?;
        assert_eq!(unknown, ExperimentEvent::Unknown);
        let status: ItemStatus = serde_json::from_value(json!("skipped"))?;
        assert_eq!(status, ItemStatus::Unknown);
        Ok(())
    }

    #[test]
    fn experiment_errors_keep_code_and_message() {
        let err = crate::Error::timeout("server stopped");
        let stored = ExperimentError::from(&err);
        assert_eq!(
            stored,
            ExperimentError::new(ErrorCode::Timeout, "server stopped")
        );
    }

    #[test]
    fn experiment_refs_round_trip() -> Result<(), Box<dyn std::error::Error>> {
        let reference = ExperimentRef::new(
            ExperimentId::try_from("exp_1")?,
            DatasetItemId::try_from("dsi_1")?,
        );
        let wire = serde_json::to_value(&reference)?;
        assert_eq!(wire, json!({"experiment_id": "exp_1", "item_id": "dsi_1"}));
        assert_eq!(serde_json::from_value::<ExperimentRef>(wire)?, reference);
        Ok(())
    }

    #[test]
    fn purged_results_are_sorted_distinct_and_capped() {
        let purged = PurgedResults::new([3, 1, 3].map(TraceId::from_u128));
        assert_eq!(purged.trace_ids, [1, 3].map(TraceId::from_u128));
        assert!(!purged.truncated);

        let many = (0..=MAX_PURGED_TRACE_IDS as u128)
            .rev()
            .map(TraceId::from_u128);
        let purged = PurgedResults::new(many);
        assert_eq!(purged.trace_ids.len(), MAX_PURGED_TRACE_IDS);
        assert_eq!(purged.trace_ids.first(), Some(&TraceId::from_u128(0)));
        assert!(purged.truncated);
    }
}
