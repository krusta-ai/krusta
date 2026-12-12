//! Stored scores and feedback (RFC 0017, "Scores and feedback"): a [`ScoreRecord`] is one
//! [`Score`] of RFC 0016 with what it is about ([`ScoreTarget`]), where it came from
//! ([`ScoreSource`]) and who gave it. Experiments, online scoring, end users and reviewers
//! all write the same record, so the trace view, dashboards and exporters read one shape.
//!
//! A score written again replaces the earlier one: its id is [`score_id`], computed from
//! what the score is about and who gave it, never from the attempt that produced it.
//!
//! ```
//! use krusta_core::feedback::{FeedbackRequest, FeedbackValue};
//! use krusta_core::id::{RunId, ScorerName};
//!
//! // What an application sends: a thumbs up on a run.
//! let request = FeedbackRequest::new(ScorerName::try_from("thumbs")?, FeedbackValue::Boolean { value: true })
//!     .with_run(RunId::try_from("run_1")?);
//! request.validate()?;
//! let (score, comment) = request.score()?;
//! assert_eq!(score.value.get(), 1.0);
//! assert!(comment.is_none());
//! # Ok::<(), krusta_core::Error>(())
//! ```

mod queue;
mod stats;

pub use queue::{
    AddEntriesRequest, AnnotationQueue, AnswerValue, AssignRequest, CreateQueueRequest,
    EntryTarget, MAX_LABEL_OPTIONS, MAX_QUEUE_BATCH, MAX_QUEUE_NAME_CHARS, MAX_RUBRIC_FIELDS,
    QueueEntry, ReviewAnswer, ReviewRequest, ReviewStatus, RubricField, RubricKind,
    check_entry_batch, check_review_batch, is_review_record,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
pub use stats::{
    MAX_SCORE_AGGREGATE_RANGE_MS, ScoreAggregateQuery, ScoreDimension, ScoreMeasure,
    aggregate_scores,
};

use crate::dataset::check_text;
use crate::error::{Error, Result};
use crate::id::{
    AnnotationQueueId, DatasetItemId, ExperimentId, RunId, ScoreId, ScorerName, TenantId,
};
use crate::principal::PrincipalKey;
use crate::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId};

/// Longest comment, label or free text of a score, in characters: the shared free-text
/// limit, [`MAX_DESCRIPTION_CHARS`](crate::dataset::MAX_DESCRIPTION_CHARS).
pub const MAX_TEXT_CHARS: usize = crate::dataset::MAX_DESCRIPTION_CHARS;
/// Most feedback entries in one `POST /v1/feedback`.
pub const MAX_FEEDBACK_BATCH: usize = 100;
/// Most records in one [`ScoreStore::put_scores`](crate::connector::ScoreStore::put_scores),
/// experiments in one `delete_item_scores`, and records one `prune_scores` deletes.
pub const MAX_SCORE_BATCH: usize = 1000;

/// A stored score: one [`Score`] of RFC 0016, what it is about and who gave it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ScoreRecord {
    /// Tenant the score belongs to (RFC 0011).
    pub tenant_id: TenantId,
    /// The score's id, from [`score_id`].
    pub id: ScoreId,
    /// What the score is about.
    pub target: ScoreTarget,
    /// Where the score came from.
    pub source: ScoreSource,
    /// The score itself (scorer name, value in [0, 1], direction, kind, label, reason,
    /// details).
    pub score: Score,
    /// Free text from a person (a feedback comment, a reviewer's note), at most
    /// [`MAX_TEXT_CHARS`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Who gave it: the end user, the reviewer, or the service account that ran a scorer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<PrincipalKey>,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// When the score was first written.
    pub created_at: Timestamp,
    /// When it was last replaced.
    pub updated_at: Timestamp,
}

impl ScoreRecord {
    /// A record of `score` from `source` about `target` in `tenant`, by `author`, written
    /// at `now`, with its id from [`score_id`]. `invalid_input` for an `Unknown` target or
    /// source (a variant this version cannot write).
    pub fn new(
        tenant: TenantId,
        target: ScoreTarget,
        source: ScoreSource,
        score: Score,
        author: Option<PrincipalKey>,
        now: Timestamp,
    ) -> Result<Self> {
        let id = score_id(&source, &score.scorer, author.as_ref(), &target)?;
        Ok(Self {
            tenant_id: tenant,
            id,
            target,
            source,
            score,
            comment: None,
            author,
            metadata: Map::new(),
            created_at: now,
            updated_at: now,
        })
    }

    /// Sets the comment.
    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Sets the metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// Checks what a store needs before it writes the record: a known target and source,
    /// the id [`score_id`] gives for them, and the text caps. Every failure is
    /// `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        let expected = score_id(
            &self.source,
            &self.score.scorer,
            self.author.as_ref(),
            &self.target,
        )?;
        if expected != self.id {
            return Err(Error::invalid_input(format!(
                "score `{}` does not have the id of what it is about (`{expected}`)",
                self.id
            )));
        }
        check_text("a comment", self.comment.as_deref())?;
        check_text("a label", self.score.label.as_deref())?;
        check_text("a reason", self.score.reason.as_deref())
    }
}

/// What a score is about. A trace when there is one, so the trace view shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreTarget {
    /// A trace, or one span of it.
    Trace {
        /// The trace.
        trace_id: TraceId,
        /// One span of it; for a run, its root agent span.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        span_id: Option<SpanId>,
        /// The run the score is about, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<RunId>,
    },
    /// A run without a trace (tracing off).
    Run {
        /// The run.
        run_id: RunId,
    },
    /// An item of an experiment, with the trace and run of the attempt it scored.
    ExperimentItem {
        /// The experiment.
        experiment_id: ExperimentId,
        /// The dataset item.
        item_id: DatasetItemId,
        /// The trace of the attempt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trace_id: Option<TraceId>,
        /// The run of the attempt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_id: Option<RunId>,
    },
    /// A target added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ScoreTarget {
    /// The trace the target names, if any.
    pub fn trace_id(&self) -> Option<&TraceId> {
        match self {
            Self::Trace { trace_id, .. } => Some(trace_id),
            Self::ExperimentItem { trace_id, .. } => trace_id.as_ref(),
            Self::Run { .. } | Self::Unknown => None,
        }
    }

    /// The run the target names, if any.
    pub fn run_id(&self) -> Option<&RunId> {
        match self {
            Self::Trace { run_id, .. } | Self::ExperimentItem { run_id, .. } => run_id.as_ref(),
            Self::Run { run_id } => Some(run_id),
            Self::Unknown => None,
        }
    }

    /// The parts [`score_id`] hashes: the stable identity, never the attempt's ids.
    fn id_parts(&self) -> Result<Vec<String>> {
        Ok(match self {
            Self::Trace {
                trace_id, span_id, ..
            } => vec![
                "trace".to_owned(),
                trace_id.to_string(),
                span_id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
            ],
            Self::Run { run_id } => vec!["run".to_owned(), run_id.to_string()],
            Self::ExperimentItem {
                experiment_id,
                item_id,
                ..
            } => vec![
                "item".to_owned(),
                experiment_id.to_string(),
                item_id.to_string(),
            ],
            Self::Unknown => {
                return Err(Error::invalid_input(
                    "a score target this version does not know cannot be written",
                ));
            }
        })
    }
}

/// Where a score came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreSource {
    /// An experiment's scorer.
    Experiment,
    /// Online scoring of a sampled production run.
    Online,
    /// An application sent it through the feedback API (thumbs, stars, a correction).
    Feedback,
    /// A reviewer, through an annotation queue.
    Annotation {
        /// The queue.
        queue_id: AnnotationQueueId,
    },
    /// A source added by a newer version.
    #[serde(other)]
    Unknown,
}

impl ScoreSource {
    /// The source without its fields, for filters. `None` for `Unknown`.
    pub const fn kind(&self) -> Option<ScoreSourceKind> {
        match self {
            Self::Experiment => Some(ScoreSourceKind::Experiment),
            Self::Online => Some(ScoreSourceKind::Online),
            Self::Feedback => Some(ScoreSourceKind::Feedback),
            Self::Annotation { .. } => Some(ScoreSourceKind::Annotation),
            Self::Unknown => None,
        }
    }
}

/// [`ScoreSource`] without its fields, for filters. Request-only: no fallback variant, so
/// an unknown kind is refused when the filter is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreSourceKind {
    /// [`ScoreSource::Experiment`].
    Experiment,
    /// [`ScoreSource::Online`].
    Online,
    /// [`ScoreSource::Feedback`].
    Feedback,
    /// [`ScoreSource::Annotation`].
    Annotation,
}

impl ScoreSourceKind {
    /// Every kind this version knows, in declaration order. SQL stores build their list of
    /// known source names from it, so a record written by a newer version (a source this
    /// version does not know) is told apart without a list that can drift.
    ///
    /// ```
    /// use krusta_core::feedback::ScoreSourceKind;
    ///
    /// assert!(ScoreSourceKind::ALL.contains(&ScoreSourceKind::Feedback));
    /// ```
    pub const ALL: [Self; 4] = [
        Self::Experiment,
        Self::Online,
        Self::Feedback,
        Self::Annotation,
    ];

    /// `source IN ('experiment', ...)` over [`ALL`](Self::ALL)'s wire names, then the
    /// column itself, else `NULL`: the SQL expression a store groups the `source`
    /// dimension by, so an unknown source groups as `null` (`ScoreStore` contract). The
    /// names are this crate's constants, never input.
    ///
    /// ```
    /// use krusta_core::feedback::ScoreSourceKind;
    ///
    /// assert_eq!(
    ///     ScoreSourceKind::known_or_null("source"),
    ///     "CASE WHEN source IN ('experiment', 'online', 'feedback', 'annotation') \
    ///      THEN source END"
    /// );
    /// ```
    pub fn known_or_null(column: &str) -> String {
        let names: Vec<String> = Self::ALL
            .iter()
            .map(|kind| format!("'{}'", kind.as_str()))
            .collect();
        format!(
            "CASE WHEN {column} IN ({}) THEN {column} END",
            names.join(", ")
        )
    }

    /// The wire name (`experiment`, `online`, `feedback`, `annotation`), for stores that
    /// keep the kind in a column.
    ///
    /// ```
    /// use krusta_core::feedback::ScoreSourceKind;
    ///
    /// assert_eq!(ScoreSourceKind::Annotation.as_str(), "annotation");
    /// ```
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Experiment => "experiment",
            Self::Online => "online",
            Self::Feedback => "feedback",
            Self::Annotation => "annotation",
        }
    }
}

/// The id of a score: `sc_` and the first 32 hex digits of the SHA-256 of its parts,
/// each written as its UTF-8 length (8 bytes, big endian) followed by its bytes. The parts
/// are the source's, then the target's ([`ScoreTarget`]: `trace`, trace id, span id or
/// `""`; `run`, run id; `item`, experiment id, item id):
///
/// - experiment: `experiment`, scorer, target parts;
/// - online: `online`, scorer, target parts;
/// - feedback: `feedback`, name (the scorer), author or `""`, target parts;
/// - annotation: `annotation`, field name (the scorer), queue id, reviewer (the author)
///   or `""`, target parts.
///
/// Only the stable identity is hashed, never an attempt's run or trace id inside an
/// `ExperimentItem` or the `run_id` of a `Trace` target, so a score written again (a
/// retried item, a changed thumb, a second review) replaces the earlier one, and sources
/// never replace each other's. `invalid_input` for an `Unknown` source or target, which
/// is never written.
///
/// ```
/// use krusta_core::feedback::{ScoreSource, ScoreTarget, score_id};
/// use krusta_core::id::{RunId, ScorerName};
/// use krusta_core::trace::TraceId;
///
/// let thumbs = ScorerName::try_from("thumbs")?;
/// let target = |run: &str| -> krusta_core::Result<ScoreTarget> {
///     Ok(ScoreTarget::Trace { trace_id: TraceId::from_u128(7), span_id: None, run_id: Some(RunId::try_from(run)?) })
/// };
/// let first = score_id(&ScoreSource::Feedback, &thumbs, None, &target("run_1")?)?;
/// // The attempt's run is not part of the identity.
/// assert_eq!(first, score_id(&ScoreSource::Feedback, &thumbs, None, &target("run_2")?)?);
/// assert_ne!(first, score_id(&ScoreSource::Online, &thumbs, None, &target("run_1")?)?);
/// assert!(first.as_str().starts_with("sc_"));
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn score_id(
    source: &ScoreSource,
    scorer: &ScorerName,
    author: Option<&PrincipalKey>,
    target: &ScoreTarget,
) -> Result<ScoreId> {
    let author = author.map(PrincipalKey::as_str).unwrap_or_default();
    let mut parts: Vec<String> = match source {
        ScoreSource::Experiment => vec!["experiment".to_owned(), scorer.to_string()],
        ScoreSource::Online => vec!["online".to_owned(), scorer.to_string()],
        ScoreSource::Feedback => vec!["feedback".to_owned(), scorer.to_string(), author.to_owned()],
        ScoreSource::Annotation { queue_id } => vec![
            "annotation".to_owned(),
            scorer.to_string(),
            queue_id.to_string(),
            author.to_owned(),
        ],
        ScoreSource::Unknown => {
            return Err(Error::invalid_input(
                "a score source this version does not know cannot be written",
            ));
        }
    };
    parts.extend(target.id_parts()?);
    let mut hasher = Sha256::new();
    for part in &parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    let digest = hasher.finalize();
    ScoreId::try_from(format!("sc_{}", crate::journal::hex(&digest[..16])))
}

/// The checks of [`ScoreStore::put_scores`](crate::connector::ScoreStore::put_scores) that
/// need no store, so every backend applies the same ones (rule 34): at most
/// [`MAX_SCORE_BATCH`] records, every record valid ([`ScoreRecord::validate`]) and no id
/// twice (`invalid_input`), every record of `tenant` (`internal`: a caller's bug).
pub fn check_score_batch(tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
    if scores.len() > MAX_SCORE_BATCH {
        return Err(Error::invalid_input(format!(
            "at most {MAX_SCORE_BATCH} scores in one write, got {}",
            scores.len()
        )));
    }
    let mut ids = std::collections::HashSet::with_capacity(scores.len());
    for score in scores {
        crate::connector::ensure_same_tenant(tenant, &score.tenant_id)?;
        score.validate()?;
        if !ids.insert(&score.id) {
            return Err(Error::invalid_input(format!(
                "score `{}` is twice in one write",
                score.id
            )));
        }
    }
    Ok(())
}

/// `invalid_input` unless `limit` is 1 to [`MAX_SCORE_BATCH`], for `prune_scores`.
pub fn check_prune_limit(limit: u32) -> Result<()> {
    if !(1..=MAX_SCORE_BATCH).contains(&usize::try_from(limit).unwrap_or(usize::MAX)) {
        return Err(Error::invalid_input(format!(
            "a prune deletes 1 to {MAX_SCORE_BATCH} scores, got {limit}"
        )));
    }
    Ok(())
}

/// `invalid_input` for more than [`MAX_SCORE_BATCH`] experiments, for
/// `delete_item_scores`.
pub fn check_experiment_batch(experiments: &[ExperimentId]) -> Result<()> {
    if experiments.len() > MAX_SCORE_BATCH {
        return Err(Error::invalid_input(format!(
            "at most {MAX_SCORE_BATCH} experiments, got {}",
            experiments.len()
        )));
    }
    Ok(())
}

/// Which scores to list or aggregate. Every field set must match. Unknown fields are
/// refused, so a misspelled one does not widen the selection.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ScoreFilter {
    /// Only this scorer (or feedback name, or review field).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scorer: Option<ScorerName>,
    /// Only this source, without its fields.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<ScoreSourceKind>,
    /// Every target that names this trace (`trace` and `experiment_item`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// Every target that names this run (`trace` with that `run_id`, `run`,
    /// `experiment_item` with that `run_id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Only items of this experiment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment_id: Option<ExperimentId>,
    /// Only reviews of this queue.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_id: Option<AnnotationQueueId>,
    /// Only scores by this author.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<PrincipalKey>,
    /// `created_at` at or after, in milliseconds. Required, and not negative, in a
    /// [`ScoreAggregateQuery`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Timestamp>,
    /// `created_at` before, in milliseconds. Required in a [`ScoreAggregateQuery`], at
    /// most 400 days after `from`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<Timestamp>,
}

impl ScoreFilter {
    /// `invalid_input` when `from` is not before `to`.
    pub fn validate(&self) -> Result<()> {
        if let (Some(from), Some(to)) = (self.from, self.to)
            && from >= to
        {
            return Err(Error::invalid_input("`from` must be before `to`"));
        }
        Ok(())
    }

    /// Whether `record` matches every field set: the reference every backend must agree
    /// with.
    pub fn matches(&self, record: &ScoreRecord) -> bool {
        let queue = match &record.source {
            ScoreSource::Annotation { queue_id } => Some(queue_id),
            _ => None,
        };
        let experiment = match &record.target {
            ScoreTarget::ExperimentItem { experiment_id, .. } => Some(experiment_id),
            _ => None,
        };
        self.scorer
            .as_ref()
            .is_none_or(|s| *s == record.score.scorer)
            && self.source.is_none_or(|s| record.source.kind() == Some(s))
            && self
                .trace_id
                .as_ref()
                .is_none_or(|t| record.target.trace_id() == Some(t))
            && self
                .run_id
                .as_ref()
                .is_none_or(|r| record.target.run_id() == Some(r))
            && self
                .experiment_id
                .as_ref()
                .is_none_or(|e| experiment == Some(e))
            && self.queue_id.as_ref().is_none_or(|q| queue == Some(q))
            && self
                .author
                .as_ref()
                .is_none_or(|a| record.author.as_ref() == Some(a))
            && self.from.is_none_or(|from| record.created_at >= from)
            && self.to.is_none_or(|to| record.created_at < to)
    }
}

/// What an application sends to `POST /v1/feedback`. The server resolves the target,
/// sets the author to the caller and the source to [`ScoreSource::Feedback`], and stores
/// a [`ScoreRecord`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct FeedbackRequest {
    /// The trace the feedback is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// One span of the trace; only with `trace_id` and without `run_id` (a run resolves
    /// to its root span).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
    /// The run the feedback is about. With `trace_id` too, it must be a run of that
    /// trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Which way is better. Default: higher is better.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<ScoreDirection>,
    /// The feedback name (`thumbs`, `stars`, `correct`): the score's scorer.
    pub name: ScorerName,
    /// The value, as the application has it.
    pub value: FeedbackValue,
    /// Free text, at most [`MAX_TEXT_CHARS`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Free-form data of the application.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl FeedbackRequest {
    /// Feedback `name` with `value`, about nothing yet: add a run or a trace.
    pub fn new(name: ScorerName, value: FeedbackValue) -> Self {
        Self {
            trace_id: None,
            span_id: None,
            run_id: None,
            direction: None,
            name,
            value,
            comment: None,
            metadata: Map::new(),
        }
    }

    /// About `run`.
    #[must_use]
    pub fn with_run(mut self, run: RunId) -> Self {
        self.run_id = Some(run);
        self
    }

    /// About `trace`, or one `span` of it.
    #[must_use]
    pub fn with_trace(mut self, trace: TraceId, span: Option<SpanId>) -> Self {
        self.trace_id = Some(trace);
        self.span_id = span;
        self
    }

    /// Sets the comment.
    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Sets which way is better.
    #[must_use]
    pub fn with_direction(mut self, direction: ScoreDirection) -> Self {
        self.direction = Some(direction);
        self
    }

    /// Sets the metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// Checks the rules that need no store: a run or a trace, `span_id` only with
    /// `trace_id` and without `run_id`, a known direction, a valid value and the text
    /// caps. Every failure is `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        if self.trace_id.is_none() && self.run_id.is_none() {
            return Err(Error::invalid_input(
                "feedback names a run (`run_id`), a trace (`trace_id`) or both",
            ));
        }
        if self.span_id.is_some() && (self.trace_id.is_none() || self.run_id.is_some()) {
            return Err(Error::invalid_input(
                "`span_id` goes with `trace_id` and without `run_id` (a run is scored on its root span)",
            ));
        }
        if self.direction == Some(ScoreDirection::Unknown) {
            return Err(Error::invalid_input("unknown score direction"));
        }
        check_text("a comment", self.comment.as_deref())?;
        self.score().map(|_| ())
    }

    /// The [`Score`] the value stands for, normalized to [0, 1] (kind `human`), and the
    /// record's comment: the request's, or the text of a [`FeedbackValue::Text`].
    /// `invalid_input` for a value out of its range or a text over the caps.
    pub fn score(&self) -> Result<(Score, Option<String>)> {
        let direction = self.direction.unwrap_or(ScoreDirection::HigherIsBetter);
        self.value
            .score(&self.name, direction, self.comment.clone())
    }
}

/// What `POST /v1/feedback` answers: the stored records, in the order of the requests.
///
/// ```
/// use krusta_core::feedback::FeedbackResult;
///
/// let result: FeedbackResult = serde_json::from_str(r#"{"scores": []}"#)?;
/// assert!(result.scores.is_empty());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct FeedbackResult {
    /// One record per feedback request.
    pub scores: Vec<ScoreRecord>,
}

impl FeedbackResult {
    /// The answer for `scores`.
    pub const fn new(scores: Vec<ScoreRecord>) -> Self {
        Self { scores }
    }
}

/// A feedback value as the application has it. Request-only: no fallback variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FeedbackValue {
    /// 1 for true, 0 for false.
    Boolean {
        /// Thumbs up (`true`) or down.
        value: bool,
    },
    /// Normalized as `(value - min) / (max - min)`; the raw numbers go to the score's
    /// `details`.
    Scale {
        /// The value given, between `min` and `max`.
        value: f64,
        /// The lowest value of the scale.
        min: f64,
        /// The highest value of the scale.
        max: f64,
    },
    /// A category: the value is 1 and the category is the score's `label`.
    Label {
        /// The category, 1 to [`MAX_TEXT_CHARS`] characters.
        label: String,
    },
    /// Free text (a correction, a note): the value is 1 and the text is the record's
    /// `comment`.
    Text {
        /// The text, at most [`MAX_TEXT_CHARS`] characters.
        text: String,
    },
}

impl FeedbackValue {
    /// The [`Score`] of `name` this value stands for, normalized to [0, 1] (kind
    /// `human`), and the record's comment: `comment`, or the text of a
    /// [`FeedbackValue::Text`]. `invalid_input` for a value out of its range, a text over
    /// the caps, or a `Text` value with a `comment`.
    fn score(
        &self,
        name: &ScorerName,
        direction: ScoreDirection,
        comment: Option<String>,
    ) -> Result<(Score, Option<String>)> {
        let mut comment = comment;
        let mut label = None;
        let mut details = Map::new();
        let value = match self {
            Self::Boolean { value } => ScoreValue::from_bool(*value),
            Self::Scale { value, min, max } => {
                if !(value.is_finite() && min.is_finite() && (max - min).is_finite())
                    || min >= max
                    || value < min
                    || value > max
                {
                    return Err(Error::invalid_input(
                        "a scale value needs finite `value`, `min` and `max` with a finite range `max - min`, `min` < `max` and `value` between them",
                    ));
                }
                details = Map::from_iter([
                    ("raw".to_owned(), Value::from(*value)),
                    ("min".to_owned(), Value::from(*min)),
                    ("max".to_owned(), Value::from(*max)),
                ]);
                ScoreValue::try_from((value - min) / (max - min))?
            }
            Self::Label { label: text } => {
                if text.is_empty() {
                    return Err(Error::invalid_input("a label is not empty"));
                }
                check_text("a label", Some(text))?;
                label = Some(text.clone());
                ScoreValue::ONE
            }
            Self::Text { text } => {
                if comment.is_some() {
                    return Err(Error::invalid_input(
                        "text feedback carries its text as the comment: leave `comment` out",
                    ));
                }
                check_text("a text", Some(text))?;
                comment = Some(text.clone());
                ScoreValue::ONE
            }
        };
        let mut score = Score::new(name.clone(), value, direction, ScorerKind::Human);
        score.label = label;
        score.details = details;
        check_text("a comment", comment.as_deref())?;
        Ok((score, comment))
    }
}

/// The body of `PUT /v1/scores/{id}`: the parts of a record people may change. It
/// replaces them: an absent `comment` clears it and absent `metadata` empties it, so
/// send what should stay. `source`, `target`, `author` and the scorer never change.
///
/// `value` changes the value of a [`ScoreSource::Feedback`] record (the direction stays)
/// and is refused on any other: a review is changed by reviewing again, and machine
/// scores are not edited by hand. Absent, the value stays. The text of a `Text` value is
/// the record's comment, so with one, `comment` is left out; and changing a text
/// feedback's metadata alone needs its text sent again as `comment`, or the text is gone.
///
/// ```
/// use krusta_core::feedback::{FeedbackValue, ScoreUpdate};
///
/// let update: ScoreUpdate = serde_json::from_str(
///     r#"{"value": {"type": "boolean", "value": false}, "comment": "Wrong after all."}"#,
/// )?;
/// assert_eq!(update.value, Some(FeedbackValue::Boolean { value: false }));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ScoreUpdate {
    /// The new value of a feedback record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<FeedbackValue>,
    /// The new comment, at most [`MAX_TEXT_CHARS`] characters; absent clears it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// The new metadata; absent empties it.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
}

impl ScoreUpdate {
    /// An update that clears the comment and the metadata and keeps the value.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the new value.
    #[must_use]
    pub fn with_value(mut self, value: FeedbackValue) -> Self {
        self.value = Some(value);
        self
    }

    /// Sets the new comment.
    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// Sets the new metadata.
    #[must_use]
    pub fn with_metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.metadata = metadata;
        self
    }

    /// `record` with this update, changed at `now`. `invalid_input` for a value on a
    /// record that is not feedback, a value out of its range, or a text over the caps;
    /// nothing is changed then.
    ///
    /// ```
    /// use krusta_core::feedback::{FeedbackValue, ScoreRecord, ScoreSource, ScoreTarget, ScoreUpdate};
    /// use krusta_core::id::{RunId, ScorerName, TenantId};
    /// use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
    /// use krusta_core::time::Timestamp;
    ///
    /// let thumbs = Score::new(
    ///     ScorerName::try_from("thumbs")?,
    ///     ScoreValue::ONE,
    ///     ScoreDirection::HigherIsBetter,
    ///     ScorerKind::Human,
    /// );
    /// let target = ScoreTarget::Run { run_id: RunId::try_from("run_1")? };
    /// let record = ScoreRecord::new(TenantId::local(), target, ScoreSource::Feedback, thumbs, None, Timestamp(1))?;
    /// let changed = ScoreUpdate::new()
    ///     .with_value(FeedbackValue::Boolean { value: false })
    ///     .apply(&record, Timestamp(2))?;
    /// assert_eq!(changed.score.value, ScoreValue::ZERO);
    /// assert_eq!((changed.id, changed.updated_at), (record.id, Timestamp(2)));
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn apply(&self, record: &ScoreRecord, now: Timestamp) -> Result<ScoreRecord> {
        let mut changed = record.clone();
        match (&self.value, &record.source) {
            (Some(value), ScoreSource::Feedback) => {
                let (score, comment) = value.score(
                    &record.score.scorer,
                    record.score.direction,
                    self.comment.clone(),
                )?;
                changed.score = score;
                changed.comment = comment;
            }
            (Some(_), _) => {
                return Err(Error::invalid_input(
                    "only the value of feedback changes; a review changes by reviewing again",
                ));
            }
            (None, _) => {
                check_text("a comment", self.comment.as_deref())?;
                changed.comment.clone_from(&self.comment);
            }
        }
        changed.metadata.clone_from(&self.metadata);
        changed.updated_at = now;
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_source_kind_is_in_all() {
        // A new kind fails to compile here until it is added to `ALL`.
        for kind in ScoreSourceKind::ALL {
            match kind {
                ScoreSourceKind::Experiment
                | ScoreSourceKind::Online
                | ScoreSourceKind::Feedback
                | ScoreSourceKind::Annotation => {}
            }
        }
        assert_eq!(ScoreSourceKind::ALL.len(), 4);
    }

    fn name(name: &str) -> ScorerName {
        ScorerName::try_from(name).unwrap()
    }

    /// Fixed parts give fixed ids: a backend or a later version computing them another
    /// way would orphan every stored score.
    #[test]
    fn score_ids_are_stable() {
        let trace = ScoreTarget::Trace {
            trace_id: TraceId::from_u128(0xabc),
            span_id: None,
            run_id: None,
        };
        let item = ScoreTarget::ExperimentItem {
            experiment_id: ExperimentId::try_from("exp_1").unwrap(),
            item_id: DatasetItemId::try_from("dsi_1").unwrap(),
            trace_id: Some(TraceId::from_u128(1)),
            run_id: None,
        };
        let ana = PrincipalKey::try_from("user:ana").unwrap();
        let queue = ScoreSource::Annotation {
            queue_id: AnnotationQueueId::try_from("aq_1").unwrap(),
        };
        let ids = [
            score_id(&ScoreSource::Feedback, &name("thumbs"), Some(&ana), &trace),
            score_id(&ScoreSource::Online, &name("relevance"), None, &trace),
            score_id(&ScoreSource::Experiment, &name("exact"), None, &item),
            score_id(&queue, &name("correct"), Some(&ana), &trace),
        ]
        .map(|id| id.unwrap().as_str().to_owned());
        assert_eq!(
            ids,
            [
                "sc_6ff95fa61fe27932cedf9e3800181ef3",
                "sc_a6066fb8e622976a09f423f621ac4233",
                "sc_6d34aff6f5382429305326527d4c87c4",
                "sc_fc4cbcc7b2c8c22d0268be314f83687b",
            ]
        );
    }

    #[test]
    fn source_kind_names_are_the_wire_names() {
        for kind in [
            ScoreSourceKind::Experiment,
            ScoreSourceKind::Online,
            ScoreSourceKind::Feedback,
            ScoreSourceKind::Annotation,
        ] {
            assert_eq!(serde_json::to_value(kind).unwrap(), kind.as_str());
        }
    }

    #[test]
    fn unknown_sources_and_targets_have_no_id() {
        let trace = ScoreTarget::Run {
            run_id: RunId::try_from("run_1").unwrap(),
        };
        assert!(score_id(&ScoreSource::Unknown, &name("x"), None, &trace).is_err());
        assert!(
            score_id(
                &ScoreSource::Online,
                &name("x"),
                None,
                &ScoreTarget::Unknown
            )
            .is_err()
        );
    }

    #[test]
    fn feedback_values_are_normalized() {
        let run = RunId::try_from("run_1").unwrap();
        let score = |value: FeedbackValue| {
            FeedbackRequest::new(name("stars"), value)
                .with_run(run.clone())
                .score()
        };
        let (stars, _) = score(FeedbackValue::Scale {
            value: 4.0,
            min: 1.0,
            max: 5.0,
        })
        .unwrap();
        assert_eq!(stars.value.get(), 0.75);
        assert_eq!(stars.details["raw"], 4.0);
        assert_eq!(stars.kind, ScorerKind::Human);
        let (down, _) = score(FeedbackValue::Boolean { value: false }).unwrap();
        assert_eq!(down.value.get(), 0.0);
        let (label, _) = score(FeedbackValue::Label {
            label: "rude".into(),
        })
        .unwrap();
        assert_eq!(label.label.as_deref(), Some("rude"));
        let (_, comment) = score(FeedbackValue::Text {
            text: "Use the new policy.".into(),
        })
        .unwrap();
        assert_eq!(comment.as_deref(), Some("Use the new policy."));
        for bad in [
            FeedbackValue::Scale {
                value: 6.0,
                min: 1.0,
                max: 5.0,
            },
            FeedbackValue::Scale {
                value: 1.0,
                min: 1.0,
                max: 1.0,
            },
            FeedbackValue::Scale {
                value: 0.0,
                min: -f64::MAX,
                max: f64::MAX,
            },
            FeedbackValue::Scale {
                value: f64::NAN,
                min: 0.0,
                max: 1.0,
            },
            FeedbackValue::Label {
                label: String::new(),
            },
            FeedbackValue::Text {
                text: "x".repeat(MAX_TEXT_CHARS + 1),
            },
        ] {
            assert!(score(bad.clone()).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn feedback_names_a_run_or_a_trace() {
        let value = FeedbackValue::Boolean { value: true };
        let trace = TraceId::from_u128(1);
        let span = SpanId::from_u64(2);
        let run = RunId::try_from("run_1").unwrap();
        let base = FeedbackRequest::new(name("thumbs"), value);
        assert!(base.validate().is_err());
        assert!(base.clone().with_run(run.clone()).validate().is_ok());
        assert!(
            base.clone()
                .with_trace(trace.clone(), Some(span.clone()))
                .validate()
                .is_ok()
        );
        let mut span_alone = base.clone().with_run(run.clone());
        span_alone.span_id = Some(span.clone());
        assert!(span_alone.validate().is_err());
        let unknown = base
            .clone()
            .with_run(run.clone())
            .with_direction(ScoreDirection::Unknown);
        assert!(unknown.validate().is_err());
        let text_and_comment = FeedbackRequest::new(
            name("fix"),
            FeedbackValue::Text {
                text: "Use the new policy.".into(),
            },
        )
        .with_run(run.clone())
        .with_comment("and a comment");
        assert!(text_and_comment.validate().is_err());
        let both = base.with_trace(trace, Some(span)).with_run(run);
        assert!(both.validate().is_err());
    }

    fn record_from(source: ScoreSource) -> ScoreRecord {
        let target = ScoreTarget::Run {
            run_id: RunId::try_from("run_1").unwrap(),
        };
        let score = Score::new(
            name("stars"),
            ScoreValue::ONE,
            ScoreDirection::LowerIsBetter,
            ScorerKind::Human,
        );
        ScoreRecord::new(TenantId::local(), target, source, score, None, Timestamp(1))
            .unwrap()
            .with_comment("first")
            .with_metadata(Map::from_iter([("k".to_owned(), Value::from(1))]))
    }

    #[test]
    fn an_update_replaces_comment_and_metadata_and_a_feedback_value() {
        let record = record_from(ScoreSource::Feedback);
        let cleared = ScoreUpdate::new().apply(&record, Timestamp(2)).unwrap();
        assert_eq!(cleared.comment, None);
        assert!(cleared.metadata.is_empty());
        assert_eq!(cleared.score, record.score, "no value keeps it");
        assert_eq!(cleared.updated_at, Timestamp(2));
        assert_eq!(cleared.created_at, Timestamp(1));

        let scaled = ScoreUpdate::new()
            .with_value(FeedbackValue::Scale {
                value: 2.0,
                min: 1.0,
                max: 5.0,
            })
            .with_comment("meh")
            .apply(&record, Timestamp(2))
            .unwrap();
        assert_eq!(scaled.score.value.get(), 0.25);
        assert_eq!(scaled.score.direction, ScoreDirection::LowerIsBetter);
        assert_eq!(scaled.score.scorer, record.score.scorer);
        assert_eq!(scaled.comment.as_deref(), Some("meh"));
        assert_eq!(scaled.id, record.id);
        scaled.validate().unwrap();

        let text = ScoreUpdate::new()
            .with_value(FeedbackValue::Text {
                text: "fixed".into(),
            })
            .apply(&record, Timestamp(2))
            .unwrap();
        assert_eq!(text.comment.as_deref(), Some("fixed"));
    }

    #[test]
    fn bad_updates_are_invalid_input() {
        let feedback = record_from(ScoreSource::Feedback);
        let thumbs = || FeedbackValue::Boolean { value: true };
        for source in [
            ScoreSource::Online,
            ScoreSource::Annotation {
                queue_id: AnnotationQueueId::try_from("aq_1").unwrap(),
            },
        ] {
            let update = ScoreUpdate::new().with_value(thumbs());
            let err = update
                .apply(&record_from(source), Timestamp(2))
                .unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        }
        for update in [
            ScoreUpdate::new().with_comment("x".repeat(MAX_TEXT_CHARS + 1)),
            ScoreUpdate::new()
                .with_value(FeedbackValue::Text { text: "t".into() })
                .with_comment("c"),
            ScoreUpdate::new().with_value(FeedbackValue::Scale {
                value: 9.0,
                min: 1.0,
                max: 5.0,
            }),
        ] {
            let err = update.apply(&feedback, Timestamp(2)).unwrap_err();
            assert_eq!(err.code(), crate::ErrorCode::InvalidInput);
        }
        // A machine record's comment and metadata may change.
        let online = record_from(ScoreSource::Online);
        let noted = ScoreUpdate::new()
            .with_comment("checked")
            .apply(&online, Timestamp(2))
            .unwrap();
        assert_eq!(noted.comment.as_deref(), Some("checked"));
        assert_eq!(noted.score, online.score);
    }

    #[test]
    fn records_check_their_id() {
        let target = ScoreTarget::Run {
            run_id: RunId::try_from("run_1").unwrap(),
        };
        let score = Score::new(
            name("thumbs"),
            ScoreValue::ONE,
            ScoreDirection::HigherIsBetter,
            ScorerKind::Human,
        );
        let mut record = ScoreRecord::new(
            TenantId::local(),
            target,
            ScoreSource::Feedback,
            score,
            None,
            Timestamp(0),
        )
        .unwrap();
        assert!(record.validate().is_ok());
        record.author = Some(PrincipalKey::try_from("user:ana").unwrap());
        assert!(record.validate().is_err());
    }

    #[test]
    fn filters_match_by_every_field_set() {
        let run = RunId::try_from("run_1").unwrap();
        let target = ScoreTarget::Trace {
            trace_id: TraceId::from_u128(1),
            span_id: None,
            run_id: Some(run.clone()),
        };
        let score = Score::new(
            name("thumbs"),
            ScoreValue::ONE,
            ScoreDirection::HigherIsBetter,
            ScorerKind::Human,
        );
        let record = ScoreRecord::new(
            TenantId::local(),
            target,
            ScoreSource::Feedback,
            score,
            None,
            Timestamp(10),
        )
        .unwrap();
        let by_run = ScoreFilter {
            run_id: Some(run),
            source: Some(ScoreSourceKind::Feedback),
            from: Some(Timestamp(10)),
            ..ScoreFilter::default()
        };
        assert!(by_run.matches(&record));
        let other = ScoreFilter {
            source: Some(ScoreSourceKind::Online),
            ..ScoreFilter::default()
        };
        assert!(!other.matches(&record));
        let before = ScoreFilter {
            to: Some(Timestamp(10)),
            ..ScoreFilter::default()
        };
        assert!(!before.matches(&record));
    }
}
