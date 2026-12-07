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

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::id::{
    AnnotationQueueId, DatasetItemId, ExperimentId, RunId, ScoreId, ScorerName, TenantId,
};
use crate::principal::PrincipalKey;
use crate::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId};

/// Longest comment, label or free text of a score, in characters.
pub const MAX_TEXT_CHARS: usize = 4096;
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
        check_text("comment", self.comment.as_deref())?;
        check_text("label", self.score.label.as_deref())?;
        check_text("reason", self.score.reason.as_deref())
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

/// Keyset cursor of [`ScoreStore::list_scores`](crate::connector::ScoreStore::list_scores):
/// the `created_at` and id of the last record of a page. Records are listed newest first,
/// then by id. Encoded as `<created_at millis>:<score id>`.
///
/// ```
/// use krusta_core::feedback::ScoreCursor;
/// use krusta_core::id::ScoreId;
/// use krusta_core::time::Timestamp;
///
/// let cursor = ScoreCursor { created_at: Timestamp(42), id: ScoreId::try_from("sc_1")? };
/// assert_eq!(cursor.to_string(), "42:sc_1");
/// assert_eq!(ScoreCursor::try_from("42:sc_1")?, cursor);
/// assert!(ScoreCursor::try_from("sc_1").is_err());
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScoreCursor {
    /// `created_at` of the last record of the previous page.
    pub created_at: Timestamp,
    /// Id of the last record of the previous page.
    pub id: ScoreId,
}

impl ScoreCursor {
    /// The cursor that continues after `record`.
    pub fn after(record: &ScoreRecord) -> Self {
        Self {
            created_at: record.created_at,
            id: record.id.clone(),
        }
    }

    /// Whether a record with this `created_at` and id comes after the cursor in listing
    /// order (newest first, then by id).
    #[must_use]
    pub fn is_before(&self, created_at: Timestamp, id: &ScoreId) -> bool {
        created_at < self.created_at || (created_at == self.created_at && *id > self.id)
    }
}

impl TryFrom<&str> for ScoreCursor {
    type Error = Error;

    /// Parses `<created_at millis>:<score id>`; anything else is `invalid_input`.
    fn try_from(cursor: &str) -> Result<Self> {
        let invalid = || Error::invalid_input("invalid score cursor");
        let (millis, id) = cursor.split_once(':').ok_or_else(invalid)?;
        Ok(Self {
            created_at: Timestamp(millis.parse().map_err(|_| invalid())?),
            id: ScoreId::try_from(id).map_err(|_| invalid())?,
        })
    }
}

impl std::fmt::Display for ScoreCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.created_at.as_millis(), self.id)
    }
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
    if limit == 0 || usize::try_from(limit).map_or(true, |limit| limit > MAX_SCORE_BATCH) {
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

/// Which scores to list. Every field set must match.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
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
    /// `created_at` at or after, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Timestamp>,
    /// `created_at` before, in milliseconds.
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
        check_text("comment", self.comment.as_deref())?;
        self.score().map(|_| ())
    }

    /// The [`Score`] the value stands for, normalized to [0, 1] (kind `human`), and the
    /// record's comment: the request's, or the text of a [`FeedbackValue::Text`].
    /// `invalid_input` for a value out of its range or a text over the caps.
    pub fn score(&self) -> Result<(Score, Option<String>)> {
        let direction = self.direction.unwrap_or(ScoreDirection::HigherIsBetter);
        let mut comment = self.comment.clone();
        let mut label = None;
        let mut details = Map::new();
        let value = match &self.value {
            FeedbackValue::Boolean { value } => ScoreValue::from_bool(*value),
            FeedbackValue::Scale { value, min, max } => {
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
            FeedbackValue::Label { label: text } => {
                if text.is_empty() {
                    return Err(Error::invalid_input("a label is not empty"));
                }
                check_text("label", Some(text))?;
                label = Some(text.clone());
                ScoreValue::ONE
            }
            FeedbackValue::Text { text } => {
                if comment.is_some() {
                    return Err(Error::invalid_input(
                        "text feedback carries its text as the comment: leave `comment` out",
                    ));
                }
                check_text("text", Some(text))?;
                comment = Some(text.clone());
                ScoreValue::ONE
            }
        };
        let mut score = Score::new(self.name.clone(), value, direction, ScorerKind::Human);
        score.label = label;
        score.details = details;
        Ok((score, comment))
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

/// `invalid_input` when `text` is longer than [`MAX_TEXT_CHARS`].
fn check_text(what: &str, text: Option<&str>) -> Result<()> {
    if text.is_some_and(|text| text.chars().count() > MAX_TEXT_CHARS) {
        return Err(Error::invalid_input(format!(
            "a {what} is at most {MAX_TEXT_CHARS} characters"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
