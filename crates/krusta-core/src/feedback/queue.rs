//! Annotation queues (RFC 0017, "Annotation queues"): traces waiting for a person to
//! review them against a rubric. Each answered rubric field becomes a [`ScoreRecord`]
//! with source [`ScoreSource::Annotation`], so reviews show next to every other score.
//!
//! ```
//! use krusta_core::feedback::{CreateQueueRequest, RubricField, RubricKind};
//! use krusta_core::id::ScorerName;
//!
//! let request = CreateQueueRequest::new(
//!     "support answers",
//!     vec![
//!         RubricField::new(ScorerName::try_from("correct")?, RubricKind::Boolean).required(),
//!         RubricField::new(ScorerName::try_from("tone")?, RubricKind::Scale { min: 1.0, max: 5.0 }),
//!     ],
//! );
//! request.validate()?;
//! # Ok::<(), krusta_core::Error>(())
//! ```

use std::collections::HashSet;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[cfg(doc)]
use super::MAX_TEXT_CHARS;
use super::{ScoreRecord, ScoreSource, ScoreTarget, check_text};
use crate::error::{Error, Result};
use crate::id::{AnnotationQueueId, ScorerName, TenantId};
use crate::principal::PrincipalKey;
use crate::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
use crate::time::Timestamp;
use crate::trace::{SpanId, TraceId};

/// Longest queue name, in characters.
pub const MAX_QUEUE_NAME_CHARS: usize = 200;
/// Most fields in a rubric.
pub const MAX_RUBRIC_FIELDS: usize = 50;
/// Most options of a [`RubricKind::Label`] field.
pub const MAX_LABEL_OPTIONS: usize = 100;
/// Most traces added to a queue in one call.
pub const MAX_QUEUE_BATCH: usize = 1000;

/// A queue of traces for people to review against a rubric.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct AnnotationQueue {
    /// Tenant the queue belongs to (RFC 0011).
    pub tenant_id: TenantId,
    /// The queue's id.
    pub id: AnnotationQueueId,
    /// Display name, 1 to [`MAX_QUEUE_NAME_CHARS`] characters.
    pub name: String,
    /// What the queue is for, at most [`MAX_TEXT_CHARS`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// What a reviewer fills in for each entry: 1 to [`MAX_RUBRIC_FIELDS`] fields with
    /// distinct names.
    pub rubric: Vec<RubricField>,
    /// Creation time.
    pub created_at: Timestamp,
}

impl AnnotationQueue {
    /// The queue `id` of `tenant` that `request` describes, created at `now`. Check the
    /// request with [`CreateQueueRequest::validate`] first; a store checks the queue with
    /// [`validate`](Self::validate).
    pub fn new(
        tenant: TenantId,
        id: AnnotationQueueId,
        request: CreateQueueRequest,
        now: Timestamp,
    ) -> Self {
        let CreateQueueRequest {
            name,
            description,
            rubric,
        } = request;
        Self {
            tenant_id: tenant,
            id,
            name,
            description,
            rubric,
            created_at: now,
        }
    }

    /// The rubric field named `name`, if any.
    pub fn field(&self, name: &ScorerName) -> Option<&RubricField> {
        self.rubric.iter().find(|field| &field.name == name)
    }

    /// Checks what a store needs before it writes the queue: the rules of
    /// [`CreateQueueRequest::validate`]. Every failure is `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        check_queue(&self.name, self.description.as_deref(), &self.rubric)
    }
}

/// Body of `POST /v1/annotation-queues`. The server sets the tenant, the id and the
/// creation time.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct CreateQueueRequest {
    /// Display name, 1 to [`MAX_QUEUE_NAME_CHARS`] characters.
    pub name: String,
    /// What the queue is for, at most [`MAX_TEXT_CHARS`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// 1 to [`MAX_RUBRIC_FIELDS`] fields with distinct names.
    pub rubric: Vec<RubricField>,
}

impl CreateQueueRequest {
    /// A queue named `name` with `rubric`, without a description.
    pub fn new(name: impl Into<String>, rubric: Vec<RubricField>) -> Self {
        Self {
            name: name.into(),
            description: None,
            rubric,
        }
    }

    /// Sets the description.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Checks the name and description caps and the rubric: 1 to [`MAX_RUBRIC_FIELDS`]
    /// fields with distinct names, each valid ([`RubricField::validate`]). Every failure
    /// is `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        check_queue(&self.name, self.description.as_deref(), &self.rubric)
    }
}

/// One thing a reviewer fills in. Its name becomes the scorer of the score written.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct RubricField {
    /// The field's name: the [`ScorerName`] of the scores written for it.
    pub name: ScorerName,
    /// Which way is better. Default: higher is better.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direction: Option<ScoreDirection>,
    /// What the reviewer should judge, at most [`MAX_TEXT_CHARS`] characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The kind of answer.
    pub kind: RubricKind,
    /// Whether a review must answer it.
    #[serde(default)]
    pub required: bool,
}

impl RubricField {
    /// An optional field `name` of `kind`, higher is better, without a description.
    pub const fn new(name: ScorerName, kind: RubricKind) -> Self {
        Self {
            name,
            direction: None,
            description: None,
            kind,
            required: false,
        }
    }

    /// Makes the field required.
    #[must_use]
    pub const fn required(mut self) -> Self {
        self.required = true;
        self
    }

    /// Sets which way is better.
    #[must_use]
    pub const fn with_direction(mut self, direction: ScoreDirection) -> Self {
        self.direction = Some(direction);
        self
    }

    /// Sets the description.
    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    /// Checks the field: a known direction and kind, the description cap, a scale with
    /// finite `min` < `max` and a finite range, and a label field with 1 to
    /// [`MAX_LABEL_OPTIONS`] distinct options of 1 to [`MAX_TEXT_CHARS`] characters.
    /// Every failure is `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        if self.direction == Some(ScoreDirection::Unknown) {
            return Err(Error::invalid_input(format!(
                "rubric field `{}` has an unknown direction",
                self.name
            )));
        }
        check_text("description", self.description.as_deref())?;
        match &self.kind {
            RubricKind::Boolean | RubricKind::Text => Ok(()),
            RubricKind::Scale { min, max } => {
                if min.is_finite() && (max - min).is_finite() && min < max {
                    Ok(())
                } else {
                    Err(Error::invalid_input(format!(
                        "rubric field `{}` needs finite `min` < `max` with a finite range",
                        self.name
                    )))
                }
            }
            RubricKind::Label { options } => self.check_options(options),
            RubricKind::Unknown => Err(Error::invalid_input(format!(
                "rubric field `{}` has a kind this version does not know",
                self.name
            ))),
        }
    }

    fn check_options(&self, options: &[String]) -> Result<()> {
        if !(1..=MAX_LABEL_OPTIONS).contains(&options.len()) {
            return Err(Error::invalid_input(format!(
                "rubric field `{}` has 1 to {MAX_LABEL_OPTIONS} options",
                self.name
            )));
        }
        let mut seen = HashSet::new();
        for option in options {
            if option.is_empty() {
                return Err(Error::invalid_input("a label option must not be empty"));
            }
            check_text("label option", Some(option))?;
            if !seen.insert(option.as_str()) {
                return Err(Error::invalid_input(format!(
                    "rubric field `{}` has the option `{option}` twice",
                    self.name
                )));
            }
        }
        Ok(())
    }
}

/// The kind of answer a rubric field takes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RubricKind {
    /// Yes or no: 1 or 0.
    Boolean,
    /// A number between `min` and `max`, normalized to [0, 1].
    Scale {
        /// The lowest value.
        min: f64,
        /// The highest value.
        max: f64,
    },
    /// One of `options`: the value is 1 and the option is the score's `label`.
    Label {
        /// The options, 1 to [`MAX_LABEL_OPTIONS`], distinct.
        options: Vec<String>,
    },
    /// Free text: the value is 1 and the text is the record's `comment`.
    Text,
    /// Read back from a newer version: shown read-only and cannot be answered, so a
    /// required one blocks the review with `unsupported`.
    #[serde(other)]
    Unknown,
}

/// A trace waiting for, or done with, review.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct QueueEntry {
    /// The queue.
    pub queue_id: AnnotationQueueId,
    /// The trace to review.
    pub trace_id: TraceId,
    /// One span of it, when the review is about that span.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
    /// Whether it was reviewed.
    pub status: ReviewStatus,
    /// Who should review it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_to: Option<PrincipalKey>,
    /// Who reviewed it last; `None` before a review, or for a review with authentication
    /// off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_by: Option<PrincipalKey>,
    /// When the trace was added.
    pub added_at: Timestamp,
    /// When it was reviewed last.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reviewed_at: Option<Timestamp>,
}

impl QueueEntry {
    /// A new entry for `trace` (or one `span` of it) in `queue`, waiting for review since
    /// `now`.
    pub const fn new(
        queue: AnnotationQueueId,
        trace: TraceId,
        span: Option<SpanId>,
        now: Timestamp,
    ) -> Self {
        Self {
            queue_id: queue,
            trace_id: trace,
            span_id: span,
            status: ReviewStatus::NeedsReview,
            assigned_to: None,
            reviewed_by: None,
            added_at: now,
            reviewed_at: None,
        }
    }
}

/// Whether an entry was reviewed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReviewStatus {
    /// Waiting for a review.
    NeedsReview,
    /// Reviewed at least once.
    Reviewed,
    /// A status added by a newer version; such an entry cannot be reviewed.
    #[serde(other)]
    Unknown,
}

impl ReviewStatus {
    /// The wire name (`needs_review`, `reviewed`), for stores that keep the status in a
    /// column. `None` for `Unknown`, which cannot be written.
    ///
    /// ```
    /// use krusta_core::feedback::ReviewStatus;
    ///
    /// assert_eq!(ReviewStatus::NeedsReview.as_str(), Some("needs_review"));
    /// ```
    pub const fn as_str(self) -> Option<&'static str> {
        match self {
            Self::NeedsReview => Some("needs_review"),
            Self::Reviewed => Some("reviewed"),
            Self::Unknown => None,
        }
    }
}

/// A trace (or one span of it) to add to a queue.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct EntryTarget {
    /// The trace.
    pub trace_id: TraceId,
    /// One span of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<SpanId>,
}

impl EntryTarget {
    /// `trace`, or one `span` of it.
    pub const fn new(trace: TraceId, span: Option<SpanId>) -> Self {
        Self {
            trace_id: trace,
            span_id: span,
        }
    }
}

/// Body of `POST /v1/annotation-queues/{id}/entries`: adds traces as `needs_review`; a
/// trace already in the queue is left as it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AddEntriesRequest {
    /// 1 to [`MAX_QUEUE_BATCH`] traces, each at most once.
    pub entries: Vec<EntryTarget>,
}

impl AddEntriesRequest {
    /// Adds `entries`.
    pub const fn new(entries: Vec<EntryTarget>) -> Self {
        Self { entries }
    }

    /// Checks the count (1 to [`MAX_QUEUE_BATCH`]) and that no trace is listed twice (an
    /// entry is keyed by its trace). Every failure is `invalid_input`.
    pub fn validate(&self) -> Result<()> {
        check_entry_batch(&self.entries)
    }
}

/// Body of `PUT /v1/annotation-queues/{id}/entries/{trace}/assignee`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct AssignRequest {
    /// Who should review the entry; `null` or absent clears it.
    #[serde(default)]
    pub assigned_to: Option<PrincipalKey>,
}

impl AssignRequest {
    /// Assigns the entry to `to`, or clears it.
    pub const fn new(to: Option<PrincipalKey>) -> Self {
        Self { assigned_to: to }
    }
}

/// Body of `POST /v1/annotation-queues/{id}/entries/{trace}/review`. Answered fields are
/// written as scores; a field left out writes nothing, and a second review by the same
/// reviewer replaces the first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ReviewRequest {
    /// At most one answer per rubric field.
    pub answers: Vec<ReviewAnswer>,
}

impl ReviewRequest {
    /// A review with `answers`.
    pub const fn new(answers: Vec<ReviewAnswer>) -> Self {
        Self { answers }
    }

    /// Checks the answers against `queue`'s rubric: each names a field of it, at most
    /// once, with a value of the field's kind (a label among its options, a number on
    /// its scale) and the text caps, and every required field is answered. A required
    /// field of a kind this version does not know is `unsupported`; every other failure
    /// is `invalid_input`.
    pub fn check(&self, queue: &AnnotationQueue) -> Result<()> {
        let mut answered = HashSet::new();
        for answer in &self.answers {
            let field = queue.field(&answer.field).ok_or_else(|| {
                Error::invalid_input(format!(
                    "queue `{}` has no rubric field `{}`",
                    queue.id, answer.field
                ))
            })?;
            if !answered.insert(&answer.field) {
                return Err(Error::invalid_input(format!(
                    "field `{}` is answered twice",
                    answer.field
                )));
            }
            answer.check(field)?;
        }
        let mut missing = queue
            .rubric
            .iter()
            .filter(|field| field.required && !answered.contains(&field.name));
        // An unanswerable field blocks every review, so it wins over a field left out.
        if let Some(field) = missing
            .clone()
            .find(|field| matches!(field.kind, RubricKind::Unknown))
        {
            return Err(Error::unsupported(format!(
                "required field `{}` has a kind this version cannot answer",
                field.name
            )));
        }
        match missing.next() {
            Some(field) => Err(Error::invalid_input(format!(
                "required field `{}` is not answered",
                field.name
            ))),
            None => Ok(()),
        }
    }

    /// The records a review of `entry` in `queue` by `reviewer` writes at `now`, one per
    /// answer in answer order, after [`check`](Self::check). Each is a `human` score of the
    /// trace (and span) the entry names, from source [`ScoreSource::Annotation`], named
    /// after its field and with the field's direction (default `higher_is_better`):
    /// `Boolean` is 1 or 0; `Scale` is normalized to [0, 1] and keeps `raw`, `min` and
    /// `max` in `details`; `Label` is 1 with the label; `Text` is 1 with the text as the
    /// record's comment. An answer's note becomes the record's comment.
    ///
    /// ```
    /// use krusta_core::feedback::{
    ///     AnnotationQueue, AnswerValue, CreateQueueRequest, QueueEntry, ReviewAnswer,
    ///     ReviewRequest, RubricField, RubricKind,
    /// };
    /// use krusta_core::id::{AnnotationQueueId, ScorerName, TenantId};
    /// use krusta_core::time::Timestamp;
    /// use krusta_core::trace::TraceId;
    ///
    /// let tone = ScorerName::try_from("tone")?;
    /// let field = RubricField::new(tone.clone(), RubricKind::Scale { min: 1.0, max: 5.0 });
    /// let queue = AnnotationQueue::new(
    ///     TenantId::local(),
    ///     AnnotationQueueId::generate(),
    ///     CreateQueueRequest::new("support", vec![field]),
    ///     Timestamp(1),
    /// );
    /// let entry = QueueEntry::new(queue.id.clone(), TraceId::from_u128(1), None, Timestamp(1));
    /// let review = ReviewRequest::new(vec![ReviewAnswer::new(tone, AnswerValue::Scale { value: 4.0 })]);
    /// let records = review.records(&queue, &entry, None, Timestamp(2))?;
    /// assert_eq!(records[0].score.value.get(), 0.75);
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn records(
        &self,
        queue: &AnnotationQueue,
        entry: &QueueEntry,
        reviewer: Option<&PrincipalKey>,
        now: Timestamp,
    ) -> Result<Vec<ScoreRecord>> {
        self.check(queue)?;
        let target = ScoreTarget::Trace {
            trace_id: entry.trace_id.clone(),
            span_id: entry.span_id.clone(),
            run_id: None,
        };
        let source = ScoreSource::Annotation {
            queue_id: queue.id.clone(),
        };
        self.answers
            .iter()
            .map(|answer| {
                let field = queue.field(&answer.field).ok_or_else(|| {
                    Error::internal("a checked answer names a field of the rubric")
                })?;
                let (score, text) = answer.score(field)?;
                let record = ScoreRecord::new(
                    queue.tenant_id.clone(),
                    target.clone(),
                    source.clone(),
                    score,
                    reviewer.cloned(),
                    now,
                )?;
                Ok(match text.or_else(|| answer.comment.clone()) {
                    Some(comment) => record.with_comment(comment),
                    None => record,
                })
            })
            .collect()
    }
}

/// The answer to one rubric field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ReviewAnswer {
    /// The rubric field.
    pub field: ScorerName,
    /// The answer, of the field's kind.
    pub value: AnswerValue,
    /// The reviewer's note, at most [`MAX_TEXT_CHARS`] characters; not with a
    /// [`AnswerValue::Text`] answer, whose text is the note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
}

impl ReviewAnswer {
    /// Answers `field` with `value`, without a note.
    pub const fn new(field: ScorerName, value: AnswerValue) -> Self {
        Self {
            field,
            value,
            comment: None,
        }
    }

    /// Sets the note.
    #[must_use]
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = Some(comment.into());
        self
    }

    /// The score of a checked answer to `field`, and the text of a `Text` answer.
    fn score(&self, field: &RubricField) -> Result<(Score, Option<String>)> {
        let direction = field.direction.unwrap_or(ScoreDirection::HigherIsBetter);
        let mut label = None;
        let mut text = None;
        let mut details = Map::new();
        let value = match (&field.kind, &self.value) {
            (_, AnswerValue::Boolean { value }) => ScoreValue::from_bool(*value),
            (RubricKind::Scale { min, max }, AnswerValue::Scale { value }) => {
                details = Map::from_iter([
                    ("raw".to_owned(), Value::from(*value)),
                    ("min".to_owned(), Value::from(*min)),
                    ("max".to_owned(), Value::from(*max)),
                ]);
                ScoreValue::normalize(*value, *min, *max)?
            }
            (_, AnswerValue::Label { label: answer }) => {
                label = Some(answer.clone());
                ScoreValue::ONE
            }
            (_, AnswerValue::Text { text: answer }) => {
                text = Some(answer.clone());
                ScoreValue::ONE
            }
            (_, AnswerValue::Scale { .. }) => {
                return Err(Error::internal("a checked scale answer has a scale field"));
            }
        };
        let mut score = Score::new(field.name.clone(), value, direction, ScorerKind::Human);
        score.label = label;
        score.details = details;
        Ok((score, text))
    }

    /// Checks the answer against `field`. `invalid_input` on a mismatch; `unsupported`
    /// for a field of a kind this version does not know.
    fn check(&self, field: &RubricField) -> Result<()> {
        check_text("comment", self.comment.as_deref())?;
        let fits = match (&field.kind, &self.value) {
            (RubricKind::Boolean, AnswerValue::Boolean { .. }) => true,
            (RubricKind::Scale { min, max }, AnswerValue::Scale { value }) => {
                value.is_finite() && value >= min && value <= max
            }
            (RubricKind::Label { options }, AnswerValue::Label { label }) => {
                options.contains(label)
            }
            (RubricKind::Text, AnswerValue::Text { text }) => {
                if self.comment.is_some() {
                    return Err(Error::invalid_input(format!(
                        "field `{}` carries its text as the note: leave `comment` out",
                        field.name
                    )));
                }
                check_text("text", Some(text))?;
                true
            }
            (RubricKind::Unknown, _) => {
                return Err(Error::unsupported(format!(
                    "field `{}` has a kind this version cannot answer",
                    field.name
                )));
            }
            _ => false,
        };
        if fits {
            Ok(())
        } else {
            Err(Error::invalid_input(format!(
                "the answer to `{}` does not fit its rubric field",
                field.name
            )))
        }
    }
}

/// An answer's value. Request-only: no fallback variant.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AnswerValue {
    /// For a [`RubricKind::Boolean`] field.
    Boolean {
        /// Yes (`true`) or no.
        value: bool,
    },
    /// For a [`RubricKind::Scale`] field.
    Scale {
        /// Between the field's `min` and `max`.
        value: f64,
    },
    /// For a [`RubricKind::Label`] field.
    Label {
        /// One of the field's options.
        label: String,
    },
    /// For a [`RubricKind::Text`] field.
    Text {
        /// At most [`MAX_TEXT_CHARS`] characters.
        text: String,
    },
}

/// The checks of [`ScoreStore::add_to_queue`](crate::connector::ScoreStore::add_to_queue)
/// that need no store, shared by every backend and [`AddEntriesRequest::validate`]:
/// 1 to [`MAX_QUEUE_BATCH`] traces, none twice. Every failure is `invalid_input`.
pub fn check_entry_batch(entries: &[EntryTarget]) -> Result<()> {
    if !(1..=MAX_QUEUE_BATCH).contains(&entries.len()) {
        return Err(Error::invalid_input(format!(
            "`entries` holds 1 to {MAX_QUEUE_BATCH} traces"
        )));
    }
    let mut seen = HashSet::new();
    for entry in entries {
        if !seen.insert(&entry.trace_id) {
            return Err(Error::invalid_input(format!(
                "trace `{}` is listed twice",
                entry.trace_id
            )));
        }
    }
    Ok(())
}

/// Whether `record` belongs to the review of `trace` in `queue` by `reviewer`: what
/// [`ScoreStore::submit_review`](crate::connector::ScoreStore::submit_review) replaces.
pub fn is_review_record(
    record: &ScoreRecord,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    reviewer: Option<&PrincipalKey>,
) -> bool {
    matches!(&record.source, ScoreSource::Annotation { queue_id } if queue_id == queue)
        && record.target.trace_id() == Some(trace)
        && record.author.as_ref() == reviewer
}

/// The checks of [`ScoreStore::submit_review`](crate::connector::ScoreStore::submit_review)
/// that need no store, shared by every backend: the batch rules of
/// [`check_score_batch`](super::check_score_batch), and every record part of this review
/// ([`is_review_record`]). A record of another review is `internal`: the server builds
/// them, so it is our bug.
pub fn check_review_batch(
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    reviewer: Option<&PrincipalKey>,
    scores: &[ScoreRecord],
) -> Result<()> {
    super::check_score_batch(tenant, scores)?;
    match scores
        .iter()
        .find(|record| !is_review_record(record, queue, trace, reviewer))
    {
        Some(record) => Err(Error::internal(format!(
            "score `{}` is not part of this review of trace `{trace}` in queue `{queue}`",
            record.id
        ))),
        None => Ok(()),
    }
}

/// The rules shared by [`CreateQueueRequest::validate`] and
/// [`AnnotationQueue::validate`].
fn check_queue(name: &str, description: Option<&str>, rubric: &[RubricField]) -> Result<()> {
    if !(1..=MAX_QUEUE_NAME_CHARS).contains(&name.chars().count()) {
        return Err(Error::invalid_input(format!(
            "a queue name is 1 to {MAX_QUEUE_NAME_CHARS} characters"
        )));
    }
    check_text("description", description)?;
    if !(1..=MAX_RUBRIC_FIELDS).contains(&rubric.len()) {
        return Err(Error::invalid_input(format!(
            "a rubric has 1 to {MAX_RUBRIC_FIELDS} fields"
        )));
    }
    let mut seen = HashSet::new();
    for field in rubric {
        if !seen.insert(&field.name) {
            return Err(Error::invalid_input(format!(
                "the rubric has the field `{}` twice",
                field.name
            )));
        }
        field.validate()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorCode;
    use crate::feedback::MAX_TEXT_CHARS;

    fn name(name: &str) -> ScorerName {
        ScorerName::try_from(name).unwrap()
    }

    fn queue(rubric: Vec<RubricField>) -> AnnotationQueue {
        AnnotationQueue::new(
            TenantId::local(),
            AnnotationQueueId::try_from("aq_1").unwrap(),
            CreateQueueRequest::new("review", rubric),
            Timestamp(1),
        )
    }

    fn rubric() -> Vec<RubricField> {
        vec![
            RubricField::new(name("correct"), RubricKind::Boolean).required(),
            RubricField::new(name("tone"), RubricKind::Scale { min: 1.0, max: 5.0 }),
            RubricField::new(
                name("topic"),
                RubricKind::Label {
                    options: vec!["billing".into(), "shipping".into()],
                },
            ),
            RubricField::new(name("note"), RubricKind::Text),
        ]
    }

    fn code(result: Result<()>) -> ErrorCode {
        result.unwrap_err().code()
    }

    #[test]
    fn a_queue_needs_a_name_and_a_rubric_of_distinct_valid_fields() {
        assert!(queue(rubric()).validate().is_ok());
        let mut q = queue(rubric());
        q.name = String::new();
        assert_eq!(code(q.validate()), ErrorCode::InvalidInput);
        q.name = "n".repeat(MAX_QUEUE_NAME_CHARS + 1);
        assert_eq!(code(q.validate()), ErrorCode::InvalidInput);
        assert_eq!(code(queue(Vec::new()).validate()), ErrorCode::InvalidInput);

        let field = || RubricField::new(name("ok"), RubricKind::Boolean);
        assert_eq!(
            code(queue(vec![field(), field()]).validate()),
            ErrorCode::InvalidInput
        );
        let many = (0..=MAX_RUBRIC_FIELDS)
            .map(|i| RubricField::new(name(&format!("f{i}")), RubricKind::Boolean))
            .collect();
        assert_eq!(code(queue(many).validate()), ErrorCode::InvalidInput);

        for kind in [
            RubricKind::Scale { min: 1.0, max: 1.0 },
            RubricKind::Scale {
                min: f64::NAN,
                max: 1.0,
            },
            RubricKind::Scale {
                min: f64::MIN,
                max: f64::MAX,
            },
            RubricKind::Label {
                options: Vec::new(),
            },
            RubricKind::Label {
                options: vec![String::new()],
            },
            RubricKind::Label {
                options: vec!["a".into(), "a".into()],
            },
            RubricKind::Label {
                options: (0..=MAX_LABEL_OPTIONS).map(|i| i.to_string()).collect(),
            },
            RubricKind::Unknown,
        ] {
            let field = RubricField::new(name("f"), kind.clone());
            assert_eq!(
                code(queue(vec![field]).validate()),
                ErrorCode::InvalidInput,
                "{kind:?}"
            );
        }
        let long = "x".repeat(MAX_TEXT_CHARS + 1);
        let options = RubricKind::Label {
            options: vec![long.clone()],
        };
        assert_eq!(
            code(queue(vec![RubricField::new(name("f"), options)]).validate()),
            ErrorCode::InvalidInput
        );
        let most = RubricKind::Label {
            options: (1..=MAX_LABEL_OPTIONS).map(|i| i.to_string()).collect(),
        };
        assert!(
            queue(vec![RubricField::new(name("f"), most)])
                .validate()
                .is_ok()
        );
        let field = RubricField::new(name("f"), RubricKind::Boolean).with_description(&long);
        assert_eq!(code(queue(vec![field]).validate()), ErrorCode::InvalidInput);
        let mut described = queue(rubric());
        described.description = Some(long);
        assert_eq!(code(described.validate()), ErrorCode::InvalidInput);
        let unknown = RubricField::new(name("f"), RubricKind::Boolean)
            .with_direction(ScoreDirection::Unknown);
        assert_eq!(
            code(queue(vec![unknown]).validate()),
            ErrorCode::InvalidInput
        );
    }

    #[test]
    fn answers_fit_the_rubric() {
        let q = queue(rubric());
        let full = ReviewRequest::new(vec![
            ReviewAnswer::new(name("correct"), AnswerValue::Boolean { value: true }),
            ReviewAnswer::new(name("tone"), AnswerValue::Scale { value: 5.0 }).with_comment("warm"),
            ReviewAnswer::new(
                name("topic"),
                AnswerValue::Label {
                    label: "billing".into(),
                },
            ),
            ReviewAnswer::new(name("note"), AnswerValue::Text { text: "ok".into() }),
        ]);
        assert!(full.check(&q).is_ok());
        let only_required = ReviewRequest::new(vec![ReviewAnswer::new(
            name("correct"),
            AnswerValue::Boolean { value: false },
        )]);
        assert!(only_required.check(&q).is_ok());

        let with = |answer: ReviewAnswer| {
            let mut answers = only_required.answers.clone();
            answers.push(answer);
            ReviewRequest::new(answers)
        };
        for bad in [
            ReviewRequest::new(Vec::new()),
            with(ReviewAnswer::new(
                name("correct"),
                AnswerValue::Boolean { value: true },
            )),
            with(ReviewAnswer::new(
                name("nobody"),
                AnswerValue::Boolean { value: true },
            )),
            with(ReviewAnswer::new(
                name("tone"),
                AnswerValue::Scale { value: 6.0 },
            )),
            with(
                ReviewAnswer::new(name("tone"), AnswerValue::Scale { value: 3.0 })
                    .with_comment("x".repeat(MAX_TEXT_CHARS + 1)),
            ),
            with(ReviewAnswer::new(
                name("tone"),
                AnswerValue::Scale { value: f64::NAN },
            )),
            with(ReviewAnswer::new(
                name("tone"),
                AnswerValue::Boolean { value: true },
            )),
            with(ReviewAnswer::new(
                name("topic"),
                AnswerValue::Label {
                    label: "other".into(),
                },
            )),
            with(
                ReviewAnswer::new(name("note"), AnswerValue::Text { text: "ok".into() })
                    .with_comment("twice"),
            ),
            with(ReviewAnswer::new(
                name("note"),
                AnswerValue::Text {
                    text: "x".repeat(MAX_TEXT_CHARS + 1),
                },
            )),
        ] {
            assert_eq!(code(bad.check(&q)), ErrorCode::InvalidInput, "{bad:?}");
        }
    }

    /// Checks what every record of a review of `entry` by `reviewer` at time 5 shares.
    fn assert_review_record(record: &ScoreRecord, entry: &QueueEntry, reviewer: &PrincipalKey) {
        assert_eq!(record.score.kind, ScorerKind::Human);
        assert_eq!(record.author.as_ref(), Some(reviewer));
        assert_eq!(record.created_at, Timestamp(5));
        assert!(is_review_record(
            record,
            &entry.queue_id,
            &entry.trace_id,
            Some(reviewer)
        ));
        assert_eq!(
            record.target,
            ScoreTarget::Trace {
                trace_id: entry.trace_id.clone(),
                span_id: entry.span_id.clone(),
                run_id: None,
            }
        );
        record.validate().unwrap();
    }

    #[test]
    fn a_review_writes_one_human_record_per_answer() {
        let mut fields = rubric();
        fields[1] = fields[1]
            .clone()
            .with_direction(ScoreDirection::LowerIsBetter);
        let q = queue(fields);
        let span = SpanId::try_from("00f067aa0ba902b7").unwrap();
        let entry = QueueEntry::new(
            q.id.clone(),
            TraceId::from_u128(7),
            Some(span.clone()),
            Timestamp(1),
        );
        let reviewer = PrincipalKey::try_from("user:ana").unwrap();
        let review = ReviewRequest::new(vec![
            ReviewAnswer::new(name("tone"), AnswerValue::Scale { value: 2.0 }).with_comment("ok"),
            ReviewAnswer::new(name("correct"), AnswerValue::Boolean { value: false }),
            ReviewAnswer::new(
                name("topic"),
                AnswerValue::Label {
                    label: "billing".into(),
                },
            ),
            ReviewAnswer::new(
                name("note"),
                AnswerValue::Text {
                    text: "rude".into(),
                },
            ),
        ]);
        let records = review
            .records(&q, &entry, Some(&reviewer), Timestamp(5))
            .unwrap();
        let scorers: Vec<&str> = records.iter().map(|r| r.score.scorer.as_str()).collect();
        assert_eq!(scorers, ["tone", "correct", "topic", "note"]);
        for record in &records {
            assert_review_record(record, &entry, &reviewer);
        }
        let [tone, correct, topic, note] = records.as_slice() else {
            panic!("four records");
        };
        assert_eq!(tone.score.value.get(), 0.25);
        assert_eq!(tone.score.direction, ScoreDirection::LowerIsBetter);
        assert_eq!(tone.score.details["raw"], 2.0);
        assert_eq!(tone.comment.as_deref(), Some("ok"));
        assert_eq!(correct.score.value, ScoreValue::ZERO);
        assert_eq!(correct.score.direction, ScoreDirection::HigherIsBetter);
        assert_eq!(topic.score.label.as_deref(), Some("billing"));
        assert_eq!(topic.score.value, ScoreValue::ONE);
        assert_eq!(note.comment.as_deref(), Some("rude"));
    }

    #[test]
    fn a_review_that_does_not_fit_the_rubric_has_no_records() {
        let q = queue(rubric());
        let entry = QueueEntry::new(q.id.clone(), TraceId::from_u128(7), None, Timestamp(1));
        let wrong = ReviewRequest::new(vec![ReviewAnswer::new(
            name("tone"),
            AnswerValue::Scale { value: 9.0 },
        )]);
        assert_eq!(
            wrong
                .records(&q, &entry, None, Timestamp(5))
                .unwrap_err()
                .code(),
            ErrorCode::InvalidInput
        );
    }

    #[test]
    fn a_field_of_an_unknown_kind_cannot_be_answered() {
        let mut q = queue(rubric());
        q.rubric
            .push(RubricField::new(name("newer"), RubricKind::Unknown));
        let review = ReviewRequest::new(vec![ReviewAnswer::new(
            name("correct"),
            AnswerValue::Boolean { value: true },
        )]);
        // Optional: a review leaves it out.
        assert!(review.check(&q).is_ok());
        let mut answering = review.clone();
        answering.answers.push(ReviewAnswer::new(
            name("newer"),
            AnswerValue::Boolean { value: true },
        ));
        assert_eq!(code(answering.check(&q)), ErrorCode::Unsupported);
        // Required: it blocks every review, even one that leaves out a known field.
        q.rubric.last_mut().unwrap().required = true;
        assert_eq!(code(review.check(&q)), ErrorCode::Unsupported);
        assert_eq!(
            code(ReviewRequest::new(Vec::new()).check(&q)),
            ErrorCode::Unsupported
        );
    }

    #[test]
    fn entries_are_one_to_a_thousand_distinct_traces() {
        let trace = |n: u32| TraceId::try_from(format!("{n:032x}")).unwrap();
        let add = |n: u32| {
            AddEntriesRequest::new((1..=n).map(|i| EntryTarget::new(trace(i), None)).collect())
        };
        assert!(add(1).validate().is_ok());
        assert!(add(1000).validate().is_ok());
        assert_eq!(code(add(0).validate()), ErrorCode::InvalidInput);
        assert_eq!(code(add(1001).validate()), ErrorCode::InvalidInput);
        let twice = AddEntriesRequest::new(vec![
            EntryTarget::new(trace(1), None),
            EntryTarget::new(
                trace(1),
                Some(SpanId::try_from("00f067aa0ba902b7").unwrap()),
            ),
        ]);
        assert_eq!(code(twice.validate()), ErrorCode::InvalidInput);
    }

    #[test]
    fn the_wire_shapes_are_snake_case_and_tagged() {
        let field: RubricField = serde_json::from_value(serde_json::json!({
            "name": "tone",
            "kind": {"type": "scale", "min": 1, "max": 5},
        }))
        .unwrap();
        assert!(!field.required);
        assert_eq!(field.kind, RubricKind::Scale { min: 1.0, max: 5.0 });
        let newer: RubricKind =
            serde_json::from_value(serde_json::json!({"type": "stars"})).unwrap();
        assert_eq!(newer, RubricKind::Unknown);
        let status: ReviewStatus = serde_json::from_value(serde_json::json!("skipped")).unwrap();
        assert_eq!(status, ReviewStatus::Unknown);
        assert_eq!(status.as_str(), None);
        let entry = QueueEntry::new(
            AnnotationQueueId::try_from("aq_1").unwrap(),
            TraceId::try_from("4bf92f3577b34da6a3ce929d0e0e4736").unwrap(),
            None,
            Timestamp(5),
        );
        assert_eq!(
            serde_json::to_value(&entry).unwrap(),
            serde_json::json!({
                "queue_id": "aq_1",
                "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
                "status": "needs_review",
                "added_at": 5,
            })
        );
        for body in [
            serde_json::json!({"assigned_to": null}),
            serde_json::json!({}),
        ] {
            let assign: AssignRequest = serde_json::from_value(body).unwrap();
            assert_eq!(assign.assigned_to, None);
        }
    }
}
