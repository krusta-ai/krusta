//! Observability events (RFC 0015): what exporters receive.
//!
//! An [`ObserveEvent`] is one thing that happened: a span started, was updated or ended,
//! a score or feedback was written, and, in later versions, a log record or a metric. Exporters
//! ([`EventExporter`](crate::connector::EventExporter)) receive batches of them.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::connector::Signal;
use crate::feedback::{ScoreRecord, ScoreSource};
use crate::id::TenantId;
use crate::trace::{SpanId, SpanKind, SpanRecord, TraceId, UnixNanos};

/// One observability event. Tagged with `type`.
///
/// Within one span, `span_started` comes before its `span_updated` events and before
/// `span_ended`, in the order they were emitted; events of different spans may
/// interleave. A consumer must accept `span_ended` without `span_started` (a span sent
/// through a [`TraceExporter`](crate::connector::TraceExporter), an ingested span, a
/// pipeline started late) and `span_updated` for a span whose start it never saw (a
/// dropped event).
///
/// Log and metric events are added by the pull requests that add their records (RFC
/// 0015); an event this version does not know reads as [`ObserveEvent::Unknown`].
///
/// ```
/// use krusta_core::id::TenantId;
/// use krusta_core::observe::{ObserveEvent, SpanStart};
/// use krusta_core::trace::{SpanId, SpanKind, TraceId, UnixNanos};
///
/// let start = SpanStart::new(
///     TenantId::local(),
///     TraceId::from_u128(1),
///     SpanId::from_u64(1),
///     "invoke_agent support",
///     SpanKind::Agent,
///     UnixNanos(1_733_000_000_000_000_000),
/// );
/// let event = ObserveEvent::SpanStarted(start);
/// let json = serde_json::to_value(&event)?;
/// assert_eq!(json["type"], "span_started");
/// assert_eq!(json["tenant_id"], "default");
///
/// let newer = serde_json::json!({ "type": "something_new", "value": 1 });
/// assert_eq!(serde_json::from_value::<ObserveEvent>(newer)?, ObserveEvent::Unknown);
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ObserveEvent {
    /// A span started. Carries what is known at the start.
    SpanStarted(SpanStart),
    /// Attributes added to a span that has not ended.
    SpanUpdated(SpanUpdate),
    /// A span ended: the complete record, as a `TraceExporter` receives it.
    SpanEnded(SpanRecord),
    /// A score was written or replaced (RFC 0017): by an experiment, online scoring, an
    /// application's feedback or a reviewer. The judgments of people (sources `feedback`
    /// and `annotation`) route to [`Signal::Feedback`], machine scores (`experiment`,
    /// `online`, and a source this version does not know) to [`Signal::Scores`]. A replaced record is
    /// sent again whole, with the same `id`. Boxed: a record is much larger than
    /// the other events.
    Score(Box<ScoreRecord>),
    /// An event added by a newer version. Exporters skip it.
    #[serde(other)]
    Unknown,
}

impl ObserveEvent {
    /// The signal of this event, used to route it; `None` for [`ObserveEvent::Unknown`].
    ///
    /// ```
    /// use krusta_core::connector::Signal;
    /// use krusta_core::observe::ObserveEvent;
    ///
    /// assert_eq!(ObserveEvent::Unknown.signal(), None);
    /// ```
    #[must_use]
    pub const fn signal(&self) -> Option<Signal> {
        match self {
            Self::SpanStarted(_) | Self::SpanUpdated(_) | Self::SpanEnded(_) => Some(Signal::Spans),
            Self::Score(record) => match record.source {
                ScoreSource::Feedback | ScoreSource::Annotation { .. } => Some(Signal::Feedback),
                ScoreSource::Experiment | ScoreSource::Online | ScoreSource::Unknown => {
                    Some(Signal::Scores)
                }
            },
            Self::Unknown => None,
        }
    }
}

/// The part of a span known when it starts.
///
/// Built with [`SpanStart::new`] and the `with_*` setters; `#[non_exhaustive]` so fields
/// known at the start that RFC 0014 adds to [`SpanRecord`] can be added here too.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanStart {
    /// Tenant of the span (RFC 0011). The final [`SpanRecord`] carries it in its
    /// `krusta.tenant.id` attribute.
    pub tenant_id: TenantId,
    /// Trace the span belongs to.
    pub trace_id: TraceId,
    /// The span's own id.
    pub span_id: SpanId,
    /// Parent span, absent for the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<SpanId>,
    /// Span name, for example `chat my-model`.
    pub name: String,
    /// What the span represents.
    pub kind: SpanKind,
    /// Start, nanoseconds since the Unix epoch.
    pub start_time_unix_nano: UnixNanos,
    /// Attributes known at the start. Keys follow OpenTelemetry conventions.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
}

impl SpanStart {
    /// A root span start with no attributes.
    #[must_use]
    pub fn new(
        tenant_id: TenantId,
        trace_id: TraceId,
        span_id: SpanId,
        name: impl Into<String>,
        kind: SpanKind,
        start_time_unix_nano: UnixNanos,
    ) -> Self {
        Self {
            tenant_id,
            trace_id,
            span_id,
            parent_span_id: None,
            name: name.into(),
            kind,
            start_time_unix_nano,
            attributes: Map::new(),
        }
    }

    /// Sets the parent span.
    #[must_use]
    pub fn with_parent(mut self, parent: SpanId) -> Self {
        self.parent_span_id = Some(parent);
        self
    }

    /// Sets the attributes known at the start.
    #[must_use]
    pub fn with_attributes(mut self, attributes: Map<String, Value>) -> Self {
        self.attributes = attributes;
        self
    }
}

/// Attributes added to a span that has not ended. Later values replace earlier ones with
/// the same key; the final [`SpanRecord`] holds the merged set.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanUpdate {
    /// Tenant of the span.
    pub tenant_id: TenantId,
    /// Trace the span belongs to.
    pub trace_id: TraceId,
    /// The span being updated.
    pub span_id: SpanId,
    /// The attributes to add or replace.
    pub attributes: Map<String, Value>,
}

impl SpanUpdate {
    /// An update of `span_id` in `trace_id`.
    #[must_use]
    pub const fn new(
        tenant_id: TenantId,
        trace_id: TraceId,
        span_id: SpanId,
        attributes: Map<String, Value>,
    ) -> Self {
        Self {
            tenant_id,
            trace_id,
            span_id,
            attributes,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::trace::SpanStatus;

    fn start() -> SpanStart {
        let mut attributes = Map::new();
        attributes.insert("gen_ai.operation.name".into(), "chat".into());
        SpanStart::new(
            TenantId::try_from("acme").unwrap(),
            TraceId::from_u128(7),
            SpanId::from_u64(2),
            "chat my-model",
            SpanKind::Model,
            UnixNanos(10),
        )
        .with_parent(SpanId::from_u64(1))
        .with_attributes(attributes)
    }

    #[test]
    fn span_started_has_a_flat_tagged_shape() {
        let json = serde_json::to_value(ObserveEvent::SpanStarted(start())).unwrap();
        assert_eq!(
            json,
            json!({
                "type": "span_started",
                "tenant_id": "acme",
                "trace_id": "00000000000000000000000000000007",
                "span_id": "0000000000000002",
                "parent_span_id": "0000000000000001",
                "name": "chat my-model",
                "kind": "model",
                "start_time_unix_nano": "10",
                "attributes": { "gen_ai.operation.name": "chat" },
            })
        );
    }

    #[test]
    fn every_span_event_round_trips() {
        let update = SpanUpdate::new(
            TenantId::local(),
            TraceId::from_u128(7),
            SpanId::from_u64(2),
            Map::from_iter([("gen_ai.usage.input_tokens".to_owned(), json!(12))]),
        );
        let ended = SpanRecord {
            trace_id: TraceId::from_u128(7),
            span_id: SpanId::from_u64(2),
            parent_span_id: None,
            name: "chat my-model".into(),
            kind: SpanKind::Model,
            start_time_unix_nano: UnixNanos(10),
            end_time_unix_nano: UnixNanos(20),
            status: SpanStatus::Error {
                message: "model call failed: timeout".into(),
            },
            attributes: Map::new(),
        };
        for event in [
            ObserveEvent::SpanStarted(start()),
            ObserveEvent::SpanUpdated(update),
            ObserveEvent::SpanEnded(ended),
        ] {
            let text = serde_json::to_string(&event).unwrap();
            assert_eq!(serde_json::from_str::<ObserveEvent>(&text).unwrap(), event);
            assert_eq!(event.signal(), Some(Signal::Spans));
        }
    }

    #[test]
    fn invalid_ids_are_rejected_and_unknown_types_are_kept_apart() {
        let bad = json!({
            "type": "span_updated",
            "tenant_id": "default",
            "trace_id": "not-hex",
            "span_id": "0000000000000002",
            "attributes": {},
        });
        assert!(serde_json::from_value::<ObserveEvent>(bad).is_err());
        let unknown =
            serde_json::from_value::<ObserveEvent>(json!({"type": "from_a_newer_version"}))
                .unwrap();
        assert_eq!(unknown, ObserveEvent::Unknown);
        assert_eq!(unknown.signal(), None);
    }

    #[test]
    fn scores_round_trip_and_route_feedback_apart() {
        use crate::feedback::ScoreTarget;
        use crate::id::{RunId, ScorerName};
        use crate::score::{Score, ScoreDirection, ScoreValue, ScorerKind};
        use crate::time::Timestamp;

        let record = |source: ScoreSource| {
            let value = Score::new(
                ScorerName::try_from("thumbs").unwrap(),
                ScoreValue::try_from(1.0).unwrap(),
                ScoreDirection::HigherIsBetter,
                ScorerKind::Human,
            );
            let target = ScoreTarget::Run {
                run_id: RunId::try_from("run_1").unwrap(),
            };
            ScoreRecord::new(TenantId::local(), target, source, value, None, Timestamp(1)).unwrap()
        };
        let review = ScoreSource::Annotation {
            queue_id: crate::id::AnnotationQueueId::try_from("aq_1").unwrap(),
        };
        for (source, signal) in [
            (ScoreSource::Feedback, Signal::Feedback),
            (review, Signal::Feedback),
            (ScoreSource::Online, Signal::Scores),
            (ScoreSource::Experiment, Signal::Scores),
        ] {
            let event = ObserveEvent::Score(Box::new(record(source)));
            let json = serde_json::to_value(&event).unwrap();
            assert_eq!(json["type"], "score");
            assert_eq!(serde_json::from_value::<ObserveEvent>(json).unwrap(), event);
            assert_eq!(event.signal(), Some(signal));
        }
        // A source from a newer version reads as `Unknown`: a machine score.
        let mut json = serde_json::to_value(record(ScoreSource::Online)).unwrap();
        json["source"] = json!({"type": "something_new"});
        let newer: ScoreRecord = serde_json::from_value(json).unwrap();
        assert_eq!(newer.source, ScoreSource::Unknown);
        assert_eq!(
            ObserveEvent::Score(Box::new(newer)).signal(),
            Some(Signal::Scores)
        );
    }
}
