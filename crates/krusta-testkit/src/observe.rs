//! Conformance suite for [`EventExporter`] (RFC 0015).
//!
//! An exporter is write-only, so the suite checks what every exporter must accept and
//! refuse: an empty batch, the events of a run's spans (started, updated, ended), a span
//! that ends without a start, an update for a span whose start never arrived, events this
//! version does not know, `flush`, `shutdown` twice, and `export` after `shutdown`
//! (`conflict`). Events are passed only for the signals the exporter
//! [`accepts`](EventExporter::accepts). Whether the events arrived is the backend's own
//! test, against its fake or real destination.

use krusta_core::ErrorCode;
use krusta_core::connector::EventExporter;
use krusta_core::id::TenantId;
use krusta_core::observe::{ObserveEvent, SpanStart, SpanUpdate};
use krusta_core::trace::SpanRecord;
use serde_json::{Map, json};

use crate::trace::run_spans;

/// Runs every check against fresh exporters from `make`.
pub async fn run_all<E: EventExporter, F: Fn() -> E>(make: F) {
    empty_batch_is_accepted(make()).await;
    span_events_are_accepted(make()).await;
    end_without_start_is_accepted(make()).await;
    update_without_start_is_accepted(make()).await;
    unknown_events_are_skipped(make()).await;
    flush_succeeds(make()).await;
    shutdown_is_idempotent_and_final(make()).await;
}

/// The events of one run: each span of [`run_spans`] started, the root updated, then each
/// span ended, as an agent that emits spans as they open would send them.
pub fn run_events() -> Vec<ObserveEvent> {
    let spans = run_spans();
    let mut events: Vec<ObserveEvent> = spans.iter().map(started).collect();
    if let Some(root) = spans.iter().find(|span| span.parent_span_id.is_none()) {
        events.push(updated(root));
    }
    events.extend(spans.into_iter().map(ObserveEvent::SpanEnded));
    events
}

fn started(span: &SpanRecord) -> ObserveEvent {
    let mut start = SpanStart::new(
        TenantId::local(),
        span.trace_id.clone(),
        span.span_id.clone(),
        span.name.clone(),
        span.kind,
        span.start_time_unix_nano,
    )
    .with_attributes(span.attributes.clone());
    if let Some(parent) = &span.parent_span_id {
        start = start.with_parent(parent.clone());
    }
    ObserveEvent::SpanStarted(start)
}

fn updated(span: &SpanRecord) -> ObserveEvent {
    let attributes = Map::from_iter([("krusta.test.updated".to_owned(), json!(true))]);
    ObserveEvent::SpanUpdated(SpanUpdate::new(
        TenantId::local(),
        span.trace_id.clone(),
        span.span_id.clone(),
        attributes,
    ))
}

/// Keeps only the events whose signal the exporter accepts, as the pipeline does.
fn routed(exporter: &impl EventExporter, events: Vec<ObserveEvent>) -> Vec<ObserveEvent> {
    events
        .into_iter()
        .filter(|event| {
            event
                .signal()
                .is_some_and(|signal| exporter.accepts(signal))
        })
        .collect()
}

/// Exporting no events succeeds.
pub async fn empty_batch_is_accepted(exporter: impl EventExporter) {
    exporter
        .export(&[])
        .await
        .expect("export of an empty batch");
}

/// The span events of a run, in one batch, are accepted.
pub async fn span_events_are_accepted(exporter: impl EventExporter) {
    let events = routed(&exporter, run_events());
    exporter
        .export(&events)
        .await
        .expect("export of a run's span events");
}

/// `span_ended` without its `span_started` is accepted.
pub async fn end_without_start_is_accepted(exporter: impl EventExporter) {
    let events = routed(
        &exporter,
        run_spans()
            .into_iter()
            .map(ObserveEvent::SpanEnded)
            .collect(),
    );
    exporter
        .export(&events)
        .await
        .expect("export of span_ended events without their start");
}

/// `span_updated` for a span whose start never arrived is accepted, and so is its end
/// later, in another batch.
pub async fn update_without_start_is_accepted(exporter: impl EventExporter) {
    let spans = run_spans();
    let root = spans
        .iter()
        .find(|span| span.parent_span_id.is_none())
        .expect("run_spans has a root")
        .clone();
    let update = routed(&exporter, vec![updated(&root)]);
    exporter
        .export(&update)
        .await
        .expect("export of span_updated without span_started");
    let end = routed(&exporter, vec![ObserveEvent::SpanEnded(root)]);
    exporter
        .export(&end)
        .await
        .expect("export of the span's end in a later batch");
}

/// Events this version does not know are skipped, alone or among known events.
pub async fn unknown_events_are_skipped(exporter: impl EventExporter) {
    let newer: ObserveEvent =
        serde_json::from_value(json!({ "type": "from_a_newer_version", "value": 1 })).unwrap();
    assert_eq!(newer, ObserveEvent::Unknown);
    exporter
        .export(std::slice::from_ref(&newer))
        .await
        .expect("export of an unknown event");
    let mut events = routed(&exporter, run_events());
    events.insert(0, newer);
    exporter
        .export(&events)
        .await
        .expect("export of known events with an unknown one");
}

/// `flush` succeeds after an export.
pub async fn flush_succeeds(exporter: impl EventExporter) {
    let events = routed(&exporter, run_events());
    exporter.export(&events).await.expect("export");
    exporter.flush().await.expect("flush");
}

/// `shutdown` succeeds twice, and `export` afterwards fails with `conflict`, for a run's
/// events and for an empty batch.
pub async fn shutdown_is_idempotent_and_final(exporter: impl EventExporter) {
    let events = routed(&exporter, run_events());
    exporter.export(&events).await.expect("export");
    exporter.shutdown().await.expect("shutdown");
    exporter.shutdown().await.expect("second shutdown");
    let events = routed(&exporter, run_events());
    let err = exporter
        .export(&events)
        .await
        .expect_err("export after shutdown must fail");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "export after shutdown: {err}"
    );
    let err = exporter
        .export(&[])
        .await
        .expect_err("export of an empty batch after shutdown must fail");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "empty export after shutdown: {err}"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krusta_core::connector::{TraceExporter, TraceExporterAdapter};

    use super::*;

    struct Discard;

    #[krusta_core::async_trait]
    impl TraceExporter for Discard {
        async fn export(&self, _spans: &[SpanRecord]) -> krusta_core::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn run_events_start_update_then_end_every_span() {
        let events = run_events();
        let spans = run_spans().len();
        assert_eq!(events.len(), spans * 2 + 1);
        assert!(matches!(events[0], ObserveEvent::SpanStarted(_)));
        assert!(matches!(events[spans], ObserveEvent::SpanUpdated(_)));
        assert!(matches!(events.last(), Some(ObserveEvent::SpanEnded(_))));
    }

    #[tokio::test]
    async fn the_trace_exporter_adapter_passes() {
        run_all(|| TraceExporterAdapter::new(Arc::new(Discard))).await;
    }
}
