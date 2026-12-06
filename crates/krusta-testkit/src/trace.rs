//! Conformance suite for [`TraceExporter`].
//!
//! An exporter is write-only, so the suite checks what every exporter must accept: an empty
//! batch, a batch with every span kind and status and attributes of every JSON type, the
//! spans of a run exported in two batches (a cancelled run's late spans), and `shutdown`.
//! Whether the spans arrived is the backend's own test, against its fake or real server.

use krusta_core::connector::TraceExporter;
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use serde_json::json;

/// Runs every check against fresh exporters from `make`.
pub async fn run_all<E: TraceExporter, F: Fn() -> E>(make: F) {
    empty_batch_is_accepted(make()).await;
    run_batch_is_accepted(make()).await;
    trace_in_two_batches_is_accepted(make()).await;
    shutdown_succeeds(make()).await;
}

/// The spans of one trace with every [`SpanKind`] and every [`SpanStatus`]: a `chat` span,
/// a failed `execute_tool` span, a workflow with one step, a custom span, and last the root
/// `invoke_agent` span, with attributes of every JSON type. Each call returns a new trace.
pub fn run_spans() -> Vec<SpanRecord> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(1);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let trace_id = TraceId::from_u128(u128::from(n) << 64 | 1);
    let root = SpanId::from_u64(n << 8 | 1);
    let start = krusta_core::time::Timestamp::now()
        .as_millis()
        .unsigned_abs()
        * 1_000_000;
    let span = |id: u64, name: &str, kind: SpanKind, status: SpanStatus, attributes| SpanRecord {
        trace_id: trace_id.clone(),
        span_id: SpanId::from_u64(n << 8 | id),
        parent_span_id: (id != 1).then(|| root.clone()),
        name: name.to_owned(),
        kind,
        start_time_unix_nano: UnixNanos(start + id),
        end_time_unix_nano: UnixNanos(start + 1_000_000 + id),
        status,
        attributes: serde_json::from_value(attributes).unwrap(),
    };
    vec![
        span(
            2,
            "chat test-model",
            SpanKind::Model,
            SpanStatus::Ok,
            json!({
                attr::GEN_AI_OPERATION_NAME: "chat",
                attr::GEN_AI_REQUEST_MODEL: "test-model",
                attr::GEN_AI_USAGE_INPUT_TOKENS: 12,
                attr::GEN_AI_USAGE_OUTPUT_TOKENS: 3,
            }),
        ),
        span(
            3,
            "execute_tool search",
            SpanKind::Tool,
            SpanStatus::Error {
                message: "tool failed: timeout".into(),
            },
            json!({
                attr::GEN_AI_TOOL_NAME: "search",
                "krusta.test.list": ["a", 1, true, null],
                "krusta.test.map": {"k": "v"},
                "krusta.test.ratio": 0.5,
                "krusta.test.null": null,
            }),
        ),
        span(
            4,
            "workflow onboarding",
            SpanKind::Workflow,
            SpanStatus::Ok,
            json!({}),
        ),
        span(5, "step fetch", SpanKind::Step, SpanStatus::Ok, json!({})),
        span(
            6,
            "retrieval",
            SpanKind::Custom,
            SpanStatus::Unset,
            json!({ "krusta.test.hits": 3 }),
        ),
        span(
            1,
            "invoke_agent support",
            SpanKind::Agent,
            SpanStatus::Unset,
            json!({ attr::GEN_AI_AGENT_NAME: "support" }),
        ),
    ]
}

/// Exporting no spans succeeds.
pub async fn empty_batch_is_accepted(exporter: impl TraceExporter) {
    exporter
        .export(&[])
        .await
        .expect("export of an empty batch");
}

/// The spans of a run, in one batch, are accepted.
pub async fn run_batch_is_accepted(exporter: impl TraceExporter) {
    exporter
        .export(&run_spans())
        .await
        .expect("export of a run's spans");
}

/// One trace may arrive in several batches (the late spans of a cancelled run).
pub async fn trace_in_two_batches_is_accepted(exporter: impl TraceExporter) {
    let mut spans = run_spans();
    let root = spans.split_off(spans.len() - 1);
    exporter
        .export(&spans)
        .await
        .expect("export of the children");
    exporter
        .export(&root)
        .await
        .expect("export of the root later");
}

/// `shutdown` succeeds after exports, and again when called twice.
pub async fn shutdown_succeeds(exporter: impl TraceExporter) {
    exporter.export(&run_spans()).await.expect("export");
    exporter.shutdown().await.expect("shutdown");
    exporter.shutdown().await.expect("second shutdown");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_spans_are_a_new_trace_each_time() {
        let (a, b) = (run_spans(), run_spans());
        assert_ne!(a[0].trace_id, b[0].trace_id);
        assert!(a.iter().all(|s| s.trace_id == a[0].trace_id));
        assert_eq!(a.iter().filter(|s| s.parent_span_id.is_none()).count(), 1);
    }
}
