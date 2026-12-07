use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;

use super::TraceExporter;
use crate::error::{Error, Result};
use crate::id::TenantId;
use crate::observe::ObserveEvent;
use crate::trace::{SpanRecord, TraceId};

/// A kind of observability data, used to route events (RFC 0015).
///
/// ```
/// use krusta_core::connector::Signal;
/// assert_eq!(Signal::Spans.as_str(), "spans");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Signal {
    /// `span_started`, `span_updated` and `span_ended` events.
    Spans,
    /// Log records.
    Logs,
    /// Metric measurements and windows.
    Metrics,
    /// Machine scores (RFC 0016, RFC 0017): score events whose source is `experiment`,
    /// `online`, or one this version does not know.
    Scores,
    /// The judgments of people (RFC 0017): score events whose source is `feedback` (an
    /// application's users) or `annotation` (a reviewer).
    Feedback,
}

impl Signal {
    /// The signal's name, for logs and drop reports.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Spans => "spans",
            Self::Logs => "logs",
            Self::Metrics => "metrics",
            Self::Scores => "scores",
            Self::Feedback => "feedback",
        }
    }
}

impl fmt::Display for Signal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Sends observability events somewhere: Krusta Observe, an OTLP endpoint, Langfuse, the
/// console (RFC 0015).
///
/// Exporters are called by the observe pipeline's workers, never on a run's path. The
/// pipeline batches, retries and reports drops; an exporter makes one attempt per call.
///
/// Contract (checked by `krusta_testkit::observe`):
///
/// - Exporting an empty batch succeeds.
/// - Only events whose signal [`accepts`](Self::accepts) returns `true` for are passed in.
/// - The events of one span may arrive over several batches; `span_ended` may arrive
///   without `span_started`, and `span_updated` may arrive for a span whose start was never
///   received. Exporters skip such updates or keep them until `span_ended`; they never fail
///   on them.
/// - [`ObserveEvent::Unknown`] and events the exporter does not handle are skipped, not
///   errors.
/// - One `export` call makes one attempt, bounded by the exporter's own timeouts, and
///   never retries. Errors carry the code that tells the pipeline whether a retry can help:
///   `timeout`, `rate_limited` and `backend` are retried, every other code is not
///   ([`Error::is_retryable`]); an exporter marks an error of a retryable code as final
///   with [`Error::never_retry`] and passes a server's `Retry-After` with
///   [`Error::with_retry_after`].
/// - A batch the destination accepted with some events rejected (OTLP partial success)
///   returns `Ok`; the rejected events are logged at `warn` with their count and are not
///   retried, since sending them again would be rejected again.
/// - `export` is cancel-safe: the pipeline drops its future when its export timeout
///   expires, and the exporter must not leave state half-written.
/// - `flush` returns once data handed to `export` is sent (for exporters that buffer
///   internally). `shutdown` may be called more than once; each call succeeds. `export`
///   after `shutdown` fails with `conflict`.
///
/// A type that implements both this trait and [`TraceExporter`] has two `export` methods;
/// call them as `EventExporter::export(&exporter, events)` when both traits are in scope.
#[async_trait]
pub trait EventExporter: Send + Sync {
    /// Whether this exporter takes events of `signal`. Default: every signal.
    fn accepts(&self, signal: Signal) -> bool {
        let _ = signal;
        true
    }

    /// Exports a batch of events.
    async fn export(&self, events: &[ObserveEvent]) -> Result<()>;

    /// Sends anything the exporter buffers itself.
    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    /// Flushes and releases resources before the process exits.
    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

/// Where code that records data hands events over: the agent, the `tracing` layer,
/// metrics, the OTLP ingestion route (RFC 0015).
///
/// `emit` never blocks, never awaits and never fails: when the sink cannot take an event
/// it drops it and reports the drop its own way. Recording must not slow down or fail a
/// run.
#[async_trait]
pub trait ObserveSink: Send + Sync {
    /// Hands one event over.
    fn emit(&self, event: ObserveEvent);

    /// Waits until every event emitted before this call is exported or dropped, at most
    /// `timeout`; answers `timeout` when time ran out (the events keep going). For the end
    /// of a process, not of a run: it also closes open metric windows and flushes every
    /// exporter.
    async fn flush(&self, timeout: Duration) -> Result<()>;

    /// Waits, at most `timeout`, until the events of one trace emitted before this call
    /// are exported or dropped, sending the batches that hold them at once. What the agent
    /// awaits at the end of a run. Unlike `flush`, it closes no metric window and calls
    /// no exporter's `flush`. The default returns `Ok(())` at once, so a sink that
    /// cannot wait per trace never turns each run end into a global flush.
    async fn flush_trace(
        &self,
        tenant: &TenantId,
        trace_id: &TraceId,
        timeout: Duration,
    ) -> Result<()> {
        let _ = (tenant, trace_id, timeout);
        Ok(())
    }
}

/// Exposes a [`TraceExporter`] as an [`EventExporter`]: forwards the spans of `span_ended`
/// events in one [`TraceExporter::export`] call per batch, and accepts only
/// [`Signal::Spans`]. `span_started` and `span_updated` are skipped.
///
/// The adapter keeps its own shutdown state, so `export` after `shutdown` fails with
/// `conflict` whatever the wrapped exporter does.
/// The state is set before the wrapped exporter's `shutdown` runs: if that fails, the
/// error is returned once and later calls succeed without calling it again.
///
/// ```
/// use std::sync::Arc;
/// use krusta_core::connector::{EventExporter, Signal, TraceExporter, TraceExporterAdapter};
/// use krusta_core::trace::SpanRecord;
///
/// struct Print;
///
/// #[krusta_core::async_trait]
/// impl TraceExporter for Print {
///     async fn export(&self, spans: &[SpanRecord]) -> krusta_core::Result<()> {
///         for span in spans {
///             println!("{}", span.name);
///         }
///         Ok(())
///     }
/// }
///
/// let exporter: Arc<dyn EventExporter> = Arc::new(TraceExporterAdapter::new(Print));
/// assert!(exporter.accepts(Signal::Spans));
/// assert!(!exporter.accepts(Signal::Logs));
/// ```
pub struct TraceExporterAdapter<E> {
    inner: E,
    shut_down: AtomicBool,
}

impl<E: TraceExporter> TraceExporterAdapter<E> {
    /// Wraps `inner`.
    pub const fn new(inner: E) -> Self {
        Self {
            inner,
            shut_down: AtomicBool::new(false),
        }
    }

    /// The wrapped exporter.
    #[must_use]
    pub const fn inner(&self) -> &E {
        &self.inner
    }
}

impl<E> fmt::Debug for TraceExporterAdapter<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TraceExporterAdapter")
            .field("shut_down", &self.shut_down.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<E: TraceExporter> EventExporter for TraceExporterAdapter<E> {
    fn accepts(&self, signal: Signal) -> bool {
        signal == Signal::Spans
    }

    async fn export(&self, events: &[ObserveEvent]) -> Result<()> {
        if self.shut_down.load(Ordering::Acquire) {
            return Err(Error::conflict("the exporter was shut down"));
        }
        let spans: Vec<SpanRecord> = events
            .iter()
            .filter_map(|event| match event {
                ObserveEvent::SpanEnded(span) => Some(span.clone()),
                _ => None,
            })
            .collect();
        if spans.is_empty() {
            return Ok(());
        }
        self.inner.export(&spans).await
    }

    async fn shutdown(&self) -> Result<()> {
        if self.shut_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        self.inner.shutdown().await
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TraceExporterAdapter<std::sync::Arc<dyn TraceExporter>>>();
    assert_send_sync::<Signal>();
};

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, PoisonError};

    use serde_json::Map;

    use super::*;
    use crate::observe::{SpanStart, SpanUpdate};
    use crate::trace::{SpanId, SpanKind, SpanStatus, UnixNanos};

    #[derive(Default)]
    struct Recorder {
        batches: Mutex<Vec<Vec<SpanRecord>>>,
        shutdowns: Mutex<usize>,
    }

    #[async_trait]
    impl TraceExporter for Recorder {
        async fn export(&self, spans: &[SpanRecord]) -> Result<()> {
            self.batches
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(spans.to_vec());
            Ok(())
        }

        async fn shutdown(&self) -> Result<()> {
            *self
                .shutdowns
                .lock()
                .unwrap_or_else(PoisonError::into_inner) += 1;
            Ok(())
        }
    }

    fn ended(id: u64) -> SpanRecord {
        SpanRecord {
            trace_id: TraceId::from_u128(1),
            span_id: SpanId::from_u64(id),
            parent_span_id: None,
            name: format!("span {id}"),
            kind: SpanKind::Custom,
            start_time_unix_nano: UnixNanos(1),
            end_time_unix_nano: UnixNanos(2),
            status: SpanStatus::Ok,
            attributes: Map::new(),
        }
    }

    #[tokio::test]
    async fn adapter_forwards_only_ended_spans_in_one_call() {
        let recorder = Arc::new(Recorder::default());
        let adapter = TraceExporterAdapter::new(Arc::clone(&recorder));
        let start = SpanStart::new(
            TenantId::local(),
            TraceId::from_u128(1),
            SpanId::from_u64(1),
            "root",
            SpanKind::Agent,
            UnixNanos(1),
        );
        let update = SpanUpdate::new(
            TenantId::local(),
            TraceId::from_u128(1),
            SpanId::from_u64(1),
            Map::new(),
        );
        adapter
            .export(&[
                ObserveEvent::SpanStarted(start),
                ObserveEvent::SpanEnded(ended(2)),
                ObserveEvent::SpanUpdated(update),
                ObserveEvent::Unknown,
                ObserveEvent::SpanEnded(ended(1)),
            ])
            .await
            .unwrap();
        // A batch without ended spans makes no call.
        adapter.export(&[ObserveEvent::Unknown]).await.unwrap();
        let batches = recorder
            .batches
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(batches, [vec![ended(2), ended(1)]]);
        assert!(adapter.accepts(Signal::Spans));
        assert!(!adapter.accepts(Signal::Metrics));
    }

    #[tokio::test]
    async fn adapter_refuses_export_after_shutdown_and_shuts_the_inner_down_once() {
        let recorder = Arc::new(Recorder::default());
        let adapter = TraceExporterAdapter::new(Arc::clone(&recorder));
        adapter.shutdown().await.unwrap();
        adapter.shutdown().await.unwrap();
        let err = adapter
            .export(&[ObserveEvent::SpanEnded(ended(1))])
            .await
            .unwrap_err();
        assert_eq!(err.code(), crate::ErrorCode::Conflict);
        assert_eq!(
            *recorder
                .shutdowns
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
            1
        );
        assert!(format!("{adapter:?}").contains("shut_down: true"));
    }

    /// Counts `flush_trace` calls, so the test sees whether `Arc` and `Box` forward it
    /// instead of falling back to the default.
    #[derive(Default)]
    struct TraceFlushes(Mutex<usize>);

    #[async_trait]
    impl ObserveSink for TraceFlushes {
        fn emit(&self, _event: ObserveEvent) {}

        async fn flush(&self, _timeout: Duration) -> Result<()> {
            Ok(())
        }

        async fn flush_trace(
            &self,
            _tenant: &TenantId,
            _trace_id: &TraceId,
            _timeout: Duration,
        ) -> Result<()> {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            Ok(())
        }
    }

    #[tokio::test]
    async fn arc_and_box_forward_flush_trace() {
        let sink = Arc::new(TraceFlushes::default());
        let boxed: Box<dyn ObserveSink> = Box::new(Arc::clone(&sink));
        let (tenant, trace) = (TenantId::local(), TraceId::from_u128(1));
        let timeout = Duration::from_secs(1);
        boxed.flush_trace(&tenant, &trace, timeout).await.unwrap();
        ObserveSink::flush_trace(&sink, &tenant, &trace, timeout)
            .await
            .unwrap();
        assert_eq!(*sink.0.lock().unwrap_or_else(PoisonError::into_inner), 2);
    }
}
