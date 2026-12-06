use async_trait::async_trait;

use crate::error::Result;
use crate::trace::SpanRecord;

/// Sends finished spans somewhere (Krusta Observe, any OTLP endpoint, Langfuse, ...).
///
/// The agent calls it once per run, awaited at the end of the run (or from a spawned task
/// for a cancelled run, RFC 0004); implementations must not retry forever, because a slow
/// exporter delays the end of every run.
///
/// Contract (checked by `krusta_testkit::trace`):
///
/// - Exporting an empty batch succeeds.
/// - One trace may arrive over several batches (the late spans of a cancelled run).
/// - `shutdown` may be called more than once; each call succeeds.
#[async_trait]
pub trait TraceExporter: Send + Sync {
    /// Exports a batch of spans.
    async fn export(&self, spans: &[SpanRecord]) -> Result<()>;
    /// Flushes buffers before the process exits.
    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}
