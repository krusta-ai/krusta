use async_trait::async_trait;

use crate::error::Result;
use crate::trace::SpanRecord;

/// Sends finished spans somewhere (Krusta Observe, any OTLP endpoint, Langfuse, ...).
///
/// Called in batches from a background task; implementations should not retry forever,
/// because a slow exporter must never slow down agents.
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
