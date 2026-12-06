use async_trait::async_trait;

use crate::audit::AuditEvent;
use crate::error::Result;
use crate::id::TenantId;
use crate::page::{Page, PageRequest};

/// Where [`AuditEvent`]s are kept (RFC 0011): an append-only log per tenant.
///
/// Contract (checked by `krusta_testkit::audit`):
///
/// - `record` only appends. Nothing changes or deletes a recorded event, and recording the
///   same event twice keeps both.
/// - `list` returns the events whose `tenant_id` is `tenant`, and no other tenant's, in the
///   order they were recorded (oldest first), a page at a time. The cursor is opaque.
/// - A sink that cannot read its events back (one that forwards them to an external log)
///   returns `unsupported` from `list`.
///
/// `krusta_core::memory::MemoryAuditSink` (feature `memory`) is the reference
/// implementation.
#[async_trait]
pub trait AuditSink: Send + Sync {
    /// Appends an event.
    async fn record(&self, event: &AuditEvent) -> Result<()>;
    /// Lists a tenant's events, oldest first.
    async fn list(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<AuditEvent>>;
}

// Shared handles are `Send + Sync` (rule 35), and so are the futures of `dyn AuditSink`.
const _: () = {
    const fn assert_send_sync<T: Send + Sync + ?Sized>() {}
    assert_send_sync::<dyn AuditSink>();
};
