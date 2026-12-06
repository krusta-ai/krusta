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
/// - `record` fails with `invalid_input` for an event that does not pass
///   [`AuditEvent::validate`] (an `unknown` action, target, decision or principal), and
///   records nothing.
/// - `Ok` from `record` means the event is stored (or accepted by the external log it is
///   forwarded to). After an error or a dropped future the event may or may not be
///   recorded, so a retry can record it twice.
/// - `list` returns the events whose `tenant_id` is `tenant`, and no other tenant's, in the
///   order they were recorded (oldest first, not by `at`), at most
///   [`PageRequest::effective_limit`] per page. Events recorded concurrently may list in
///   either order, and a cursor is not a change feed: a later page need not hold events
///   whose `record` had not returned when the earlier page was read.
/// - The cursor is opaque. One this sink did not return is `invalid_input`.
/// - A sink that cannot read its events back (one that forwards them to an external log)
///   answers every `list` with `unsupported`.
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

// Shared handles are `Send + Sync`, and their futures `Send` (rule 35).
const _: () = {
    const fn assert_send_sync<T: Send + Sync + ?Sized>() {}
    assert_send_sync::<dyn AuditSink>();
};

#[expect(dead_code, reason = "compile-time check only")]
fn futures_are_send(sink: &dyn AuditSink, event: &AuditEvent, page: &PageRequest) {
    fn send<T: Send>(_: &T) {}
    let tenant = TenantId::local();
    send(&sink.record(event));
    send(&sink.list(&tenant, page));
}
