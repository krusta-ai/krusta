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
/// - `record` calls [`AuditEvent::validate`] first: an event with an `unknown` action,
///   target, decision or principal fails with `invalid_input` and records nothing.
/// - `Ok` from `record` means the event is stored whole (or accepted by the external log
///   it is forwarded to); an event is never stored in part. After an error or a dropped
///   future the event may or may not be recorded, so a retry can record it twice.
/// - A storage or forwarding failure is `backend`, running out of time is `timeout`, and a
///   stored event that does not parse when listed is `backend`. Events a newer version
///   recorded list with the values this version does not know read as `unknown`.
/// - `list` returns the events whose `tenant_id` is `tenant`, and no other tenant's, in the
///   order they were recorded (oldest first, not by `at`), at most
///   [`PageRequest::effective_limit`] per page. Events recorded concurrently may list in
///   either order, and a cursor is not a change feed: a later page need not hold events
///   whose `record` had not returned when the earlier page was read.
/// - The cursor is opaque. One that does not decode is `invalid_input`; any cursor, even
///   one from another tenant, lists only `tenant`'s events (or is refused with
///   `invalid_input`).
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

// Shared handles are `Send + Sync` (rule 35); `#[async_trait]` makes the futures `Send`.
const _: () = {
    const fn assert_send_sync<T: Send + Sync + ?Sized>() {}
    assert_send_sync::<dyn AuditSink>();
};
