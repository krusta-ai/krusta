//! Conformance suite for [`AuditSink`].
//!
//! Every check writes to its own tenant (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty sink.

use krusta_core::audit::{AuditAction, AuditDecision, AuditEvent, AuditTarget};
use krusta_core::connector::AuditSink;
use krusta_core::id::{RunId, TenantId, UserId};
use krusta_core::page::PageRequest;
use krusta_core::principal::Principal;
use krusta_core::time::Timestamp;

/// Runs every check against sinks from `make`.
pub async fn run_all<S, F>(make: F)
where
    S: AuditSink,
    F: Fn() -> S,
{
    record_and_list(make()).await;
    record_only_appends(make()).await;
    tenants_never_cross(make()).await;
    list_pages_in_record_order(make()).await;
}

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("valid tenant id")
}

/// An event in `tenant`; `n` tells events apart.
fn event(tenant: &TenantId, n: i64) -> AuditEvent {
    AuditEvent::new(
        tenant.clone(),
        Principal::User {
            user_id: UserId::try_from("ana").expect("valid user id"),
        },
        AuditAction::ToolApproval,
        AuditTarget::Run {
            run_id: RunId::generate(),
        },
        AuditDecision::Allowed,
    )
    .at(Timestamp(1_700_000_000_000 + n))
}

/// Every event of `tenant`, reading every page of `limit`.
async fn list_all(sink: &impl AuditSink, tenant: &TenantId, limit: u32) -> Vec<AuditEvent> {
    let mut events = Vec::new();
    let mut page = PageRequest::first(limit);
    loop {
        let got = sink.list(tenant, &page).await.expect("list");
        assert!(
            got.items.len() <= page.effective_limit(),
            "list returned more events than the page limit"
        );
        events.extend(got.items);
        match got.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return events,
        }
    }
}

/// A recorded event lists back unchanged; a tenant with no events lists nothing.
pub async fn record_and_list(sink: impl AuditSink) {
    let acme = tenant("audit-rl");
    assert!(
        list_all(&sink, &acme, 10).await.is_empty(),
        "a new tenant has no events"
    );
    let recorded = event(&acme, 1);
    sink.record(&recorded).await.expect("record");
    assert_eq!(list_all(&sink, &acme, 10).await, vec![recorded]);
}

/// Recording the same event twice keeps both: `record` appends, it never replaces.
pub async fn record_only_appends(sink: impl AuditSink) {
    let acme = tenant("audit-ap");
    let recorded = event(&acme, 1);
    sink.record(&recorded).await.expect("first record");
    sink.record(&recorded).await.expect("second record");
    assert_eq!(
        list_all(&sink, &acme, 10).await,
        vec![recorded.clone(), recorded],
        "recording twice keeps both events"
    );
}

/// One tenant never lists another tenant's events.
pub async fn tenants_never_cross(sink: impl AuditSink) {
    let acme = tenant("audit-a");
    let globex = tenant("audit-g");
    let a = event(&acme, 1);
    let g = event(&globex, 1);
    sink.record(&a).await.expect("record acme");
    sink.record(&g).await.expect("record globex");
    assert_eq!(list_all(&sink, &acme, 10).await, vec![a]);
    assert_eq!(list_all(&sink, &globex, 10).await, vec![g]);
}

/// Events list oldest first, in the order they were recorded (not by `at`), over pages,
/// each event once.
pub async fn list_pages_in_record_order(sink: impl AuditSink) {
    let acme = tenant("audit-pg");
    // `at` goes backwards, so a sink that sorts by `at` instead of record order fails.
    let events: Vec<_> = (0..5).map(|n| event(&acme, 10 - n)).collect();
    for recorded in &events {
        sink.record(recorded).await.expect("record");
    }
    assert_eq!(list_all(&sink, &acme, 2).await, events, "pages of 2");
}
