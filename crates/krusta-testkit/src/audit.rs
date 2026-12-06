//! Conformance suite for [`AuditSink`].
//!
//! Every check writes to its own tenants (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty sink. A write-only sink (its `list` answers
//! `unsupported`) passes by recording every event and answering every `list` with
//! `unsupported`; the read-back parts of each check are then skipped.

use krusta_core::ErrorCode;
use krusta_core::audit::{AuditAction, AuditDecision, AuditEvent, AuditTarget};
use krusta_core::connector::AuditSink;
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId, UserId};
use krusta_core::page::{Page, PageRequest};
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
    unknown_values_are_invalid(make()).await;
    tenants_never_cross(make()).await;
    list_pages_in_record_order(make()).await;
    broken_cursor_is_invalid_input(make()).await;
}

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("valid tenant id")
}

fn ana() -> Principal {
    Principal::User {
        user_id: UserId::try_from("ana").expect("valid user id"),
    }
}

/// An event in `tenant` at `at`; a fresh run id tells events apart.
fn event(tenant: &TenantId, at: i64) -> AuditEvent {
    AuditEvent::new(
        tenant.clone(),
        ana(),
        AuditAction::Approve,
        AuditTarget::Run {
            run_id: RunId::generate(),
        },
        AuditDecision::Allow,
    )
    .at(Timestamp(1_700_000_000_000 + at))
}

/// One page of `tenant`, or `None` when the sink answers `unsupported` (write-only).
async fn list_page(
    sink: &impl AuditSink,
    tenant: &TenantId,
    page: &PageRequest,
) -> Option<Page<AuditEvent>> {
    match sink.list(tenant, page).await {
        Ok(got) => Some(got),
        Err(err) if err.code() == ErrorCode::Unsupported => None,
        Err(err) => panic!("list failed: {err}"),
    }
}

/// Every event of `tenant`, reading pages of `limit`; `None` for a write-only sink. Fails
/// instead of looping when the cursor does not advance.
async fn list_all(sink: &impl AuditSink, tenant: &TenantId, limit: u32) -> Option<Vec<AuditEvent>> {
    const MAX_PAGES: usize = 100;
    let mut events = Vec::new();
    let mut page = PageRequest::first(limit);
    for _ in 0..MAX_PAGES {
        let got = list_page(sink, tenant, &page).await?;
        assert!(
            got.items.len() <= page.effective_limit(),
            "list returned more events than the page limit"
        );
        events.extend(got.items);
        match got.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => return Some(events),
        }
    }
    panic!("list returned {MAX_PAGES} pages: the cursor does not advance");
}

/// Recorded events list back unchanged, agent chains and every field included; a tenant
/// with no events lists nothing.
pub async fn record_and_list(sink: impl AuditSink) {
    let acme = tenant("audit-rl");
    let Some(before) = list_all(&sink, &acme, 10).await else {
        sink.record(&event(&acme, 1)).await.expect("record");
        return;
    };
    assert!(before.is_empty(), "a new tenant has no events");
    let agent = Principal::agent(
        AgentId::try_from("support").expect("valid agent id"),
        RunId::generate(),
        ana(),
    )
    .expect("valid agent");
    let denied = AuditEvent::new(
        acme.clone(),
        agent,
        AuditAction::Delete,
        AuditTarget::Thread {
            thread_id: ThreadId::generate(),
        },
        AuditDecision::Deny,
    )
    .at(Timestamp(1_700_000_000_002));
    let recorded = vec![event(&acme, 1), denied];
    for e in &recorded {
        sink.record(e).await.expect("record");
    }
    assert_eq!(list_all(&sink, &acme, 10).await, Some(recorded));
}

/// Recording the same event twice keeps both: `record` appends, it never replaces.
pub async fn record_only_appends(sink: impl AuditSink) {
    let acme = tenant("audit-ap");
    let recorded = event(&acme, 1);
    sink.record(&recorded).await.expect("first record");
    sink.record(&recorded).await.expect("second record");
    if let Some(listed) = list_all(&sink, &acme, 10).await {
        assert_eq!(
            listed,
            vec![recorded.clone(), recorded],
            "recording twice keeps both events"
        );
    }
}

/// An event with an `unknown` action, target, decision or principal is `invalid_input` and
/// is not recorded.
pub async fn unknown_values_are_invalid(sink: impl AuditSink) {
    let acme = tenant("audit-un");
    let mut bad = Vec::new();
    for field in 0..4 {
        let mut e = event(&acme, 1);
        match field {
            0 => e.action = AuditAction::Unknown,
            1 => e.target = AuditTarget::Unknown,
            2 => e.decision = AuditDecision::Unknown,
            _ => e.principal = Principal::Unknown,
        }
        bad.push(e);
    }
    for e in &bad {
        let err = sink
            .record(e)
            .await
            .expect_err("an event with an unknown value was recorded");
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{e:?}");
    }
    if let Some(listed) = list_all(&sink, &acme, 10).await {
        assert!(listed.is_empty(), "an invalid event was recorded");
    }
}

/// One tenant never lists another tenant's events, on any page.
pub async fn tenants_never_cross(sink: impl AuditSink) {
    let acme = tenant("audit-a");
    let globex = tenant("audit-g");
    let mut mine = Vec::new();
    let mut theirs = Vec::new();
    for n in 0..3 {
        let a = event(&acme, n);
        let g = event(&globex, n);
        sink.record(&a).await.expect("record acme");
        sink.record(&g).await.expect("record globex");
        mine.push(a);
        theirs.push(g);
    }
    if let Some(listed) = list_all(&sink, &acme, 1).await {
        assert_eq!(listed, mine, "acme, pages of 1");
    }
    if let Some(listed) = list_all(&sink, &globex, 1).await {
        assert_eq!(listed, theirs, "globex, pages of 1");
    }
}

/// Events list oldest first, in the order they were recorded (not by `at`), over pages,
/// each event once.
pub async fn list_pages_in_record_order(sink: impl AuditSink) {
    let acme = tenant("audit-pg");
    // `at` is out of order both ways, so a sink that sorts by `at` fails.
    let events: Vec<_> = [3, 5, 1, 4, 2].iter().map(|&at| event(&acme, at)).collect();
    for e in &events {
        sink.record(e).await.expect("record");
    }
    if let Some(listed) = list_all(&sink, &acme, 2).await {
        assert_eq!(listed, events, "pages of 2");
    }
}

/// A cursor the sink did not return is `invalid_input`.
pub async fn broken_cursor_is_invalid_input(sink: impl AuditSink) {
    let acme = tenant("audit-cu");
    let page = PageRequest {
        limit: 2,
        cursor: Some("not a cursor".into()),
    };
    match sink.list(&acme, &page).await {
        Err(err) => assert!(
            matches!(err.code(), ErrorCode::InvalidInput | ErrorCode::Unsupported),
            "a broken cursor is invalid_input, got {err}"
        ),
        Ok(_) => panic!("a broken cursor was accepted"),
    }
}
