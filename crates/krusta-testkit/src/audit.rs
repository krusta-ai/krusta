//! Conformance suite for [`AuditSink`].
//!
//! Every check writes to its own tenants (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty sink. A write-only sink (its `list` answers
//! `unsupported`) passes by recording every event and answering every `list` with
//! `unsupported`; the read-back parts of each check are then skipped.

use krusta_core::ErrorCode;
use krusta_core::audit::{AccessDecision, AuditAction, AuditEvent, AuditTarget};
use krusta_core::connector::AuditSink;
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId, UserId};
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
        AccessDecision::Allow,
    )
    .at(Timestamp(1_700_000_000_000 + at))
}

/// Whether the sink reads its events back: `false` when the first page of `tenant`
/// answers `unsupported` (a write-only sink). Every later `list` must then answer
/// `unsupported` too, and on a readable sink it never may.
async fn readable(sink: &impl AuditSink, tenant: &TenantId) -> bool {
    match sink.list(tenant, &PageRequest::first(10)).await {
        Ok(_) => true,
        Err(err) if err.code() == ErrorCode::Unsupported => false,
        Err(err) => panic!("list failed: {err}"),
    }
}

/// A write-only sink still answers `list` with `unsupported`, never with partial data.
async fn still_write_only(sink: &impl AuditSink, tenant: &TenantId) {
    let err = sink
        .list(tenant, &PageRequest::first(10))
        .await
        .expect_err("a write-only sink listed events");
    assert_eq!(err.code(), ErrorCode::Unsupported, "a write-only sink");
}

/// Every event of `tenant` on a readable sink, reading pages of `limit`. Fails instead of
/// looping when the cursor does not advance.
async fn list_all(sink: &impl AuditSink, tenant: &TenantId, limit: u32) -> Vec<AuditEvent> {
    const MAX_PAGES: usize = 100;
    let mut events = Vec::new();
    let mut page = PageRequest::first(limit);
    for _ in 0..MAX_PAGES {
        let got = sink
            .list(tenant, &page)
            .await
            .expect("list (a readable sink answers every page)");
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
    panic!("list returned {MAX_PAGES} pages: the cursor does not advance");
}

/// Checks the listed events of `tenant`, or that a write-only sink still lists nothing.
async fn check_list(
    sink: &impl AuditSink,
    readable: bool,
    tenant: &TenantId,
    limit: u32,
    expected: &[AuditEvent],
    what: &str,
) {
    if readable {
        assert_eq!(list_all(sink, tenant, limit).await, expected, "{what}");
    } else {
        still_write_only(sink, tenant).await;
    }
}

/// Recorded events list back unchanged, agent chains and every field included; a tenant
/// with no events lists nothing.
pub async fn record_and_list(sink: impl AuditSink) {
    let acme = tenant("audit-rl");
    let readable = readable(&sink, &acme).await;
    check_list(
        &sink,
        readable,
        &acme,
        10,
        &[],
        "a new tenant has no events",
    )
    .await;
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
        AccessDecision::Deny,
    )
    .at(Timestamp(1_700_000_000_002));
    let recorded = vec![event(&acme, 1), denied];
    for e in &recorded {
        sink.record(e).await.expect("record");
    }
    check_list(&sink, readable, &acme, 10, &recorded, "round trip").await;
}

/// Recording the same event twice keeps both: `record` appends, it never replaces.
pub async fn record_only_appends(sink: impl AuditSink) {
    let acme = tenant("audit-ap");
    let readable = readable(&sink, &acme).await;
    let recorded = event(&acme, 1);
    sink.record(&recorded).await.expect("first record");
    sink.record(&recorded).await.expect("second record");
    let expected = [recorded.clone(), recorded];
    check_list(
        &sink,
        readable,
        &acme,
        10,
        &expected,
        "recording twice keeps both",
    )
    .await;
}

/// An event with an `unknown` action, target, decision or principal (also at the end of an
/// agent chain) is `invalid_input` and is not recorded.
pub async fn unknown_values_are_invalid(sink: impl AuditSink) {
    let acme = tenant("audit-un");
    let readable = readable(&sink, &acme).await;
    let mut bad = Vec::new();
    for field in 0..5 {
        let mut e = event(&acme, 1);
        match field {
            0 => e.action = AuditAction::Unknown,
            1 => e.target = AuditTarget::Unknown,
            2 => e.decision = AccessDecision::Unknown,
            3 => e.principal = Principal::Unknown,
            _ => {
                // Two agents deep, so a sink must check the whole chain.
                let agent = |on_behalf_of| {
                    Principal::agent(
                        AgentId::try_from("support").expect("valid agent id"),
                        RunId::generate(),
                        on_behalf_of,
                    )
                    .expect("valid agent")
                };
                e.principal = agent(agent(Principal::Unknown));
            }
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
    check_list(&sink, readable, &acme, 10, &[], "no invalid event recorded").await;
}

/// One tenant never lists another tenant's events, on any page.
pub async fn tenants_never_cross(sink: impl AuditSink) {
    let acme = tenant("audit-a");
    let globex = tenant("audit-g");
    let readable = readable(&sink, &acme).await;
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
    check_list(&sink, readable, &acme, 1, &mine, "acme, pages of 1").await;
    check_list(&sink, readable, &globex, 1, &theirs, "globex, pages of 1").await;
    if !readable {
        return;
    }
    // A cursor from globex, given for acme, lists only acme's events (or is refused).
    let globex_page = sink
        .list(&globex, &PageRequest::first(1))
        .await
        .expect("list globex");
    let cursor = globex_page
        .next_cursor
        .expect("globex has more than one page");
    let page = PageRequest {
        limit: 10,
        cursor: Some(cursor),
    };
    match sink.list(&acme, &page).await {
        Ok(got) => assert!(
            got.items.iter().all(|e| e.tenant_id == acme),
            "another tenant's cursor listed its events"
        ),
        Err(err) => assert_eq!(
            err.code(),
            ErrorCode::InvalidInput,
            "another tenant's cursor"
        ),
    }
}

/// Events list oldest first, in the order they were recorded (not by `at`), over pages,
/// each event once.
pub async fn list_pages_in_record_order(sink: impl AuditSink) {
    let acme = tenant("audit-pg");
    let readable = readable(&sink, &acme).await;
    // `at` is out of order both ways, so a sink that sorts by `at` fails.
    let events: Vec<_> = [3, 5, 1, 4, 2].iter().map(|&at| event(&acme, at)).collect();
    for e in &events {
        sink.record(e).await.expect("record");
    }
    check_list(&sink, readable, &acme, 2, &events, "pages of 2").await;
}

/// A cursor that does not decode is `invalid_input` (`unsupported` on a write-only sink).
pub async fn broken_cursor_is_invalid_input(sink: impl AuditSink) {
    let acme = tenant("audit-cu");
    let expected = if readable(&sink, &acme).await {
        ErrorCode::InvalidInput
    } else {
        ErrorCode::Unsupported
    };
    let page = PageRequest {
        limit: 2,
        cursor: Some("not a cursor".into()),
    };
    let err = sink
        .list(&acme, &page)
        .await
        .expect_err("a broken cursor was accepted");
    assert_eq!(err.code(), expected, "a broken cursor");
}
