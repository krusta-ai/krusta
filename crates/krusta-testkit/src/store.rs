//! Conformance suite for [`Store`] (threads, messages, runs, checkpoints).
//!
//! Every check generates its own thread, resource and run ids, so the factory may return
//! one shared store.

pub mod claims;

use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, QueuedRun, Resource, Store, Thread, ThreadFilter};
use krusta_core::id::{AgentId, ProjectId, ResourceId, RunId, TenantId, ThreadId, UserId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::principal::{Caller, Principal};
use krusta_core::run::{AgentVersion, Run, RunPause, RunStatus};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::time::Timestamp;

/// Runs every check against stores from `make` (fresh or shared). Run claims have their
/// own suite, [`claims::run_all`], which needs a way to wait.
pub async fn run_all<S: Store, F: Fn() -> S>(make: F) {
    create_and_get_thread(make()).await;
    threads_keep_their_tenant(make()).await;
    duplicate_thread_is_conflict(make()).await;
    missing_thread_is_none(make()).await;
    thread_listing_checks(&make).await;
    messages_keep_append_order_across_pages(make()).await;
    append_to_missing_thread_is_not_found(make()).await;
    delete_thread_removes_messages_and_is_idempotent(make()).await;
    put_run_upserts(make()).await;
    checkpoints_must_be_sequential(make()).await;
    missing_checkpoint_is_none(make()).await;
    optional_run_store_checks(&make).await;
    tenant_isolation_checks(&make).await;
}

/// The checks of `list_threads`: per resource and owner, newest first, in full pages.
async fn thread_listing_checks<S: Store, F: Fn() -> S>(make: &F) {
    threads_are_listed_per_resource_newest_first(make()).await;
    thread_pages_walk_every_thread_once(make()).await;
    threads_are_listed_per_owner_in_full_pages(make()).await;
}

/// The tenant isolation checks (RFC 0011): ids are unique per tenant, so the same id in
/// two tenants names two records, and no call in one tenant reads, changes or deletes a
/// record of another. Each passes without checking more when the store answers
/// `unsupported` for another tenant than `default`.
pub async fn tenant_isolation_checks<S: Store, F: Fn() -> S>(make: &F) {
    same_thread_id_in_two_tenants_never_crosses(make()).await;
    thread_messages_and_deletes_stay_in_their_tenant(make()).await;
    same_run_id_in_two_tenants_never_crosses(make()).await;
    run_transitions_and_queued_runs_stay_in_their_tenant(make()).await;
    single_tenant_stores_fail_closed(make()).await;
    writes_carrying_another_tenant_are_internal(make()).await;
    resources_are_kept_per_tenant_and_owner(make()).await;
}

/// The checks of `RunStore`'s optional methods (RFC 0007): each passes without checking
/// anything when the store answers `unsupported`.
async fn optional_run_store_checks<S: Store, F: Fn() -> S>(make: &F) {
    transition_run_is_conditional(make()).await;
    transition_run_touches_only_its_run(make()).await;
    transition_run_leaves_missing_runs_alone(make()).await;
    transition_run_rejects_another_id(make()).await;
    queued_runs_round_trip(make()).await;
    deleting_a_queued_run_is_idempotent(make()).await;
    deleting_a_queued_run_keeps_the_run(make()).await;
}

/// Whether `result` is the `unsupported` answer of a store that does not implement an
/// optional method (the provided methods of `RunStore`). The check that called it then stops.
fn unsupported<T: std::fmt::Debug>(result: &krusta_core::Result<T>) -> bool {
    matches!(result, Err(err) if err.code() == ErrorCode::Unsupported)
}

fn thread_at(resource_id: &ResourceId, millis: i64) -> Thread {
    let mut thread = Thread::new(resource_id.clone());
    thread.created_at = Timestamp(millis);
    thread
}

/// The filter that names `thread`'s resource: its resource id and owner.
fn resource_of(thread: &Thread) -> ThreadFilter {
    ThreadFilter::resource(thread.resource_id.clone())
        .owned_by(thread.owner.as_ref().and_then(Principal::key))
}

/// A thread of another tenant than `default` reads back with its tenant, or its creation
/// answers `unsupported` (a backend without a tenant column yet); it is never stored
/// without its tenant.
pub async fn threads_keep_their_tenant(store: impl Store) {
    let mut thread = Thread::new(ResourceId::generate());
    thread.tenant_id = TenantId::try_from("acme").expect("TenantId::try_from");
    thread.owner = Some(user("ana"));
    let created = store.create_thread(&thread).await;
    if unsupported(&created) {
        let missing = store
            .get_thread(&thread.tenant_id, &thread.id)
            .await
            .expect("get_thread");
        assert_eq!(missing, None, "an unsupported create stored the thread");
        return;
    }
    created.expect("create_thread");
    let read = store
        .get_thread(&thread.tenant_id, &thread.id)
        .await
        .expect("get_thread");
    assert_eq!(read.as_ref(), Some(&thread), "the thread lost its tenant");
}

/// A created thread reads back unchanged, with and without an owner, from `get_thread`
/// and `list_threads`.
pub async fn create_and_get_thread(store: impl Store) {
    let resource = ResourceId::generate();
    let plain = Thread::new(resource.clone());
    let mut owned = thread_at(&resource, 1);
    owned.owner = Some(user("ana"));
    for thread in [&plain, &owned] {
        store.create_thread(thread).await.expect("create_thread");
        assert_eq!(
            store
                .get_thread(&local(), &thread.id)
                .await
                .expect("get_thread")
                .as_ref(),
            Some(thread)
        );
    }
    for thread in [plain, owned] {
        let page = store
            .list_threads(&local(), &resource_of(&thread), &PageRequest::first(10))
            .await
            .expect("list_threads");
        assert_eq!(page.items, [thread], "list_threads returns every field");
    }
}

/// Creating the same id twice fails with `conflict`.
pub async fn duplicate_thread_is_conflict(store: impl Store) {
    let thread = Thread::new(ResourceId::generate());
    store.create_thread(&thread).await.expect("create_thread");
    let err = store
        .create_thread(&thread)
        .await
        .expect_err("duplicate create_thread succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "duplicate create_thread");
}

/// Unknown ids are `Ok(None)`, not errors.
pub async fn missing_thread_is_none(store: impl Store) {
    let id = ThreadId::generate();
    assert_eq!(
        store.get_thread(&local(), &id).await.expect("get_thread"),
        None
    );
}

/// `list_threads` filters by resource and sorts newest first.
pub async fn threads_are_listed_per_resource_newest_first(store: impl Store) {
    let (mine, other) = (ResourceId::generate(), ResourceId::generate());
    let old = thread_at(&mine, 1_000);
    let new = thread_at(&mine, 2_000);
    for thread in [&old, &new, &thread_at(&other, 3_000)] {
        store.create_thread(thread).await.expect("create_thread");
    }
    let page = store
        .list_threads(
            &local(),
            &ThreadFilter::resource(mine),
            &PageRequest::first(10),
        )
        .await
        .expect("list_threads");
    let ids: Vec<_> = page.items.iter().map(|t| &t.id).collect();
    assert_eq!(ids, [&new.id, &old.id], "newest first, only this resource");
    assert_eq!(page.next_cursor, None);
}

/// Cursors over `list_threads` return every thread exactly once, newest first.
pub async fn thread_pages_walk_every_thread_once(store: impl Store) {
    let owner = ResourceId::generate();
    let mut created: Vec<Thread> = (0..5).map(|i| thread_at(&owner, 1_000 + i)).collect();
    for thread in &created {
        store.create_thread(thread).await.expect("create_thread");
    }
    created.reverse();

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store
            .list_threads(&local(), &ThreadFilter::resource(owner.clone()), &page)
            .await
            .expect("list_threads");
        assert!(result.items.len() <= 2, "page larger than limit");
        seen.extend(result.items);
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, created);
}

/// One resource id used by two owners, without an owner, by an owner without a key and
/// by an agent names separate resources (RFC 0011): each filter lists only its own threads, and
/// every page but the last is full, since the store filters in its query.
pub async fn threads_are_listed_per_owner_in_full_pages(store: impl Store) {
    let resource = ResourceId::generate();
    // An agent acting for ana is not ana: servers store the subject, so an agent owner is
    // a record no caller owns, like `Unknown`.
    let agent = Principal::agent(AgentId::generate(), RunId::generate(), user("ana"))
        .expect("Principal::agent");
    let owners = [
        Some(user("ana")),
        Some(user("bia")),
        None,
        Some(Principal::Unknown),
        Some(agent),
    ];
    let mut created = Vec::new();
    // Interleaved, so a store that filtered after reading would return short pages.
    for i in 0..15 {
        let mut thread = thread_at(&resource, 1_000 + i);
        thread.owner = owners[usize::try_from(i).expect("small") % owners.len()].clone();
        store.create_thread(&thread).await.expect("create_thread");
        created.push(thread);
    }
    created.reverse();
    for owner in [Some(user("ana")), Some(user("bia")), None] {
        let filter = ThreadFilter::resource(resource.clone())
            .owned_by(owner.as_ref().and_then(Principal::key));
        let expected: Vec<&Thread> = created.iter().filter(|t| t.owner == owner).collect();
        let mut seen = Vec::new();
        let mut page = PageRequest::first(2);
        loop {
            let result = store
                .list_threads(&local(), &filter, &page)
                .await
                .expect("list_threads");
            let full = result.items.len() == 2;
            seen.extend(result.items);
            let Some(cursor) = result.next_cursor else {
                break;
            };
            assert!(full, "a page before the last is short");
            page.cursor = Some(cursor);
        }
        assert_eq!(
            seen.iter().collect::<Vec<_>>(),
            expected,
            "list_threads for {owner:?}: only that owner's threads, newest first"
        );
    }
}

/// Messages come back oldest first, and cursors walk all of them exactly once.
pub async fn messages_keep_append_order_across_pages(store: impl Store) {
    let thread = Thread::new(ResourceId::generate());
    store.create_thread(&thread).await.expect("create_thread");
    let sent: Vec<Message> = (0..5).map(|i| Message::user(format!("m{i}"))).collect();
    store
        .append_messages(&local(), &thread.id, &sent[..2])
        .await
        .expect("append_messages");
    store
        .append_messages(&local(), &thread.id, &sent[2..])
        .await
        .expect("append_messages");

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store
            .list_messages(&local(), &thread.id, &page)
            .await
            .expect("list_messages");
        assert!(result.items.len() <= 2, "page larger than limit");
        seen.extend(result.items);
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, sent);
}

/// Appending to an unknown thread fails with `not_found`.
pub async fn append_to_missing_thread_is_not_found(store: impl Store) {
    let id = ThreadId::generate();
    let err = store
        .append_messages(&local(), &id, &[Message::user("hi")])
        .await
        .expect_err("append_messages to a missing thread succeeded");
    assert_eq!(err.code(), ErrorCode::NotFound);
}

/// Deleting a thread removes its messages; deleting again succeeds.
pub async fn delete_thread_removes_messages_and_is_idempotent(store: impl Store) {
    let thread = Thread::new(ResourceId::generate());
    store.create_thread(&thread).await.expect("create_thread");
    store
        .append_messages(&local(), &thread.id, &[Message::user("hi")])
        .await
        .expect("append_messages");
    store
        .delete_thread(&local(), &thread.id)
        .await
        .expect("delete_thread");
    store
        .delete_thread(&local(), &thread.id)
        .await
        .expect("second delete_thread");
    assert_eq!(
        store
            .get_thread(&local(), &thread.id)
            .await
            .expect("get_thread"),
        None
    );
    // Re-create the same id: a backend that left orphan messages would show them here.
    store
        .create_thread(&thread)
        .await
        .expect("create_thread after delete");
    let page = store
        .list_messages(&local(), &thread.id, &PageRequest::first(10))
        .await
        .expect("list_messages");
    assert!(page.items.is_empty(), "messages survived delete_thread");
}

/// `put_run` inserts, then replaces; every field, the owner and the run execution fields
/// of RFC 0012 included, round-trips.
pub async fn put_run_upserts(store: impl Store) {
    let mut run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    run.owner = Some(user("ana"));
    store.put_run(&run).await.expect("put_run (insert)");
    run.transition(RunStatus::Running)
        .expect("Run::transition to running");
    store.put_run(&run).await.expect("put_run (replace)");
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run.clone())
    );
    run.agent_version = Some(AgentVersion::of(&serde_json::json!({"model": "m"})));
    run.usage_through_seq = Some(3);
    run.pause_with(RunPause::UncertainEffect { seq: 4 })
        .expect("Run::pause_with");
    store.put_run(&run).await.expect("put_run (paused)");
    assert_eq!(
        store
            .get_run(&local(), &run.id)
            .await
            .expect("get_run (paused)"),
        Some(run)
    );
    assert_eq!(
        store
            .get_run(&local(), &RunId::generate())
            .await
            .expect("get_run (unknown id)"),
        None
    );
}

/// Checkpoints start at 0 and only accept `latest + 1`.
pub async fn checkpoints_must_be_sequential(store: impl Store) {
    let run_id = RunId::generate();
    let checkpoint = |seq| Checkpoint {
        run_id: run_id.clone(),
        seq,
        state: serde_json::json!({ "step": seq }),
        created_at: Timestamp::now(),
    };
    let err = store
        .put_checkpoint(&local(), &checkpoint(1))
        .await
        .expect_err("put_checkpoint accepted seq 1 first");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "first checkpoint must be 0"
    );

    store
        .put_checkpoint(&local(), &checkpoint(0))
        .await
        .expect("put_checkpoint seq 0");
    let err = store
        .put_checkpoint(&local(), &checkpoint(2))
        .await
        .expect_err("put_checkpoint accepted a gap");
    assert_eq!(err.code(), ErrorCode::Conflict, "gap in seq (0 then 2)");
    store
        .put_checkpoint(&local(), &checkpoint(1))
        .await
        .expect("put_checkpoint seq 1");
    let err = store
        .put_checkpoint(&local(), &checkpoint(1))
        .await
        .expect_err("put_checkpoint accepted seq 1 twice");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "two writers raced on seq 1"
    );

    let latest = store
        .latest_checkpoint(&local(), &run_id)
        .await
        .expect("latest_checkpoint")
        .expect("latest_checkpoint returned None after two checkpoints");
    assert_eq!(latest.seq, 1);
}

/// A run without checkpoints has no latest checkpoint: `Ok(None)`, not an error.
pub async fn missing_checkpoint_is_none(store: impl Store) {
    let latest = store
        .latest_checkpoint(&local(), &RunId::generate())
        .await
        .expect("latest_checkpoint (unknown run)");
    assert_eq!(latest, None);
}

/// `transition_run` replaces a run only from the expected status and says whether it did,
/// so a second delivery of the same start loses. Skipped (passes) for a store that answers
/// `unsupported`.
pub async fn transition_run_is_conditional(store: impl Store) {
    let pending = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let mut running = pending.clone();
    running
        .transition(RunStatus::Running)
        .expect("Run::transition to running");
    // The replacement is stored whole, owner included.
    running.owner = Some(user("ana"));
    store.put_run(&pending).await.expect("put_run");

    let wrong_from = store
        .transition_run(&local(), &pending.id, RunStatus::Running, &running)
        .await;
    if unsupported(&wrong_from) {
        return;
    }
    assert!(
        !wrong_from.expect("transition_run (wrong from)"),
        "transition_run ignored `from`"
    );
    assert_eq!(
        store.get_run(&local(), &pending.id).await.expect("get_run"),
        Some(pending.clone())
    );

    let moved = store
        .transition_run(&local(), &pending.id, RunStatus::Pending, &running)
        .await
        .expect("transition_run (pending to running)");
    assert!(moved);
    assert_eq!(
        store.get_run(&local(), &pending.id).await.expect("get_run"),
        Some(running.clone())
    );
    let again = store
        .transition_run(&local(), &pending.id, RunStatus::Pending, &running)
        .await
        .expect("transition_run (second delivery)");
    assert!(!again, "a second pending -> running transition won");
}

/// `transition_run` changes only the run it names. Skipped (passes) for a store that
/// answers `unsupported`.
pub async fn transition_run_touches_only_its_run(store: impl Store) {
    let pending = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let mut running = pending.clone();
    running
        .transition(RunStatus::Running)
        .expect("Run::transition to running");
    let bystander = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    store.put_run(&pending).await.expect("put_run");
    store
        .put_run(&bystander)
        .await
        .expect("put_run (bystander)");

    let moved = store
        .transition_run(&local(), &pending.id, RunStatus::Pending, &running)
        .await;
    if unsupported(&moved) {
        return;
    }
    assert!(moved.expect("transition_run"));
    assert_eq!(
        store
            .get_run(&local(), &bystander.id)
            .await
            .expect("get_run (bystander)"),
        Some(bystander),
        "transition_run changed another run"
    );
}

/// `transition_run` of a missing run is `Ok(false)` and creates nothing. Skipped (passes)
/// for a store that answers `unsupported`.
pub async fn transition_run_leaves_missing_runs_alone(store: impl Store) {
    let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let result = store
        .transition_run(&local(), &run.id, RunStatus::Pending, &run)
        .await;
    if unsupported(&result) {
        return;
    }
    assert!(
        !result.expect("transition_run (missing run)"),
        "missing run changed"
    );
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        None
    );
}

/// `transition_run` rejects a replacement whose id is not the one given. Skipped (passes)
/// for a store that answers `unsupported`.
pub async fn transition_run_rejects_another_id(store: impl Store) {
    let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let other = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let result = store
        .transition_run(&local(), &run.id, RunStatus::Pending, &other)
        .await;
    if unsupported(&result) {
        return;
    }
    let err = result.expect_err("transition_run accepted a run with another id");
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

/// A queued-run record reads back unchanged (request and the full context) and is
/// replaced by a second put. Skipped (passes) for a store that
/// answers `unsupported`.
pub async fn queued_runs_round_trip(store: impl Store) {
    let run_id = RunId::generate();
    let missing = store.get_queued_run(&local(), &run_id).await;
    if unsupported(&missing) {
        return;
    }
    assert_eq!(missing.expect("get_queued_run (unknown id)"), None);

    let request = CreateRunRequest {
        messages: vec![InputMessage::user("Oi")],
        thread_id: Some(ThreadId::try_from("t_1").expect("ThreadId::try_from")),
        resource_id: Some(ResourceId::try_from("user_1").expect("ResourceId::try_from")),
    };
    // The record's tenant is the call's; a project shows the whole scope round-trips.
    let project = ProjectId::try_from("support").expect("ProjectId::try_from");
    let scope = Scope::local().with_project(project);
    let mut context = RequestContext::new(Caller::new(Some(user("ana")), scope));
    context.values.insert(
        "plan".into(),
        serde_json::json!({"tier": "pro", "seats": 3}),
    );
    let queued = QueuedRun::new(request.clone(), context);
    store
        .put_queued_run(&local(), &run_id, &queued)
        .await
        .expect("put_queued_run");
    assert_eq!(
        store
            .get_queued_run(&local(), &run_id)
            .await
            .expect("get_queued_run"),
        Some(queued)
    );

    let replaced = QueuedRun::new(request, context_for("bia"));
    store
        .put_queued_run(&local(), &run_id, &replaced)
        .await
        .expect("put_queued_run (replace)");
    assert_eq!(
        store
            .get_queued_run(&local(), &run_id)
            .await
            .expect("get_queued_run"),
        Some(replaced)
    );
}

/// Deleting a queued-run record removes only that record, and deleting it again is not
/// an error. Skipped (passes) for a store that answers `unsupported`.
pub async fn deleting_a_queued_run_is_idempotent(store: impl Store) {
    let run_id = RunId::generate();
    let other_id = RunId::generate();
    let queued = queued_run("ana");
    let put = store.put_queued_run(&local(), &run_id, &queued).await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_queued_run");
    // A record of another run, which deleting the first must not touch.
    let other = queued_run("caio");
    store
        .put_queued_run(&local(), &other_id, &other)
        .await
        .expect("put_queued_run (other run)");

    store
        .delete_queued_run(&local(), &run_id)
        .await
        .expect("delete_queued_run");
    assert_eq!(
        store
            .get_queued_run(&local(), &run_id)
            .await
            .expect("get_queued_run"),
        None
    );
    store
        .delete_queued_run(&local(), &run_id)
        .await
        .expect("delete_queued_run (already deleted)");
    assert_eq!(
        store
            .get_queued_run(&local(), &other_id)
            .await
            .expect("get_queued_run (other run)"),
        Some(other),
        "another run's record changed"
    );
}

/// A small queued-run record for `user`.
fn queued_run(user: &str) -> QueuedRun {
    QueuedRun::new(
        CreateRunRequest {
            messages: vec![InputMessage::user("Oi")],
            thread_id: None,
            resource_id: None,
        },
        context_for(user),
    )
}

/// Deleting a run's queued-run record leaves the run itself. Skipped (passes) for a store
/// that answers `unsupported`.
pub async fn deleting_a_queued_run_keeps_the_run(store: impl Store) {
    let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    store.put_run(&run).await.expect("put_run");
    let put = store
        .put_queued_run(&local(), &run.id, &queued_run("ana"))
        .await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_queued_run");
    store
        .delete_queued_run(&local(), &run.id)
        .await
        .expect("delete_queued_run");
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run)
    );
}

/// A user principal for the suites.
fn user(id: &str) -> Principal {
    Principal::User {
        user_id: UserId::try_from(id).expect("UserId::try_from"),
    }
}

/// A request context for a user in the local scope.
fn context_for(id: &str) -> RequestContext {
    RequestContext::for_user(UserId::try_from(id).expect("UserId::try_from"))
}

/// The `default` tenant, where the checks above keep their records.
fn local() -> TenantId {
    TenantId::local()
}

/// A tenant other than `default` for the isolation checks.
fn acme() -> TenantId {
    TenantId::try_from("acme").expect("TenantId::try_from")
}

/// The same thread in `default` and in `acme` (one id, two owners), or `None` when the
/// store answers `unsupported` for `acme`.
async fn thread_in_two_tenants(store: &impl Store, resource: &ResourceId) -> Option<[Thread; 2]> {
    let mut theirs = Thread::new(resource.clone());
    theirs.tenant_id = acme();
    theirs.owner = Some(user("ana"));
    let created = store.create_thread(&theirs).await;
    if unsupported(&created) {
        return None;
    }
    created.expect("create_thread (acme)");
    let mut ours = theirs.clone();
    ours.tenant_id = local();
    ours.owner = Some(user("bia"));
    store
        .create_thread(&ours)
        .await
        .expect("create_thread (default, same id)");
    Some([ours, theirs])
}

/// One thread id in `default` and in `acme` names two threads: each tenant reads and
/// lists only its own. Skipped (passes) when the store answers `unsupported` for `acme`.
pub async fn same_thread_id_in_two_tenants_never_crosses(store: impl Store) {
    let resource = ResourceId::generate();
    let Some(threads) = thread_in_two_tenants(&store, &resource).await else {
        return;
    };
    for thread in &threads {
        let tenant = &thread.tenant_id;
        let read = store
            .get_thread(tenant, &thread.id)
            .await
            .expect("get_thread");
        assert_eq!(read.as_ref(), Some(thread), "get_thread crossed tenants");
        let page = store
            .list_threads(tenant, &resource_of(thread), &PageRequest::first(10))
            .await
            .expect("list_threads");
        assert_eq!(
            page.items,
            std::slice::from_ref(thread),
            "list_threads crossed tenants"
        );
    }
}

/// Messages appended to a thread in `acme` are not listed through the same id in
/// `default`, and deleting the `default` thread keeps the `acme` one and its messages.
/// Skipped (passes) when the store answers `unsupported` for `acme`.
pub async fn thread_messages_and_deletes_stay_in_their_tenant(store: impl Store) {
    let Some([ours, theirs]) = thread_in_two_tenants(&store, &ResourceId::generate()).await else {
        return;
    };
    let sent = Message::user("acme");
    store
        .append_messages(&acme(), &theirs.id, std::slice::from_ref(&sent))
        .await
        .expect("append_messages (acme)");
    let ours_messages = store
        .list_messages(&local(), &ours.id, &PageRequest::first(10))
        .await
        .expect("list_messages (default)");
    assert!(
        ours_messages.items.is_empty(),
        "a message appended in acme shows in default"
    );

    store
        .delete_thread(&local(), &ours.id)
        .await
        .expect("delete_thread (default)");
    assert_eq!(
        store
            .get_thread(&acme(), &theirs.id)
            .await
            .expect("get_thread (acme)"),
        Some(theirs.clone()),
        "deleting in default removed the acme thread"
    );
    let theirs_messages = store
        .list_messages(&acme(), &theirs.id, &PageRequest::first(10))
        .await
        .expect("list_messages (acme)");
    assert_eq!(
        theirs_messages.items,
        [sent],
        "deleting in default removed the acme messages"
    );
}

/// The same run in `acme` and in `default` (one id), or `None` when the store answers
/// `unsupported` for `acme`. Returns `[ours, theirs]`.
async fn run_in_two_tenants(store: &impl Store) -> Option<[Run; 2]> {
    let mut theirs = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    theirs.tenant_id = acme();
    let put = store.put_run(&theirs).await;
    if unsupported(&put) {
        return None;
    }
    put.expect("put_run (acme)");
    let mut ours = theirs.clone();
    ours.tenant_id = local();
    store
        .put_run(&ours)
        .await
        .expect("put_run (default, same id)");
    assert_eq!(
        store
            .get_run(&acme(), &theirs.id)
            .await
            .expect("get_run (acme)"),
        Some(theirs.clone()),
        "put_run in default replaced the acme run"
    );
    Some([ours, theirs])
}

/// One run id in `default` and in `acme` names two runs, each with its own checkpoint
/// sequence. Skipped (passes) when the store answers `unsupported` for `acme`.
pub async fn same_run_id_in_two_tenants_never_crosses(store: impl Store) {
    let Some([ours, theirs]) = run_in_two_tenants(&store).await else {
        return;
    };
    assert_eq!(
        store
            .get_run(&local(), &ours.id)
            .await
            .expect("get_run (default)"),
        Some(ours.clone()),
        "get_run crossed tenants"
    );
    let checkpoint = Checkpoint {
        run_id: theirs.id.clone(),
        seq: 0,
        state: serde_json::json!({ "tenant": "acme" }),
        created_at: Timestamp::now(),
    };
    store
        .put_checkpoint(&acme(), &checkpoint)
        .await
        .expect("put_checkpoint (acme)");
    assert_eq!(
        store
            .latest_checkpoint(&local(), &ours.id)
            .await
            .expect("latest_checkpoint (default)"),
        None,
        "an acme checkpoint shows in default"
    );
    // Each tenant keeps its own sequence, so default starts at 0 too.
    store
        .put_checkpoint(&local(), &checkpoint)
        .await
        .expect("put_checkpoint (default, seq 0)");
}

/// A transition in `default` leaves the `acme` run of the same id alone, and so do the
/// queued-run calls. Skipped (passes) when the store answers `unsupported` for `acme` or
/// for the optional method.
pub async fn run_transitions_and_queued_runs_stay_in_their_tenant(store: impl Store) {
    let Some([ours, theirs]) = run_in_two_tenants(&store).await else {
        return;
    };
    let mut running = ours.clone();
    running
        .transition(RunStatus::Running)
        .expect("Run::transition to running");
    let moved = store
        .transition_run(&local(), &ours.id, RunStatus::Pending, &running)
        .await;
    if !unsupported(&moved) {
        assert!(moved.expect("transition_run (default)"), "transition lost");
        assert_eq!(
            store
                .get_run(&acme(), &theirs.id)
                .await
                .expect("get_run (acme)"),
            Some(theirs.clone()),
            "a transition in default changed the acme run"
        );
    }

    let queued = queued_run_in(acme(), "ana");
    let put = store.put_queued_run(&acme(), &theirs.id, &queued).await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_queued_run (acme)");
    assert_eq!(
        store
            .get_queued_run(&local(), &ours.id)
            .await
            .expect("get_queued_run (default)"),
        None,
        "an acme queued run shows in default"
    );
    store
        .put_queued_run(&local(), &ours.id, &queued_run("bia"))
        .await
        .expect("put_queued_run (default, same id)");
    store
        .delete_queued_run(&local(), &ours.id)
        .await
        .expect("delete_queued_run (default)");
    assert_eq!(
        store
            .get_queued_run(&acme(), &theirs.id)
            .await
            .expect("get_queued_run (acme)"),
        Some(queued),
        "deleting in default removed the acme queued run"
    );
}

/// A write whose record carries another tenant than the one the call names is our own
/// bug, never a cross-tenant write: `internal`, in both directions (before any
/// `unsupported` for the tenant), and nothing is stored. Skipped for an optional method
/// that the store does not implement.
pub async fn writes_carrying_another_tenant_are_internal(store: impl Store) {
    let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    store.put_run(&run).await.expect("put_run");
    transition_with_another_tenant_is_internal(&store, &run).await;
    queued_run_of_another_tenant_is_internal(&store, &run).await;
}

/// Whether the store implements the optional method `transition_run`.
async fn has_transitions(store: &impl Store) -> bool {
    let probe = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let moved = store
        .transition_run(&local(), &probe.id, RunStatus::Pending, &probe)
        .await;
    !unsupported(&moved)
}

/// Whether the store implements the optional queued-run methods.
async fn has_queued_runs(store: &impl Store) -> bool {
    !unsupported(&store.get_queued_run(&local(), &RunId::generate()).await)
}

async fn transition_with_another_tenant_is_internal(store: &impl Store, run: &Run) {
    if !has_transitions(store).await {
        return;
    }
    for (tenant, record) in [(local(), acme()), (acme(), local())] {
        let mut to = run.clone();
        to.tenant_id = record;
        to.transition(RunStatus::Running)
            .expect("Run::transition to running");
        let err = store
            .transition_run(&tenant, &run.id, RunStatus::Pending, &to)
            .await
            .expect_err("transition_run took a run of another tenant");
        assert_eq!(err.code(), ErrorCode::Internal, "in `{tenant}`: {err}");
    }
    assert_eq!(
        store.get_run(&local(), &run.id).await.expect("get_run"),
        Some(run.clone()),
        "a refused transition changed the run"
    );
}

async fn queued_run_of_another_tenant_is_internal(store: &impl Store, run: &Run) {
    if !has_queued_runs(store).await {
        return;
    }
    for (tenant, record) in [(local(), acme()), (acme(), local())] {
        let err = store
            .put_queued_run(&tenant, &run.id, &queued_run_in(record, "ana"))
            .await
            .expect_err("put_queued_run took a record of another tenant");
        assert_eq!(err.code(), ErrorCode::Internal, "in `{tenant}`: {err}");
    }
    assert_eq!(
        store
            .get_queued_run(&local(), &run.id)
            .await
            .expect("get_queued_run"),
        None,
        "a refused queued run was stored"
    );
}

/// Records kept in `default` by [`single_tenant_stores_fail_closed`].
struct DefaultRecords {
    thread: Thread,
    message: Message,
    run: Run,
    checkpoint: Checkpoint,
    /// `None` when the store does not keep queued runs.
    queued: Option<QueuedRun>,
}

impl DefaultRecords {
    async fn write(store: &impl Store) -> Self {
        let thread = Thread::new(ResourceId::generate());
        store.create_thread(&thread).await.expect("create_thread");
        let message = Message::user("default");
        store
            .append_messages(&local(), &thread.id, std::slice::from_ref(&message))
            .await
            .expect("append_messages");
        let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
        store.put_run(&run).await.expect("put_run");
        let checkpoint = Checkpoint {
            run_id: run.id.clone(),
            seq: 0,
            state: serde_json::json!({ "tenant": "default" }),
            created_at: Timestamp::now(),
        };
        store
            .put_checkpoint(&local(), &checkpoint)
            .await
            .expect("put_checkpoint");
        let queued = queued_run("ana");
        let put = store.put_queued_run(&local(), &run.id, &queued).await;
        let queued = (!unsupported(&put)).then_some(queued);
        Self {
            thread,
            message,
            run,
            checkpoint,
            queued,
        }
    }

    /// Asserts that every record still reads back as written.
    async fn assert_unchanged(&self, store: &impl Store) {
        let thread = store
            .get_thread(&local(), &self.thread.id)
            .await
            .expect("get_thread");
        assert_eq!(
            thread.as_ref(),
            Some(&self.thread),
            "a write in acme changed the thread"
        );
        let messages = store
            .list_messages(&local(), &self.thread.id, &PageRequest::first(10))
            .await
            .expect("list_messages");
        assert_eq!(
            messages.items,
            std::slice::from_ref(&self.message),
            "a write in acme changed the messages"
        );
        let run = store
            .get_run(&local(), &self.run.id)
            .await
            .expect("get_run");
        assert_eq!(
            run.as_ref(),
            Some(&self.run),
            "a write in acme changed the run"
        );
        let latest = store
            .latest_checkpoint(&local(), &self.run.id)
            .await
            .expect("latest_checkpoint");
        assert_eq!(
            latest.as_ref(),
            Some(&self.checkpoint),
            "a write in acme changed the checkpoints"
        );
        if let Some(queued) = &self.queued {
            let read = store
                .get_queued_run(&local(), &self.run.id)
                .await
                .expect("get_queued_run");
            assert_eq!(
                read.as_ref(),
                Some(queued),
                "a write in acme deleted the queued run"
            );
        }
    }
}

/// A store that keeps the `default` tenant only (its writes in `acme` answer
/// `unsupported`, [`ensure_local_tenant`](krusta_core::connector::ensure_local_tenant))
/// reads nothing of `default` through `acme`, refuses every write there and leaves the
/// `default` records unchanged. Skipped (passes) for a store that keeps every tenant;
/// a store whose `create_thread` alone forgets the tenant is caught by
/// [`threads_keep_their_tenant`].
pub async fn single_tenant_stores_fail_closed(store: impl Store) {
    let mut probe = Thread::new(ResourceId::generate());
    probe.tenant_id = acme();
    if !unsupported(&store.create_thread(&probe).await) {
        return;
    }
    let mut run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    run.tenant_id = acme();
    let put = store.put_run(&run).await;
    assert!(unsupported(&put), "put_run in acme: {put:?}");

    let records = DefaultRecords::write(&store).await;
    single_tenant_reads_in_acme_are_empty(&store, &records.thread, &records.run).await;
    single_tenant_writes_in_acme_are_unsupported(
        &store,
        &records.thread,
        &records.run,
        &records.checkpoint,
    )
    .await;
    records.assert_unchanged(&store).await;
}

/// Every read in `acme` of records kept in `default` is empty.
async fn single_tenant_reads_in_acme_are_empty(store: &impl Store, thread: &Thread, run: &Run) {
    let tenant = acme();
    assert_eq!(
        store
            .get_thread(&tenant, &thread.id)
            .await
            .expect("get_thread"),
        None
    );
    let threads = store
        .list_threads(&tenant, &resource_of(thread), &PageRequest::first(10))
        .await
        .expect("list_threads");
    assert!(
        threads.items.is_empty(),
        "list_threads in acme: {threads:?}"
    );
    let messages = store
        .list_messages(&tenant, &thread.id, &PageRequest::first(10))
        .await
        .expect("list_messages");
    assert!(
        messages.items.is_empty(),
        "list_messages in acme: {messages:?}"
    );
    assert_eq!(
        store.get_run(&tenant, &run.id).await.expect("get_run"),
        None
    );
    assert_eq!(
        store
            .latest_checkpoint(&tenant, &run.id)
            .await
            .expect("latest_checkpoint"),
        None
    );
    let queued = store.get_queued_run(&tenant, &run.id).await;
    assert!(
        unsupported(&queued) || matches!(queued, Ok(None)),
        "get_queued_run in acme: {queued:?}"
    );
}

/// Every write in `acme` answers `unsupported` (a record of `acme` is never stored by a
/// store that keeps `default` only).
async fn single_tenant_writes_in_acme_are_unsupported(
    store: &impl Store,
    thread: &Thread,
    run: &Run,
    checkpoint: &Checkpoint,
) {
    let tenant = acme();
    let check = |what: &str, result: &krusta_core::Result<()>| {
        assert!(unsupported(result), "{what} in acme: {result:?}");
    };
    check(
        "append_messages",
        &store
            .append_messages(&tenant, &thread.id, &[Message::user("acme")])
            .await,
    );
    check(
        "delete_thread",
        &store.delete_thread(&tenant, &thread.id).await,
    );
    let mut next = checkpoint.clone();
    next.seq = 1;
    check(
        "put_checkpoint",
        &store.put_checkpoint(&tenant, &next).await,
    );
    check(
        "delete_queued_run",
        &store.delete_queued_run(&tenant, &run.id).await,
    );
    check(
        "put_queued_run",
        &store
            .put_queued_run(&tenant, &run.id, &queued_run_in(acme(), "ana"))
            .await,
    );
    let mut to = run.clone();
    to.tenant_id = acme();
    to.transition(RunStatus::Running)
        .expect("Run::transition to running");
    let moved = store
        .transition_run(&tenant, &run.id, RunStatus::Pending, &to)
        .await;
    assert!(unsupported(&moved), "transition_run in acme: {moved:?}");
}

/// A small queued-run record for `user` in `tenant`.
fn queued_run_in(tenant: TenantId, user_id: &str) -> QueuedRun {
    let mut queued = queued_run(user_id);
    queued.context.caller.scope = Scope::tenant(tenant);
    queued
}

/// The same resource id stored for `ana`, `bia`, no owner, and `ana` in `acme`.
struct ResourcesOfOneId {
    id: ResourceId,
    mine: Resource,
    theirs: Resource,
    ownerless: Resource,
    /// `None` when the store keeps the `default` tenant only.
    elsewhere: Option<Resource>,
}

impl ResourcesOfOneId {
    /// Writes them, or `None` when the store answers `unsupported`.
    async fn write(store: &impl Store) -> Option<Self> {
        let id = ResourceId::generate();
        let mine = Resource::new(local(), id.clone(), Some(&user("ana")));
        let put = store.put_resource(&mine).await;
        if unsupported(&put) {
            return None;
        }
        put.expect("put_resource (ana)");
        let theirs = Resource::new(local(), id.clone(), Some(&user("bia")));
        let ownerless = Resource::new(local(), id.clone(), None);
        for resource in [&theirs, &ownerless] {
            store.put_resource(resource).await.expect("put_resource");
        }
        let elsewhere = Resource::new(acme(), id.clone(), Some(&user("ana")));
        let put = store.put_resource(&elsewhere).await;
        let elsewhere = (!unsupported(&put)).then(|| {
            put.expect("put_resource (acme)");
            elsewhere
        });
        Some(Self {
            id,
            mine,
            theirs,
            ownerless,
            elsewhere,
        })
    }
}

/// Resources (RFC 0011) are keyed by `(tenant, owner, id)`: the same id under two owners,
/// with no owner, or in another tenant names another resource, and each reads back
/// unchanged. An owner without a key is `invalid_input`. Skipped (passes) for a store
/// that answers `unsupported`.
pub async fn resources_are_kept_per_tenant_and_owner(store: impl Store) {
    let Some(written) = ResourcesOfOneId::write(&store).await else {
        return;
    };
    let cases = [
        (local(), Some(user("ana")), Some(&written.mine)),
        (local(), Some(user("bia")), Some(&written.theirs)),
        (local(), None, Some(&written.ownerless)),
        (local(), Some(user("caio")), None),
        (acme(), Some(user("ana")), written.elsewhere.as_ref()),
    ];
    for (tenant, owner, expected) in cases {
        let key = owner.as_ref().and_then(Principal::key);
        let read = store
            .get_resource(&tenant, key.as_ref(), &written.id)
            .await
            .expect("get_resource");
        assert_eq!(read.as_ref(), expected, "in `{tenant}` for {key:?}");
    }

    let mut replaced = written.mine.clone();
    replaced.created_at = Timestamp(replaced.created_at.as_millis() + 1);
    store
        .put_resource(&replaced)
        .await
        .expect("put_resource again");
    let read = store
        .get_resource(&local(), user("ana").key().as_ref(), &written.id)
        .await
        .expect("get_resource");
    assert_eq!(read, Some(replaced), "put_resource replaces the same key");

    let mut unknown = Resource::new(local(), ResourceId::generate(), None);
    unknown.owner = Some(Principal::Unknown);
    let err = store
        .put_resource(&unknown)
        .await
        .expect_err("put_resource took an owner without a key");
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}
