//! Conformance suite for [`Store`] (threads, messages, runs, checkpoints).
//!
//! Every check generates its own thread, resource and run ids, so the factory may return
//! one shared store.

use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, QueuedRun, Store, Thread};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId, UserId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::principal::{Caller, Principal};
use krusta_core::run::{Run, RunStatus};
use krusta_core::runner::RequestContext;
use krusta_core::scope::Scope;
use krusta_core::time::Timestamp;

/// Runs every check against stores from `make` (fresh or shared).
pub async fn run_all<S: Store, F: Fn() -> S>(make: F) {
    create_and_get_thread(make()).await;
    threads_keep_their_tenant(make()).await;
    duplicate_thread_is_conflict(make()).await;
    missing_thread_is_none(make()).await;
    threads_are_listed_per_resource_newest_first(make()).await;
    thread_pages_walk_every_thread_once(make()).await;
    messages_keep_append_order_across_pages(make()).await;
    append_to_missing_thread_is_not_found(make()).await;
    delete_thread_removes_messages_and_is_idempotent(make()).await;
    put_run_upserts(make()).await;
    checkpoints_must_be_sequential(make()).await;
    missing_checkpoint_is_none(make()).await;
    optional_run_store_checks(&make).await;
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

/// A thread of another tenant than `default` reads back with its tenant, or its creation
/// answers `unsupported` (a backend without a tenant column yet); it is never stored
/// without its tenant.
pub async fn threads_keep_their_tenant(store: impl Store) {
    let mut thread = Thread::new(ResourceId::generate());
    thread.tenant_id = TenantId::try_from("acme").expect("TenantId::try_from");
    thread.owner = Some(user("ana"));
    let created = store.create_thread(&thread).await;
    if unsupported(&created) {
        let missing = store.get_thread(&thread.id).await.expect("get_thread");
        assert_eq!(missing, None, "an unsupported create stored the thread");
        return;
    }
    created.expect("create_thread");
    let read = store.get_thread(&thread.id).await.expect("get_thread");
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
                .get_thread(&thread.id)
                .await
                .expect("get_thread")
                .as_ref(),
            Some(thread)
        );
    }
    let page = store
        .list_threads(&resource, &PageRequest::first(10))
        .await
        .expect("list_threads");
    assert_eq!(
        page.items,
        [plain, owned],
        "list_threads returns every field"
    );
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
    assert_eq!(store.get_thread(&id).await.expect("get_thread"), None);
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
        .list_threads(&mine, &PageRequest::first(10))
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
            .list_threads(&owner, &page)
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

/// Messages come back oldest first, and cursors walk all of them exactly once.
pub async fn messages_keep_append_order_across_pages(store: impl Store) {
    let thread = Thread::new(ResourceId::generate());
    store.create_thread(&thread).await.expect("create_thread");
    let sent: Vec<Message> = (0..5).map(|i| Message::user(format!("m{i}"))).collect();
    store
        .append_messages(&thread.id, &sent[..2])
        .await
        .expect("append_messages");
    store
        .append_messages(&thread.id, &sent[2..])
        .await
        .expect("append_messages");

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store
            .list_messages(&thread.id, &page)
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
        .append_messages(&id, &[Message::user("hi")])
        .await
        .expect_err("append_messages to a missing thread succeeded");
    assert_eq!(err.code(), ErrorCode::NotFound);
}

/// Deleting a thread removes its messages; deleting again succeeds.
pub async fn delete_thread_removes_messages_and_is_idempotent(store: impl Store) {
    let thread = Thread::new(ResourceId::generate());
    store.create_thread(&thread).await.expect("create_thread");
    store
        .append_messages(&thread.id, &[Message::user("hi")])
        .await
        .expect("append_messages");
    store
        .delete_thread(&thread.id)
        .await
        .expect("delete_thread");
    store
        .delete_thread(&thread.id)
        .await
        .expect("second delete_thread");
    assert_eq!(
        store.get_thread(&thread.id).await.expect("get_thread"),
        None
    );
    // Re-create the same id: a backend that left orphan messages would show them here.
    store
        .create_thread(&thread)
        .await
        .expect("create_thread after delete");
    let page = store
        .list_messages(&thread.id, &PageRequest::first(10))
        .await
        .expect("list_messages");
    assert!(page.items.is_empty(), "messages survived delete_thread");
}

/// `put_run` inserts, then replaces; every field, the owner included, round-trips.
pub async fn put_run_upserts(store: impl Store) {
    let mut run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    run.owner = Some(user("ana"));
    store.put_run(&run).await.expect("put_run (insert)");
    run.transition(RunStatus::Running)
        .expect("Run::transition to running");
    store.put_run(&run).await.expect("put_run (replace)");
    assert_eq!(store.get_run(&run.id).await.expect("get_run"), Some(run));
    assert_eq!(
        store
            .get_run(&RunId::generate())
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
        .put_checkpoint(&checkpoint(1))
        .await
        .expect_err("put_checkpoint accepted seq 1 first");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "first checkpoint must be 0"
    );

    store
        .put_checkpoint(&checkpoint(0))
        .await
        .expect("put_checkpoint seq 0");
    let err = store
        .put_checkpoint(&checkpoint(2))
        .await
        .expect_err("put_checkpoint accepted a gap");
    assert_eq!(err.code(), ErrorCode::Conflict, "gap in seq (0 then 2)");
    store
        .put_checkpoint(&checkpoint(1))
        .await
        .expect("put_checkpoint seq 1");
    let err = store
        .put_checkpoint(&checkpoint(1))
        .await
        .expect_err("put_checkpoint accepted seq 1 twice");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "two writers raced on seq 1"
    );

    let latest = store
        .latest_checkpoint(&run_id)
        .await
        .expect("latest_checkpoint")
        .expect("latest_checkpoint returned None after two checkpoints");
    assert_eq!(latest.seq, 1);
}

/// A run without checkpoints has no latest checkpoint: `Ok(None)`, not an error.
pub async fn missing_checkpoint_is_none(store: impl Store) {
    let latest = store
        .latest_checkpoint(&RunId::generate())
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
        .transition_run(&pending.id, RunStatus::Running, &running)
        .await;
    if unsupported(&wrong_from) {
        return;
    }
    assert!(
        !wrong_from.expect("transition_run (wrong from)"),
        "transition_run ignored `from`"
    );
    assert_eq!(
        store.get_run(&pending.id).await.expect("get_run"),
        Some(pending.clone())
    );

    let moved = store
        .transition_run(&pending.id, RunStatus::Pending, &running)
        .await
        .expect("transition_run (pending to running)");
    assert!(moved);
    assert_eq!(
        store.get_run(&pending.id).await.expect("get_run"),
        Some(running.clone())
    );
    let again = store
        .transition_run(&pending.id, RunStatus::Pending, &running)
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
        .transition_run(&pending.id, RunStatus::Pending, &running)
        .await;
    if unsupported(&moved) {
        return;
    }
    assert!(moved.expect("transition_run"));
    assert_eq!(
        store
            .get_run(&bystander.id)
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
        .transition_run(&run.id, RunStatus::Pending, &run)
        .await;
    if unsupported(&result) {
        return;
    }
    assert!(
        !result.expect("transition_run (missing run)"),
        "missing run changed"
    );
    assert_eq!(store.get_run(&run.id).await.expect("get_run"), None);
}

/// `transition_run` rejects a replacement whose id is not the one given. Skipped (passes)
/// for a store that answers `unsupported`.
pub async fn transition_run_rejects_another_id(store: impl Store) {
    let run = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let other = Run::for_agent(AgentId::try_from("support").expect("AgentId::try_from"));
    let result = store
        .transition_run(&run.id, RunStatus::Pending, &other)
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
    let missing = store.get_queued_run(&run_id).await;
    if unsupported(&missing) {
        return;
    }
    assert_eq!(missing.expect("get_queued_run (unknown id)"), None);

    let request = CreateRunRequest {
        messages: vec![InputMessage::user("Oi")],
        thread_id: Some(ThreadId::try_from("t_1").expect("ThreadId::try_from")),
        resource_id: Some(ResourceId::try_from("user_1").expect("ResourceId::try_from")),
    };
    let tenant = TenantId::try_from("acme").expect("TenantId::try_from");
    let mut context = RequestContext::new(Caller::new(Some(user("ana")), Scope::tenant(tenant)));
    context.values.insert(
        "plan".into(),
        serde_json::json!({"tier": "pro", "seats": 3}),
    );
    let queued = QueuedRun::new(request.clone(), context);
    store
        .put_queued_run(&run_id, &queued)
        .await
        .expect("put_queued_run");
    assert_eq!(
        store.get_queued_run(&run_id).await.expect("get_queued_run"),
        Some(queued)
    );

    let replaced = QueuedRun::new(request, context_for("bia"));
    store
        .put_queued_run(&run_id, &replaced)
        .await
        .expect("put_queued_run (replace)");
    assert_eq!(
        store.get_queued_run(&run_id).await.expect("get_queued_run"),
        Some(replaced)
    );
}

/// Deleting a queued-run record removes only that record, and deleting it again is not
/// an error. Skipped (passes) for a store that answers `unsupported`.
pub async fn deleting_a_queued_run_is_idempotent(store: impl Store) {
    let run_id = RunId::generate();
    let other_id = RunId::generate();
    let queued = queued_run("ana");
    let put = store.put_queued_run(&run_id, &queued).await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_queued_run");
    // A record of another run, which deleting the first must not touch.
    let other = queued_run("caio");
    store
        .put_queued_run(&other_id, &other)
        .await
        .expect("put_queued_run (other run)");

    store
        .delete_queued_run(&run_id)
        .await
        .expect("delete_queued_run");
    assert_eq!(
        store.get_queued_run(&run_id).await.expect("get_queued_run"),
        None
    );
    store
        .delete_queued_run(&run_id)
        .await
        .expect("delete_queued_run (already deleted)");
    assert_eq!(
        store
            .get_queued_run(&other_id)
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
    let put = store.put_queued_run(&run.id, &queued_run("ana")).await;
    if unsupported(&put) {
        return;
    }
    put.expect("put_queued_run");
    store
        .delete_queued_run(&run.id)
        .await
        .expect("delete_queued_run");
    assert_eq!(store.get_run(&run.id).await.expect("get_run"), Some(run));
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
