//! Conformance suite for [`Store`] (threads, messages, runs, checkpoints).

use krusta_core::ErrorCode;
use krusta_core::connector::{Checkpoint, Store, Thread};
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::owner::Owner;
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;

/// Runs every check against fresh stores from `make`.
pub async fn run_all<S: Store, F: Fn() -> S>(make: F) {
    create_and_get_thread(make()).await;
    duplicate_thread_is_conflict(make()).await;
    missing_thread_is_none(make()).await;
    threads_are_listed_per_resource_newest_first(make()).await;
    thread_pages_walk_every_thread_once(make()).await;
    messages_keep_append_order_across_pages(make()).await;
    append_to_missing_thread_is_not_found(make()).await;
    delete_thread_removes_messages_and_is_idempotent(make()).await;
    put_run_upserts(make()).await;
    checkpoints_must_be_sequential(make()).await;
}

fn resource(name: &str) -> ResourceId {
    ResourceId::try_from(name).unwrap()
}

fn thread_at(resource_id: &ResourceId, millis: i64) -> Thread {
    let mut thread = Thread::new(resource_id.clone());
    thread.created_at = Timestamp(millis);
    thread
}

/// A created thread reads back unchanged, with and without an owner, from `get_thread`
/// and `list_threads`.
pub async fn create_and_get_thread(store: impl Store) {
    let plain = Thread::new(resource("r1"));
    let mut owned = thread_at(&resource("r1"), 1);
    owned.owner = Some(Owner {
        user_id: Some("ana".into()),
        tenant_id: Some("acme".into()),
    });
    for thread in [&plain, &owned] {
        store.create_thread(thread).await.unwrap();
        assert_eq!(
            store.get_thread(&thread.id).await.unwrap().as_ref(),
            Some(thread)
        );
    }
    let page = store
        .list_threads(&resource("r1"), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(
        page.items,
        [plain, owned],
        "list_threads returns every field"
    );
}

/// Creating the same id twice fails with `conflict`.
pub async fn duplicate_thread_is_conflict(store: impl Store) {
    let thread = Thread::new(resource("r1"));
    store.create_thread(&thread).await.unwrap();
    let err = store.create_thread(&thread).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "duplicate create_thread");
}

/// Unknown ids are `Ok(None)`, not errors.
pub async fn missing_thread_is_none(store: impl Store) {
    let id = ThreadId::try_from("does_not_exist").unwrap();
    assert_eq!(store.get_thread(&id).await.unwrap(), None);
}

/// `list_threads` filters by resource and sorts newest first.
pub async fn threads_are_listed_per_resource_newest_first(store: impl Store) {
    let (mine, other) = (resource("mine"), resource("other"));
    let old = thread_at(&mine, 1_000);
    let new = thread_at(&mine, 2_000);
    for thread in [&old, &new, &thread_at(&other, 3_000)] {
        store.create_thread(thread).await.unwrap();
    }
    let page = store
        .list_threads(&mine, &PageRequest::first(10))
        .await
        .unwrap();
    let ids: Vec<_> = page.items.iter().map(|t| &t.id).collect();
    assert_eq!(ids, [&new.id, &old.id], "newest first, only this resource");
    assert_eq!(page.next_cursor, None);
}

/// Cursors over `list_threads` return every thread exactly once, newest first.
pub async fn thread_pages_walk_every_thread_once(store: impl Store) {
    let owner = resource("pager");
    let mut created: Vec<Thread> = (0..5).map(|i| thread_at(&owner, 1_000 + i)).collect();
    for thread in &created {
        store.create_thread(thread).await.unwrap();
    }
    created.reverse();

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store.list_threads(&owner, &page).await.unwrap();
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
    let thread = Thread::new(resource("r1"));
    store.create_thread(&thread).await.unwrap();
    let sent: Vec<Message> = (0..5).map(|i| Message::user(format!("m{i}"))).collect();
    store.append_messages(&thread.id, &sent[..2]).await.unwrap();
    store.append_messages(&thread.id, &sent[2..]).await.unwrap();

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store.list_messages(&thread.id, &page).await.unwrap();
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
    let id = ThreadId::try_from("missing").unwrap();
    let err = store
        .append_messages(&id, &[Message::user("hi")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

/// Deleting a thread removes its messages; deleting again succeeds.
pub async fn delete_thread_removes_messages_and_is_idempotent(store: impl Store) {
    let thread = Thread::new(resource("r1"));
    store.create_thread(&thread).await.unwrap();
    store
        .append_messages(&thread.id, &[Message::user("hi")])
        .await
        .unwrap();
    store.delete_thread(&thread.id).await.unwrap();
    store.delete_thread(&thread.id).await.unwrap();
    assert_eq!(store.get_thread(&thread.id).await.unwrap(), None);
    // Re-create the same id: a backend that left orphan messages would show them here.
    store.create_thread(&thread).await.unwrap();
    let page = store
        .list_messages(&thread.id, &PageRequest::first(10))
        .await
        .unwrap();
    assert!(page.items.is_empty(), "messages survived delete_thread");
}

/// `put_run` inserts, then replaces; every field, the owner included, round-trips.
pub async fn put_run_upserts(store: impl Store) {
    let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    run.owner = Some(Owner {
        user_id: Some("ana".into()),
        tenant_id: Some("acme".into()),
    });
    store.put_run(&run).await.unwrap();
    run.transition(RunStatus::Running).unwrap();
    store.put_run(&run).await.unwrap();
    assert_eq!(store.get_run(&run.id).await.unwrap(), Some(run));
    assert_eq!(
        store
            .get_run(&RunId::try_from("nope").unwrap())
            .await
            .unwrap(),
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
    let err = store.put_checkpoint(&checkpoint(1)).await.unwrap_err();
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "first checkpoint must be 0"
    );

    store.put_checkpoint(&checkpoint(0)).await.unwrap();
    let err = store.put_checkpoint(&checkpoint(2)).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "gap in seq (0 then 2)");
    store.put_checkpoint(&checkpoint(1)).await.unwrap();
    let err = store.put_checkpoint(&checkpoint(1)).await.unwrap_err();
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "two writers raced on seq 1"
    );

    let latest = store.latest_checkpoint(&run_id).await.unwrap().unwrap();
    assert_eq!(latest.seq, 1);
}
