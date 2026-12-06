//! `PostgresStore` against a real database (skipped without `KRUSTA_TEST_POSTGRES_URL`).

// Test setup helpers outside `#[test]` functions may unwrap too.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod common;

use common::TestDb;
use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, NewJob, Queue, QueuedRun, RunStore, Thread, ThreadStore};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::runner::RequestContext;
use krusta_core::time::Timestamp;
use krusta_postgres::{PostgresQueue, PostgresStore, schema};

async fn store(db: &TestDb) -> PostgresStore {
    let store = PostgresStore::from_pool(db.pool.clone());
    store.migrate().await.unwrap();
    store
}

#[tokio::test]
async fn store_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::store::run_all(|| store.clone()).await;
    db.drop().await;
}

/// A small queued-run record for `user`.
fn queued_run(user: &str) -> QueuedRun {
    QueuedRun::new(
        CreateRunRequest {
            messages: vec![InputMessage::user("Oi")],
            thread_id: None,
            resource_id: None,
        },
        RequestContext::for_user(user.try_into().unwrap()),
    )
}

/// A `pending` run and the same run moved to `running`.
fn pending_and_running() -> (Run, Run) {
    let pending = Run::for_agent(AgentId::try_from("support").unwrap());
    let mut running = pending.clone();
    running.transition(RunStatus::Running).unwrap();
    (pending, running)
}

/// The optional `RunStore` methods are implemented, so the conformance checks of
/// `store_conforms` run instead of skipping on `unsupported`.
#[tokio::test]
async fn queued_runs_and_transitions_are_supported() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &RunId::generate())
            .await
            .unwrap(),
        None
    );

    let (pending, running) = pending_and_running();
    store.put_run(&pending).await.unwrap();
    assert!(
        store
            .transition_run(
                &TenantId::local(),
                &pending.id,
                RunStatus::Pending,
                &running
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .get_run(&TenantId::local(), &pending.id)
            .await
            .unwrap(),
        Some(running)
    );

    let queued = queued_run("ana");
    store
        .put_queued_run(&TenantId::local(), &pending.id, &queued)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &pending.id)
            .await
            .unwrap(),
        Some(queued)
    );
    store
        .delete_queued_run(&TenantId::local(), &pending.id)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &pending.id)
            .await
            .unwrap(),
        None
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_transitions_from_the_same_status_let_exactly_one_win() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    for _ in 0..20 {
        let (pending, running) = pending_and_running();
        store.put_run(&pending).await.unwrap();
        let local = TenantId::local();
        let (a, b) = tokio::join!(
            store.transition_run(&local, &pending.id, RunStatus::Pending, &running),
            store.transition_run(&local, &pending.id, RunStatus::Pending, &running)
        );
        let wins = [a.unwrap(), b.unwrap()];
        assert_eq!(wins.iter().filter(|won| **won).count(), 1, "{wins:?}");
        assert_eq!(
            store
                .get_run(&TenantId::local(), &pending.id)
                .await
                .unwrap(),
            Some(running)
        );
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn migrate_is_idempotent_and_safe_concurrently() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = PostgresStore::from_pool(db.pool.clone());
    let (a, b) = tokio::join!(store.migrate(), store.migrate());
    a.unwrap();
    b.unwrap();
    store.migrate().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_checkpoints_with_the_same_seq_let_exactly_one_win() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    for _ in 0..20 {
        let run_id = RunId::generate();
        for seq in 0..3 {
            let checkpoint = Checkpoint {
                run_id: run_id.clone(),
                seq,
                state: serde_json::json!({ "seq": seq }),
                created_at: Timestamp::now(),
            };
            let local = TenantId::local();
            let (a, b) = tokio::join!(
                store.put_checkpoint(&local, &checkpoint),
                store.put_checkpoint(&local, &checkpoint)
            );
            let results = [a, b];
            let ok = results.iter().filter(|r| r.is_ok()).count();
            let conflicts = results
                .iter()
                .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
                .count();
            assert_eq!((ok, conflicts), (1, 1), "seq {seq}: {results:?}");
        }
        let latest = store
            .latest_checkpoint(&TenantId::local(), &run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.seq, 2);
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_keep_each_batch_together() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    store.create_thread(&thread).await.unwrap();
    let batch = |tag: &str| -> Vec<Message> {
        (0..10)
            .map(|i| Message::user(format!("{tag}{i}")))
            .collect()
    };
    let (a, b) = (batch("a"), batch("b"));
    let local = TenantId::local();
    let (ra, rb) = tokio::join!(
        store.append_messages(&local, &thread.id, &a),
        store.append_messages(&local, &thread.id, &b)
    );
    ra.unwrap();
    rb.unwrap();
    let page = store
        .list_messages(&TenantId::local(), &thread.id, &PageRequest::first(100))
        .await
        .unwrap();
    let expected_ab: Vec<Message> = a.iter().chain(&b).cloned().collect();
    let expected_ba: Vec<Message> = b.iter().chain(&a).cloned().collect();
    assert!(
        page.items == expected_ab || page.items == expected_ba,
        "batches interleaved"
    );
    db.drop().await;
}

#[tokio::test]
async fn thread_cursors_walk_ties_exactly_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let resource = ResourceId::try_from("pages").unwrap();
    let mut created = Vec::new();
    // Several threads share a `created_at`, so the cursor must break ties by id.
    for millis in [1_000, 2_000, 2_000, 2_000, 3_000, 3_000, 4_000] {
        let mut thread = Thread::new(resource.clone());
        thread.created_at = Timestamp(millis);
        store.create_thread(&thread).await.unwrap();
        created.push(thread);
    }
    created.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });

    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store
            .list_threads(&TenantId::local(), &resource, &page)
            .await
            .unwrap();
        assert!(result.items.len() <= 2);
        seen.extend(result.items);
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, created);
    db.drop().await;
}

#[tokio::test]
async fn invalid_cursors_are_invalid_input() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    store.create_thread(&thread).await.unwrap();
    let page = PageRequest {
        limit: 10,
        cursor: Some("not a cursor".into()),
    };
    let err = store
        .list_messages(&TenantId::local(), &thread.id, &page)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = store
        .list_threads(&TenantId::local(), &thread.resource_id, &page)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    db.drop().await;
}

#[tokio::test]
async fn connect_opens_a_pool_and_migrates() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // The URL's `options` put the tables in the test schema. TLS is `prefer` by default,
    // so this also covers the fallback to plain TCP when the server has no TLS.
    let url = std::env::var(common::ENV).unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let url = format!(
        "{url}{separator}options=-c%20search_path%3D{}%2Cpublic",
        db.schema
    );
    let store = PostgresStore::connect(&url).await.unwrap();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread)
    );
    store.pool().close();
    db.drop().await;
}

/// The schema version `migrate()` recorded for `component`, if any.
async fn schema_version(db: &TestDb, component: &str) -> Option<i64> {
    db.pool
        .get()
        .await
        .unwrap()
        .query_opt(
            "SELECT version FROM krusta_schema_versions WHERE component = $1",
            &[&component],
        )
        .await
        .unwrap()
        .map(|row| row.get(0))
}

#[tokio::test]
async fn migrate_records_the_schema_version_and_runs_twice() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = PostgresStore::from_pool(db.pool.clone());
    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "store").await, Some(3));
    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "store").await, Some(3));

    // Each backend has its own version.
    PostgresQueue::from_pool(db.pool.clone())
        .migrate()
        .await
        .unwrap();
    assert_eq!(schema_version(&db, "queue").await, Some(1));
    assert_eq!(schema_version(&db, "vector").await, None);
    db.drop().await;
}

#[tokio::test]
async fn migrate_adopts_tables_created_before_versions_were_recorded() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    // A database migrated by an older release: the tables, a row, no version table.
    let client = db.pool.get().await.unwrap();
    client.batch_execute(schema::STORE).await.unwrap();
    client
        .execute(
            "INSERT INTO krusta_threads (id, resource_id, created_at) VALUES ('t1', 'r1', 0)",
            &[],
        )
        .await
        .unwrap();
    drop(client);

    let store = PostgresStore::from_pool(db.pool.clone());
    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "store").await, Some(3));
    let id = ThreadId::try_from("t1").unwrap();
    assert!(
        store
            .get_thread(&TenantId::local(), &id)
            .await
            .unwrap()
            .is_some()
    );
    db.drop().await;
}

#[tokio::test]
async fn migrate_rejects_a_newer_schema_version() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = PostgresStore::from_pool(db.pool.clone());
    store.migrate().await.unwrap();
    db.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE krusta_schema_versions SET version = 99 WHERE component = 'store'",
            &[],
        )
        .await
        .unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    db.drop().await;
}

/// Ids written to the database that the id newtypes reject are corrupt stored data:
/// `backend`, not `invalid_input`.
#[tokio::test]
async fn corrupt_stored_ids_are_backend_errors() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    store.create_thread(&thread).await.unwrap();
    let client = db.pool.get().await.unwrap();
    client
        .execute("UPDATE krusta_threads SET resource_id = 'not an id'", &[])
        .await
        .unwrap();
    let err = store
        .get_thread(&TenantId::local(), &thread.id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());

    let queue = PostgresQueue::from_pool(db.pool.clone());
    queue.migrate().await.unwrap();
    queue
        .enqueue(
            "q",
            NewJob {
                payload: serde_json::json!(1),
                run_at: None,
            },
        )
        .await
        .unwrap();
    client
        .execute("UPDATE krusta_jobs SET id = 'not a job id'", &[])
        .await
        .unwrap();
    let err = queue
        .reserve("q", std::time::Duration::from_secs(30))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    drop(client);
    db.drop().await;
}

/// A stored queued-run record that no longer parses is corrupt stored data: `backend`,
/// with the parse error attached.
#[tokio::test]
async fn corrupt_queued_runs_are_backend_errors() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let id = RunId::generate();
    store
        .put_queued_run(&TenantId::local(), &id, &queued_run("ana"))
        .await
        .unwrap();
    db.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE krusta_queued_runs SET body = '{\"request\": 1}'",
            &[],
        )
        .await
        .unwrap();
    let err = store
        .get_queued_run(&TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());
    db.drop().await;
}
