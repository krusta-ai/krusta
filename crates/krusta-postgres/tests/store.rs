//! `PostgresStore` against a real database (skipped without `KRUSTA_TEST_POSTGRES_URL`).

// Test setup helpers outside `#[test]` functions may unwrap too.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod common;

use common::TestDb;
use krusta_core::ErrorCode;
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::id::{ResourceId, RunId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::time::Timestamp;
use krusta_postgres::PostgresStore;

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
            let (a, b) = tokio::join!(
                store.put_checkpoint(&checkpoint),
                store.put_checkpoint(&checkpoint)
            );
            let results = [a, b];
            let ok = results.iter().filter(|r| r.is_ok()).count();
            let conflicts = results
                .iter()
                .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
                .count();
            assert_eq!((ok, conflicts), (1, 1), "seq {seq}: {results:?}");
        }
        let latest = store.latest_checkpoint(&run_id).await.unwrap().unwrap();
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
    let (ra, rb) = tokio::join!(
        store.append_messages(&thread.id, &a),
        store.append_messages(&thread.id, &b)
    );
    ra.unwrap();
    rb.unwrap();
    let page = store
        .list_messages(&thread.id, &PageRequest::first(100))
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
        let result = store.list_threads(&resource, &page).await.unwrap();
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
    let err = store.list_messages(&thread.id, &page).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = store
        .list_threads(&thread.resource_id, &page)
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
    assert_eq!(store.get_thread(&thread.id).await.unwrap(), Some(thread));
    store.pool().close();
    db.drop().await;
}
