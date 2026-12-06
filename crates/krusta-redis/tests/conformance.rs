//! Conformance and concurrency tests against a real Redis.
//!
//! Set `KRUSTA_TEST_REDIS_URL` (for example `redis://127.0.0.1:6379`) to run them; without
//! it every test returns early. Each test uses its own key prefix, so tests can run in
//! parallel and share the server with other users, and removes its keys when it passes.

// Test helpers panic on failure like assertions do.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, NewJob, Queue, QueuedRun, RunStore};
use krusta_core::id::{AgentId, RunId, TenantId};
use krusta_core::run::{Run, RunStatus};
use krusta_core::runner::RequestContext;
use krusta_core::time::Timestamp;
use krusta_redis::{ConnectionManager, RedisCache, RedisQueue, RedisStore};

/// A connection and a key prefix unique to one test.
struct TestRedis {
    conn: ConnectionManager,
    prefix: String,
    counter: AtomicU64,
}

impl TestRedis {
    /// Connects, or returns `None` (skip) when `KRUSTA_TEST_REDIS_URL` is unset.
    #[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
    async fn connect(test: &str) -> Option<Self> {
        let Ok(url) = std::env::var("KRUSTA_TEST_REDIS_URL") else {
            eprintln!("skipping {test}: KRUSTA_TEST_REDIS_URL is not set");
            return None;
        };
        let conn = krusta_redis::connect(&url).await.unwrap();
        let prefix = format!(
            "krusta-test:{test}:{}:{}:",
            std::process::id(),
            Timestamp::now().as_millis()
        );
        Some(Self {
            conn,
            prefix,
            counter: AtomicU64::new(0),
        })
    }

    /// A fresh, unused prefix under this test's prefix.
    fn fresh_prefix(&self) -> String {
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        format!("{}{n}:", self.prefix)
    }

    /// Deletes every key under this test's prefix.
    async fn cleanup(&self) {
        let mut conn = self.conn.clone();
        let mut cursor: u64 = 0;
        loop {
            let (next, keys): (u64, Vec<String>) = krusta_redis::redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(format!("{}*", self.prefix))
                .arg("COUNT")
                .arg(1000)
                .query_async(&mut conn)
                .await
                .unwrap();
            if !keys.is_empty() {
                let () = krusta_redis::redis::cmd("DEL")
                    .arg(&keys)
                    .query_async(&mut conn)
                    .await
                    .unwrap();
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
    }
}

#[tokio::test]
async fn redis_cache_conforms() {
    let Some(redis) = TestRedis::connect("cache").await else {
        return;
    };
    krusta_testkit::cache::run_all(
        || RedisCache::new(redis.conn.clone()).with_prefix(redis.fresh_prefix()),
        std::time::Duration::from_millis(50),
        tokio::time::sleep,
    )
    .await;
    redis.cleanup().await;
}

#[tokio::test]
async fn redis_store_conforms() {
    let Some(redis) = TestRedis::connect("store").await else {
        return;
    };
    krusta_testkit::store::run_all(|| {
        RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix())
    })
    .await;
    redis.cleanup().await;
}

#[tokio::test]
async fn redis_queue_conforms() {
    let Some(redis) = TestRedis::connect("queue").await else {
        return;
    };
    krusta_testkit::queue::run_all(
        || RedisQueue::new(redis.conn.clone()).with_prefix(redis.fresh_prefix()),
        tokio::time::sleep,
    )
    .await;
    redis.cleanup().await;
}

/// `Debug` shows the key prefix and leaves the connection out.
#[tokio::test]
async fn debug_shows_the_prefix_only() {
    let Some(redis) = TestRedis::connect("debug").await else {
        return;
    };
    let cache = RedisCache::new(redis.conn.clone()).with_prefix("p:");
    assert_eq!(format!("{cache:?}"), r#"RedisCache { prefix: "p:", .. }"#);
    let queue = RedisQueue::new(redis.conn.clone()).with_prefix("p:");
    assert_eq!(format!("{queue:?}"), r#"RedisQueue { prefix: "p:", .. }"#);
    let store = RedisStore::new(redis.conn.clone()).with_prefix("p:");
    assert_eq!(format!("{store:?}"), r#"RedisStore { prefix: "p:", .. }"#);
}

/// Concurrent writers of the same checkpoint seq: exactly one wins, every time.
#[tokio::test]
async fn concurrent_put_checkpoint_has_one_winner() {
    let Some(redis) = TestRedis::connect("checkpoint-race").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    let run_id = RunId::generate();
    for seq in 0..20 {
        let writers = (0..8).map(|writer| {
            let store = store.clone();
            let checkpoint = Checkpoint {
                run_id: run_id.clone(),
                seq,
                state: serde_json::json!({ "writer": writer }),
                created_at: Timestamp::now(),
            };
            tokio::spawn(async move { store.put_checkpoint(&TenantId::local(), &checkpoint).await })
        });
        let results = futures_join(writers).await;
        let wins = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(wins, 1, "seq {seq}: {results:?}");
        for err in results.iter().filter_map(|r| r.as_ref().err()) {
            assert_eq!(err.code(), ErrorCode::Conflict);
        }
    }
    let latest = store
        .latest_checkpoint(&TenantId::local(), &run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.seq, 19);
    redis.cleanup().await;
}

/// The optional `RunStore` methods are implemented, so the conformance checks for them
/// really run instead of skipping on `unsupported`.
#[tokio::test]
async fn optional_run_store_methods_are_supported() {
    let Some(redis) = TestRedis::connect("optional-run-store").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &RunId::generate())
            .await
            .unwrap(),
        None
    );
    store
        .delete_queued_run(&TenantId::local(), &RunId::generate())
        .await
        .unwrap();
    let queued_id = RunId::generate();
    let queued = QueuedRun::new(
        CreateRunRequest {
            messages: vec![InputMessage::user("Oi")],
            thread_id: None,
            resource_id: None,
        },
        RequestContext::for_user(krusta_core::id::UserId::from_static("ana")),
    );
    store
        .put_queued_run(&TenantId::local(), &queued_id, &queued)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &queued_id)
            .await
            .unwrap(),
        Some(queued)
    );

    let pending = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&pending).await.unwrap();
    let mut running = pending.clone();
    running.transition(RunStatus::Running).unwrap();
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
    redis.cleanup().await;
}

/// Concurrent `transition_run` calls from the same status: exactly one wins, every time.
#[tokio::test]
async fn concurrent_transition_run_has_one_winner() {
    let Some(redis) = TestRedis::connect("transition-race").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    for round in 0..20 {
        let pending = Run::for_agent(AgentId::try_from("support").unwrap());
        store.put_run(&pending).await.unwrap();
        let workers = (0..8).map(|_| {
            let store = store.clone();
            let mut running = pending.clone();
            tokio::spawn(async move {
                running.transition(RunStatus::Running)?;
                store
                    .transition_run(
                        &TenantId::local(),
                        &running.id.clone(),
                        RunStatus::Pending,
                        &running,
                    )
                    .await
            })
        });
        let results = futures_join(workers).await;
        let wins = results.iter().filter(|r| matches!(r, Ok(true))).count();
        assert_eq!(wins, 1, "round {round}: {results:?}");
        let stored = store
            .get_run(&TenantId::local(), &pending.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status(), RunStatus::Running);
    }
    redis.cleanup().await;
}

/// Concurrent workers reserving one job: it is handed out once.
#[tokio::test]
async fn concurrent_reserve_hands_out_a_job_once() {
    let Some(redis) = TestRedis::connect("reserve-race").await else {
        return;
    };
    let queue = RedisQueue::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    for round in 0..20 {
        let name = format!("race-{round}");
        let id = queue
            .enqueue(
                &name,
                NewJob {
                    payload: serde_json::json!(round),
                    run_at: None,
                },
            )
            .await
            .unwrap();
        let workers = (0..8).map(|_| {
            let (queue, name) = (queue.clone(), name.clone());
            tokio::spawn(async move { queue.reserve(&name, Duration::from_secs(30)).await })
        });
        let leases: Vec<_> = futures_join(workers)
            .await
            .into_iter()
            .filter_map(Result::unwrap)
            .collect();
        assert_eq!(leases.len(), 1, "round {round}: {leases:?}");
        let lease = &leases[0];
        assert_eq!(lease.job.id, id);
        assert_eq!(lease.job.attempts, 1);
        queue.ack(lease).await.unwrap();
    }
    redis.cleanup().await;
}

/// Awaits spawned tasks in order.
async fn futures_join<T: std::fmt::Debug>(
    tasks: impl Iterator<Item = tokio::task::JoinHandle<T>>,
) -> Vec<T> {
    let handles: Vec<_> = tasks.collect();
    let mut results = Vec::with_capacity(handles.len());
    for handle in handles {
        results.push(handle.await.unwrap());
    }
    results
}

/// Thread pages walk every thread once: newest first, ties by id ascending.
#[tokio::test]
async fn thread_pages_are_newest_first_with_id_ties() {
    use krusta_core::connector::{Thread, ThreadStore};
    use krusta_core::id::{ResourceId, ThreadId};
    use krusta_core::page::PageRequest;

    let Some(redis) = TestRedis::connect("thread-pages").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    let resource = ResourceId::try_from("user").unwrap();
    let mut expected = Vec::new();
    for (millis, id) in [
        (-5, "z"),
        (10, "b"),
        (10, "a"),
        (30, "c"),
        (10, "d"),
        (0, "a0"),
    ] {
        let mut thread = Thread::new(resource.clone());
        thread.id = ThreadId::try_from(id).unwrap();
        thread.created_at = Timestamp(millis);
        store.create_thread(&thread).await.unwrap();
        expected.push(thread);
    }
    expected.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });

    let mut seen = Vec::new();
    let mut page = PageRequest::first(4);
    loop {
        let result = store
            .list_threads(&TenantId::local(), &resource, &page)
            .await
            .unwrap();
        assert!(result.items.len() <= 4);
        seen.extend(result.items);
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, expected);

    store
        .delete_thread(&TenantId::local(), &expected[0].id)
        .await
        .unwrap();
    let first = store
        .list_threads(&TenantId::local(), &resource, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(first.items, expected[1..]);
    let err = store
        .list_threads(
            &TenantId::local(),
            &resource,
            &PageRequest {
                limit: 10,
                cursor: Some("garbage".to_owned()),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    redis.cleanup().await;
}

/// A zero TTL deletes the value instead of failing.
#[tokio::test]
async fn zero_ttl_deletes() {
    use krusta_core::connector::Cache;

    let Some(redis) = TestRedis::connect("zero-ttl").await else {
        return;
    };
    let cache = RedisCache::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    cache.set("k", b"v".to_vec(), None).await.unwrap();
    cache
        .set("k", b"w".to_vec(), Some(Duration::ZERO))
        .await
        .unwrap();
    assert_eq!(cache.get("k").await.unwrap(), None);
    redis.cleanup().await;
}

/// A thread whose stored JSON is corrupt can still be deleted, with its index member.
#[tokio::test]
async fn corrupt_thread_can_be_deleted() {
    use krusta_core::connector::{Thread, ThreadStore};
    use krusta_core::id::{ResourceId, ThreadId};
    use krusta_core::page::PageRequest;

    let Some(redis) = TestRedis::connect("corrupt-thread").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let resource = ResourceId::try_from("user").unwrap();
    let mut thread = Thread::new(resource.clone());
    thread.id = ThreadId::try_from("broken").unwrap();
    store.create_thread(&thread).await.unwrap();
    let mut conn = redis.conn.clone();
    let () = krusta_redis::redis::cmd("SET")
        .arg(format!("{prefix}thread:broken"))
        .arg("{not json")
        .query_async(&mut conn)
        .await
        .unwrap();
    assert!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .is_err()
    );

    store
        .delete_thread(&TenantId::local(), &thread.id)
        .await
        .unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        None
    );
    let page = store
        .list_threads(&TenantId::local(), &resource, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(page.items, Vec::new());
    assert_eq!(page.next_cursor, None);
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread)
    );
    redis.cleanup().await;
}

/// Corrupt data written straight into Redis is reported as `backend`, not as
/// `invalid_input`: the caller's input was fine, the stored data is not.
#[tokio::test]
async fn corrupt_stored_data_is_a_backend_error() {
    use krusta_core::connector::{Thread, ThreadStore};
    use krusta_core::id::ResourceId;
    use krusta_core::page::PageRequest;

    let Some(redis) = TestRedis::connect("corrupt-data").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let queue = RedisQueue::new(redis.conn.clone()).with_prefix(prefix.clone());
    let mut conn = redis.conn.clone();
    let local = TenantId::local();
    let set = |key: String, value: &str| {
        let mut cmd = krusta_redis::redis::cmd("SET");
        cmd.arg(key).arg(value);
        cmd
    };

    let thread = Thread::new(ResourceId::try_from("user").unwrap());
    store.create_thread(&thread).await.unwrap();
    let () = set(format!("{prefix}thread:{}", thread.id), "{not json")
        .query_async(&mut conn)
        .await
        .unwrap();
    let err = store.get_thread(&local, &thread.id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());
    let err = store
        .list_threads(&local, &thread.resource_id, &PageRequest::first(10))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    let run = RunId::generate();
    let () = set(format!("{prefix}run:{run}"), r#"{"id": 42}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    let err = store.get_run(&local, &run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    // `transition_run` cannot read the status of a corrupt run.
    let () = set(format!("{prefix}run:{run}"), "{not json")
        .query_async(&mut conn)
        .await
        .unwrap();
    let mut replacement = Run::for_agent(AgentId::try_from("support").unwrap());
    replacement.id = run.clone();
    let err = store
        .transition_run(&local, &run, RunStatus::Pending, &replacement)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    let () = set(format!("{prefix}queued_run:{run}"), r#"{"request": 1}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    let err = store.get_queued_run(&local, &run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());

    // A ready member whose id is not a valid job id.
    let () = krusta_redis::redis::cmd("ZADD")
        .arg(format!("{prefix}queue:q:ready"))
        .arg(0)
        .arg("0000000000000000:not a job id")
        .query_async(&mut conn)
        .await
        .map(|_: i64| ())
        .unwrap();
    let () = krusta_redis::redis::cmd("HSET")
        .arg(format!("{prefix}queue:q:jobs"))
        .arg("not a job id")
        .arg(r#"{"payload":null,"enqueued_at":0}"#)
        .query_async(&mut conn)
        .await
        .map(|_: i64| ())
        .unwrap();
    let err = queue
        .reserve("q", Duration::from_secs(30))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());
    redis.cleanup().await;
}
