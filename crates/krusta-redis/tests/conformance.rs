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

/// The store keeps a run journal (RFC 0012), so the journal checks of `store::run_all`
/// run on it instead of being skipped.
#[tokio::test]
async fn redis_store_keeps_a_journal() {
    let Some(redis) = TestRedis::connect("journal").await else {
        return;
    };
    krusta_testkit::store::journal::keeps_a_journal(
        RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix()),
    )
    .await;
    redis.cleanup().await;
}

/// The journal scripts never decode and encode stored JSON: a number that a Lua float
/// cannot hold reads back exact after a retry and a finish.
#[tokio::test]
async fn journal_writes_keep_stored_json_exact() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::connector::RunStore;
    use krusta_core::id::{AgentId, TenantId, ToolCallId, ToolName, WorkerId};
    use krusta_core::journal::{ArgumentsHash, Payload, StepKind, StepRecord, StepState};
    use krusta_core::run::Run;
    use krusta_core::time::Timestamp;
    use krusta_core::tool::ToolEffect;

    let Some(redis) = TestRedis::connect("journal_json").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    let local = TenantId::local();
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };
    let fence = claim.fence();
    let arguments = serde_json::json!({ "id": u64::MAX, "ratio": 0.1 });
    let mut record = StepRecord::started(
        local.clone(),
        run.id.clone(),
        0,
        StepKind::ToolCall {
            call_id: ToolCallId::generate(),
            name: ToolName::from_static("lookup"),
            arguments_hash: ArgumentsHash::of(&arguments),
            arguments: Payload::Inline { value: arguments },
            effect: ToolEffect::Idempotent,
        },
        Timestamp::now(),
    );
    store.begin_step(&local, &record, &fence).await.unwrap();
    store
        .retry_step(&local, &run.id, 0, 1, &fence)
        .await
        .unwrap();
    record.attempt = 2;
    record.state = StepState::Completed {
        output: Payload::Inline {
            value: serde_json::json!({ "total": i64::MIN }),
        },
    };
    record.finished_at = Some(Timestamp::now());
    store
        .finish_step(&local, &record, &run, &fence)
        .await
        .unwrap();
    let read = store.get_step(&local, &run.id, 0).await.unwrap().unwrap();
    assert_eq!((&read.kind, &read.state), (&record.kind, &record.state));
    redis.cleanup().await;
}

/// A record started at the last attempt (`u32::MAX`) cannot be retried again: `conflict`,
/// and the record is unchanged.
#[tokio::test]
async fn a_step_at_the_last_attempt_is_not_retried() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::connector::RunStore;
    use krusta_core::id::{AgentId, TenantId, WorkerId};
    use krusta_core::journal::{StepKind, StepRecord};
    use krusta_core::run::Run;
    use krusta_core::time::Timestamp;

    let Some(redis) = TestRedis::connect("journal_attempts").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let local = TenantId::local();
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };
    let fence = claim.fence();

    let mut last = StepRecord::started(
        local.clone(),
        run.id.clone(),
        0,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    );
    store.begin_step(&local, &last, &fence).await.unwrap();
    let mut conn = redis.conn.clone();
    let _: () = krusta_redis::redis::cmd("HSET")
        .arg(format!("{prefix}t/{local}/run_steps:{}", run.id))
        .arg("0.attempt")
        .arg(u32::MAX)
        .query_async(&mut conn)
        .await
        .unwrap();
    let err = store
        .retry_step(&local, &run.id, 0, u32::MAX, &fence)
        .await
        .unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::Conflict, "{err}");
    last.attempt = u32::MAX;
    assert_eq!(
        store.get_step(&local, &run.id, 0).await.unwrap(),
        Some(last)
    );
    redis.cleanup().await;
}

/// Run claims and recovery leases (RFC 0012), on fresh prefixes: every check sees only its
/// own keys, the cross-tenant lapsed index included.
#[tokio::test]
async fn redis_store_claims_conform() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::connector::RunStore;
    use krusta_core::id::{AgentId, TenantId, WorkerId};
    use krusta_core::run::Run;

    let Some(redis) = TestRedis::connect("claims").await else {
        return;
    };
    // The suite passes on a store that answers `unsupported`: check that this one claims.
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let outcome = store
        .claim_run(
            &TenantId::local(),
            &run.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .unwrap();
    assert!(matches!(outcome, ClaimOutcome::Claimed(_)), "{outcome:?}");
    krusta_testkit::store::claims::run_all(
        || RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix()),
        tokio::time::sleep,
    )
    .await;
    redis.cleanup().await;
}

/// A claim never released whose run finished leaves the recovery index the first time a
/// listing meets it, so later listings do not scan it again.
#[tokio::test]
async fn finished_runs_leave_the_claim_index() {
    use krusta_core::claim::ClaimTtl;
    use krusta_core::connector::RunStore;
    use krusta_core::id::{AgentId, TenantId, WorkerId};
    use krusta_core::run::{Run, RunStatus};
    use redis::AsyncCommands;

    let Some(redis) = TestRedis::connect("claim_index").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let ttl = ClaimTtl::try_from(std::time::Duration::from_millis(50)).unwrap();
    store
        .claim_run(&TenantId::local(), &run.id, &WorkerId::generate(), ttl)
        .await
        .unwrap();
    let mut done = run.clone();
    done.transition(RunStatus::Running).unwrap();
    done.transition(RunStatus::Completed).unwrap();
    store.put_run(&done).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let index = format!("{prefix}run_claims");
    let mut conn = redis.conn.clone();
    let before: i64 = conn.zcard(&index).await.unwrap();
    assert_eq!(before, 1);
    let lapsed = store
        .list_lapsed_claims(std::time::Duration::ZERO, None, 10)
        .await
        .unwrap();
    assert!(lapsed.is_empty(), "{lapsed:?}");
    let after: i64 = conn.zcard(&index).await.unwrap();
    assert_eq!(after, 0);
    redis.cleanup().await;
}

/// Claims that lapsed in the same millisecond are paged in the index's byte order of
/// members, one at a time, with none repeated or skipped, including ids that are prefixes
/// of one another.
#[tokio::test]
async fn lapsed_claims_of_one_expiry_page_in_member_order() {
    use krusta_core::claim::{ClaimTtl, LapsedCursor};
    use krusta_core::connector::RunStore;
    use krusta_core::id::{AgentId, RunId, TenantId, WorkerId};
    use krusta_core::run::Run;
    use redis::AsyncCommands;

    let Some(redis) = TestRedis::connect("claim_ties").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let index = format!("{prefix}run_claims");
    let mut conn = redis.conn.clone();
    let ids = ["run_tie", "run_t", "run_tied"];
    for id in ids {
        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        run.id = RunId::try_from(id).unwrap();
        store.put_run(&run).await.unwrap();
        store
            .claim_run(
                &TenantId::local(),
                &run.id,
                &WorkerId::generate(),
                ClaimTtl::MIN,
            )
            .await
            .unwrap();
        // The same expiry, long past, in the claim and in the index.
        let member = format!("{}/{id}", TenantId::local());
        let () = conn.zadd(&index, &member, 1_000).await.unwrap();
        let () = conn
            .hset(
                format!("{prefix}t/{}/run_claim:{id}", TenantId::local()),
                "expires_at",
                1_000,
            )
            .await
            .unwrap();
    }

    let mut paged: Vec<String> = Vec::new();
    let mut after: Option<LapsedCursor> = None;
    for _ in 0..10 {
        let page = store
            .list_lapsed_claims(std::time::Duration::ZERO, after.as_ref(), 1)
            .await
            .unwrap();
        let Some(claim) = page.first() else {
            break;
        };
        paged.push(claim.run_id.as_str().to_owned());
        after = Some(LapsedCursor::after(claim));
    }
    assert_eq!(paged, ["run_t", "run_tie", "run_tied"]);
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
                journal_seq: None,
                state_version: 0,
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
        .arg(format!("{prefix}t/default/thread:broken"))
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
    let stored = |kind: &str, id: &str| format!("{prefix}t/default/{kind}:{id}");
    let set = |key: String, value: &str| {
        let mut cmd = krusta_redis::redis::cmd("SET");
        cmd.arg(key).arg(value);
        cmd
    };

    let thread = Thread::new(ResourceId::try_from("user").unwrap());
    store.create_thread(&thread).await.unwrap();
    let () = set(stored("thread", thread.id.as_str()), "{not json")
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
    let () = set(stored("run", run.as_str()), r#"{"id": 42}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    let err = store.get_run(&local, &run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    // `transition_run` cannot read the status of a corrupt run.
    let () = set(stored("run", run.as_str()), "{not json")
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

    let () = set(stored("queued_run", run.as_str()), r#"{"request": 1}"#)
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

/// The conformance checks for tenants and resources skip a store answering
/// `unsupported`; this proves `RedisStore` writes in any tenant and keeps resources, so
/// the checks really run.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    use krusta_core::connector::{Resource, Thread, ThreadStore};
    use krusta_core::id::ResourceId;
    use krusta_core::principal::Principal;

    let Some(redis) = TestRedis::connect("tenants").await else {
        return;
    };
    let store = RedisStore::new(redis.conn.clone()).with_prefix(redis.fresh_prefix());
    let acme = TenantId::try_from("acme").unwrap();

    let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
    thread.tenant_id = acme.clone();
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store.get_thread(&acme, &thread.id).await.unwrap(),
        Some(thread.clone())
    );
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        None
    );

    let mut run = Run::for_agent(AgentId::try_from("agent").unwrap());
    run.tenant_id = acme.clone();
    store.put_run(&run).await.unwrap();
    assert_eq!(
        store.get_run(&acme, &run.id).await.unwrap(),
        Some(run.clone())
    );

    let mut queued = QueuedRun::new(
        CreateRunRequest {
            messages: vec![InputMessage::user("Oi")],
            thread_id: None,
            resource_id: None,
        },
        RequestContext::for_user(krusta_core::id::UserId::from_static("ana")),
    );
    queued.context.caller.scope.tenant_id = acme.clone();
    store.put_queued_run(&acme, &run.id, &queued).await.unwrap();
    assert_eq!(
        store.get_queued_run(&acme, &run.id).await.unwrap(),
        Some(queued)
    );

    let ana = Principal::User {
        user_id: "ana".try_into().unwrap(),
    };
    let resource = Resource::new(
        acme.clone(),
        ResourceId::try_from("notes").unwrap(),
        Some(&ana),
    );
    store.put_resource(&resource).await.unwrap();
    assert_eq!(
        store
            .get_resource(&acme, ana.key().as_ref(), &resource.id)
            .await
            .unwrap(),
        Some(resource.clone())
    );
    assert_eq!(
        store.get_resource(&acme, None, &resource.id).await.unwrap(),
        None
    );
    redis.cleanup().await;
}

/// A stored value without `tenant_id`, with the earlier `owner` (none when `None`).
fn earlier_record(record: impl serde::Serialize, id: &str, owner: Option<&str>) -> String {
    let mut value = serde_json::to_value(record).unwrap();
    let object = value.as_object_mut().unwrap();
    object.insert("id".to_owned(), id.into());
    object.remove("tenant_id");
    object.remove("owner");
    if let Some(owner) = owner {
        object.insert("owner".to_owned(), serde_json::from_str(owner).unwrap());
    }
    value.to_string()
}

/// Writes records under `prefix` as earlier releases of `RedisStore` left them (keys
/// without a tenant, owners `{user_id?, tenant_id?}`, contexts with `user_id` and
/// `tenant_id`), and one corrupt record of each kind.
async fn seed_earlier_layout(conn: &ConnectionManager, prefix: &str) {
    use krusta_core::connector::Thread;
    use krusta_core::id::ResourceId;
    use krusta_core::message::Message;

    let mut pipe = krusta_redis::redis::pipe();
    let thread = Thread::new(ResourceId::try_from("r").unwrap());
    for (n, (id, owner)) in [
        ("t_acme", Some(r#"{"user_id": "ana", "tenant_id": "acme"}"#)),
        ("t_tenant", Some(r#"{"tenant_id": "globex"}"#)),
        ("t_user", Some(r#"{"user_id": "bia"}"#)),
        ("t_new", Some(r#"{"type": "user", "user_id": "caio"}"#)),
        ("t_none", None),
    ]
    .into_iter()
    .enumerate()
    {
        let member = format!("{n:016x}:{id}");
        pipe.set(
            format!("{prefix}thread:{id}"),
            earlier_record(&thread, id, owner),
        )
        .zadd(format!("{prefix}threads:r"), &member, 0)
        .hset_multiple(
            format!("{prefix}thread_index:{id}"),
            &[("index", format!("{prefix}threads:r")), ("member", member)],
        );
    }
    pipe.set(format!("{prefix}thread:t_bad"), "not json")
        .rpush(
            format!("{prefix}messages:t_acme"),
            serde_json::to_string(&Message::user("oi")).unwrap(),
        )
        .rpush(format!("{prefix}messages:t_gone"), "{}");

    let run = Run::for_agent(AgentId::try_from("a").unwrap());
    let acme = r#"{"user_id": "ana", "tenant_id": "acme"}"#;
    let checkpoint = |run: &str| {
        serde_json::json!({"run_id": run, "seq": 0, "state": {}, "created_at": 1}).to_string()
    };
    pipe.set(
        format!("{prefix}run:run_acme"),
        earlier_record(&run, "run_acme", Some(acme)),
    )
    .set(
        format!("{prefix}run:run_user"),
        earlier_record(&run, "run_user", Some(r#"{"user_id": "bia"}"#)),
    )
    .set(format!("{prefix}run:run_bad"), "not json")
    .rpush(
        format!("{prefix}checkpoints:run_acme"),
        checkpoint("run_acme"),
    )
    .rpush(
        format!("{prefix}checkpoints:run_gone"),
        checkpoint("run_gone"),
    )
    .set(
        format!("{prefix}queued_run:q_acme"),
        r#"{"request": {"messages": []}, "context": {"user_id": "ana", "tenant_id": "acme"}}"#,
    )
    .set(
        format!("{prefix}queued_run:q_user"),
        r#"{"request": {"messages": []}, "context": {"user_id": "bia"}}"#,
    )
    .set(format!("{prefix}queued_run:q_bad"), "not json");
    let () = pipe.query_async(&mut conn.clone()).await.unwrap();
}

fn tenant(id: &str) -> TenantId {
    TenantId::try_from(id).unwrap()
}

fn user(id: &str) -> krusta_core::principal::Principal {
    krusta_core::principal::Principal::User {
        user_id: krusta_core::id::UserId::try_from(id).unwrap(),
    }
}

/// Checks every record that [`seed_earlier_layout`] wrote, after the migration: in the
/// tenant its owner or context names, or `default`, and readable.
async fn assert_migrated(store: &RedisStore) {
    assert_threads_migrated(store).await;
    assert_runs_migrated(store).await;
}

#[expect(clippy::cognitive_complexity, reason = "a flat list of assertions")]
async fn assert_threads_migrated(store: &RedisStore) {
    use krusta_core::connector::ThreadStore;
    use krusta_core::id::{ResourceId, ThreadId};
    use krusta_core::page::PageRequest;

    let thread = |id: &str| ThreadId::try_from(id).unwrap();
    let local = TenantId::local();
    let resource = ResourceId::try_from("r").unwrap();
    let first = PageRequest::first(10);

    let read = store.get_thread(&tenant("acme"), &thread("t_acme")).await;
    let read = read.unwrap().unwrap();
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    let read = store.get_thread(&local, &thread("t_acme")).await.unwrap();
    assert_eq!(read, None);
    let messages = store
        .list_messages(&tenant("acme"), &thread("t_acme"), &first)
        .await;
    assert_eq!(messages.unwrap().items.len(), 1);
    let listed = store.list_threads(&tenant("acme"), &resource, &first).await;
    assert_eq!(listed.unwrap().items.len(), 1);
    let read = store
        .get_thread(&tenant("globex"), &thread("t_tenant"))
        .await;
    assert_eq!(read.unwrap().unwrap().owner, None);
    for (id, owner) in [
        ("t_user", Some(user("bia"))),
        ("t_new", Some(user("caio"))),
        ("t_none", None),
    ] {
        let read = store.get_thread(&local, &thread(id)).await.unwrap();
        assert_eq!(read.unwrap().owner, owner, "{id}");
    }
    let err = store
        .get_thread(&local, &thread("t_bad"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    // The index of `default` keeps the earlier order (the corrupt thread had no member).
    let listed = store.list_threads(&local, &resource, &first).await.unwrap();
    let ids: Vec<&str> = listed.items.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, ["t_user", "t_new", "t_none"]);
    // Messages whose thread was gone move to `default`, and still fail to decode.
    let err = store.list_messages(&local, &thread("t_gone"), &first).await;
    assert_eq!(err.unwrap_err().code(), ErrorCode::Backend);
}

#[expect(clippy::cognitive_complexity, reason = "a flat list of assertions")]
async fn assert_runs_migrated(store: &RedisStore) {
    let run_id = |id: &str| RunId::try_from(id).unwrap();
    let local = TenantId::local();

    let read = store.get_run(&tenant("acme"), &run_id("run_acme")).await;
    let read = read.unwrap().unwrap();
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    assert_eq!(
        store.get_run(&local, &run_id("run_acme")).await.unwrap(),
        None
    );
    let read = store.get_run(&local, &run_id("run_user")).await.unwrap();
    assert_eq!(read.unwrap().owner, Some(user("bia")));
    let err = store.get_run(&local, &run_id("run_bad")).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    for (tenant, run) in [(tenant("acme"), "run_acme"), (local.clone(), "run_gone")] {
        let checkpoint = store.latest_checkpoint(&tenant, &run_id(run)).await;
        assert_eq!(checkpoint.unwrap().map(|c| c.seq), Some(0), "{run}");
    }

    let queued = store
        .get_queued_run(&tenant("acme"), &run_id("q_acme"))
        .await;
    let caller = queued.unwrap().unwrap().context.caller;
    assert_eq!(caller.scope.tenant_id, tenant("acme"));
    assert_eq!(caller.principal, Some(user("ana")));
    let queued = store.get_queued_run(&local, &run_id("q_user")).await;
    assert_eq!(
        queued.unwrap().unwrap().context.caller.principal,
        Some(user("bia"))
    );
    let err = store
        .get_queued_run(&local, &run_id("q_bad"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}

/// The keys under `prefix` that are not of the current layout (`t/...`) or the version.
async fn earlier_keys(conn: &ConnectionManager, prefix: &str) -> Vec<String> {
    let mut conn = conn.clone();
    let keys: Vec<String> = krusta_redis::redis::cmd("KEYS")
        .arg(format!("{prefix}*"))
        .query_async(&mut conn)
        .await
        .unwrap();
    let mut earlier: Vec<String> = keys
        .into_iter()
        .filter_map(|key| key.strip_prefix(prefix).map(str::to_owned))
        .filter(|key| !key.starts_with("t/") && key != "store_version")
        .collect();
    earlier.sort();
    earlier
}

/// The migration moves every record of an earlier release to the tenant its owner or
/// context names, or `default`, rewrites earlier owners and contexts so they read back,
/// leaves no key of the earlier layout and records the version.
#[tokio::test]
async fn the_tenant_migration_moves_records_to_their_owners_tenant() {
    let Some(redis) = TestRedis::connect("migration").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    seed_earlier_layout(&redis.conn, &prefix).await;
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    store.migrate().await.unwrap();
    assert_migrated(&store).await;
    assert_eq!(
        earlier_keys(&redis.conn, &prefix).await,
        Vec::<String>::new()
    );
    let mut conn = redis.conn.clone();
    let version: String = krusta_redis::redis::cmd("GET")
        .arg(format!("{prefix}store_version"))
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(version, "1");
    redis.cleanup().await;
}

/// Several processes migrating at once, then once more: every record moves once and
/// every migration succeeds.
#[tokio::test]
async fn the_tenant_migration_is_idempotent_and_safe_concurrently() {
    let Some(redis) = TestRedis::connect("migration-race").await else {
        return;
    };
    for _ in 0..5 {
        let prefix = redis.fresh_prefix();
        seed_earlier_layout(&redis.conn, &prefix).await;
        let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
        let migrations = (0..6).map(|_| {
            let store = store.clone();
            tokio::spawn(async move { store.migrate().await })
        });
        for result in futures_join(migrations).await {
            result.unwrap();
        }
        store.migrate().await.unwrap();
        assert_migrated(&store).await;
        assert_eq!(
            earlier_keys(&redis.conn, &prefix).await,
            Vec::<String>::new()
        );
    }
    redis.cleanup().await;
}

/// An earlier owner whose tenant `TenantId` rejects fails the migration before anything
/// moves; once fixed, the migration completes.
#[tokio::test]
async fn an_earlier_tenant_that_is_not_valid_fails_the_migration() {
    let Some(redis) = TestRedis::connect("migration-invalid").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    seed_earlier_layout(&redis.conn, &prefix).await;
    let mut conn = redis.conn.clone();
    let key = format!("{prefix}queued_run:q_user");
    let () = krusta_redis::redis::cmd("SET")
        .arg(&key)
        .arg(r#"{"request": {"messages": []}, "context": {"user_id": "bia", "tenant_id": "a@b.com"}}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    let before = earlier_keys(&redis.conn, &prefix).await;
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("a@b.com"), "{}", err.message());
    assert!(std::error::Error::source(&err).is_some());
    assert_eq!(
        earlier_keys(&redis.conn, &prefix).await,
        before,
        "nothing moved"
    );

    let () = krusta_redis::redis::cmd("SET")
        .arg(&key)
        .arg(r#"{"request": {"messages": []}, "context": {"user_id": "bia"}}"#)
        .query_async(&mut conn)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    assert_migrated(&store).await;
    redis.cleanup().await;
}

/// A store written by a newer release is not touched.
#[tokio::test]
async fn a_newer_store_version_fails_the_migration() {
    let Some(redis) = TestRedis::connect("migration-newer").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let mut conn = redis.conn.clone();
    let () = krusta_redis::redis::cmd("SET")
        .arg(format!("{prefix}store_version"))
        .arg(2)
        .query_async(&mut conn)
        .await
        .unwrap();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix);
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    redis.cleanup().await;
}

/// Keys of the wrong type in the earlier layout (an index entry that is not a hash, a
/// resource index that is not a sorted set, a thread, run or queued run that is not a
/// string) neither fail the migration nor leave a record half moved: each record moves,
/// and only reading the corrupt key fails.
#[tokio::test]
async fn earlier_keys_of_the_wrong_type_do_not_block_the_migration() {
    use krusta_core::connector::{Thread, ThreadStore};
    use krusta_core::id::{ResourceId, ThreadId};
    use krusta_core::message::Message;
    use krusta_core::page::PageRequest;

    let Some(redis) = TestRedis::connect("migration-types").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    seed_earlier_layout(&redis.conn, &prefix).await;
    let thread = Thread::new(ResourceId::try_from("s").unwrap());
    let user_owner = Some(r#"{"user_id": "dan"}"#);
    let message = serde_json::to_string(&Message::user("oi")).unwrap();
    let checkpoint =
        serde_json::json!({"run_id": "run_hash", "seq": 0, "state": {}, "created_at": 1});
    let mut pipe = krusta_redis::redis::pipe();
    pipe.set(
        format!("{prefix}thread:t_entry"),
        earlier_record(&thread, "t_entry", user_owner),
    )
    .set(format!("{prefix}thread_index:t_entry"), "not a hash")
    .set(
        format!("{prefix}thread:t_index"),
        earlier_record(&thread, "t_index", user_owner),
    )
    .hset_multiple(
        format!("{prefix}thread_index:t_index"),
        &[
            ("index", format!("{prefix}threads:s")),
            ("member", "0000000000000000:t_index".to_owned()),
        ],
    )
    .set(
        format!("{prefix}thread:t_half"),
        earlier_record(&thread, "t_half", user_owner),
    )
    .hset(
        format!("{prefix}thread_index:t_half"),
        "index",
        format!("{prefix}threads:s"),
    )
    .set(format!("{prefix}threads:s"), "not a sorted set")
    .rpush(format!("{prefix}thread:t_list"), "not a string")
    .rpush(format!("{prefix}messages:t_list"), &message)
    .hset(format!("{prefix}run:run_hash"), "not", "a string")
    .rpush(
        format!("{prefix}checkpoints:run_hash"),
        checkpoint.to_string(),
    )
    .rpush(format!("{prefix}queued_run:q_list"), "not a string");
    let () = pipe.query_async(&mut redis.conn.clone()).await.unwrap();

    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    store.migrate().await.unwrap();
    assert_migrated(&store).await;
    // Only the corrupt resource index, left alone, remains of the earlier layout.
    assert_eq!(earlier_keys(&redis.conn, &prefix).await, ["threads:s"]);

    let local = TenantId::local();
    let thread = |id: &str| ThreadId::try_from(id).unwrap();
    let first = PageRequest::first(10);
    for id in ["t_entry", "t_index", "t_half"] {
        let read = store.get_thread(&local, &thread(id)).await.unwrap();
        assert_eq!(read.unwrap().owner, Some(user("dan")), "{id}");
    }
    let resource = ResourceId::try_from("s").unwrap();
    let listed = store.list_threads(&local, &resource, &first).await.unwrap();
    let ids: Vec<&str> = listed.items.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, ["t_index"]);

    let err = store.get_thread(&local, &thread("t_list")).await;
    assert_eq!(err.unwrap_err().code(), ErrorCode::Backend);
    let messages = store.list_messages(&local, &thread("t_list"), &first).await;
    assert_eq!(messages.unwrap().items.len(), 1);
    let run = RunId::try_from("run_hash").unwrap();
    let err = store.get_run(&local, &run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    let checkpoint = store.latest_checkpoint(&local, &run).await.unwrap();
    assert_eq!(checkpoint.map(|c| c.seq), Some(0));
    let queued = RunId::try_from("q_list").unwrap();
    let err = store.get_queued_run(&local, &queued).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    store.migrate().await.unwrap();
    redis.cleanup().await;
}

/// A negative recorded version fails the migration without blaming a newer release.
#[tokio::test]
async fn a_negative_store_version_fails_the_migration() {
    let Some(redis) = TestRedis::connect("migration-negative").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let mut conn = redis.conn.clone();
    let () = krusta_redis::redis::cmd("SET")
        .arg(format!("{prefix}store_version"))
        .arg(-1)
        .query_async(&mut conn)
        .await
        .unwrap();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix);
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(!err.message().contains("newer"), "{}", err.message());
    redis.cleanup().await;
}

/// Issue #851: a thread deleted between the index read and the thread read is left out of
/// the page, and the cursor follows the last thread returned, never the one left out
/// (`Page::next_cursor`).
#[tokio::test]
async fn a_thread_deleted_mid_listing_never_names_the_cursor() {
    use krusta_core::connector::{Thread, ThreadStore};
    use krusta_core::id::{ResourceId, ThreadId};
    use krusta_core::page::PageRequest;

    let Some(redis) = TestRedis::connect("thread_cursor_after_delete").await else {
        return;
    };
    let prefix = redis.fresh_prefix();
    let store = RedisStore::new(redis.conn.clone()).with_prefix(prefix.clone());
    let local = TenantId::local();
    let resource = ResourceId::try_from("r1").unwrap();
    let mut ids = Vec::new();
    for (index, id) in ["t1", "t2", "t3"].into_iter().enumerate() {
        let mut thread = Thread::new(resource.clone());
        thread.id = ThreadId::try_from(id).unwrap();
        thread.created_at = Timestamp(1_000 - index as i64);
        store.create_thread(&thread).await.unwrap();
        ids.push(thread.id);
    }
    let first = store
        .list_threads(&local, &resource, &PageRequest::first(3))
        .await
        .unwrap();
    let order: Vec<ThreadId> = first.items.iter().map(|t| t.id.clone()).collect();
    assert_eq!(order.len(), 3);

    // The thread record of the second one goes, as a racing delete leaves it before it
    // removes the index entry.
    let mut conn = redis.conn.clone();
    let () = krusta_redis::redis::cmd("DEL")
        .arg(format!("{prefix}t/{local}/thread:{}", order[1]))
        .query_async(&mut conn)
        .await
        .unwrap();

    let page = store
        .list_threads(&local, &resource, &PageRequest::first(2))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].id, order[0]);
    let cursor = page.next_cursor.expect("a third thread follows");
    assert!(
        !cursor.ends_with(order[1].as_str()),
        "the cursor names the thread left out: {cursor}"
    );
    // The next page starts right after the thread returned.
    let next = store
        .list_threads(
            &local,
            &resource,
            &PageRequest {
                limit: 5,
                cursor: Some(cursor),
            },
        )
        .await
        .unwrap();
    let rest: Vec<ThreadId> = next.items.iter().map(|t| t.id.clone()).collect();
    assert_eq!(rest, [order[2].clone()]);
    redis.cleanup().await;
}
