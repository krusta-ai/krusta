//! `SqliteStore` in memory and on a temporary file.

// Test helpers outside `#[test]` functions may unwrap too.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, QueuedRun, RunStore, Thread, ThreadStore};
use krusta_core::id::{ResourceId, RunId, TenantId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::runner::RequestContext;
use krusta_core::time::Timestamp;
use krusta_sqlite::SqliteStore;

/// A database file in the temp directory, removed (with its WAL files) on drop.
struct TempDb {
    path: PathBuf,
}

impl TempDb {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            "krusta-sqlite-test-{}-{}-{}.db",
            std::process::id(),
            Timestamp::now().as_millis(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        Self {
            path: std::env::temp_dir().join(name),
        }
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.path.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

fn checkpoint(run_id: &RunId, seq: u64) -> Checkpoint {
    Checkpoint {
        run_id: run_id.clone(),
        seq,
        state: serde_json::json!({ "seq": seq }),
        created_at: Timestamp::now(),
        journal_seq: None,
        state_version: 0,
    }
}

#[tokio::test]
async fn in_memory_store_conforms() {
    let store = SqliteStore::in_memory().unwrap();
    krusta_testkit::store::run_all(|| store.clone()).await;
}

/// Run claims are implemented: the first claim of a run is taken, not `unsupported`, so
/// the claim suite below checks every rule instead of skipping.
#[tokio::test]
async fn run_claims_conform() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::{AgentId, TenantId, WorkerId};
    use krusta_core::run::Run;

    let store = SqliteStore::in_memory().unwrap();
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
    krusta_testkit::store::claims::run_all(|| store.clone(), tokio::time::sleep).await;

    let db = TempDb::new();
    let file = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::store::claims::run_all(|| file.clone(), tokio::time::sleep).await;
}

/// The store keeps a run journal, so the journal checks of `store::run_all` run on it
/// instead of being skipped.
#[tokio::test]
async fn store_keeps_a_journal() {
    krusta_testkit::store::journal::keeps_a_journal(SqliteStore::in_memory().unwrap()).await;
}

#[tokio::test]
async fn file_store_conforms() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::store::run_all(|| store.clone()).await;
}

#[tokio::test]
async fn data_survives_reopening_the_file() {
    let db = TempDb::new();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    let run = Run::for_agent(krusta_core::id::AgentId::try_from("agent").unwrap());
    let messages = vec![Message::user("one"), Message::assistant("two")];
    {
        let store = SqliteStore::open(&db.path).await.unwrap();
        store.create_thread(&thread).await.unwrap();
        store
            .append_messages(&TenantId::local(), &thread.id, &messages)
            .await
            .unwrap();
        store.put_run(&run).await.unwrap();
        store
            .put_checkpoint(&TenantId::local(), &checkpoint(&run.id, 0))
            .await
            .unwrap();
    }
    // Opening again re-runs the (idempotent) migrations and finds the data.
    let store = SqliteStore::open(&db.path).await.unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread.clone())
    );
    let page = store
        .list_messages(&TenantId::local(), &thread.id, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(page.items, messages);
    assert_eq!(
        store.get_run(&TenantId::local(), &run.id).await.unwrap(),
        Some(run.clone())
    );
    let latest = store
        .latest_checkpoint(&TenantId::local(), &run.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.seq, 0);
    // Numbering continues after reopening.
    store
        .put_checkpoint(&TenantId::local(), &checkpoint(&run.id, 1))
        .await
        .unwrap();
}

/// Waits up to 5 seconds for `path` to disappear.
fn wait_until_removed(path: &std::path::Path) -> bool {
    for _ in 0..500 {
        if !path.exists() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    false
}

/// A store held by a task that never finishes is dropped while the runtime shuts down,
/// when Tokio may run or cancel the blocking close: either way the drop must not panic
/// and must still close the connection (closing the last connection removes the `-wal`
/// file).
#[test]
fn dropping_a_store_during_runtime_shutdown_closes_it() {
    let db = TempDb::new();
    let mut wal = db.path.clone().into_os_string();
    wal.push("-wal");
    let wal = PathBuf::from(wal);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let store = SqliteStore::open(&db.path).await.unwrap();
        store
            .create_thread(&Thread::new(ResourceId::try_from("r1").unwrap()))
            .await
            .unwrap();
        assert!(wal.exists());
        tokio::spawn(async move {
            let _store = store;
            std::future::pending::<()>().await;
        });
        tokio::task::yield_now().await;
    });
    drop(runtime);
    assert!(wait_until_removed(&wal));
}

#[tokio::test]
async fn opening_a_newer_schema_fails() {
    let db = TempDb::new();
    drop(SqliteStore::open(&db.path).await.unwrap());
    let conn = rusqlite::Connection::open(&db.path).unwrap();
    conn.pragma_update(None, "user_version", 99).unwrap();
    drop(conn);
    let err = SqliteStore::open(&db.path).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}

#[tokio::test]
async fn opening_without_wal_support_fails() {
    // `:memory:` databases cannot use WAL: `SQLite` keeps `journal_mode = memory` and
    // reports it instead of failing, so `open` must check the result.
    let err = SqliteStore::open(":memory:").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.to_string().contains("WAL"), "{err}");
}

#[tokio::test]
async fn opening_an_up_to_date_database_does_not_take_the_write_lock() {
    let db = TempDb::new();
    drop(SqliteStore::open(&db.path).await.unwrap());
    // Another connection holds the write lock for the whole open.
    let writer = rusqlite::Connection::open(&db.path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    // A pending migration would need the lock and wait the 5 second busy timeout before
    // failing; reading `user_version` does not wait at all.
    let opened = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        SqliteStore::open(&db.path),
    )
    .await
    .expect("open waited for the write lock");
    let store = opened.unwrap();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        None
    );
    writer.execute_batch("COMMIT").unwrap();
}

#[tokio::test]
async fn a_write_that_waits_out_the_busy_timeout_fails_with_timeout() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    // Another connection holds the write lock past the 5 second busy timeout.
    let writer = rusqlite::Connection::open(&db.path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    let err = store.create_thread(&thread).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    assert!(std::error::Error::source(&err).is_some());
    writer.execute_batch("COMMIT").unwrap();
}

/// Many tasks race to write the same `seq`; exactly one wins.
async fn assert_one_checkpoint_wins(stores: &[SqliteStore]) {
    for _ in 0..10 {
        let run_id = RunId::generate();
        for seq in 0..3 {
            let tasks: Vec<_> = (0..8)
                .map(|i| {
                    let store = stores[i % stores.len()].clone();
                    let checkpoint = checkpoint(&run_id, seq);
                    tokio::spawn(async move {
                        store.put_checkpoint(&TenantId::local(), &checkpoint).await
                    })
                })
                .collect();
            let mut results = Vec::new();
            for task in tasks {
                results.push(task.await.unwrap());
            }
            let ok = results.iter().filter(|r| r.is_ok()).count();
            let conflicts = results
                .iter()
                .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
                .count();
            assert_eq!((ok, conflicts), (1, 7), "seq {seq}: {results:?}");
        }
        let latest = stores[0]
            .latest_checkpoint(&TenantId::local(), &run_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest.seq, 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_checkpoints_with_the_same_seq_let_exactly_one_win() {
    let store = SqliteStore::in_memory().unwrap();
    assert_one_checkpoint_wins(&[store]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_checkpoints_across_connections_let_exactly_one_win() {
    // Separate stores on one file have separate connections, so SQLite's own locking
    // (not the store's mutex) decides the race.
    let db = TempDb::new();
    let a = SqliteStore::open(&db.path).await.unwrap();
    let b = SqliteStore::open(&db.path).await.unwrap();
    assert_one_checkpoint_wins(&[a, b]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_keep_each_batch_together() {
    let db = TempDb::new();
    let a = SqliteStore::open(&db.path).await.unwrap();
    let b = SqliteStore::open(&db.path).await.unwrap();
    let thread = Thread::new(ResourceId::try_from("r1").unwrap());
    a.create_thread(&thread).await.unwrap();
    let batch = |tag: &str| -> Vec<Message> {
        (0..10)
            .map(|i| Message::user(format!("{tag}{i}")))
            .collect()
    };
    let (batch_a, batch_b) = (batch("a"), batch("b"));
    let local = TenantId::local();
    let (ra, rb) = tokio::join!(
        a.append_messages(&local, &thread.id, &batch_a),
        b.append_messages(&local, &thread.id, &batch_b)
    );
    ra.unwrap();
    rb.unwrap();
    let page = a
        .list_messages(&TenantId::local(), &thread.id, &PageRequest::first(100))
        .await
        .unwrap();
    let expected_ab: Vec<Message> = batch_a.iter().chain(&batch_b).cloned().collect();
    let expected_ba: Vec<Message> = batch_b.iter().chain(&batch_a).cloned().collect();
    assert!(
        page.items == expected_ab || page.items == expected_ba,
        "batches interleaved"
    );
}

#[tokio::test]
async fn thread_cursors_walk_ties_exactly_once() {
    let store = SqliteStore::in_memory().unwrap();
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
}

#[tokio::test]
async fn invalid_cursors_are_invalid_input() {
    let store = SqliteStore::in_memory().unwrap();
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
}

#[tokio::test]
async fn thread_fields_round_trip() {
    let store = SqliteStore::in_memory().unwrap();
    let mut thread = Thread::new(ResourceId::try_from("r1").unwrap());
    thread.title = Some("Título".into());
    thread
        .metadata
        .insert("k".into(), serde_json::json!({ "nested": [1, 2] }));
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread)
    );
}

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

/// The conformance checks for tenants and resources skip a store answering
/// `unsupported`; this proves `SqliteStore` writes in any tenant and keeps resources, so
/// the checks really run.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    use krusta_core::connector::Resource;
    use krusta_core::principal::Principal;

    let store = SqliteStore::in_memory().unwrap();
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

    let mut run = Run::for_agent(krusta_core::id::AgentId::try_from("agent").unwrap());
    run.tenant_id = acme.clone();
    store.put_run(&run).await.unwrap();
    assert_eq!(
        store.get_run(&acme, &run.id).await.unwrap(),
        Some(run.clone())
    );

    let mut queued = queued_run("ana");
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
        Some(resource)
    );
}

/// The conformance checks for queued runs skip a store answering `unsupported`; this
/// proves `SqliteStore` implements them, so the checks really run.
#[tokio::test]
async fn queued_run_methods_are_supported() {
    let store = SqliteStore::in_memory().unwrap();
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &RunId::generate())
            .await
            .unwrap(),
        None
    );
    let run = Run::for_agent(krusta_core::id::AgentId::try_from("agent").unwrap());
    store.put_run(&run).await.unwrap();
    let mut running = run.clone();
    running.transition(RunStatus::Running).unwrap();
    assert!(
        store
            .transition_run(&TenantId::local(), &run.id, RunStatus::Pending, &running)
            .await
            .unwrap()
    );
    assert_eq!(
        store.get_run(&TenantId::local(), &run.id).await.unwrap(),
        Some(running)
    );
    store
        .put_queued_run(&TenantId::local(), &run.id, &queued_run("ana"))
        .await
        .unwrap();
    store
        .delete_queued_run(&TenantId::local(), &run.id)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_transitions_across_connections_let_exactly_one_win() {
    // Separate stores on one file: SQLite's locking, not the store's mutex, decides.
    let db = TempDb::new();
    let stores = [
        SqliteStore::open(&db.path).await.unwrap(),
        SqliteStore::open(&db.path).await.unwrap(),
    ];
    for _ in 0..10 {
        let pending = Run::for_agent(krusta_core::id::AgentId::try_from("agent").unwrap());
        stores[0].put_run(&pending).await.unwrap();
        let tasks: Vec<_> = (0..8)
            .map(|i| {
                let store = stores[i % stores.len()].clone();
                let mut running = pending.clone();
                running.transition(RunStatus::Running).unwrap();
                tokio::spawn(async move {
                    store
                        .transition_run(
                            &TenantId::local(),
                            &running.id,
                            RunStatus::Pending,
                            &running,
                        )
                        .await
                })
            })
            .collect();
        let mut won = 0;
        for task in tasks {
            if task.await.unwrap().unwrap() {
                won += 1;
            }
        }
        assert_eq!(won, 1);
        let after = stores[1]
            .get_run(&TenantId::local(), &pending.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.status(), RunStatus::Running);
    }
}

#[tokio::test]
async fn queued_runs_survive_reopening_the_file() {
    let db = TempDb::new();
    let run_id = RunId::generate();
    let queued = queued_run("ana");
    {
        let store = SqliteStore::open(&db.path).await.unwrap();
        store
            .put_queued_run(&TenantId::local(), &run_id, &queued)
            .await
            .unwrap();
    }
    let store = SqliteStore::open(&db.path).await.unwrap();
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &run_id)
            .await
            .unwrap(),
        Some(queued)
    );
}

#[tokio::test]
async fn trace_store_conforms() {
    krusta_testkit::trace_store::run_all(|| SqliteStore::in_memory().unwrap()).await;
    let shared = SqliteStore::in_memory().unwrap();
    krusta_testkit::trace_store::run_all(|| shared.clone()).await;
}

#[tokio::test]
async fn file_trace_store_conforms() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::trace_store::run_all(|| store.clone()).await;
}

#[tokio::test]
async fn dataset_store_conforms() {
    krusta_testkit::dataset_store::run_all(|| SqliteStore::in_memory().unwrap()).await;
}

#[tokio::test]
async fn file_dataset_store_conforms() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::dataset_store::run_all(|| store.clone()).await;
}

#[tokio::test]
async fn experiment_store_conforms() {
    krusta_testkit::experiment_store::run_all(
        || SqliteStore::in_memory().unwrap(),
        tokio::time::sleep,
    )
    .await;
}

#[tokio::test]
async fn file_experiment_store_conforms() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::experiment_store::run_all(|| store.clone(), tokio::time::sleep).await;
}

#[tokio::test]
async fn score_store_conforms() {
    krusta_testkit::score_store::run_all(|| SqliteStore::in_memory().unwrap()).await;
    krusta_testkit::score_store::run_queues(
        || SqliteStore::in_memory().unwrap(),
        tokio::time::sleep,
    )
    .await;
    krusta_testkit::score_store::run_stats(|| SqliteStore::in_memory().unwrap()).await;
}

#[tokio::test]
async fn file_score_store_conforms() {
    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    krusta_testkit::score_store::run_all(|| store.clone()).await;
    krusta_testkit::score_store::run_queues(|| store.clone(), tokio::time::sleep).await;
    krusta_testkit::score_store::run_stats(|| store.clone()).await;
}

/// Two stores on one file (two connections) holding the same fence race to begin the same
/// `seq`, then to retry it, then to finish it. Each journal write reads, then writes, so
/// only `BEGIN IMMEDIATE` across connections keeps both from winning: each time exactly one
/// wins and the other gets `conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_journal_writes_across_connections_let_exactly_one_win() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::{AgentId, WorkerId};
    use krusta_core::journal::{StepKind, StepRecord, StepState};

    let db = TempDb::new();
    let a = SqliteStore::open(&db.path).await.unwrap();
    let b = SqliteStore::open(&db.path).await.unwrap();
    let local = TenantId::local();
    let one_winner = |results: [krusta_core::Result<()>; 2], what: &str| {
        let ok = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
            .count();
        assert_eq!((ok, conflicts), (1, 1), "{what}: {results:?}");
    };
    for _ in 0..5 {
        let mut run = Run::for_agent(AgentId::try_from("a").unwrap());
        run.transition(RunStatus::Running).unwrap();
        a.put_run(&run).await.unwrap();
        let ClaimOutcome::Claimed(claim) = a
            .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .unwrap()
        else {
            panic!("the first claim was not taken");
        };
        let fence = claim.fence();
        for seq in 0..3 {
            let record = StepRecord::started(
                local.clone(),
                run.id.clone(),
                seq,
                StepKind::ModelCall { model: "m".into() },
                Timestamp::now(),
            );
            let (ra, rb) = tokio::join!(
                a.begin_step(&local, &record, &fence),
                b.begin_step(&local, &record, &fence)
            );
            one_winner([ra, rb], "begin_step");
            let (ra, rb) = tokio::join!(
                a.retry_step(&local, &run.id, seq, 1, &fence),
                b.retry_step(&local, &run.id, seq, 1, &fence)
            );
            one_winner([ra, rb], "retry_step");
            let mut finished = record;
            finished.attempt = 2;
            finished.state = StepState::Cancelled;
            finished.finished_at = Some(Timestamp::now());
            let (ra, rb) = tokio::join!(
                a.finish_step(&local, &finished, &run, &fence),
                b.finish_step(&local, &finished, &run, &fence)
            );
            one_winner([ra, rb], "finish_step");
        }
    }
}

/// A write or an import into a dataset whose `updated_at` is later than the clock (a
/// clock that went back) is timed at that `updated_at`, at once: version times stay in
/// order and the write does not wait for the clock.
#[tokio::test]
async fn dataset_writes_never_go_back_in_time() {
    use krusta_core::connector::DatasetStore;
    use krusta_core::dataset::{ItemWrite, NewDataset, NewItem};
    use krusta_core::id::DatasetName;

    let db = TempDb::new();
    let store = SqliteStore::open(&db.path).await.unwrap();
    let tenant = TenantId::local();
    let ahead = Timestamp(Timestamp::now().0 + 60_000);
    let set_ahead = || {
        let conn = rusqlite::Connection::open(&db.path).unwrap();
        conn.execute(
            "UPDATE krusta_datasets SET record = json_set(record, '$.updated_at', ?1)",
            [ahead.0],
        )
        .unwrap();
    };
    let wait = std::time::Duration::from_secs(5);

    let imported = store
        .create_dataset(
            &tenant,
            &NewDataset::new(DatasetName::try_from("a").unwrap()),
        )
        .await
        .unwrap();
    set_ahead();
    tokio::time::timeout(
        wait,
        store.import_items(&tenant, &imported.id, &[NewItem::new(serde_json::json!(1))]),
    )
    .await
    .expect("the import waited for the clock")
    .unwrap();

    let written = store
        .create_dataset(
            &tenant,
            &NewDataset::new(DatasetName::try_from("b").unwrap()),
        )
        .await
        .unwrap();
    set_ahead();
    let write = ItemWrite::default().with_upsert(vec![NewItem::new(serde_json::json!(2))]);
    tokio::time::timeout(wait, store.write_items(&tenant, &written.id, &write))
        .await
        .expect("the write waited for the clock")
        .unwrap();

    for dataset in [&imported.id, &written.id] {
        let versions = store
            .list_versions(&tenant, dataset, &PageRequest::first(10))
            .await
            .unwrap();
        assert!(versions.items[0].created_at >= ahead, "{dataset}");
    }
}
