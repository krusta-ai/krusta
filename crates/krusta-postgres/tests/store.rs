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

/// Run claims are implemented: the first claim of a run is taken, not `unsupported`, so
/// the claim suite checks every rule instead of skipping.
#[tokio::test]
async fn run_claims_conform() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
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
    db.drop().await;
}

/// A run whose claim of 100 ms by a first worker has expired, on `store`.
async fn run_with_an_expired_claim(store: &PostgresStore) -> (Run, krusta_core::claim::RunClaim) {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;

    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let ttl = ClaimTtl::try_from(std::time::Duration::from_millis(100)).unwrap();
    let outcome = store
        .claim_run(&TenantId::local(), &run.id, &WorkerId::generate(), ttl)
        .await
        .unwrap();
    // The first claim of a run is taken.
    let claim = match outcome {
        ClaimOutcome::Claimed(claim) => Some(claim),
        _ => None,
    }
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    (run, claim)
}

/// A renewal of an expired claim that commits while a takeover waits is seen by the
/// takeover, which then answers `Held`: the renewing worker keeps the run, and no two
/// workers both believe they hold it.
#[tokio::test]
async fn a_takeover_sees_a_renewal_that_raced_it() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let (run, claim) = run_with_an_expired_claim(&store).await;

    // A renewal in flight: it holds the claim row's lock until it commits.
    let mut renewer = db.pool.get().await.unwrap();
    let renewal = renewer.transaction().await.unwrap();
    renewal
        .execute(
            "SELECT 1 FROM krusta_run_claims WHERE run_id = $1::TEXT FOR UPDATE",
            &[&run.id.as_str()],
        )
        .await
        .unwrap();
    let takeover = tokio::spawn({
        let store = store.clone();
        let id = run.id.clone();
        async move {
            store
                .claim_run(
                    &TenantId::local(),
                    &id,
                    &WorkerId::generate(),
                    ClaimTtl::DEFAULT,
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    renewal
        .execute(
            "UPDATE krusta_run_claims SET expires_at = \
             (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT + 60000 \
             WHERE run_id = $1::TEXT",
            &[&run.id.as_str()],
        )
        .await
        .unwrap();
    renewal.commit().await.unwrap();

    match takeover.await.unwrap().unwrap() {
        ClaimOutcome::Held(held) => assert_eq!(held.generation, claim.generation),
        other => panic!("the takeover ignored the renewal: {other:?}"),
    }
    db.drop().await;
}

/// A fenced transition racing a takeover never deadlocks with it: it waits for the
/// takeover and then fails with `conflict`, the answer for a lost claim.
#[tokio::test]
async fn a_fenced_transition_racing_a_takeover_is_a_conflict() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let (run, claim) = run_with_an_expired_claim(&store).await;

    // A takeover in flight, taking its locks in `claim_run`'s order: the run row, then
    // the claim row.
    let mut claimer = db.pool.get().await.unwrap();
    let takeover = claimer.transaction().await.unwrap();
    takeover
        .execute(
            "SELECT 1 FROM krusta_runs WHERE id = $1::TEXT FOR UPDATE",
            &[&run.id.as_str()],
        )
        .await
        .unwrap();
    let write = tokio::spawn({
        let store = store.clone();
        let mut next = run.clone();
        next.transition(RunStatus::Running).unwrap();
        let fence = claim.fence();
        async move {
            store
                .transition_fenced_run(
                    &TenantId::local(),
                    &next.id.clone(),
                    RunStatus::Pending,
                    &next,
                    &fence,
                )
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    takeover
        .execute(
            "SELECT 1 FROM krusta_run_claims WHERE run_id = $1::TEXT FOR UPDATE",
            &[&run.id.as_str()],
        )
        .await
        .expect("the takeover deadlocked with the fenced write");
    takeover
        .execute(
            "UPDATE krusta_run_claims SET generation = generation + 1 WHERE run_id = $1::TEXT",
            &[&run.id.as_str()],
        )
        .await
        .unwrap();
    takeover.commit().await.unwrap();

    let err = write.await.unwrap().unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    assert_eq!(
        store
            .get_run(&TenantId::local(), &run.id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Pending
    );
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
            .list_threads(
                &TenantId::local(),
                &krusta_core::connector::ThreadFilter::resource(resource.clone()),
                &page,
            )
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
        .list_threads(
            &TenantId::local(),
            &krusta_core::connector::ThreadFilter::resource(thread.resource_id.clone()),
            &page,
        )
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
    assert_eq!(schema_version(&db, "store").await, Some(6));
    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "store").await, Some(6));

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
    assert_eq!(schema_version(&db, "store").await, Some(6));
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

/// The conformance checks for tenants and resources skip a store answering
/// `unsupported`; this proves `PostgresStore` writes in any tenant and keeps resources,
/// so the checks of `store_conforms` really run.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    use krusta_core::connector::Resource;
    use krusta_core::principal::Principal;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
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

    let (mut run, _) = pending_and_running();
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
    db.drop().await;
}

/// Store tables at schema version 3 (before tenants), with no version recorded, holding
/// records of earlier releases as `PostgresStore` would have left them.
async fn store_before_tenants(db: &TestDb) {
    let client = db.pool.get().await.unwrap();
    for sql in [
        schema::STORE,
        schema::STORE_THREAD_OWNER,
        schema::STORE_QUEUED_RUNS,
    ] {
        client.batch_execute(sql).await.unwrap();
    }
    client
        .batch_execute(
            r#"
            INSERT INTO krusta_threads (id, resource_id, created_at, owner) VALUES
                ('t_acme', 'r', 1, '{"user_id": "ana", "tenant_id": "acme"}'),
                ('t_tenant', 'r', 2, '{"tenant_id": "globex"}'),
                ('t_user', 'r', 3, '{"user_id": "bia"}'),
                ('t_new', 'r', 4, '{"type": "user", "user_id": "caio"}'),
                ('t_none', 'r', 5, NULL);
            INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) VALUES
                ('run_acme', 0, '{}', 1), ('run_gone', 0, '{}', 1);
            INSERT INTO krusta_queued_runs (run_id, body) VALUES
                ('q_acme', '{"request": {"messages": []},
                             "context": {"user_id": "ana", "tenant_id": "acme"}}'),
                ('q_user', '{"request": {"messages": []}, "context": {"user_id": "bia"}}'),
                ('q_tenant', '{"request": {"messages": []}, "context": {"tenant_id": "globex"}}');
            "#,
        )
        .await
        .unwrap();
    let message = serde_json::to_value(Message::user("oi")).unwrap();
    client
        .execute(
            "INSERT INTO krusta_messages (thread_id, position, body) VALUES ('t_acme', 0, $1)",
            &[&message],
        )
        .await
        .unwrap();
    let run = |id: &str, owner: &str| {
        let mut body = serde_json::to_value(pending_and_running().0).unwrap();
        body["id"] = id.into();
        body.as_object_mut().unwrap().remove("tenant_id");
        body["owner"] = serde_json::from_str(owner).unwrap();
        body
    };
    let acme = run("run_acme", r#"{"user_id": "ana", "tenant_id": "acme"}"#);
    let user = run("run_user", r#"{"user_id": "bia"}"#);
    let only_tenant = run("run_tenant", r#"{"tenant_id": "globex"}"#);
    client
        .execute(
            "INSERT INTO krusta_runs (id, body) \
             VALUES ('run_acme', $1), ('run_user', $2), ('run_tenant', $3)",
            &[&acme, &user, &only_tenant],
        )
        .await
        .unwrap();
}

/// The tenant migration moves every record of an earlier release to the tenant its owner
/// or context names, or `default`, and rewrites earlier owners and contexts so they read
/// back.
#[tokio::test]
async fn the_tenant_migration_moves_records_to_their_owners_tenant() {
    use krusta_core::principal::Principal;

    let Some(db) = TestDb::new().await else {
        return;
    };
    store_before_tenants(&db).await;
    let store = store(&db).await;
    let tenant = |id: &str| TenantId::try_from(id).unwrap();
    let user = |id: &str| Principal::User {
        user_id: id.try_into().unwrap(),
    };
    let thread = |id: &str| ThreadId::try_from(id).unwrap();
    let run_id = |id: &str| RunId::try_from(id).unwrap();
    let local = TenantId::local();

    let read = store
        .get_thread(&tenant("acme"), &thread("t_acme"))
        .await
        .unwrap();
    let read = read.expect("moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    assert_eq!(
        store.get_thread(&local, &thread("t_acme")).await.unwrap(),
        None
    );
    let messages = store
        .list_messages(&tenant("acme"), &thread("t_acme"), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(messages.items.len(), 1);
    let read = store
        .get_thread(&tenant("globex"), &thread("t_tenant"))
        .await
        .unwrap();
    assert_eq!(read.expect("moved to globex").owner, None);
    for (id, owner) in [
        ("t_user", Some(user("bia"))),
        ("t_new", Some(user("caio"))),
        ("t_none", None),
    ] {
        let read = store.get_thread(&local, &thread(id)).await.unwrap();
        assert_eq!(read.expect(id).owner, owner, "{id}");
    }

    let read = store
        .get_run(&tenant("acme"), &run_id("run_acme"))
        .await
        .unwrap();
    let read = read.expect("run moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    assert_eq!(
        store.get_run(&local, &run_id("run_acme")).await.unwrap(),
        None
    );
    let read = store.get_run(&local, &run_id("run_user")).await.unwrap();
    assert_eq!(read.expect("run_user").owner, Some(user("bia")));
    let read = store
        .get_run(&tenant("globex"), &run_id("run_tenant"))
        .await
        .unwrap();
    let read = read.expect("run moved to globex");
    assert_eq!((read.tenant_id, read.owner), (tenant("globex"), None));
    for (tenant, run, seq) in [
        (tenant("acme"), "run_acme", Some(0)),
        (local.clone(), "run_acme", None),
        (local.clone(), "run_gone", Some(0)),
    ] {
        let checkpoint = store
            .latest_checkpoint(&tenant, &run_id(run))
            .await
            .unwrap();
        assert_eq!(checkpoint.map(|c| c.seq), seq, "{run} in {tenant}");
    }

    db.drop().await;
}

/// Store tables at version 5 (before owner keys) get each thread's owner key on
/// migrate, so `list_threads` finds every owner's threads: none for an owner it cannot
/// read, which no listing returns.
#[tokio::test]
async fn the_owner_key_migration_lists_threads_per_owner() {
    use krusta_core::connector::ThreadFilter;
    use krusta_core::principal::Principal;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let client = db.pool.get().await.unwrap();
    for sql in [
        schema::STORE,
        schema::STORE_THREAD_OWNER,
        schema::STORE_QUEUED_RUNS,
        schema::STORE_TENANT,
        schema::STORE_RUN_CLAIMS,
    ] {
        client.batch_execute(sql).await.unwrap();
    }
    client
        .batch_execute(
            r#"
            CREATE TABLE krusta_schema_versions (
                component TEXT PRIMARY KEY,
                version   BIGINT NOT NULL CHECK (version >= 0)
            );
            INSERT INTO krusta_schema_versions VALUES ('store', 5);
            INSERT INTO krusta_threads (tenant_id, id, resource_id, created_at, owner) VALUES
                ('default', 't_ana', 'r', 1, '{"type": "user", "user_id": "ana"}'),
                ('default', 't_bot', 'r', 2,
                 '{"type": "service_account", "service_account_id": "bot"}'),
                ('default', 't_none', 'r', 3, NULL),
                ('default', 't_null', 'r', 4, 'null'),
                ('default', 't_unknown', 'r', 5, '{"type": "something_new"}'),
                ('default', 't_text', 'r', 6, '"ana"');
            "#,
        )
        .await
        .unwrap();
    drop(client);

    let store = store(&db).await;
    assert_eq!(schema_version(&db, "store").await, Some(6));
    let client = db.pool.get().await.unwrap();
    let keys: Vec<(String, Option<String>)> = client
        .query("SELECT id, owner_key FROM krusta_threads ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let expected: Vec<(String, Option<String>)> = [
        ("t_ana", Some("user:ana")),
        ("t_bot", Some("service_account:bot")),
        ("t_none", Some("")),
        ("t_null", Some("")),
        ("t_text", None),
        ("t_unknown", None),
    ]
    .iter()
    .map(|(id, key)| ((*id).to_owned(), key.map(str::to_owned)))
    .collect();
    assert_eq!(keys, expected);
    drop(client);

    let listed = |filter: ThreadFilter| {
        let store = &store;
        async move {
            store
                .list_threads(&TenantId::local(), &filter, &PageRequest::first(10))
                .await
                .unwrap()
                .items
                .into_iter()
                .map(|thread| thread.id.to_string())
                .collect::<Vec<_>>()
        }
    };
    let filter = ThreadFilter::resource(ResourceId::try_from("r").unwrap());
    let ana = Principal::User {
        user_id: "ana".try_into().unwrap(),
    };
    assert_eq!(listed(filter.clone().owned_by(ana.key())).await, ["t_ana"]);
    assert_eq!(listed(filter).await, ["t_null", "t_none"]);
    db.drop().await;
}

/// The tenant migration moves a queued run of an earlier release to the tenant its
/// context names, and gives it a `caller` that reads back.
#[tokio::test]
async fn the_tenant_migration_moves_queued_runs_to_their_contexts_tenant() {
    use krusta_core::principal::Principal;

    let Some(db) = TestDb::new().await else {
        return;
    };
    store_before_tenants(&db).await;
    let store = store(&db).await;
    let user = |id: &str| Principal::User {
        user_id: id.try_into().unwrap(),
    };
    let tenant = |id: &str| TenantId::try_from(id).unwrap();
    let run_id = |id: &str| RunId::try_from(id).unwrap();
    let local = TenantId::local();
    let queued = store
        .get_queued_run(&tenant("acme"), &run_id("q_acme"))
        .await
        .unwrap();
    let queued = queued.expect("queued run moved to acme");
    assert_eq!(queued.context.caller.scope.tenant_id, tenant("acme"));
    assert_eq!(queued.context.caller.principal, Some(user("ana")));
    let queued = store
        .get_queued_run(&local, &run_id("q_user"))
        .await
        .unwrap();
    assert_eq!(
        queued.expect("q_user").context.caller.principal,
        Some(user("bia"))
    );
    let queued = store
        .get_queued_run(&tenant("globex"), &run_id("q_tenant"))
        .await
        .unwrap();
    assert_eq!(queued.expect("q_tenant").context.caller.principal, None);
    db.drop().await;
}

/// An earlier owner whose tenant `TenantId` rejects fails the migration, which rolls
/// back: the store stays before tenants, nothing moved out of reach.
#[tokio::test]
async fn an_earlier_tenant_that_is_not_valid_fails_the_migration() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    store_before_tenants(&db).await;
    db.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE krusta_threads SET owner = '{\"user_id\": \"bia\", \"tenant_id\": \"a@b.com\"}' \
             WHERE id = 't_user'",
            &[],
        )
        .await
        .unwrap();
    let err = PostgresStore::from_pool(db.pool.clone())
        .migrate()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("a@b.com"), "{}", err.message());
    assert!(std::error::Error::source(&err).is_some());
    let tenant_columns: i64 = db
        .pool
        .get()
        .await
        .unwrap()
        .query_one(
            "SELECT COUNT(*) FROM information_schema.columns \
             WHERE table_schema = $1 AND table_name = 'krusta_threads' \
               AND column_name = 'tenant_id'",
            &[&db.schema],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(tenant_columns, 0, "the migration rolled back");
    db.drop().await;
}

/// A foreign key from an application table into the store stops the tenant migration,
/// which rolls back, so no application row is deleted.
#[tokio::test]
async fn a_foreign_key_into_store_tables_stops_the_tenant_migration() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    store_before_tenants(&db).await;
    let client = db.pool.get().await.unwrap();
    client
        .batch_execute(
            "CREATE TABLE app_notes (thread_id TEXT REFERENCES krusta_threads (id) \
             ON DELETE CASCADE); INSERT INTO app_notes VALUES ('t_user');",
        )
        .await
        .unwrap();
    let err = PostgresStore::from_pool(db.pool.clone())
        .migrate()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    let notes: i64 = client
        .query_one("SELECT COUNT(*) FROM app_notes", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(notes, 1);
    drop(client);
    db.drop().await;
}
