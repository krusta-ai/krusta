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

/// A transactional write that Postgres cancels on `statement_timeout` fails with
/// `timeout`, not `backend` (AGENTS.md rule 31): `claim_run` and the journal's
/// `begin_step` both wait on a run row that another transaction has locked.
#[tokio::test]
async fn a_transactional_write_cancelled_by_the_statement_timeout_fails_with_timeout() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord};
    use krusta_postgres::tokio_postgres::Config;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
    run.transition(RunStatus::Running).unwrap();
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };

    // A second store whose statements time out after 200 ms.
    let mut config: Config = std::env::var(common::ENV).unwrap().parse().unwrap();
    config.options(format!(
        "-c search_path={},public -c statement_timeout=200",
        db.schema
    ));
    let bounded = PostgresStore::from_pool(common::pool(config, 1));

    // Holding the run row's lock makes every write to the run wait until it is cancelled.
    let mut client = db.pool.get().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "SELECT 1 FROM krusta_runs WHERE id = $1::TEXT FOR UPDATE",
        &[&run.id.as_str()],
    )
    .await
    .unwrap();

    let err = bounded
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "claim_run: {err}");
    let record = StepRecord::started(
        local.clone(),
        run.id.clone(),
        0,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    );
    let err = bounded
        .begin_step(&local, &record, &claim.fence())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "begin_step: {err}");

    tx.rollback().await.unwrap();
    drop(client);
    db.drop().await;
}

/// A transactional write that waits too long for a free pool connection fails with
/// `timeout`, not `backend`.
#[tokio::test]
async fn a_transactional_write_that_waits_too_long_for_a_connection_fails_with_timeout() {
    use krusta_core::claim::ClaimTtl;
    use krusta_core::id::WorkerId;
    use krusta_postgres::deadpool_postgres::{Manager, Pool, Runtime};
    use krusta_postgres::tokio_postgres::{Config, NoTls};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();

    // A pool of one connection that waits at most 200 ms for it.
    let mut config: Config = std::env::var(common::ENV).unwrap().parse().unwrap();
    config.options(format!("-c search_path={},public", db.schema));
    let pool = Pool::builder(Manager::new(config, NoTls))
        .max_size(1)
        .runtime(Runtime::Tokio1)
        .wait_timeout(Some(std::time::Duration::from_millis(200)))
        .build()
        .unwrap();
    let bounded = PostgresStore::from_pool(pool.clone());
    let held = pool.get().await.unwrap();

    let err = bounded
        .claim_run(
            &TenantId::local(),
            &run.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");

    drop(held);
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

/// The store keeps a run journal, so the journal checks of `store::run_all` run on it
/// instead of being skipped.
#[tokio::test]
async fn store_keeps_a_journal() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    krusta_testkit::store::journal::keeps_a_journal(store(&db).await).await;
    db.drop().await;
}

/// A stored step that no longer decodes is corrupt stored data: `backend` from `get_step`
/// and `list_steps`. A write that only needs to know the step is no longer `started`
/// still answers `conflict`.
#[tokio::test]
async fn corrupt_stored_steps_are_backend_errors() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord, StepState};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let run = Run::for_agent(AgentId::try_from("a").unwrap());
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };
    let fence = claim.fence();
    let record = StepRecord::started(
        local.clone(),
        run.id.clone(),
        0,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    );
    store.begin_step(&local, &record, &fence).await.unwrap();
    let client = db.pool.get().await.unwrap();
    for corruption in [
        "UPDATE krusta_steps SET kind = '{\"type\": \"model_call\"}'",
        "UPDATE krusta_steps SET kind = '{\"type\": \"model_call\", \"model\": \"m\"}', \
         state = '{\"type\": \"completed\"}'",
    ] {
        client.batch_execute(corruption).await.unwrap();
        let read = store.get_step(&local, &run.id, 0).await.map(|_| ());
        let listed = store
            .list_steps(&local, &run.id, None, &PageRequest::default())
            .await
            .map(|_| ());
        for result in [read, listed] {
            let err = result.unwrap_err();
            assert_eq!(err.code(), ErrorCode::Backend, "{corruption}: {err}");
            assert!(std::error::Error::source(&err).is_some(), "{corruption}");
        }
    }
    drop(client);
    let mut finished = record;
    finished.state = StepState::Cancelled;
    finished.finished_at = Some(Timestamp::now());
    let retried = store.retry_step(&local, &run.id, 0, 1, &fence).await;
    let finished = store.finish_step(&local, &finished, &run, &fence).await;
    for result in [retried, finished] {
        assert_eq!(result.unwrap_err().code(), ErrorCode::Conflict);
    }
    db.drop().await;
}

/// A record at the last attempt (`u32::MAX`) is not retried: `conflict` saying it has no
/// attempts left, like every backend, and the record stays as it was. A missing record at
/// that attempt is `not_found`. A `seq` that is not the next one names the expected one.
#[tokio::test]
async fn journal_errors_match_the_other_backends() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let run = Run::for_agent(AgentId::try_from("a").unwrap());
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };
    let fence = claim.fence();
    let record = |seq| {
        StepRecord::started(
            local.clone(),
            run.id.clone(),
            seq,
            StepKind::ModelCall { model: "m".into() },
            Timestamp::now(),
        )
    };
    store.begin_step(&local, &record(0), &fence).await.unwrap();
    let err = store
        .begin_step(&local, &record(3), &fence)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    assert_eq!(
        err.message(),
        format!("step seq 3 for run `{}`, expected 1", run.id)
    );
    let client = db.pool.get().await.unwrap();
    client
        .batch_execute("UPDATE krusta_steps SET attempt = 4294967295")
        .await
        .unwrap();
    drop(client);
    let before = store.get_step(&local, &run.id, 0).await.unwrap();
    let err = store
        .retry_step(&local, &run.id, 0, u32::MAX, &fence)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    assert_eq!(
        err.message(),
        format!("step 0 of run `{}` has no attempts left", run.id)
    );
    assert_eq!(store.get_step(&local, &run.id, 0).await.unwrap(), before);
    let err = store
        .retry_step(&local, &run.id, 1, u32::MAX, &fence)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound, "{err}");
    // A finished record at that attempt is no longer started, like on every backend.
    let mut finished = store.get_step(&local, &run.id, 0).await.unwrap().unwrap();
    finished.state = krusta_core::journal::StepState::Cancelled;
    finished.finished_at = Some(Timestamp::now());
    store
        .finish_step(&local, &finished, &run, &fence)
        .await
        .unwrap();
    let err = store
        .retry_step(&local, &run.id, 0, u32::MAX, &fence)
        .await
        .unwrap_err();
    assert_eq!(
        err.message(),
        format!(
            "step 0 of run `{}` is no longer started at attempt 4294967295",
            run.id
        )
    );
    db.drop().await;
}

/// A worker whose claim expired begins a step while another worker takes the run over:
/// the two lock the run row and the claim row in the same order, so neither deadlocks
/// (which Postgres would report as an error). The step is written before the takeover
/// or refused with `conflict` after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_racing_a_takeover_never_deadlocks() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let client = db.pool.get().await.unwrap();
    for _ in 0..30 {
        let mut run = Run::for_agent(AgentId::try_from("a").unwrap());
        run.transition(RunStatus::Running).unwrap();
        store.put_run(&run).await.unwrap();
        let ClaimOutcome::Claimed(claim) = store
            .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .unwrap()
        else {
            panic!("the first claim was not taken");
        };
        client
            .execute(
                "UPDATE krusta_run_claims SET expires_at = 0 WHERE run_id = $1",
                &[&run.id.as_str()],
            )
            .await
            .unwrap();
        let record = StepRecord::started(
            local.clone(),
            run.id.clone(),
            0,
            StepKind::ModelCall { model: "m".into() },
            Timestamp::now(),
        );
        let (fence, other_worker) = (claim.fence(), WorkerId::generate());
        let (began, taken) = tokio::join!(
            store.begin_step(&local, &record, &fence),
            store.claim_run(&local, &run.id, &other_worker, ClaimTtl::DEFAULT)
        );
        assert!(
            matches!(taken, Ok(ClaimOutcome::Claimed(_))),
            "takeover: {taken:?}"
        );
        assert!(
            began
                .as_ref()
                .map_or_else(|err| err.code() == ErrorCode::Conflict, |()| true),
            "begin_step: {began:?}"
        );
    }
    drop(client);
    db.drop().await;
}

/// A worker whose claim expired finishes, or retries, a step while another worker takes the
/// run over. `finish_step` locks the run row before the claim row, the order of
/// `claim_run`, and `retry_step` never waits on the run row, so neither deadlocks (which
/// Postgres would report as an error). The write lands before the takeover or is refused
/// with `conflict` after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finish_or_retry_racing_a_takeover_never_deadlocks() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord, StepState};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let client = db.pool.get().await.unwrap();
    for round in 0..30 {
        let mut run = Run::for_agent(AgentId::try_from("a").unwrap());
        run.transition(RunStatus::Running).unwrap();
        store.put_run(&run).await.unwrap();
        let ClaimOutcome::Claimed(claim) = store
            .claim_run(&local, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .unwrap()
        else {
            panic!("the first claim was not taken");
        };
        let fence = claim.fence();
        let record = StepRecord::started(
            local.clone(),
            run.id.clone(),
            0,
            StepKind::ModelCall { model: "m".into() },
            Timestamp::now(),
        );
        store.begin_step(&local, &record, &fence).await.unwrap();
        client
            .execute(
                "UPDATE krusta_run_claims SET expires_at = 0 WHERE run_id = $1",
                &[&run.id.as_str()],
            )
            .await
            .unwrap();
        let mut finished = record;
        finished.state = StepState::Cancelled;
        finished.finished_at = Some(Timestamp::now());
        let other_worker = WorkerId::generate();
        let (written, taken) = tokio::join!(
            async {
                if round % 2 == 0 {
                    store.finish_step(&local, &finished, &run, &fence).await
                } else {
                    store.retry_step(&local, &run.id, 0, 1, &fence).await
                }
            },
            store.claim_run(&local, &run.id, &other_worker, ClaimTtl::DEFAULT)
        );
        assert!(
            matches!(taken, Ok(ClaimOutcome::Claimed(_))),
            "takeover: {taken:?}"
        );
        assert!(
            written
                .as_ref()
                .map_or_else(|err| err.code() == ErrorCode::Conflict, |()| true),
            "round {round}: {written:?}"
        );
    }
    drop(client);
    db.drop().await;
}

/// Two workers holding the same fence (a duplicated message, say) race to begin the same
/// `seq`, then to retry it, then to finish it: each time exactly one wins and the other
/// gets `conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_journal_writes_of_one_step_let_exactly_one_win() {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    use krusta_core::journal::{StepKind, StepRecord, StepState};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let local = TenantId::local();
    let one_winner = |results: [krusta_core::Result<()>; 2], what: &str| {
        let ok = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
            .count();
        assert_eq!((ok, conflicts), (1, 1), "{what}: {results:?}");
    };
    for _ in 0..10 {
        let mut run = Run::for_agent(AgentId::try_from("a").unwrap());
        run.transition(RunStatus::Running).unwrap();
        store.put_run(&run).await.unwrap();
        let ClaimOutcome::Claimed(claim) = store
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
            let (a, b) = tokio::join!(
                store.begin_step(&local, &record, &fence),
                store.begin_step(&local, &record, &fence)
            );
            one_winner([a, b], "begin_step");
            let (a, b) = tokio::join!(
                store.retry_step(&local, &run.id, seq, 1, &fence),
                store.retry_step(&local, &run.id, seq, 1, &fence)
            );
            one_winner([a, b], "retry_step");
            let mut finished = record;
            finished.attempt = 2;
            finished.state = StepState::Cancelled;
            finished.finished_at = Some(Timestamp::now());
            let (a, b) = tokio::join!(
                store.finish_step(&local, &finished, &run, &fence),
                store.finish_step(&local, &finished, &run, &fence)
            );
            one_winner([a, b], "finish_step");
        }
    }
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
                journal_seq: None,
                state_version: 0,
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
    assert_eq!(schema_version(&db, "store").await, Some(7));
    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "store").await, Some(7));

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
    assert_eq!(schema_version(&db, "store").await, Some(7));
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

#[tokio::test]
async fn trace_store_conforms() {
    use krusta_core::connector::TraceStore;
    use krusta_core::observe::{AggregateQuery, Measure, TimeRange};
    use krusta_core::trace::UnixNanos;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::trace_store::run_all(|| store.clone()).await;
    // The suite skips its aggregation checks for a store that answers `unsupported`;
    // this one must not.
    let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(1))).unwrap();
    let query = AggregateQuery::new(time, vec![Measure::Count]).unwrap();
    let tenant = TenantId::try_from("aggregates").unwrap();
    let result = store.aggregate(&tenant, &query).await.unwrap();
    assert_eq!(result.rows, Vec::new());
    db.drop().await;
}

/// Concurrent writers of one trace are serialized: every span is kept, with its own
/// `seq`, and the summary counts them all.
#[tokio::test]
async fn concurrent_writes_to_one_trace_keep_every_span() {
    use krusta_core::connector::TraceStore;
    use krusta_core::observe::TraceFilter;
    use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let trace = TraceId::from_u128(7);
    let span = |id: u64| SpanRecord {
        trace_id: trace.clone(),
        span_id: SpanId::from_u64(id),
        parent_span_id: (id > 1).then(|| SpanId::from_u64(1)),
        name: format!("span {id}"),
        kind: SpanKind::Custom,
        start_time_unix_nano: UnixNanos(1_000 + id),
        end_time_unix_nano: UnixNanos(2_000 + id),
        status: SpanStatus::Unset,
        attributes: serde_json::Map::new(),
    };
    let writers: Vec<_> = (1..=16)
        .map(|id| {
            let store = store.clone();
            let tenant = tenant.clone();
            let span = span(id);
            tokio::spawn(async move { store.write_spans(&tenant, &[span]).await })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
    let detail = store.get_trace(&tenant, &trace).await.unwrap().unwrap();
    assert_eq!(detail.spans.len(), 16);
    let page = store
        .query_traces(&tenant, &TraceFilter::default(), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].span_count, 16);
    let client = db.pool.get().await.unwrap();
    let row = client
        .query_one(
            "SELECT COUNT(DISTINCT seq), MIN(seq), MAX(seq) FROM krusta_spans",
            &[],
        )
        .await
        .unwrap();
    let (distinct, min, max): (i64, i64, i64) = (row.get(0), row.get(1), row.get(2));
    assert_eq!((distinct, min, max), (16, 0, 15));
    db.drop().await;
}

fn trace_span(trace: u128, id: u64, start: u64) -> krusta_core::trace::SpanRecord {
    use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos};
    SpanRecord {
        trace_id: TraceId::from_u128(trace),
        span_id: SpanId::from_u64(id),
        parent_span_id: None,
        name: format!("span {id}"),
        kind: SpanKind::Custom,
        start_time_unix_nano: UnixNanos(start),
        end_time_unix_nano: UnixNanos(start + 1),
        status: SpanStatus::Unset,
        attributes: serde_json::Map::new(),
    }
}

/// Writes of thousands of traces at once take row locks, not entries of the shared lock
/// table (`max_locks_per_transaction`), so several run side by side.
#[tokio::test]
async fn concurrent_writes_of_many_traces_succeed() {
    use krusta_core::connector::TraceStore;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let writers: Vec<_> = (0..3u128)
        .map(|w| {
            let store = store.clone();
            tokio::spawn(async move {
                let spans: Vec<_> = (0..2_000u128)
                    .map(|t| trace_span(w * 10_000 + t + 1, 1, 1_000))
                    .collect();
                store.write_spans(&TenantId::local(), &spans).await
            })
        })
        .collect();
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
    let client = db.pool.get().await.unwrap();
    let row = client
        .query_one("SELECT COUNT(*) FROM krusta_traces", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 6_000);
    db.drop().await;
}

/// `prune` skips a trace whose row a writer holds, instead of deleting under it.
#[tokio::test]
async fn prune_skips_a_trace_being_written() {
    use krusta_core::connector::TraceStore;
    use krusta_core::trace::UnixNanos;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    store
        .write_spans(&tenant, &[trace_span(1, 1, 10), trace_span(2, 1, 20)])
        .await
        .unwrap();
    // Holds trace 1's row as a writer does.
    let mut client = db.pool.get().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.execute(
        "SELECT 1 FROM krusta_traces WHERE trace_id = $1 FOR UPDATE",
        &[&krusta_core::trace::TraceId::from_u128(1).as_str()],
    )
    .await
    .unwrap();
    assert_eq!(store.prune(UnixNanos(u64::MAX), 10).await.unwrap(), 1);
    tx.commit().await.unwrap();
    drop(client);
    assert!(
        store
            .get_trace(&tenant, &krusta_core::trace::TraceId::from_u128(1))
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(store.prune(UnixNanos(u64::MAX), 10).await.unwrap(), 1);
    db.drop().await;
}

/// Postgres stores no NUL character: such a span is `unsupported`, and a filter value
/// holding one matches nothing instead of failing.
#[tokio::test]
async fn nul_characters_are_unsupported_in_spans_and_match_nothing() {
    use krusta_core::connector::TraceStore;
    use krusta_core::observe::{
        AttributeFilter, AttributeKey, FilterOp, FilterText, ScalarValue, SpanFilter,
    };

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let mut span = trace_span(1, 1, 10);
    span.attributes
        .insert("note".to_owned(), serde_json::json!(["a\0b"]));
    let err = store.write_spans(&tenant, &[span]).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    store
        .write_spans(&tenant, &[trace_span(1, 1, 10)])
        .await
        .unwrap();
    let nul = FilterText::try_from("span\0").unwrap();
    let filters = [
        SpanFilter {
            name: Some(nul.clone()),
            ..SpanFilter::default()
        },
        SpanFilter {
            attributes: vec![AttributeFilter {
                key: AttributeKey::try_from("note").unwrap(),
                op: FilterOp::Contains { text: nul.clone() },
            }]
            .try_into()
            .unwrap(),
            ..SpanFilter::default()
        },
        SpanFilter {
            attributes: vec![AttributeFilter {
                key: AttributeKey::try_from("note").unwrap(),
                op: FilterOp::Eq {
                    value: ScalarValue::String(nul),
                },
            }]
            .try_into()
            .unwrap(),
            ..SpanFilter::default()
        },
    ];
    for filter in filters {
        let page = store
            .query_spans(&tenant, &filter, &PageRequest::first(10))
            .await
            .unwrap();
        assert!(page.items.is_empty(), "{filter:?}");
    }
    db.drop().await;
}

#[tokio::test]
async fn migrate_records_the_trace_version() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let _store = store(&db).await;
    let client = db.pool.get().await.unwrap();
    let row = client
        .query_one(
            "SELECT version FROM krusta_schema_versions WHERE component = 'trace'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i64>(0), 1);
    db.drop().await;
}

#[tokio::test]
async fn dataset_store_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::dataset_store::run_all(|| store.clone()).await;
    db.drop().await;
}

#[tokio::test]
async fn experiment_store_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::experiment_store::run_all(|| store.clone(), tokio::time::sleep).await;
    assert_eq!(schema_version(&db, "experiment").await, Some(1));
    db.drop().await;
}

#[tokio::test]
async fn score_store_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::score_store::run_all(|| store.clone()).await;
    krusta_testkit::score_store::run_queues(|| store.clone(), tokio::time::sleep).await;
    krusta_testkit::score_store::run_stats(|| store.clone()).await;
    assert_eq!(schema_version(&db, "score").await, Some(2));
    db.drop().await;
}

/// A database at score version 1 (scores, no queues) migrates to version 2: its scores
/// stay and queues work.
#[tokio::test]
async fn migrate_adds_queues_to_score_version_1() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{
        AnnotationQueue, CreateQueueRequest, EntryTarget, RubricField, RubricKind, ScoreRecord,
        ScoreSource, ScoreTarget,
    };
    use krusta_core::id::{AnnotationQueueId, ScorerName};
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let graded = Score::new(
        ScorerName::try_from("ok").unwrap(),
        ScoreValue::ONE,
        ScoreDirection::HigherIsBetter,
        ScorerKind::Human,
    );
    let target = ScoreTarget::Run {
        run_id: RunId::try_from("run_1").unwrap(),
    };
    let record = ScoreRecord::new(
        tenant.clone(),
        target,
        ScoreSource::Feedback,
        graded,
        None,
        Timestamp(1),
    )
    .unwrap();
    store
        .put_scores(&tenant, std::slice::from_ref(&record))
        .await
        .unwrap();
    // Back to score version 1: what migration 2 adds is gone.
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(
            "DROP TABLE krusta_annotation_queues, krusta_queue_entries; \
             DROP INDEX krusta_scores_review; \
             UPDATE krusta_schema_versions SET version = 1 WHERE component = 'score';",
        )
        .await
        .unwrap();

    store.migrate().await.unwrap();
    assert_eq!(schema_version(&db, "score").await, Some(2));
    assert_eq!(
        store.get_score(&tenant, &record.id).await.unwrap(),
        Some(record)
    );
    let field = RubricField::new(ScorerName::try_from("ok").unwrap(), RubricKind::Boolean);
    let queue = AnnotationQueue::new(
        tenant.clone(),
        AnnotationQueueId::generate(),
        CreateQueueRequest::new("review", vec![field]),
        Timestamp(2),
    );
    store.put_queue(&queue).await.unwrap();
    let trace = krusta_core::trace::TraceId::from_u128(1);
    store
        .add_to_queue(&tenant, &queue.id, &[EntryTarget::new(trace, None)])
        .await
        .unwrap();
    db.drop().await;
}

/// A store with one queue and one entry whose status (`skipped`) a newer version wrote.
async fn skipped_entry(
    db: &TestDb,
) -> (
    PostgresStore,
    TenantId,
    krusta_core::id::AnnotationQueueId,
    krusta_core::trace::TraceId,
) {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{
        AnnotationQueue, CreateQueueRequest, EntryTarget, RubricField, RubricKind,
    };
    use krusta_core::id::{AnnotationQueueId, ScorerName};

    let store = store(db).await;
    let tenant = TenantId::local();
    let field = RubricField::new(ScorerName::try_from("ok").unwrap(), RubricKind::Boolean);
    let queue = AnnotationQueue::new(
        tenant.clone(),
        AnnotationQueueId::generate(),
        CreateQueueRequest::new("review", vec![field]),
        Timestamp(1),
    );
    store.put_queue(&queue).await.unwrap();
    let trace = krusta_core::trace::TraceId::from_u128(1);
    store
        .add_to_queue(&tenant, &queue.id, &[EntryTarget::new(trace.clone(), None)])
        .await
        .unwrap();
    db.pool
        .get()
        .await
        .unwrap()
        .execute(
            "UPDATE krusta_queue_entries SET status = 'skipped', \
             record = jsonb_set(record::jsonb, '{status}', '\"skipped\"')::json",
            &[],
        )
        .await
        .unwrap();
    (store, tenant, queue.id, trace)
}

/// An entry whose status a newer version wrote cannot be reviewed, and the refused review
/// deletes and writes nothing.
#[tokio::test]
async fn entries_of_an_unknown_status_are_not_reviewed() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{ScoreRecord, ScoreSource, ScoreTarget};
    use krusta_core::id::ScorerName;
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let (store, tenant, queue, trace) = skipped_entry(&db).await;
    let graded = Score::new(
        ScorerName::try_from("ok").unwrap(),
        ScoreValue::ONE,
        ScoreDirection::HigherIsBetter,
        ScorerKind::Human,
    );
    let target = ScoreTarget::Trace {
        trace_id: trace.clone(),
        span_id: None,
        run_id: None,
    };
    let source = ScoreSource::Annotation {
        queue_id: queue.clone(),
    };
    let record =
        ScoreRecord::new(tenant.clone(), target, source, graded, None, Timestamp(2)).unwrap();
    let err = store
        .submit_review(&tenant, &queue, &trace, None, std::slice::from_ref(&record))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    assert_eq!(store.get_score(&tenant, &record.id).await.unwrap(), None);
    db.drop().await;
}

/// Assigning an entry whose status a newer version wrote works and keeps that status.
#[tokio::test]
async fn assigning_keeps_an_unknown_status() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::ReviewStatus;
    use krusta_core::principal::PrincipalKey;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let (store, tenant, queue, trace) = skipped_entry(&db).await;
    let client = db.pool.get().await.unwrap();
    let stored = || async {
        let row = client
            .query_one(
                "SELECT status, record::jsonb ->> 'status', record::jsonb ->> 'assigned_to' \
                 FROM krusta_queue_entries WHERE trace_id = $1",
                &[&trace.as_str()],
            )
            .await
            .unwrap();
        let status: String = row.get(0);
        let in_record: String = row.get(1);
        let assigned: Option<String> = row.get(2);
        (status, in_record, assigned)
    };
    let skipped = |assigned: Option<&str>| {
        (
            "skipped".to_owned(),
            "skipped".to_owned(),
            assigned.map(str::to_owned),
        )
    };
    let reviewer = PrincipalKey::try_from("user:ana").unwrap();
    store
        .assign(&tenant, &queue, &trace, Some(&reviewer))
        .await
        .unwrap();
    assert_eq!(stored().await, skipped(Some("user:ana")));
    let listed = store
        .list_queue_entries(&tenant, &queue, None, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(listed.items[0].status, ReviewStatus::Unknown);
    assert_eq!(listed.items[0].assigned_to, Some(reviewer));
    store.assign(&tenant, &queue, &trace, None).await.unwrap();
    assert_eq!(stored().await, skipped(None));
    drop(client);
    db.drop().await;
}

/// Score records that do not decode are corrupt stored data: `backend`, not
/// `invalid_input`.
#[tokio::test]
async fn corrupt_stored_scores_are_backend_errors() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget};
    use krusta_core::id::ScorerName;
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let relevance = Score::new(
        ScorerName::try_from("relevance").unwrap(),
        ScoreValue::try_from(0.5).unwrap(),
        ScoreDirection::HigherIsBetter,
        ScorerKind::Code,
    );
    let target = ScoreTarget::Run {
        run_id: RunId::try_from("run_a").unwrap(),
    };
    let record = ScoreRecord::new(
        tenant.clone(),
        target,
        ScoreSource::Online,
        relevance,
        None,
        Timestamp(10),
    )
    .unwrap();
    store
        .put_scores(&tenant, std::slice::from_ref(&record))
        .await
        .unwrap();
    let client = db.pool.get().await.unwrap();
    client
        .execute("UPDATE krusta_scores SET record = '{}'::json", &[])
        .await
        .unwrap();
    let err = store.get_score(&tenant, &record.id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());
    let err = store
        .list_scores(&tenant, &ScoreFilter::default(), &PageRequest::first(10))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    db.drop().await;
}

/// Experiment rows that do not decode are corrupt stored data: `backend`, with a source.
/// Outputs are stored apart and left out of comparisons.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one flat scenario on one database: setup, the stored layout, then corruptions"
)]
async fn corrupt_stored_experiments_are_backend_errors() {
    use krusta_core::connector::ExperimentStore;
    use krusta_core::dataset::DatasetVersion;
    use krusta_core::experiment::{
        CreateExperimentRequest, Experiment, ExperimentTarget, ItemResult, ItemStatus,
    };
    use krusta_core::id::{AgentId, DatasetId, DatasetItemId, ExperimentId, ScorerName};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let experiment = |id: &str| {
        let request = CreateExperimentRequest::new(
            "corrupt",
            DatasetId::try_from("ds_1").unwrap(),
            ExperimentTarget::agent(AgentId::try_from("support").unwrap()),
            vec![ScorerName::try_from("exact_match").unwrap()],
        );
        let id = ExperimentId::try_from(id).unwrap();
        Experiment::from_request(tenant.clone(), id, request, DatasetVersion::FIRST)
    };
    let (base, other) = (experiment("exp_1"), experiment("exp_2"));
    store.create_experiment(&base).await.unwrap();
    store.create_experiment(&other).await.unwrap();
    let mut result = ItemResult::new(
        base.id.clone(),
        DatasetItemId::try_from("dsi_1").unwrap(),
        DatasetVersion::FIRST,
        ItemStatus::Completed,
    );
    result.output = Some(serde_json::json!({"answer": 42}));
    let seq = store.put_item_result(&tenant, &result).await.unwrap();
    let page = PageRequest::first(10);

    let client = db.pool.get().await.unwrap();
    let row = client
        .query_one(
            "SELECT record::text, output::text FROM krusta_experiment_results",
            &[],
        )
        .await
        .unwrap();
    let (record, output): (String, Option<String>) = (row.get(0), row.get(1));
    assert!(!record.contains("answer"), "{record}");
    assert_eq!(output.as_deref(), Some(r#"{"answer":42}"#));
    let compared = store
        .compare_experiments(&tenant, &base.id, std::slice::from_ref(&other.id), &page)
        .await
        .unwrap();
    let first = compared.items.items[0].results[0].as_ref().unwrap();
    assert_eq!((first.output.as_ref(), first.seq), (None, seq));

    let backend = |err: krusta_core::Error| {
        assert_eq!(err.code(), ErrorCode::Backend, "{err}");
        assert!(std::error::Error::source(&err).is_some());
    };
    client
        .execute(
            "UPDATE krusta_experiment_results SET record = '{}'::json",
            &[],
        )
        .await
        .unwrap();
    backend(
        store
            .list_item_results(&tenant, &base.id, &page)
            .await
            .unwrap_err(),
    );
    backend(
        store
            .compare_experiments(&tenant, &base.id, std::slice::from_ref(&other.id), &page)
            .await
            .unwrap_err(),
    );
    client
        .execute("UPDATE krusta_experiments SET record = '{}'::json", &[])
        .await
        .unwrap();
    backend(store.get_experiment(&tenant, &base.id).await.unwrap_err());
    backend(
        store
            .list_experiments(&tenant, None, &page)
            .await
            .unwrap_err(),
    );
    db.drop().await;
}

/// `prune_scores` deletes the oldest scores first, ties broken by tenant, then id.
#[tokio::test]
async fn prune_breaks_score_ties_by_tenant_then_id() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{ScoreFilter, ScoreRecord, ScoreSource, ScoreTarget};
    use krusta_core::id::ScorerName;
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let record = |tenant: &TenantId, run: &str| {
        let relevance = Score::new(
            ScorerName::try_from("relevance").unwrap(),
            ScoreValue::try_from(0.5).unwrap(),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
        );
        let target = ScoreTarget::Run {
            run_id: RunId::try_from(run).unwrap(),
        };
        ScoreRecord::new(
            tenant.clone(),
            target,
            ScoreSource::Online,
            relevance,
            None,
            Timestamp(10),
        )
        .unwrap()
    };
    let a = TenantId::try_from("a").unwrap();
    let b = TenantId::try_from("b").unwrap();
    let (b1, a1, a2) = (
        record(&b, "run_1"),
        record(&a, "run_1"),
        record(&a, "run_2"),
    );
    // The prune takes the smaller id of tenant `a` first and keeps the other.
    let kept = a1.id.clone().max(a2.id.clone());
    store
        .put_scores(&b, std::slice::from_ref(&b1))
        .await
        .unwrap();
    store.put_scores(&a, &[a2, a1]).await.unwrap();
    let left = async |tenant: &TenantId| {
        store
            .list_scores(tenant, &ScoreFilter::default(), &PageRequest::first(10))
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|s| s.id)
            .collect::<Vec<_>>()
    };
    assert_eq!(store.prune_scores(Timestamp(11), 1).await.unwrap(), 1);
    assert_eq!(left(&a).await, [kept]);
    assert_eq!(store.prune_scores(Timestamp(11), 1).await.unwrap(), 1);
    assert_eq!(left(&a).await, []);
    assert_eq!(left(&b).await, [b1.id]);
    db.drop().await;
}

/// A delete that waits for a write holding the dataset row removes what that write
/// committed too, so no row is left behind.
#[tokio::test]
async fn deleting_a_dataset_during_a_write_leaves_nothing() {
    use krusta_core::connector::DatasetStore;
    use krusta_core::dataset::NewDataset;
    use krusta_core::id::DatasetName;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let new = NewDataset::new(DatasetName::try_from("faq").unwrap());
    let dataset = store.create_dataset(&tenant, &new).await.unwrap();

    // A writer: holds the dataset row and adds a version row, not yet committed.
    let mut writer = db.pool.get().await.unwrap();
    let tx = writer.transaction().await.unwrap();
    tx.execute(
        "SELECT 1 FROM krusta_datasets WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
        &[&tenant.as_str(), &dataset.id.as_str()],
    )
    .await
    .unwrap();
    tx.execute(
        "INSERT INTO krusta_dataset_versions (tenant_id, dataset_id, version, created_at, changed) \
         VALUES ($1, $2, 1, 0, 0)",
        &[&tenant.as_str(), &dataset.id.as_str()],
    )
    .await
    .unwrap();

    let delete = tokio::spawn({
        let store = store.clone();
        let (tenant, id) = (tenant.clone(), dataset.id.clone());
        async move { store.delete_dataset(&tenant, &id).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    tx.commit().await.unwrap();
    delete.await.unwrap().unwrap();

    let client = db.pool.get().await.unwrap();
    let left: i64 = client
        .query_one(
            "SELECT count(*) FROM krusta_dataset_versions WHERE dataset_id = $1",
            &[&dataset.id.as_str()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(left, 0, "the delete saw the write's rows");
    db.drop().await;
}

/// Records that do not decode are corrupt stored data: `backend`, not `invalid_input`.
#[tokio::test]
async fn corrupt_stored_datasets_are_backend_errors() {
    use krusta_core::connector::DatasetStore;
    use krusta_core::dataset::NewDataset;
    use krusta_core::id::DatasetName;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let new = NewDataset::new(DatasetName::try_from("faq").unwrap());
    let dataset = store.create_dataset(&tenant, &new).await.unwrap();
    let client = db.pool.get().await.unwrap();
    client
        .execute("UPDATE krusta_datasets SET record = '{}'::json", &[])
        .await
        .unwrap();
    let err = store.get_dataset(&tenant, &dataset.id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some());
    db.drop().await;
}

/// Number groups read back exactly even when the server or role lowers
/// `extra_float_digits`, which makes Postgres print `float8` with 15 digits.
#[tokio::test]
async fn number_groups_ignore_extra_float_digits() {
    use krusta_core::connector::TraceStore;
    use krusta_core::observe::{AggregateQuery, Dimension, Measure, TimeRange};
    use krusta_core::trace::UnixNanos;

    let Some(db) = TestDb::new().await else {
        return;
    };
    let url = std::env::var(common::ENV).unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let url = format!(
        "{url}{separator}options=-c%20search_path%3D{}%2Cpublic%20-c%20extra_float_digits%3D0",
        db.schema
    );
    let store = PostgresStore::connect(&url).await.unwrap();
    let spans: Vec<_> = [0.3, 0.300_000_000_000_000_04, 1e300]
        .into_iter()
        .zip(1_u64..)
        .map(|(v, id)| {
            let mut span = trace_span(1, id, 1_000);
            span.attributes.insert("v".to_owned(), serde_json::json!(v));
            span
        })
        .collect();
    let tenant = TenantId::local();
    store.write_spans(&tenant, &spans).await.unwrap();
    let time = TimeRange::new(Some(UnixNanos(0)), Some(UnixNanos(2_000))).unwrap();
    let query = AggregateQuery::new(time, vec![Measure::Count])
        .unwrap()
        .with_group_by(vec![Dimension::Attribute {
            key: "v".try_into().unwrap(),
        }])
        .unwrap();
    let mut answer = store.aggregate(&tenant, &query).await.unwrap().rows;
    let mut expected = krusta_core::observe::aggregate(&spans, &query).rows;
    let by_group = |a: &krusta_core::observe::AggregateRow,
                    b: &krusta_core::observe::AggregateRow| {
        format!("{:?}", a.group).cmp(&format!("{:?}", b.group))
    };
    answer.sort_by(by_group);
    expected.sort_by(by_group);
    assert_eq!(answer, expected);
    assert_eq!(answer.len(), 3);
    store.pool().close();
    db.drop().await;
}

/// A score whose source a newer version wrote groups as `null` by source, as the
/// reference aggregation in `krusta-core` does (`ScoreStore` contract).
#[tokio::test]
async fn an_unknown_score_source_groups_as_null() {
    use krusta_core::connector::ScoreStore;
    use krusta_core::feedback::{
        ScoreAggregateQuery, ScoreDimension, ScoreFilter, ScoreMeasure, ScoreRecord, ScoreSource,
        ScoreTarget,
    };
    use krusta_core::id::ScorerName;
    use krusta_core::observe::GroupValue;
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let tenant = TenantId::local();
    let record = |run: &str, at: i64| {
        let graded = Score::new(
            ScorerName::try_from("relevance").unwrap(),
            ScoreValue::try_from(0.5).unwrap(),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
        );
        let target = ScoreTarget::Run {
            run_id: RunId::try_from(run).unwrap(),
        };
        ScoreRecord::new(
            tenant.clone(),
            target,
            ScoreSource::Online,
            graded,
            None,
            Timestamp(at),
        )
        .unwrap()
    };
    let records = [record("run_a", 10), record("run_b", 20)];
    store.put_scores(&tenant, &records).await.unwrap();
    let client = db.pool.get().await.unwrap();
    client
        .execute(
            "UPDATE krusta_scores SET source = 'later', \
             record = jsonb_set(record::jsonb, '{source}', '{\"type\": \"later\"}')::json \
             WHERE id = $1",
            &[&records[1].id.as_str()],
        )
        .await
        .unwrap();

    let mut range = ScoreFilter::default();
    range.from = Some(Timestamp(0));
    range.to = Some(Timestamp(1_000));
    let query = ScoreAggregateQuery::new(range, vec![ScoreMeasure::Count])
        .and_then(|q| q.with_group_by(vec![ScoreDimension::Source]))
        .unwrap();
    let stats = store.score_stats(&tenant, &query).await.unwrap();
    let groups: Vec<_> = stats
        .rows
        .iter()
        .map(|row| (row.group.clone(), row.values.clone()))
        .collect();
    assert_eq!(
        groups,
        [
            (
                vec![Some(GroupValue::String("online".into()))],
                vec![Some(1.0)]
            ),
            (vec![None], vec![Some(1.0)]),
        ]
    );
    db.drop().await;
}
