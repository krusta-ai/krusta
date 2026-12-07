//! The run journal (RFC 0012) on every database the run can reach: the conformance guard,
//! races between writers of one step and with a takeover, and corrupt stored steps.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use krusta_core::ErrorCode;
use krusta_core::claim::{ClaimOutcome, ClaimTtl, Fence};
use krusta_core::connector::RunStore;
use krusta_core::id::{AgentId, TenantId, WorkerId};
use krusta_core::journal::{StepKind, StepRecord, StepState};
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use laravel::db;

use super::{LaravelStore, databases, schema};

/// A running run, stored and claimed by a new worker.
async fn claimed_run(store: &LaravelStore) -> (Run, Fence) {
    let mut run = Run::for_agent(AgentId::try_from("agent").unwrap());
    run.transition(RunStatus::Running).unwrap();
    store.put_run(&run).await.unwrap();
    let ClaimOutcome::Claimed(claim) = store
        .claim_run(
            &TenantId::local(),
            &run.id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .unwrap()
    else {
        panic!("the first claim was not taken");
    };
    (run, claim.fence())
}

fn started(run: &Run, seq: u64) -> StepRecord {
    StepRecord::started(
        TenantId::local(),
        run.id.clone(),
        seq,
        StepKind::ModelCall { model: "m".into() },
        Timestamp::now(),
    )
}

/// The store keeps a run journal, so the journal checks of `store::run_all` run on it
/// instead of being skipped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_keeps_a_journal() {
    for db in databases().await {
        krusta_testkit::store::journal::keeps_a_journal(db.store.clone()).await;
        db.drop().await;
    }
}

/// Two workers holding the same fence (a duplicated message, say) race to begin the same
/// `seq`, then to retry it, then to finish it: each time exactly one wins and the other
/// gets `conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_journal_writes_of_one_step_let_exactly_one_win() {
    let one_winner = |results: [krusta_core::Result<()>; 2], what: &str| {
        let ok = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
            .count();
        assert_eq!((ok, conflicts), (1, 1), "{what}: {results:?}");
    };
    let local = TenantId::local();
    for db in databases().await {
        let store = &db.store;
        for _ in 0..5 {
            let (run, fence) = claimed_run(store).await;
            for seq in 0..3 {
                let record = started(&run, seq);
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
}

/// Workers begin steps of many runs at once: on MySQL and MariaDB the steps of runs that
/// sort next to each other share an index gap, which a locking read would lock, so the
/// inserts would deadlock. Every step is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_steps_of_many_runs_all_begin() {
    for db in databases().await {
        let mut runs = Vec::new();
        for _ in 0..16 {
            runs.push(claimed_run(&db.store).await);
        }
        let begins = runs.into_iter().map(|(run, fence)| {
            let store = db.store.clone();
            tokio::spawn(async move {
                for seq in 0..3_u64 {
                    let record = started(&run, seq);
                    store
                        .begin_step(&TenantId::local(), &record, &fence)
                        .await?;
                }
                Ok::<(), krusta_core::Error>(())
            })
        });
        for began in futures_util::future::join_all(begins).await {
            began.unwrap().unwrap();
        }
        db.drop().await;
    }
}

/// A worker whose claim expired begins and finishes steps while another worker takes the
/// run over: they lock the run row and the claim row in the same order, so neither
/// deadlocks. The store retries a transaction the database cancels for a deadlock, which
/// would hide one, so the test counts the transactions begun during the race: one for each
/// side, none retried. Each write lands before the takeover or is refused with `conflict`
/// after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_writes_racing_a_takeover_never_deadlock() {
    let local = TenantId::local();
    for db in databases().await {
        let store = &db.store;
        let conn = &store.connection;
        let begun = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&begun);
        conn.listen(move |query| {
            let sql = query.sql.trim_start().to_ascii_uppercase();
            if sql.starts_with("BEGIN") || sql.starts_with("START TRANSACTION") {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        });
        for round in 0..20 {
            let (run, fence) = claimed_run(store).await;
            let record = started(&run, 0);
            let finishing = round % 2 == 1;
            if finishing {
                store.begin_step(&local, &record, &fence).await.unwrap();
            }
            let run_id = run.id.as_str();
            db::query!(
                conn,
                "UPDATE krusta_run_claims SET expires_at = 0 WHERE run_id = {run_id}"
            )
            .update()
            .await
            .unwrap();
            let other_worker = WorkerId::generate();
            let mut finished = record.clone();
            finished.state = StepState::Cancelled;
            finished.finished_at = Some(Timestamp::now());
            begun.store(0, Ordering::Relaxed);
            let (written, taken) = tokio::join!(
                async {
                    if finishing {
                        store.finish_step(&local, &finished, &run, &fence).await
                    } else {
                        store.begin_step(&local, &record, &fence).await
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
                "journal write: {written:?}"
            );
            let begun = begun.load(Ordering::Relaxed);
            assert_eq!(begun, 2, "transactions begun in round {round}");
        }
        db.drop().await;
    }
}

/// A stored step that no longer decodes is corrupt stored data: `backend` from `get_step`
/// and `list_steps`. A write that only needs to know the step is no longer `started` still
/// answers `conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_stored_steps_are_backend_errors() {
    let local = TenantId::local();
    for db in databases().await {
        let store = &db.store;
        let (run, fence) = claimed_run(store).await;
        let record = started(&run, 0);
        store.begin_step(&local, &record, &fence).await.unwrap();
        for corruption in [
            "UPDATE krusta_steps SET kind = '{\"type\": \"model_call\"}'",
            "UPDATE krusta_steps SET kind = '{\"type\": \"model_call\", \"model\": \"m\"}', \
             state = '{\"type\": \"completed\"}'",
        ] {
            store
                .connection
                .query(corruption)
                .statement()
                .await
                .unwrap();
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
}

/// Running the journal migration again keeps the steps already written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creating_the_journal_table_again_keeps_the_steps() {
    let local = TenantId::local();
    for db in databases().await {
        let (run, fence) = claimed_run(&db.store).await;
        let record = started(&run, 0);
        db.store.begin_step(&local, &record, &fence).await.unwrap();
        schema::create_run_journal_table(&db.store.connection)
            .await
            .unwrap();
        assert_eq!(
            db.store.get_step(&local, &run.id, 0).await.unwrap(),
            Some(record)
        );
        db.drop().await;
    }
}

/// A record at the last attempt (`u32::MAX`, which every database's `CHECK` accepts) is
/// not retried: `conflict`, and the record stays as it was. A missing record at that
/// attempt is `not_found`, and a `seq` that is not the next one names the expected one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_at_the_last_attempt_is_not_retried() {
    let local = TenantId::local();
    for db in databases().await {
        let store = &db.store;
        let (run, fence) = claimed_run(store).await;
        store
            .begin_step(&local, &started(&run, 0), &fence)
            .await
            .unwrap();
        let err = store
            .begin_step(&local, &started(&run, 3), &fence)
            .await
            .unwrap_err();
        assert_eq!(
            err.message(),
            format!("step seq 3 for run `{}`, expected 1", run.id)
        );
        store
            .connection
            .query("UPDATE krusta_steps SET attempt = 4294967295")
            .statement()
            .await
            .unwrap();
        let before = store.get_step(&local, &run.id, 0).await.unwrap().unwrap();
        assert_eq!(before.attempt, u32::MAX);
        let err = store
            .retry_step(&local, &run.id, 0, u32::MAX, &fence)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
        assert_eq!(
            err.message(),
            format!("step 0 of run `{}` has no attempts left", run.id)
        );
        let after = store.get_step(&local, &run.id, 0).await.unwrap();
        assert_eq!(after, Some(before));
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
}
