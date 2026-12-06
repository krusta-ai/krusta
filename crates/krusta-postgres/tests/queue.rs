//! `PostgresQueue` against a real database (skipped without `KRUSTA_TEST_POSTGRES_URL`).

// Test setup helpers outside `#[test]` functions may unwrap too.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod common;

use std::collections::HashSet;
use std::time::Duration;

use common::TestDb;
use krusta_core::connector::{NewJob, Queue};
use krusta_postgres::PostgresQueue;
use serde_json::json;

async fn queue(db: &TestDb) -> PostgresQueue {
    let queue = PostgresQueue::from_pool(db.pool.clone());
    queue.migrate().await.unwrap();
    queue
}

const VISIBILITY: Duration = Duration::from_secs(30);

#[tokio::test]
async fn queue_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let queue = queue(&db).await;
    krusta_testkit::queue::run_all(|| queue.clone(), tokio::time::sleep).await;
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reserves_hand_out_a_job_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let queue = queue(&db).await;
    for i in 0..20 {
        let name = format!("race-{i}");
        let id = queue
            .enqueue(
                &name,
                NewJob {
                    payload: json!(i),
                    run_at: None,
                },
            )
            .await
            .unwrap();
        let (a, b) = tokio::join!(
            queue.reserve(&name, VISIBILITY),
            queue.reserve(&name, VISIBILITY)
        );
        let leases: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
        assert_eq!(leases.len(), 1, "job handed out {} times", leases.len());
        assert_eq!(leases[0].job.id, id);
        queue.ack(&leases[0]).await.unwrap();
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_workers_drain_every_job_exactly_once() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let queue = queue(&db).await;
    let mut enqueued = HashSet::new();
    for n in 0..50 {
        let job = NewJob {
            payload: json!(n),
            run_at: None,
        };
        enqueued.insert(queue.enqueue("drain", job).await.unwrap());
    }
    let workers = (0..6).map(|_| {
        let queue = queue.clone();
        tokio::spawn(async move {
            let mut got = Vec::new();
            while let Some(lease) = queue.reserve("drain", VISIBILITY).await.unwrap() {
                queue.ack(&lease).await.unwrap();
                got.push(lease.job.id);
            }
            got
        })
    });
    let mut seen = Vec::new();
    for worker in workers.collect::<Vec<_>>() {
        seen.extend(worker.await.unwrap());
    }
    assert_eq!(
        seen.len(),
        enqueued.len(),
        "a job was delivered twice or lost"
    );
    assert_eq!(seen.into_iter().collect::<HashSet<_>>(), enqueued);
    db.drop().await;
}
