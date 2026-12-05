//! Conformance suite for [`Queue`].
//!
//! Queue names are unique per check, so the suite can run against a shared service.

use std::future::Future;
use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::connector::{NewJob, Queue};
use krusta_core::time::Timestamp;
use serde_json::json;

/// Runs every check against fresh queues from `make`.
///
/// `wait` must sleep for the given duration (see [`crate::cache::run_all`]).
pub async fn run_all<Q, F, W, Fut>(make: F, wait: W)
where
    Q: Queue,
    F: Fn() -> Q,
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    empty_queue_reserves_none(make()).await;
    jobs_come_in_order_and_ack_removes(make()).await;
    queues_are_independent(make()).await;
    reserved_job_is_hidden_then_redelivered(make(), &wait).await;
    nack_releases_after_delay(make(), &wait).await;
    run_at_delays_delivery(make(), &wait).await;
    stale_lease_is_conflict(make(), &wait).await;
}

/// A unique queue name, so checks never collide on a shared backend.
pub fn queue_name(check: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let millis = Timestamp::now().as_millis() % 100_000_000;
    format!("kt-{check}-{millis}-{}", N.fetch_add(1, Ordering::Relaxed))
}

fn job(n: i64) -> NewJob {
    NewJob {
        payload: json!({ "n": n }),
        run_at: None,
    }
}

const VISIBILITY: Duration = Duration::from_secs(30);
const SHORT: Duration = Duration::from_millis(200);
const PAST_SHORT: Duration = Duration::from_millis(1200);

/// Nothing enqueued, nothing reserved.
pub async fn empty_queue_reserves_none(queue: impl Queue) {
    let name = queue_name("empty");
    assert!(queue.reserve(&name, VISIBILITY).await.unwrap().is_none());
}

/// FIFO for one worker; an acked job is gone.
pub async fn jobs_come_in_order_and_ack_removes(queue: impl Queue) {
    let name = queue_name("fifo");
    let first = queue.enqueue(&name, job(1)).await.unwrap();
    let second = queue.enqueue(&name, job(2)).await.unwrap();
    let a = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    assert_eq!(a.job.id, first);
    assert_eq!(a.job.queue, name);
    assert_eq!(a.job.payload, json!({ "n": 1 }));
    assert_eq!(a.job.attempts, 1);
    let b = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    assert_eq!(b.job.id, second, "reserved job was handed out twice");
    queue.ack(&a).await.unwrap();
    queue.ack(&b).await.unwrap();
    assert!(queue.reserve(&name, VISIBILITY).await.unwrap().is_none());
}

/// A job is only reserved from its own queue.
pub async fn queues_are_independent(queue: impl Queue) {
    let (mine, other) = (queue_name("mine"), queue_name("other"));
    queue.enqueue(&other, job(1)).await.unwrap();
    assert!(queue.reserve(&mine, VISIBILITY).await.unwrap().is_none());
}

/// Not acked within the visibility timeout: delivered again, `attempts` grows.
pub async fn reserved_job_is_hidden_then_redelivered<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("redeliver");
    let id = queue.enqueue(&name, job(1)).await.unwrap();
    let first = queue.reserve(&name, SHORT).await.unwrap().unwrap();
    assert!(
        queue.reserve(&name, SHORT).await.unwrap().is_none(),
        "job visible during its lease"
    );
    wait(PAST_SHORT).await;
    let again = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    assert_eq!(again.job.id, id);
    assert_eq!(again.job.attempts, first.job.attempts + 1);
    queue.ack(&again).await.unwrap();
}

/// `nack` hides the job for `delay`, then it comes back.
pub async fn nack_releases_after_delay<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("nack");
    queue.enqueue(&name, job(1)).await.unwrap();
    let lease = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    queue.nack(&lease, SHORT).await.unwrap();
    assert!(
        queue.reserve(&name, VISIBILITY).await.unwrap().is_none(),
        "nacked job visible before its delay"
    );
    wait(PAST_SHORT).await;
    let again = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    assert_eq!(again.job.attempts, 2);
    queue.ack(&again).await.unwrap();
}

/// A job scheduled in the future is not delivered early.
pub async fn run_at_delays_delivery<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("run-at");
    let run_at = Timestamp(Timestamp::now().as_millis() + 300);
    queue
        .enqueue(
            &name,
            NewJob {
                payload: json!(null),
                run_at: Some(run_at),
            },
        )
        .await
        .unwrap();
    assert!(
        queue.reserve(&name, VISIBILITY).await.unwrap().is_none(),
        "job delivered before run_at"
    );
    wait(PAST_SHORT).await;
    let lease = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    queue.ack(&lease).await.unwrap();
}

/// After another worker took over the job, the old lease cannot ack it.
pub async fn stale_lease_is_conflict<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("stale");
    queue.enqueue(&name, job(1)).await.unwrap();
    let old = queue.reserve(&name, SHORT).await.unwrap().unwrap();
    wait(PAST_SHORT).await;
    let new = queue.reserve(&name, VISIBILITY).await.unwrap().unwrap();
    let err = queue.ack(&old).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "ack with a stale lease");
    queue.ack(&new).await.unwrap();
    let err = queue.ack(&new).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "ack twice");
}
