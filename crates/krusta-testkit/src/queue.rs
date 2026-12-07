//! Conformance suite for [`Queue`].
//!
//! Queue names are unique per check, so the suite can run against a shared service.

use std::future::Future;
use std::time::Duration;

use krusta_core::ErrorCode;
use krusta_core::connector::{NewJob, Queue};
use krusta_core::time::Timestamp;
use serde_json::json;

/// Runs every check against queues from `make` (fresh or shared).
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
    lease_of_another_queue_is_conflict(make()).await;
}

/// A unique queue name, so checks never collide on a shared backend.
pub fn queue_name(check: &str) -> String {
    crate::unique_name(check)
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
    assert!(
        queue
            .reserve(&name, VISIBILITY)
            .await
            .expect("reserve")
            .is_none()
    );
}

/// FIFO for one worker; an acked job is gone.
pub async fn jobs_come_in_order_and_ack_removes(queue: impl Queue) {
    let name = queue_name("fifo");
    let first = queue.enqueue(&name, job(1)).await.expect("enqueue");
    let second = queue.enqueue(&name, job(2)).await.expect("enqueue");
    let a = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    assert_eq!(a.job.id, first);
    assert_eq!(a.job.queue, name);
    assert_eq!(a.job.payload, json!({ "n": 1 }));
    assert_eq!(a.job.attempts, 1);
    let b = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    assert_eq!(b.job.id, second, "reserved job was handed out twice");
    queue.ack(&a).await.expect("ack");
    queue.ack(&b).await.expect("ack");
    assert!(
        queue
            .reserve(&name, VISIBILITY)
            .await
            .expect("reserve")
            .is_none()
    );
}

/// A job is only reserved from its own queue.
pub async fn queues_are_independent(queue: impl Queue) {
    let (mine, other) = (queue_name("mine"), queue_name("other"));
    queue.enqueue(&other, job(1)).await.expect("enqueue");
    assert!(
        queue
            .reserve(&mine, VISIBILITY)
            .await
            .expect("reserve")
            .is_none()
    );
}

/// Not acked within the visibility timeout: delivered again, `attempts` grows.
pub async fn reserved_job_is_hidden_then_redelivered<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("redeliver");
    let id = queue.enqueue(&name, job(1)).await.expect("enqueue");
    let first = queue
        .reserve(&name, SHORT)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    assert!(
        queue
            .reserve(&name, SHORT)
            .await
            .expect("reserve")
            .is_none(),
        "job visible during its lease"
    );
    wait(PAST_SHORT).await;
    let again = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    assert_eq!(again.job.id, id);
    assert_eq!(again.job.attempts, first.job.attempts + 1);
    queue.ack(&again).await.expect("ack");
}

/// `nack` hides the job for `delay`, then it comes back.
pub async fn nack_releases_after_delay<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("nack");
    queue.enqueue(&name, job(1)).await.expect("enqueue");
    let lease = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    queue.nack(&lease, SHORT).await.expect("nack");
    assert!(
        queue
            .reserve(&name, VISIBILITY)
            .await
            .expect("reserve")
            .is_none(),
        "nacked job visible before its delay"
    );
    wait(PAST_SHORT).await;
    let again = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    assert_eq!(again.job.attempts, 2);
    queue.ack(&again).await.expect("ack");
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
        .expect("enqueue");
    assert!(
        queue
            .reserve(&name, VISIBILITY)
            .await
            .expect("reserve")
            .is_none(),
        "job delivered before run_at"
    );
    wait(PAST_SHORT).await;
    let lease = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    queue.ack(&lease).await.expect("ack");
}

/// After another worker took over the job, the old lease cannot ack or nack it; after an
/// ack, the lease cannot ack or nack again.
pub async fn stale_lease_is_conflict<W, Fut>(queue: impl Queue, wait: &W)
where
    W: Fn(Duration) -> Fut,
    Fut: Future<Output = ()>,
{
    let name = queue_name("stale");
    queue.enqueue(&name, job(1)).await.expect("enqueue");
    let old = queue
        .reserve(&name, SHORT)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    wait(PAST_SHORT).await;
    let new = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    let err = queue
        .ack(&old)
        .await
        .expect_err("ack with a stale lease succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "ack with a stale lease");
    let err = queue
        .nack(&old, Duration::ZERO)
        .await
        .expect_err("nack with a stale lease succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "nack with a stale lease");
    queue.ack(&new).await.expect("ack");
    let err = queue.ack(&new).await.expect_err("second ack succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "ack twice");
    let err = queue
        .nack(&new, Duration::ZERO)
        .await
        .expect_err("nack after ack succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "nack after ack");
}

/// A lease whose `job.queue` names another queue than the one its job was reserved from
/// is `conflict` for `ack` and `nack`, and leaves the job reserved.
pub async fn lease_of_another_queue_is_conflict(queue: impl Queue) {
    let name = queue_name("lease-queue");
    let other = queue_name("lease-other");
    queue.enqueue(&name, job(1)).await.expect("enqueue");
    let lease = queue
        .reserve(&name, VISIBILITY)
        .await
        .expect("reserve")
        .expect("no job to reserve");
    let mut moved = lease.clone();
    moved.job.queue.clone_from(&other);
    let err = queue
        .ack(&moved)
        .await
        .expect_err("ack through another queue succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "ack through another queue");
    let err = queue
        .nack(&moved, Duration::ZERO)
        .await
        .expect_err("nack through another queue succeeded");
    assert_eq!(
        err.code(),
        ErrorCode::Conflict,
        "nack through another queue"
    );
    assert!(
        queue
            .reserve(&name, VISIBILITY)
            .await
            .expect("reserve")
            .is_none(),
        "the job is still reserved"
    );
    queue.ack(&lease).await.expect("ack");
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::Result;
    use krusta_core::async_trait;
    use krusta_core::connector::Lease;
    use krusta_core::id::JobId;
    use krusta_core::memory::MemoryQueue;

    /// Like [`MemoryQueue`], but `nack` succeeds for any lease, held or not.
    struct NackAlwaysSucceeds(MemoryQueue);

    #[async_trait]
    impl Queue for NackAlwaysSucceeds {
        async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
            self.0.enqueue(queue, job).await
        }

        async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
            self.0.reserve(queue, visibility).await
        }

        async fn ack(&self, lease: &Lease) -> Result<()> {
            self.0.ack(lease).await
        }

        async fn nack(&self, _lease: &Lease, _delay: Duration) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_memory_queue_keeps_stale_leases_out() {
        stale_lease_is_conflict(MemoryQueue::new(), &tokio::time::sleep).await;
    }

    #[tokio::test]
    #[should_panic(expected = "nack with a stale lease succeeded")]
    async fn nack_with_a_stale_lease_fails_the_check() {
        stale_lease_is_conflict(NackAlwaysSucceeds(MemoryQueue::new()), &tokio::time::sleep).await;
    }
}
