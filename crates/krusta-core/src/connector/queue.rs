use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::Result;
use crate::id::JobId;
use crate::time::Timestamp;

/// A job to enqueue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct NewJob {
    /// Job data.
    pub payload: Value,
    /// Do not deliver before this time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_at: Option<Timestamp>,
}

/// A job as delivered to a worker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Job {
    /// Unique id.
    pub id: JobId,
    /// Queue name.
    pub queue: String,
    /// Job data.
    pub payload: Value,
    /// How many times it was delivered, including this one.
    pub attempts: u32,
    /// When it was enqueued.
    pub enqueued_at: Timestamp,
}

/// A reserved job. Only the holder of the lease can ack or nack it.
#[derive(Debug, Clone, PartialEq)]
pub struct Lease {
    /// The job.
    pub job: Job,
    /// Backend-specific receipt.
    pub token: String,
}

/// Background jobs with **at-least-once** delivery.
///
/// A reserved job becomes visible again if it is not acked within the visibility timeout,
/// so handlers must be idempotent. Durable workflows build on this plus
/// [`RunStore::put_checkpoint`](super::RunStore::put_checkpoint).
///
/// # Contract (checked by `krusta_testkit::queue`)
///
/// - Queues are independent: a job is only reserved from the queue it was enqueued in.
/// - Ready jobs are reserved in enqueue order (best effort: FIFO is not guaranteed under
///   concurrency, but a single worker sees jobs in order).
/// - A job with `run_at` in the future is not reserved before that time.
/// - A reserved job is hidden until its visibility timeout ends, then it can be reserved
///   again with `attempts` increased by one.
/// - `ack` and `nack` fail with `conflict` when the lease is no longer held (the job was
///   acked, or its visibility ended and another worker reserved it).
/// - `ack` and `nack` match a lease on its queue too: a lease whose `job.queue` is not the
///   queue its job was reserved from fails with `conflict` and changes nothing (so
///   [`TenantQueue`](super::TenantQueue) keeps tenants apart on every backend).
#[async_trait]
pub trait Queue: Send + Sync {
    /// Adds a job.
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId>;
    /// Reserves the next ready job, hiding it from other workers for `visibility`.
    /// Returns `Ok(None)` when no job is ready.
    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>>;
    /// Marks the job as done and removes it.
    async fn ack(&self, lease: &Lease) -> Result<()>;
    /// Releases the job for another attempt after `delay`.
    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()>;
}
