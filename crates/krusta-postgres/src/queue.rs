use std::time::Duration;

use async_trait::async_trait;
use krusta_core::connector::{Job, Lease, NewJob, Queue};
use krusta_core::id::JobId;
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::types::Json;

use crate::{backend, schema};

/// A [`Queue`] on Postgres.
///
/// `reserve` picks the oldest ready job with `SELECT ... FOR UPDATE SKIP LOCKED`, so
/// concurrent workers never wait on each other nor receive the same job, and gives it a
/// fresh random lease token (`gen_random_uuid()`). `ack` and `nack` only touch the job
/// while that token is still on it. Every time (readiness, leases, nack delays) is computed
/// with the database clock; only `run_at`, which callers pass as a wall-clock timestamp, is
/// taken as given.
///
/// See the [crate docs](crate) for constructors and migrations.
#[derive(Debug, Clone)]
pub struct PostgresQueue {
    pool: PgPool,
}

impl PostgresQueue {
    /// Connects to `url` and runs [`migrate`](Self::migrate).
    pub async fn connect(url: &str) -> Result<Self> {
        let queue = Self::from_pool(crate::connect(url).await?);
        queue.migrate().await?;
        Ok(queue)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the tables if they do not exist. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, schema::QUEUE).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// A duration as whole microseconds, the resolution of Postgres intervals.
fn micros(duration: Duration) -> Result<i64> {
    i64::try_from(duration.as_micros())
        .map_err(|_| Error::invalid_input(format!("duration {duration:?} is too long")))
}

fn lost_lease(lease: &Lease) -> Error {
    Error::conflict(format!("lease on job `{}` is no longer held", lease.job.id))
}

#[async_trait]
impl Queue for PostgresQueue {
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
        let id = JobId::generate();
        sqlx::query(
            "INSERT INTO krusta_jobs (id, queue, payload, enqueued_at, visible_at) \
             VALUES ($1, $2, $3, (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT, \
                     COALESCE(to_timestamp($4::BIGINT / 1000.0), now()))",
        )
        .bind(id.as_str())
        .bind(queue)
        .bind(Json(&job.payload))
        .bind(job.run_at.map(Timestamp::as_millis))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(id)
    }

    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
        let row: Option<(String, String, Json<Value>, i32, i64, String)> = sqlx::query_as(
            "WITH next AS ( \
                 SELECT seq FROM krusta_jobs \
                 WHERE queue = $1 AND visible_at <= now() \
                 ORDER BY seq LIMIT 1 \
                 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE krusta_jobs AS j \
             SET attempts = j.attempts + 1, \
                 lease_token = gen_random_uuid()::TEXT, \
                 visible_at = now() + $2 * INTERVAL '1 microsecond' \
             FROM next WHERE j.seq = next.seq \
             RETURNING j.id, j.queue, j.payload, j.attempts, j.enqueued_at, j.lease_token",
        )
        .bind(queue)
        .bind(micros(visibility)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        let Some((id, queue, Json(payload), attempts, enqueued_at, token)) = row else {
            return Ok(None);
        };
        Ok(Some(Lease {
            job: Job {
                id: JobId::try_from(id)?,
                queue,
                payload,
                attempts: u32::try_from(attempts)
                    .map_err(|_| Error::backend(format!("negative attempts {attempts}")))?,
                enqueued_at: Timestamp(enqueued_at),
            },
            token,
        }))
    }

    async fn ack(&self, lease: &Lease) -> Result<()> {
        let deleted = sqlx::query("DELETE FROM krusta_jobs WHERE id = $1 AND lease_token = $2")
            .bind(lease.job.id.as_str())
            .bind(&lease.token)
            .execute(&self.pool)
            .await
            .map_err(backend)?
            .rows_affected();
        if deleted == 0 {
            return Err(lost_lease(lease));
        }
        Ok(())
    }

    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
        let updated = sqlx::query(
            "UPDATE krusta_jobs \
             SET lease_token = NULL, visible_at = now() + $3 * INTERVAL '1 microsecond' \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(lease.job.id.as_str())
        .bind(&lease.token)
        .bind(micros(delay)?)
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected();
        if updated == 0 {
            return Err(lost_lease(lease));
        }
        Ok(())
    }
}
