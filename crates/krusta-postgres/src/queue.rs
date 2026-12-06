use std::time::Duration;

use async_trait::async_trait;
use krusta_core::connector::{Job, Lease, NewJob, Queue, decode_stored};
use krusta_core::id::JobId;
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::Value;
use tokio_postgres::types::Json;

use crate::{PgPool, execute, get, query_opt};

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
        let queue = Self::from_pool(crate::connect_pool(url).await?);
        queue.migrate().await?;
        Ok(queue)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Applies the pending schema migrations and records the schema version. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, crate::Component::Queue).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// A duration as whole microseconds, the resolution of Postgres intervals.
fn micros(duration: Duration) -> Result<i64> {
    i64::try_from(duration.as_micros()).map_err(|err| {
        Error::invalid_input(format!("duration {duration:?} is too long")).with_source(err)
    })
}

fn lost_lease(lease: &Lease) -> Error {
    Error::conflict(format!("lease on job `{}` is no longer held", lease.job.id))
}

#[async_trait]
impl Queue for PostgresQueue {
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
        let id = JobId::generate();
        execute(
            &self.pool,
            "INSERT INTO krusta_jobs (id, queue, payload, enqueued_at, visible_at) \
             VALUES ($1::TEXT, $2::TEXT, $3::JSONB, (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT, \
                     COALESCE(to_timestamp($4::BIGINT / 1000.0), now()))",
            &[
                &id.as_str(),
                &queue,
                &Json(&job.payload),
                &job.run_at.map(Timestamp::as_millis),
            ],
        )
        .await?;
        Ok(id)
    }

    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
        let row = query_opt(
            &self.pool,
            "WITH next AS ( \
                 SELECT seq FROM krusta_jobs \
                 WHERE queue = $1::TEXT AND visible_at <= now() \
                 ORDER BY seq LIMIT 1 \
                 FOR UPDATE SKIP LOCKED \
             ) \
             UPDATE krusta_jobs AS j \
             SET attempts = j.attempts + 1, \
                 lease_token = gen_random_uuid()::TEXT, \
                 visible_at = now() + $2::BIGINT * INTERVAL '1 microsecond' \
             FROM next WHERE j.seq = next.seq \
             RETURNING j.id, j.queue, j.payload, j.attempts, j.enqueued_at, j.lease_token",
            &[&queue, &micros(visibility)?],
        )
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let attempts: i32 = get(&row, 3)?;
        let Json(payload): Json<Value> = get(&row, 2)?;
        Ok(Some(Lease {
            job: Job {
                id: decode_stored::<JobId>(get(&row, 0)?, "job id", "Postgres")?,
                queue: get(&row, 1)?,
                payload,
                attempts: u32::try_from(attempts).map_err(|err| {
                    Error::new(ErrorCode::Backend, format!("negative attempts {attempts}"))
                        .with_source(err)
                })?,
                enqueued_at: Timestamp(get(&row, 4)?),
            },
            token: get(&row, 5)?,
        }))
    }

    async fn ack(&self, lease: &Lease) -> Result<()> {
        let deleted = execute(
            &self.pool,
            "DELETE FROM krusta_jobs \
             WHERE id = $1::TEXT AND lease_token = $2::TEXT AND queue = $3::TEXT",
            &[&lease.job.id.as_str(), &lease.token, &lease.job.queue],
        )
        .await?;
        if deleted == 0 {
            return Err(lost_lease(lease));
        }
        Ok(())
    }

    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
        let updated = execute(
            &self.pool,
            "UPDATE krusta_jobs \
             SET lease_token = NULL, visible_at = now() + $3::BIGINT * INTERVAL '1 microsecond' \
             WHERE id = $1::TEXT AND lease_token = $2::TEXT AND queue = $4::TEXT",
            &[
                &lease.job.id.as_str(),
                &lease.token,
                &micros(delay)?,
                &lease.job.queue,
            ],
        )
        .await?;
        if updated == 0 {
            return Err(lost_lease(lease));
        }
        Ok(())
    }
}
