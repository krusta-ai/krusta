//! [`Queue`] on Redis, with leases.

use std::sync::LazyLock;
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::connector::{Job, Lease, NewJob, Queue, decode_stored};
use krusta_core::id::JobId;
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use redis::Script;
use redis::aio::ConnectionManager;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{ORDER_DIGITS, decode, encode};

/// Default key prefix of [`RedisQueue`].
const DEFAULT_PREFIX: &str = "krusta:";

/// Delays and visibility timeouts are capped to this (about 31 000 years) so that the
/// sorted set scores stay exact integers.
const MAX_DELAY_MILLIS: u64 = 1_000_000_000_000_000;

/// Server time in milliseconds, shared by the scripts below. Reading `TIME` before
/// writing is allowed since Redis 5 (scripts replicate their effects, not their code).
const NOW: &str = r"
local function now_millis()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
";

/// Adds a job, visible at `max(run_at, now)`.
///
/// KEYS: ready, jobs, members, sequence. ARGV: job id, job JSON, `run_at` millis or ''.
static ENQUEUE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(&format!(
        r"{NOW}
local visible_at = now_millis()
if ARGV[3] ~= '' then
  visible_at = math.max(visible_at, tonumber(ARGV[3]))
end
local member = string.format('%0{ORDER_DIGITS}x', redis.call('INCR', KEYS[4])) .. ':' .. ARGV[1]
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
redis.call('HSET', KEYS[3], ARGV[1], member)
redis.call('ZADD', KEYS[1], visible_at, member)
return 1
"
    ))
});

/// Leases the first job visible now: bumps its attempts, hides it for the visibility
/// timeout and stores a new lease token.
///
/// KEYS: ready, jobs, attempts, tokens, sequence. ARGV: visibility millis.
/// Returns `{job id, job JSON, attempts, token}` or nil.
static RESERVE: LazyLock<Script> = LazyLock::new(|| {
    Script::new(&format!(
        r"{NOW}
local now = now_millis()
local first = redis.call('ZRANGE', KEYS[1], '-inf', now, 'BYSCORE', 'LIMIT', 0, 1)[1]
if not first then
  return false
end
-- Skips the order digits and the ':' (Lua strings start at 1).
local id = string.sub(first, {ORDER_DIGITS} + 2)
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[1]), first)
local attempts = redis.call('HINCRBY', KEYS[3], id, 1)
local token = tostring(redis.call('INCR', KEYS[5]))
redis.call('HSET', KEYS[4], id, token)
return {{id, redis.call('HGET', KEYS[2], id), attempts, token}}
"
    ))
});

/// Removes a job if the lease is still held.
///
/// KEYS: ready, jobs, attempts, tokens, members. ARGV: job id, token. Returns 1 or 0.
static ACK: LazyLock<Script> = LazyLock::new(|| {
    Script::new(
        r"
if redis.call('HGET', KEYS[4], ARGV[1]) ~= ARGV[2] then
  return 0
end
redis.call('ZREM', KEYS[1], redis.call('HGET', KEYS[5], ARGV[1]))
for i = 2, 5 do
  redis.call('HDEL', KEYS[i], ARGV[1])
end
return 1
",
    )
});

/// Releases a job for another attempt after a delay, if the lease is still held.
///
/// KEYS: ready, tokens, members. ARGV: job id, token, delay millis. Returns 1 or 0.
static NACK: LazyLock<Script> = LazyLock::new(|| {
    Script::new(&format!(
        r"{NOW}
if redis.call('HGET', KEYS[2], ARGV[1]) ~= ARGV[2] then
  return 0
end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[1], now_millis() + tonumber(ARGV[3]), redis.call('HGET', KEYS[3], ARGV[1]))
return 1
"
    ))
});

/// What is stored per job besides its scheduling state.
#[derive(Serialize, Deserialize)]
struct StoredJob {
    payload: Value,
    enqueued_at: Timestamp,
}

/// A [`Queue`] on Redis with at-least-once delivery.
///
/// Each queue `Q` uses these keys under the prefix `P` (default `krusta:`):
///
/// | Key | Type | Holds |
/// |---|---|---|
/// | `P queue:Q:ready` | sorted set | `<sequence>:<job id>` scored by visible-at millis |
/// | `P queue:Q:jobs` | hash | job id to payload and `enqueued_at` (JSON) |
/// | `P queue:Q:members` | hash | job id to its member in `ready` |
/// | `P queue:Q:attempts` | hash | job id to delivery count |
/// | `P queue:Q:tokens` | hash | job id to the token of the current lease |
/// | `P queue:Q:sequence` | string | counter for enqueue order and lease tokens |
///
/// Scheduling uses the Redis server clock (`TIME`), never the clients' clocks, except for
/// `run_at`, which is an absolute time chosen by the caller. Jobs with the same
/// visible-at time are reserved in enqueue order; a nacked or expired job takes its place
/// by its new visible-at time. `enqueued_at` comes from the client clock and is only
/// informative.
#[derive(Clone)]
pub struct RedisQueue {
    conn: ConnectionManager,
    prefix: String,
}

// The connection is left out: its state is not useful in logs.
impl std::fmt::Debug for RedisQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisQueue")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl RedisQueue {
    /// A queue on an existing connection.
    pub fn new(conn: ConnectionManager) -> Self {
        Self {
            conn,
            prefix: DEFAULT_PREFIX.to_owned(),
        }
    }

    /// Connects to `url` (see [`crate::connect`]).
    pub async fn connect(url: &str) -> Result<Self> {
        Ok(Self::new(crate::connect(url).await?))
    }

    /// Replaces the key prefix (default `krusta:`).
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn key(&self, queue: &str, part: &str) -> String {
        format!("{}queue:{queue}:{part}", self.prefix)
    }
}

/// Whole milliseconds, rounded up and capped to [`MAX_DELAY_MILLIS`].
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000))
        .unwrap_or(MAX_DELAY_MILLIS)
        .min(MAX_DELAY_MILLIS)
}

fn lease_lost(lease: &Lease) -> Error {
    Error::conflict(format!("lease on job `{}` is no longer held", lease.job.id))
}

#[async_trait]
impl Queue for RedisQueue {
    async fn enqueue(&self, queue: &str, job: NewJob) -> Result<JobId> {
        let id = JobId::generate();
        let stored = encode(&StoredJob {
            payload: job.payload,
            enqueued_at: Timestamp::now(),
        })?;
        let run_at = job
            .run_at
            .map(|at| at.as_millis().to_string())
            .unwrap_or_default();
        let mut conn = self.conn.clone();
        let _: i64 = ENQUEUE
            .key(self.key(queue, "ready"))
            .key(self.key(queue, "jobs"))
            .key(self.key(queue, "members"))
            .key(self.key(queue, "sequence"))
            .arg(id.as_str())
            .arg(stored)
            .arg(run_at)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        Ok(id)
    }

    async fn reserve(&self, queue: &str, visibility: Duration) -> Result<Option<Lease>> {
        let mut conn = self.conn.clone();
        let reserved: Option<(String, String, u32, String)> = RESERVE
            .key(self.key(queue, "ready"))
            .key(self.key(queue, "jobs"))
            .key(self.key(queue, "attempts"))
            .key(self.key(queue, "tokens"))
            .key(self.key(queue, "sequence"))
            .arg(millis(visibility))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        let Some((id, stored, attempts, token)) = reserved else {
            return Ok(None);
        };
        let stored: StoredJob = decode(&stored)?;
        Ok(Some(Lease {
            job: Job {
                id: decode_stored::<JobId>(id, "job id", "Redis")?,
                queue: queue.to_owned(),
                payload: stored.payload,
                attempts,
                enqueued_at: stored.enqueued_at,
            },
            token,
        }))
    }

    async fn ack(&self, lease: &Lease) -> Result<()> {
        let queue = &lease.job.queue;
        let mut conn = self.conn.clone();
        let acked: i64 = ACK
            .key(self.key(queue, "ready"))
            .key(self.key(queue, "jobs"))
            .key(self.key(queue, "attempts"))
            .key(self.key(queue, "tokens"))
            .key(self.key(queue, "members"))
            .arg(lease.job.id.as_str())
            .arg(&lease.token)
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if acked == 1 {
            Ok(())
        } else {
            Err(lease_lost(lease))
        }
    }

    async fn nack(&self, lease: &Lease, delay: Duration) -> Result<()> {
        let queue = &lease.job.queue;
        let mut conn = self.conn.clone();
        let released: i64 = NACK
            .key(self.key(queue, "ready"))
            .key(self.key(queue, "tokens"))
            .key(self.key(queue, "members"))
            .arg(lease.job.id.as_str())
            .arg(&lease.token)
            .arg(millis(delay))
            .invoke_async(&mut conn)
            .await
            .map_err(crate::redis_error)?;
        if released == 1 {
            Ok(())
        } else {
            Err(lease_lost(lease))
        }
    }
}
