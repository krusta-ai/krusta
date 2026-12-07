//! [`Cache`] on Redis strings.

use std::time::Duration;

use async_trait::async_trait;
use krusta_core::Result;
use krusta_core::connector::Cache;
use redis::AsyncCommands;
use redis::aio::ConnectionManager;

/// Default key prefix of [`RedisCache`].
const DEFAULT_PREFIX: &str = "krusta:cache:";

/// TTLs longer than this (about 31 000 years) are stored without expiry, because Redis
/// rejects expiry times that overflow when added to the current time.
const MAX_TTL_MILLIS: u64 = 1_000_000_000_000_000;

/// A [`Cache`] on Redis: `GET`, `SET` with `PX`, `DEL`.
///
/// Every key is stored as `<prefix><key>`; the default prefix is `krusta:cache:`. TTLs
/// are rounded up to whole milliseconds; a zero TTL deletes the key, since the value would
/// expire at once.
#[derive(Clone)]
pub struct RedisCache {
    conn: ConnectionManager,
    prefix: String,
}

// The connection is left out: its state is not useful in logs.
impl std::fmt::Debug for RedisCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisCache")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl RedisCache {
    /// A cache on an existing connection.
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

    /// Replaces the key prefix (default `krusta:cache:`).
    ///
    /// Do not use the prefix of a [`RedisStore`](crate::RedisStore): cache keys would
    /// share the store's key space, so a cache key could name a store record. See the
    /// [crate docs](crate#deployment-notes).
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

#[async_trait]
impl Cache for RedisCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let mut conn = self.conn.clone();
        conn.get(self.key(key)).await.map_err(crate::redis_error)
    }

    async fn set(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<()> {
        let mut conn = self.conn.clone();
        let key = self.key(key);
        let millis = ttl.map(|ttl| u64::try_from(ttl.as_nanos().div_ceil(1_000_000)));
        let result: redis::RedisResult<()> = match millis {
            Some(Ok(0)) => conn.del(key).await,
            Some(Ok(millis)) if millis <= MAX_TTL_MILLIS => conn.pset_ex(key, value, millis).await,
            Some(_) | None => conn.set(key, value).await,
        };
        result.map_err(crate::redis_error)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let mut conn = self.conn.clone();
        let result: redis::RedisResult<()> = conn.del(self.key(key)).await;
        result.map_err(crate::redis_error)
    }
}
