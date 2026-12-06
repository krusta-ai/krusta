use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::Result;

/// Short-lived key/value data: working memory, sessions, rate limits.
///
/// Values are bytes so that every backend (process memory, Redis, Cloudflare KV) can store
/// them. Use [`CacheExt`] for typed JSON values.
#[async_trait]
pub trait Cache: Send + Sync {
    /// Reads a value. Expired or missing keys return `Ok(None)`.
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    /// Writes a value, replacing any previous one. `ttl: None` keeps it until deleted.
    async fn set(&self, key: &str, value: Vec<u8>, ttl: Option<Duration>) -> Result<()>;
    /// Deletes a value. Deleting a missing key succeeds.
    async fn delete(&self, key: &str) -> Result<()>;
}

/// Typed helpers for every [`Cache`]. An *extension trait*: implemented automatically, so
/// backends only write the three byte-level methods.
#[async_trait]
pub trait CacheExt: Cache {
    /// Reads and deserializes a JSON value.
    async fn get_json<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        match self.get(key).await? {
            Some(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Serializes and writes a JSON value.
    async fn set_json<T: Serialize + Sync + ?Sized>(
        &self,
        key: &str,
        value: &T,
        ttl: Option<Duration>,
    ) -> Result<()> {
        self.set(key, serde_json::to_vec(value)?, ttl).await
    }
}

impl<C: Cache + ?Sized> CacheExt for C {}
