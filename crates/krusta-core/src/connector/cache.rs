use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::{Error, ErrorCode, Result};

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
    ///
    /// A stored value that is not valid JSON for `T` is corrupt or incompatible data in
    /// the backend, so it fails with [`ErrorCode::Backend`], not
    /// [`ErrorCode::InvalidInput`]. The `serde_json` error is kept as the source.
    async fn get_json<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let Some(bytes) = self.get(key).await? else {
            return Ok(None);
        };
        serde_json::from_slice(&bytes).map(Some).map_err(|err| {
            Error::new(
                ErrorCode::Backend,
                format!("cannot decode cached value `{key}`: {err}"),
            )
            .with_source(err)
        })
    }

    /// Serializes and writes a JSON value.
    ///
    /// A value that cannot be serialized to JSON (for example a map with non-string keys)
    /// fails with [`ErrorCode::Internal`]: it is a bug in the calling code, not bad input.
    async fn set_json<T: Serialize + Sync + ?Sized>(
        &self,
        key: &str,
        value: &T,
        ttl: Option<Duration>,
    ) -> Result<()> {
        let bytes = serde_json::to_vec(value).map_err(|err| {
            Error::new(
                ErrorCode::Internal,
                format!("cannot serialize value for cache key `{key}`: {err}"),
            )
            .with_source(err)
        })?;
        self.set(key, bytes, ttl).await
    }
}

impl<C: Cache + ?Sized> CacheExt for C {}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::memory::MemoryCache;

    #[tokio::test]
    async fn get_json_reports_a_corrupt_stored_value_as_backend() {
        let cache = MemoryCache::new();
        cache.set("k", b"not json".to_vec(), None).await.unwrap();

        let err = cache.get_json::<u32>("k").await.unwrap_err();

        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[tokio::test]
    async fn get_json_reports_an_incompatible_stored_value_as_backend() {
        let cache = MemoryCache::new();
        cache.set_json("k", &"text", None).await.unwrap();

        let err = cache.get_json::<u32>("k").await.unwrap_err();

        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[tokio::test]
    async fn set_json_reports_an_unserializable_value_as_internal() {
        let cache = MemoryCache::new();
        let value = BTreeMap::from([((1, 2), 3)]);

        let err = cache.set_json("k", &value, None).await.unwrap_err();

        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(std::error::Error::source(&err).is_some());
        assert_eq!(cache.get("k").await.unwrap(), None);
    }

    #[tokio::test]
    async fn json_round_trip_and_missing_key() {
        let cache = MemoryCache::new();
        cache.set_json("k", &42_u32, None).await.unwrap();

        assert_eq!(cache.get_json::<u32>("k").await.unwrap(), Some(42));
        assert_eq!(cache.get_json::<u32>("missing").await.unwrap(), None);
    }
}
