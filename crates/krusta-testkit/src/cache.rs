//! Conformance suite for [`Cache`].

use std::time::Duration;

use krusta_core::connector::{Cache, CacheExt};

/// Runs every check against fresh caches from `make`.
///
/// `ttl` is the shortest TTL the backend supports: 50 ms is fine in memory, while
/// Cloudflare KV needs 60 s, so its suite runs as an opt-in slow test. `wait` must sleep for
/// the given duration; it is a parameter so the suite does not depend on an async runtime.
pub async fn run_all<C, F, W, Fut>(make: F, ttl: Duration, wait: W)
where
    C: Cache,
    F: Fn() -> C,
    W: Fn(Duration) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    set_get_delete(make()).await;
    json_round_trip(make()).await;
    ttl_expires(make(), ttl, wait).await;
}

/// Basic write, read and delete.
pub async fn set_get_delete(cache: impl Cache) {
    assert_eq!(cache.get("k").await.expect("get (missing key)"), None);
    cache
        .set("k", b"v1".to_vec(), None)
        .await
        .expect("set (new key)");
    cache
        .set("k", b"v2".to_vec(), None)
        .await
        .expect("set (existing key)");
    assert_eq!(
        cache.get("k").await.expect("get (after set)"),
        Some(b"v2".to_vec())
    );
    cache.delete("k").await.expect("delete (existing key)");
    cache.delete("k").await.expect("delete (missing key)");
    assert_eq!(cache.get("k").await.expect("get (after delete)"), None);
}

/// Typed helpers from [`CacheExt`] work on top of the byte API.
pub async fn json_round_trip(cache: impl Cache) {
    cache
        .set_json("n", &vec![1, 2, 3], None)
        .await
        .expect("set_json");
    let value = cache
        .get_json::<Vec<i32>>("n")
        .await
        .expect("get_json (after set_json)");
    assert_eq!(value, Some(vec![1, 2, 3]));
}

/// Values disappear after their TTL; values without one stay.
pub async fn ttl_expires<W, Fut>(cache: impl Cache, ttl: Duration, wait: W)
where
    W: Fn(Duration) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    cache
        .set("short", b"x".to_vec(), Some(ttl))
        .await
        .expect("set (with a TTL)");
    assert!(
        cache
            .get("short")
            .await
            .expect("get (before the TTL)")
            .is_some(),
        "value gone before its TTL"
    );
    cache
        .set("long", b"y".to_vec(), None)
        .await
        .expect("set (without a TTL)");
    // Three TTLs leave room for slow CI machines and coarse clocks.
    wait(ttl.saturating_mul(3)).await;
    let short = cache.get("short").await.expect("get (after the TTL)");
    assert_eq!(short, None, "value outlived its TTL");
    let long = cache
        .get("long")
        .await
        .expect("get (without a TTL, after waiting)");
    assert!(long.is_some(), "value without TTL expired");
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::memory::MemoryCache;
    use krusta_core::{Error, Result, async_trait};

    /// Reads nothing and fails every write.
    struct ReadOnly;

    #[async_trait]
    impl Cache for ReadOnly {
        async fn get(&self, _key: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }

        async fn set(&self, _key: &str, _value: Vec<u8>, _ttl: Option<Duration>) -> Result<()> {
            Err(Error::backend("read-only"))
        }

        async fn delete(&self, _key: &str) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_conforming_cache_passes() {
        run_all(
            MemoryCache::new,
            Duration::from_millis(50),
            tokio::time::sleep,
        )
        .await;
    }

    #[tokio::test]
    #[should_panic(expected = "set (new key): ")]
    async fn a_failed_call_is_named() {
        set_get_delete(ReadOnly).await;
    }
}
