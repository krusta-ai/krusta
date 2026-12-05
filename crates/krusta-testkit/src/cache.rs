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
    assert_eq!(cache.get("k").await.unwrap(), None);
    cache.set("k", b"v1".to_vec(), None).await.unwrap();
    cache.set("k", b"v2".to_vec(), None).await.unwrap();
    assert_eq!(cache.get("k").await.unwrap(), Some(b"v2".to_vec()));
    cache.delete("k").await.unwrap();
    cache.delete("k").await.unwrap();
    assert_eq!(cache.get("k").await.unwrap(), None);
}

/// Typed helpers from [`CacheExt`] work on top of the byte API.
pub async fn json_round_trip(cache: impl Cache) {
    cache.set_json("n", &vec![1, 2, 3], None).await.unwrap();
    let value = cache.get_json::<Vec<i32>>("n").await.unwrap();
    assert_eq!(value, Some(vec![1, 2, 3]));
}

/// Values disappear after their TTL; values without one stay.
pub async fn ttl_expires<W, Fut>(cache: impl Cache, ttl: Duration, wait: W)
where
    W: Fn(Duration) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    cache.set("short", b"x".to_vec(), Some(ttl)).await.unwrap();
    assert!(
        cache.get("short").await.unwrap().is_some(),
        "value gone before its TTL"
    );
    cache.set("long", b"y".to_vec(), None).await.unwrap();
    // Three TTLs leave room for slow CI machines and coarse clocks.
    wait(ttl.saturating_mul(3)).await;
    let short = cache.get("short").await.unwrap();
    assert_eq!(short, None, "value outlived its TTL");
    let long = cache.get("long").await.unwrap();
    assert!(long.is_some(), "value without TTL expired");
}
