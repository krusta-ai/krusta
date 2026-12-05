//! Conformance suite for [`Cache`].

use std::time::Duration;

use krusta_core::connector::{Cache, CacheExt};

/// Runs every check against fresh caches from `make`.
///
/// `wait` must sleep for the given duration; it is a parameter so the suite does not
/// depend on a specific async runtime.
pub async fn run_all<C, F, W, Fut>(make: F, wait: W)
where
    C: Cache,
    F: Fn() -> C,
    W: Fn(Duration) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    set_get_delete(make()).await;
    json_round_trip(make()).await;
    ttl_expires(make(), wait).await;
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
    assert_eq!(
        cache.get_json::<Vec<i32>>("n").await.unwrap(),
        Some(vec![1, 2, 3])
    );
}

/// Values disappear after their TTL.
pub async fn ttl_expires<W, Fut>(cache: impl Cache, wait: W)
where
    W: Fn(Duration) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    cache
        .set("short", b"x".to_vec(), Some(Duration::from_millis(50)))
        .await
        .unwrap();
    assert!(cache.get("short").await.unwrap().is_some());
    wait(Duration::from_millis(120)).await;
    assert_eq!(
        cache.get("short").await.unwrap(),
        None,
        "value outlived its TTL"
    );
}
