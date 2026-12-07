//! Compile-time checks: the Redis handles are `Send + Sync` and the futures of their
//! inherent `async fn`s are `Send` (AGENTS.md rules 12 and 35). This file only has to
//! compile.

use krusta_redis::{RedisCache, RedisQueue, RedisStore, connect};

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<RedisStore>();
    assert_send_sync::<RedisCache>();
    assert_send_sync::<RedisQueue>();
};

fn assert_send<T: Send>(_: &T) {}

#[expect(dead_code, reason = "compile-time check only")]
fn redis_futures_are_send() {
    assert_send(&connect("redis://localhost"));
    assert_send(&RedisStore::connect("redis://localhost"));
    assert_send(&RedisCache::connect("redis://localhost"));
    assert_send(&RedisQueue::connect("redis://localhost"));
}
