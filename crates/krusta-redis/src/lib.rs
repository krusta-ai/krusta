//! [Redis](https://redis.io) backends for [Krusta](https://krusta.ai).
//!
//! Three connectors, all working on Redis 7+ and [Valkey](https://valkey.io):
//!
//! - [`RedisCache`]: a [`Cache`](krusta_core::connector::Cache) on `GET` / `SET PX` / `DEL`.
//! - [`RedisStore`]: a [`Store`](krusta_core::connector::Store) (threads, messages, runs,
//!   checkpoints, queued-run records, and the run claims and leases of RFC 0012), used as
//!   the agent memory store.
//! - [`RedisQueue`]: an at-least-once [`Queue`](krusta_core::connector::Queue) with leases.
//!
//! Each one is built from a URL with `connect` or from an existing
//! [`ConnectionManager`] with `new`. A connection manager is cheap to clone and reconnects
//! on its own, so the three backends can share one (see [`connect`]).
//!
//! Every key starts with a configurable prefix (`with_prefix`), so several apps or test
//! runs can share one Redis database. Operations that must be atomic run as Lua scripts.
//!
//! # Example
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use krusta_core::connector::{Cache, Thread, ThreadStore};
//! use krusta_core::id::ResourceId;
//! use krusta_redis::{RedisCache, RedisStore};
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> krusta_core::Result<()> {
//!     let manager = krusta_redis::connect("redis://127.0.0.1:6379").await?;
//!
//!     let cache = RedisCache::new(manager.clone()).with_prefix("my_app:cache:");
//!     cache.set("greeting", b"hello".to_vec(), Some(Duration::from_secs(60))).await?;
//!
//!     let store = RedisStore::new(manager).with_prefix("my_app:");
//!     store.migrate().await?;
//!     let thread = Thread::new(ResourceId::try_from("user_1")?);
//!     store.create_thread(&thread).await?;
//!     assert_eq!(store.get_thread(&thread.tenant_id, &thread.id).await?, Some(thread));
//!     Ok(())
//! }
//! ```
//!
//! # Migrations
//!
//! [`RedisStore`] keys every record by tenant (RFC 0011): `<prefix>t/<tenant>/thread:<id>`
//! and so on (see [`RedisStore`] for the full layout). [`RedisStore::migrate`] brings the
//! keys of earlier releases to this layout and records the version in
//! `<prefix>store_version`. [`RedisStore::connect`] runs it under the default prefix;
//! [`RedisStore::new`] does not, so a store built with `new` calls
//! [`migrate`](RedisStore::migrate) itself, after [`with_prefix`](RedisStore::with_prefix)
//! (see the example above). Version 1 moves the records of earlier releases
//! (`<prefix>thread:<id>`, ...) to the tenant recorded in their owner (or a queued run's
//! context), or `default`, and rewrites those owners and contexts in the current shape:
//! an owner `{"user_id", "tenant_id"}` becomes a `Principal`, a context with `user_id` and
//! `tenant_id` gets a `caller`. Messages, the thread index and checkpoints follow their
//! thread and run. A value that is not JSON moves to `default` as it is, and reading it
//! fails with `backend` as before.
//! Version 2 indexes threads per resource and owner
//! (`<prefix>t/<tenant>/threads:<resource_id>/<owner key>`, RFC 0011), so `list_threads`
//! reads only one owner's threads: it moves each thread out of the index of version 1
//! (`<prefix>t/<tenant>/threads:<resource_id>`), and drops from every index a thread whose
//! owner has no key, which no listing returns. Stop processes of earlier releases before
//! migrating: a thread they create afterwards lands in an index of version 1, and no
//! listing returns it.
//!
//! The migration first reads every earlier record and checks the tenant it moves to: an
//! earlier tenant that is not a valid [`TenantId`](krusta_core::id::TenantId) fails it with
//! `backend` before anything moved, naming the key, for the operator to fix and migrate
//! again. Then each record moves in one Lua script, only if it is still at its earlier key
//! with the value just read, so running the migration twice, or from several processes at
//! once, moves each record once. Stop processes running an earlier release first: they
//! write keys without a tenant. `RedisCache` and `RedisQueue` keep their layout; tenants
//! reach them through `TenantCache` and `TenantQueue` (`tenant/name`).
//!
//! # Deployment notes
//!
//! - Give [`RedisCache`] a prefix of its own, never the store's. A cache under the store
//!   prefix could read and overwrite store records (a `TenantCache` key `acme/thread:x`
//!   lands on a key the store reads), and the store's migration would move cache keys
//!   that look like earlier records. The default prefixes (`krusta:cache:` and
//!   `krusta:`) keep them apart. [`RedisQueue`] keys always add `queue:` after the prefix,
//!   so the queue may share the store prefix.
//! - Redis Cluster is not supported: scripts touch keys of several entities (a thread, its
//!   messages and its resource index; a run, its claim and the index of claims) that would
//!   live in different slots.
//! - Lua scripts are atomic with respect to other clients, but Redis does not roll back a
//!   script that fails half way (for example when the server runs out of memory).
//! - Durability is whatever the server is configured with (RDB snapshots, AOF). Use AOF
//!   with `appendfsync everysec` or stricter when Redis holds runs and checkpoints.

mod cache;
mod claims;
mod migrate;
mod queue;
mod store;

pub use cache::RedisCache;
pub use queue::RedisQueue;
pub use store::RedisStore;

/// Re-exported so callers can build a [`ConnectionManager`] without their own dependency.
pub use redis;
pub use redis::aio::ConnectionManager;

use krusta_core::{Error, ErrorCode, Result};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// Hex digits of the order prefix of sorted-set members written as `<order>:<id>`
/// (`%016x:` in Lua): thread index members in [`RedisStore`] and ready members in
/// [`RedisQueue`]. The id starts right after the digits and the `:`.
const ORDER_DIGITS: usize = 16;

/// Opens a [`ConnectionManager`] to `url` (`redis://`, `rediss://` for TLS, `unix://`).
///
/// The manager reconnects automatically and can be cloned to share one connection
/// between [`RedisCache`], [`RedisStore`] and [`RedisQueue`].
///
/// It uses the `redis` crate's defaults: opening a connection times out after 1 second
/// and each command after 500 milliseconds without a response. A command that runs out of
/// time fails with a `timeout` error. For other limits, build the manager with
/// [`ConnectionManager::new_with_config`] and a
/// [`ConnectionManagerConfig`](redis::aio::ConnectionManagerConfig)
/// (`set_connection_timeout`, `set_response_timeout`), and pass it to `RedisStore::new`,
/// `RedisCache::new` or `RedisQueue::new`.
pub async fn connect(url: &str) -> Result<ConnectionManager> {
    // A fixed message: the URL, and its password, never land in the error message.
    let client = redis::Client::open(url)
        .map_err(|err| Error::invalid_input("invalid connection URL").with_source(err))?;
    ConnectionManager::new(client).await.map_err(redis_error)
}

/// Maps an error from Redis: a command or connection that ran out of time
/// ([`RedisError::is_timeout`](redis::RedisError::is_timeout)) is [`ErrorCode::Timeout`],
/// anything else [`ErrorCode::Backend`]. The Redis error is kept as the source.
fn redis_error(err: redis::RedisError) -> Error {
    if err.is_timeout() {
        Error::new(ErrorCode::Timeout, "Redis did not answer in time").with_source(err)
    } else {
        Error::backend(err)
    }
}

/// Serializes a value before writing it.
///
/// A value that cannot be serialized is a bug, not bad input, so the error is
/// [`ErrorCode::Internal`], with the `serde_json` error as its source.
fn encode<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|err| {
        Error::internal(format!("cannot serialize value for redis: {err}")).with_source(err)
    })
}

/// Deserializes JSON read back from Redis.
///
/// Stored data that does not decode is corrupt or incompatible, so the error is
/// [`ErrorCode::Backend`], not [`ErrorCode::InvalidInput`], with the `serde_json` error
/// as its source.
fn decode<T: DeserializeOwned>(json: &str) -> Result<T> {
    serde_json::from_str(json).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("cannot decode value stored in redis: {err}"),
        )
        .with_source(err)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeouts_are_timeout_errors() {
        let err = redis_error(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        assert_eq!(err.code(), ErrorCode::Timeout);
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn other_errors_are_backend_errors() {
        let err = redis_error(std::io::Error::from(std::io::ErrorKind::ConnectionRefused).into());
        assert_eq!(err.code(), ErrorCode::Backend);
    }

    #[tokio::test]
    async fn an_unparsable_url_is_invalid_input() {
        // Parsing happens before any network call, so no server is needed.
        let err = connect("notaurl").await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        assert!(std::error::Error::source(&err).is_some());
    }
}
