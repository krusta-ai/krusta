//! [Redis](https://redis.io) backends for [Krusta](https://krusta.ai).
//!
//! Three connectors, all working on Redis 7+ and [Valkey](https://valkey.io):
//!
//! - [`RedisCache`]: a [`Cache`](krusta_core::connector::Cache) on `GET` / `SET PX` / `DEL`.
//! - [`RedisStore`]: a [`Store`](krusta_core::connector::Store) (threads, messages, runs,
//!   checkpoints and queued-run records), used as the agent memory store.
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
//!     let thread = Thread::new(ResourceId::try_from("user_1")?);
//!     store.create_thread(&thread).await?;
//!     assert_eq!(store.get_thread(&thread.tenant_id, &thread.id).await?, Some(thread));
//!     Ok(())
//! }
//! ```
//!
//! # Deployment notes
//!
//! - Redis Cluster is not supported: scripts touch keys of several entities (a thread, its
//!   messages and its resource index) that would live in different slots.
//! - Lua scripts are atomic with respect to other clients, but Redis does not roll back a
//!   script that fails half way (for example when the server runs out of memory).
//! - Durability is whatever the server is configured with (RDB snapshots, AOF). Use AOF
//!   with `appendfsync everysec` or stricter when Redis holds runs and checkpoints.

mod cache;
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

/// Turns the error of re-validating a value read back from Redis (such as an id) into
/// [`ErrorCode::Backend`], keeping the original error as its source.
fn corrupt(err: Error) -> Error {
    Error::new(
        ErrorCode::Backend,
        format!("invalid value stored in redis: {}", err.message()),
    )
    .with_source(err)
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
