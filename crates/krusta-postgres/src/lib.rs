//! Postgres backends for [Krusta](https://krusta.ai).
//!
//! - [`PostgresStore`]: threads, messages, runs and checkpoints
//!   ([`Store`](krusta_core::connector::Store)).
//! - [`PostgresVectorStore`]: embeddings with [pgvector](https://github.com/pgvector/pgvector)
//!   ([`VectorStore`](krusta_core::connector::VectorStore)).
//! - [`PostgresQueue`]: background jobs with `SELECT ... FOR UPDATE SKIP LOCKED`
//!   ([`Queue`](krusta_core::connector::Queue)).
//!
//! # Connecting and migrations
//!
//! Every backend has two constructors:
//!
//! - `connect(url)` opens a connection pool with [`connect_pool`] **and runs
//!   [`migrate`](PostgresStore::migrate)**, so the tables exist when it returns.
//! - `from_pool(pool)` reuses an existing [`PgPool`] (a [`deadpool_postgres`] pool) and
//!   **does not** touch the schema: call `migrate()` yourself (once at startup is enough),
//!   or manage the schema with your own tool using the SQL in [`schema`].
//!
//! `migrate()` is idempotent and safe to run from several processes at once: it takes a
//! transaction-level advisory lock and only uses `CREATE ... IF NOT EXISTS`. Tables are
//! prefixed with `krusta_` and created unqualified, so they live in the first schema of the
//! connection's `search_path`; set `search_path` on the pool to isolate tenants or tests
//! (for example with `?options=-c%20search_path%3Dtenant_1` in the URL).
//!
//! [`PostgresVectorStore::migrate`] also runs `CREATE EXTENSION IF NOT EXISTS vector`, which
//! needs the privilege to create extensions the first time. The `vector` type must be
//! visible on the `search_path`.
//!
//! # TLS
//!
//! [`connect_pool`] uses [rustls](https://docs.rs/rustls) and follows libpq's `sslmode`
//! (default `prefer`):
//!
//! - `disable`: plain TCP.
//! - `prefer`, `require`: encrypted (`prefer` falls back to plain TCP if the server has no
//!   TLS), but the server certificate is **not** verified, as in libpq.
//! - `verify-ca`, `verify-full`: the certificate is verified against the operating system's
//!   root store, including the host name (so `verify-ca` behaves like `verify-full`).
//!
//! As in libpq, when `sslmode` appears more than once the last one wins.
//!
//! For other setups (a private CA, client certificates), build the pool yourself with
//! [`deadpool_postgres`] and pass it to `from_pool`.
//!
//! # Example
//!
//! ```no_run
//! use krusta_core::connector::{Thread, ThreadStore};
//! use krusta_core::id::ResourceId;
//! use krusta_postgres::PostgresStore;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> krusta_core::Result<()> {
//!     let store = PostgresStore::connect("postgres://postgres:secret@localhost/app").await?;
//!     let thread = Thread::new(ResourceId::try_from("user_1")?);
//!     store.create_thread(&thread).await?;
//!     assert_eq!(store.get_thread(&thread.id).await?, Some(thread));
//!     Ok(())
//! }
//! ```
//!
//! Sharing one pool between the three backends:
//!
//! ```no_run
//! use krusta_postgres::{PostgresQueue, PostgresStore, PostgresVectorStore, connect_pool};
//!
//! # async fn run() -> krusta_core::Result<()> {
//! let pool = connect_pool("postgres://localhost/app").await?;
//! let store = PostgresStore::from_pool(pool.clone());
//! let vectors = PostgresVectorStore::from_pool(pool.clone());
//! let queue = PostgresQueue::from_pool(pool);
//! store.migrate().await?;
//! vectors.migrate().await?;
//! queue.migrate().await?;
//! # Ok(())
//! # }
//! ```

mod queue;
mod store;
mod tls;
mod vector;

pub use queue::PostgresQueue;
pub use store::PostgresStore;
pub use vector::PostgresVectorStore;

/// Re-exported so applications build pools with the same `deadpool-postgres` version as
/// this crate.
pub use deadpool_postgres;
/// Connection pool used by every backend of this crate.
pub use deadpool_postgres::Pool as PgPool;
/// Re-exported so applications use the same `tokio-postgres` version as this crate.
pub use tokio_postgres;

use std::time::Duration;

use deadpool_postgres::{Manager, ManagerConfig, RecyclingMethod, Runtime, Timeouts};
use krusta_core::error::BoxError;
use krusta_core::{Error, Result};
use tokio_postgres::Row;
use tokio_postgres::types::{FromSql, ToSql};

/// The plain SQL each backend's `migrate()` runs, for teams that manage their schema with
/// their own migration tool.
pub mod schema {
    /// Tables of [`PostgresStore`](crate::PostgresStore).
    pub const STORE: &str = include_str!("sql/store.sql");
    /// Tables of [`PostgresVectorStore`](crate::PostgresVectorStore), including
    /// `CREATE EXTENSION IF NOT EXISTS vector`.
    pub const VECTOR: &str = include_str!("sql/vector.sql");
    /// Tables of [`PostgresQueue`](crate::PostgresQueue).
    pub const QUEUE: &str = include_str!("sql/queue.sql");
}

/// Key of the advisory lock that serializes concurrent migrations (`"krusta"` in ASCII).
const MIGRATION_LOCK: i64 = 0x6b72_7573_7461;

/// Most connections a pool from [`connect_pool`] opens.
const MAX_CONNECTIONS: usize = 10;

/// How long a pool from [`connect_pool`] waits for a free connection when all
/// [`MAX_CONNECTIONS`] are in use.
const WAIT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a pool from [`connect_pool`] may take to open one connection (TCP, TLS and
/// authentication).
const CREATE_TIMEOUT: Duration = Duration::from_secs(10);

/// A bound query parameter.
type Param<'a> = &'a (dyn ToSql + Sync);

/// Opens a pool of at most 10 connections to `url` (a `postgres://` URL or a libpq
/// `key=value` string) and checks that one connection succeeds. TLS follows the URL's
/// `sslmode` (see the [crate docs](crate#tls)).
///
/// Getting a connection from the pool fails with a `backend` error instead of waiting
/// forever: after 30 seconds when all 10 connections are in use, and after 10 seconds when
/// opening a new connection hangs. For other limits, build the pool yourself with
/// [`deadpool_postgres`].
///
/// ```no_run
/// # async fn run() -> krusta_core::Result<()> {
/// let pool = krusta_postgres::connect_pool("postgres://localhost/app?sslmode=verify-full").await?;
/// # Ok(())
/// # }
/// ```
pub async fn connect_pool(url: &str) -> Result<PgPool> {
    let url = url.to_owned();
    // Reading the OS root store is blocking file I/O.
    let (config, tls) = tokio::task::spawn_blocking(move || tls::config(&url))
        .await
        .map_err(backend)??;
    let pool = build_pool(config, tls, pool_timeouts())?;
    drop(pool.get().await.map_err(backend)?);
    Ok(pool)
}

/// The timeouts of a pool from [`connect_pool`]. Recycling needs none: with
/// [`RecyclingMethod::Fast`] it sends nothing to the server.
fn pool_timeouts() -> Timeouts {
    Timeouts {
        wait: Some(WAIT_TIMEOUT),
        create: Some(CREATE_TIMEOUT),
        recycle: None,
    }
}

/// Builds the pool without connecting. Timeouts need a runtime to fire.
fn build_pool(
    config: tokio_postgres::Config,
    tls: tokio_postgres_rustls::MakeRustlsConnect,
    timeouts: Timeouts,
) -> Result<PgPool> {
    let manager = Manager::from_config(
        config,
        tls,
        ManagerConfig {
            recycling_method: RecyclingMethod::Fast,
        },
    );
    PgPool::builder(manager)
        .max_size(MAX_CONNECTIONS)
        .runtime(Runtime::Tokio1)
        .timeouts(timeouts)
        .build()
        .map_err(backend)
}

/// Wraps a driver error as a `backend` error.
// Takes the error by value so it can be passed to `map_err` directly.
#[allow(clippy::needless_pass_by_value)]
fn backend(err: impl Into<BoxError>) -> Error {
    Error::backend(err)
}

/// Runs `sql` (several statements) in one transaction, holding the migration lock so
/// concurrent `CREATE ... IF NOT EXISTS` statements cannot race.
async fn migrate(pool: &PgPool, sql: &str) -> Result<()> {
    let mut client = pool.get().await.map_err(backend)?;
    let tx = client.transaction().await.map_err(backend)?;
    tx.execute(
        "SELECT pg_advisory_xact_lock($1::BIGINT)",
        &[&MIGRATION_LOCK],
    )
    .await
    .map_err(backend)?;
    tx.batch_execute(sql).await.map_err(backend)?;
    tx.commit().await.map_err(backend)
}

/// Opens a pool for `url`.
async fn connect(url: &str) -> Result<PgPool> {
    connect_pool(url).await
}

/// Runs a statement (prepared once per connection) and returns the number of rows changed.
async fn execute(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<u64> {
    let client = pool.get().await.map_err(backend)?;
    let statement = client.prepare_cached(sql).await.map_err(backend)?;
    client.execute(&statement, params).await.map_err(backend)
}

/// Runs a query (prepared once per connection) and returns all rows.
async fn query(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<Vec<Row>> {
    let client = pool.get().await.map_err(backend)?;
    let statement = client.prepare_cached(sql).await.map_err(backend)?;
    client.query(&statement, params).await.map_err(backend)
}

/// Runs a query (prepared once per connection) that returns at most one row.
async fn query_opt(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<Option<Row>> {
    let client = pool.get().await.map_err(backend)?;
    let statement = client.prepare_cached(sql).await.map_err(backend)?;
    client.query_opt(&statement, params).await.map_err(backend)
}

/// Reads column `idx` of `row`.
fn get<'a, T: FromSql<'a>>(row: &'a Row, idx: usize) -> Result<T> {
    row.try_get(idx).map_err(backend)
}

/// Converts an unsigned count or position to the `BIGINT` Postgres stores.
fn to_i64(value: u64, what: &str) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::invalid_input(format!("{what} {value} is too large")))
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use deadpool_postgres::{PoolError, TimeoutType};
    use tokio::net::TcpListener;

    use super::*;

    /// A server that accepts TCP connections (the kernel completes the handshake) but never
    /// answers, so opening a Postgres connection to it hangs.
    async fn silent_server() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        (
            listener,
            format!("host=127.0.0.1 port={port} sslmode=disable"),
        )
    }

    /// A pool for `url` with short timeouts.
    fn short_pool(url: &str, wait: Duration, create: Duration) -> PgPool {
        let (config, tls) = tls::config(url).unwrap();
        let timeouts = Timeouts {
            wait: Some(wait),
            create: Some(create),
            recycle: None,
        };
        build_pool(config, tls, timeouts).unwrap()
    }

    #[tokio::test]
    async fn connect_pool_gives_up_on_a_silent_server() {
        let (_server, url) = silent_server().await;
        let start = Instant::now();
        let result = tokio::time::timeout(CREATE_TIMEOUT * 2, connect_pool(&url)).await;
        assert!(
            matches!(result, Ok(Err(_))),
            "connect_pool did not time out"
        );
        assert!(start.elapsed() >= CREATE_TIMEOUT);
    }

    #[tokio::test]
    async fn opening_a_connection_times_out() {
        let (_server, url) = silent_server().await;
        let pool = short_pool(&url, WAIT_TIMEOUT, Duration::from_millis(50));
        let result = tokio::time::timeout(Duration::from_secs(5), pool.get()).await;
        assert!(matches!(
            result,
            Ok(Err(PoolError::Timeout(TimeoutType::Create)))
        ));
    }

    #[tokio::test]
    async fn waiting_for_a_free_connection_times_out() {
        let (_server, url) = silent_server().await;
        let pool = short_pool(&url, Duration::from_millis(50), Duration::from_secs(30));
        // Every slot is taken by a connection that never finishes opening.
        let busy: Vec<_> = (0..MAX_CONNECTIONS)
            .map(|_| {
                let pool = pool.clone();
                tokio::spawn(async move { pool.get().await.map(drop) })
            })
            .collect();
        // Users of the pool: those holding a connection plus those waiting for one.
        let users =
            |status: deadpool_postgres::Status| status.size - status.available + status.waiting;
        while users(pool.status()) < MAX_CONNECTIONS {
            tokio::task::yield_now().await;
        }
        let result = tokio::time::timeout(Duration::from_secs(5), pool.get()).await;
        assert!(matches!(
            result,
            Ok(Err(PoolError::Timeout(TimeoutType::Wait)))
        ));
        busy.iter().for_each(tokio::task::JoinHandle::abort);
    }

    #[test]
    fn connect_pool_sets_wait_and_create_timeouts() {
        let timeouts = pool_timeouts();
        assert_eq!(timeouts.wait, Some(WAIT_TIMEOUT));
        assert_eq!(timeouts.create, Some(CREATE_TIMEOUT));
    }
}
