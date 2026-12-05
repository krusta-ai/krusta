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
//! - `connect(url)` opens a connection pool **and runs [`migrate`](PostgresStore::migrate)**,
//!   so the tables exist when it returns.
//! - `from_pool(pool)` reuses an existing [`PgPool`] and **does not** touch the schema: call
//!   `migrate()` yourself (once at startup is enough), or manage the schema with your own
//!   tool using the SQL in [`schema`].
//!
//! `migrate()` is idempotent and safe to run from several processes at once: it takes a
//! transaction-level advisory lock and only uses `CREATE ... IF NOT EXISTS`. Tables are
//! prefixed with `krusta_` and created unqualified, so they live in the first schema of the
//! connection's `search_path`; set `search_path` on the pool to isolate tenants or tests.
//!
//! [`PostgresVectorStore::migrate`] also runs `CREATE EXTENSION IF NOT EXISTS vector`, which
//! needs the privilege to create extensions the first time. The `vector` type must be
//! visible on the `search_path`.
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
//! use krusta_postgres::{PgPool, PostgresQueue, PostgresStore, PostgresVectorStore};
//!
//! # async fn run() -> krusta_core::Result<()> {
//! let pool = PgPool::connect("postgres://localhost/app")
//!     .await
//!     .map_err(krusta_core::Error::backend)?;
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
mod vector;

pub use queue::PostgresQueue;
pub use store::PostgresStore;
pub use vector::PostgresVectorStore;

/// Re-exported so applications build pools with the same `sqlx` version as this crate.
pub use sqlx;
/// Connection pool used by every backend of this crate.
pub use sqlx::PgPool;

use krusta_core::{Error, Result};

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

/// Wraps a driver error as a `backend` error.
// Takes the error by value so it can be passed to `map_err` directly.
#[allow(clippy::needless_pass_by_value)]
fn backend(err: sqlx::Error) -> Error {
    Error::backend(err)
}

/// Runs `sql` (several statements) in one transaction, holding the migration lock so
/// concurrent `CREATE ... IF NOT EXISTS` statements cannot race.
async fn migrate(pool: &PgPool, sql: &str) -> Result<()> {
    let mut tx = pool.begin().await.map_err(backend)?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    sqlx::raw_sql(sql)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
    tx.commit().await.map_err(backend)
}

/// Opens a pool for `url`.
async fn connect(url: &str) -> Result<PgPool> {
    PgPool::connect(url).await.map_err(backend)
}

/// Converts an unsigned count or position to the `BIGINT` Postgres stores.
fn to_i64(value: u64, what: &str) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::invalid_input(format!("{what} {value} is too large")))
}
