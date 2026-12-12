//! Postgres backends for [Krusta](https://krusta.ai).
//!
//! - [`PostgresStore`]: threads, messages, runs, checkpoints and queued-run records
//!   ([`Store`](krusta_core::connector::Store)), traces
//!   ([`TraceStore`](krusta_core::connector::TraceStore)), datasets
//!   ([`DatasetStore`](krusta_core::connector::DatasetStore)), scores and annotation queues
//!   ([`ScoreStore`](krusta_core::connector::ScoreStore)) and experiments
//!   ([`ExperimentStore`](krusta_core::connector::ExperimentStore)).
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
//! transaction-level advisory lock and applies, in one transaction per component, only the
//! migrations newer than the version recorded for that component in the
//! `krusta_schema_versions` table (one row per component: `store`, `vector`, `queue`,
//! `trace`, `dataset`, `score` and `experiment`, the trace, dataset, score and experiment
//! tables that [`PostgresStore::migrate`] applies after `store`). The first three store migrations only use `CREATE ... IF NOT EXISTS` or
//! `ADD COLUMN IF NOT EXISTS`, so databases created before versions were recorded are
//! adopted as they are. A database whose
//! recorded version is newer than this crate knows is an error instead of a guess.
//!
//! Every store key starts with the tenant (RFC 0011). Store version 4 moved the rows of
//! earlier releases to the tenant recorded in their owner (or a queued run's context), or
//! `default`, and rewrote those owners and contexts in the current shape; an earlier
//! tenant that is not a valid [`TenantId`](krusta_core::id::TenantId) fails the migration,
//! which rolls back. It replaces the primary keys of the store tables, so a foreign key
//! from an application table into them makes it fail too: drop the key first. Stop
//! processes running an earlier release before migrating: their reads are not bound to a
//! tenant. Vector version 2 does the same for the vector tables (existing indexes stay in
//! `default`), with the same caveats.
//!
//! Tables are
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
//!     assert_eq!(store.get_thread(&thread.tenant_id, &thread.id).await?, Some(thread));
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

mod annotation;
mod dataset;
mod experiment;
mod queue;
mod score;
mod store;
mod tls;
mod trace;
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

use deadpool_postgres::{
    Manager, ManagerConfig, PoolError, RecyclingMethod, Runtime, TimeoutType, Timeouts,
};
use krusta_core::{Error, ErrorCode, Result};
use tokio_postgres::Row;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, ToSql};

/// The plain SQL of each backend's migrations, for teams that manage their schema with
/// their own migration tool. Apply them in order: `STORE` is store version 1,
/// `STORE_THREAD_OWNER` version 2, `STORE_QUEUED_RUNS` version 3, `STORE_TENANT` version 4,
/// `STORE_RUN_CLAIMS` version 5, `STORE_CHECKPOINT_JOURNAL` version 6, `STORE_RUN_JOURNAL`
/// version 7. `VECTOR` is vector version 1 and `VECTOR_TENANT` version 2; `QUEUE` is queue
/// version 1; `TRACE` is trace version 1; `DATASET` is dataset version 1;
/// `SCORE` is score version 1 and `SCORE_ANNOTATION_QUEUES` version 2; `EXPERIMENT` is
/// experiment version 1.
/// After `STORE_TENANT`, check that every `tenant_id` it wrote is a valid
/// [`TenantId`](krusta_core::id::TenantId), as [`PostgresStore::migrate`] does.
pub mod schema {
    /// Tables of [`PostgresStore`](crate::PostgresStore) (store version 1).
    pub const STORE: &str = include_str!("sql/store.sql");
    /// Adds the `owner` column to `krusta_threads` (store version 2).
    pub const STORE_THREAD_OWNER: &str = include_str!("sql/store_0002_thread_owner.sql");
    /// Adds the `krusta_queued_runs` table (store version 3).
    pub const STORE_QUEUED_RUNS: &str = include_str!("sql/store_0003_queued_runs.sql");
    /// Keys every store table by tenant and adds `krusta_resources` (store version 4,
    /// RFC 0011). Existing rows move to the tenant recorded in their owner, or `default`.
    pub const STORE_TENANT: &str = include_str!("sql/store_0004_tenant.sql");
    /// Adds the `krusta_run_claims` and `krusta_leases` tables, the run claims and named
    /// leases of RFC 0012 (store version 5).
    pub const STORE_RUN_CLAIMS: &str = include_str!("sql/store_0005_run_claims.sql");
    /// Adds `journal_seq` and `state_version` to `krusta_checkpoints` (store version 6,
    /// RFC 0012).
    pub const STORE_CHECKPOINT_JOURNAL: &str =
        include_str!("sql/store_0006_checkpoint_journal.sql");
    /// Adds the `krusta_steps` table, the run journal of RFC 0012 (store version 7).
    pub const STORE_RUN_JOURNAL: &str = include_str!("sql/store_0007_run_journal.sql");
    /// Tables of [`PostgresVectorStore`](crate::PostgresVectorStore), including
    /// `CREATE EXTENSION IF NOT EXISTS vector`.
    pub const VECTOR: &str = include_str!("sql/vector.sql");
    /// Keys the vector tables by tenant (vector version 2, RFC 0011). Existing indexes
    /// and records stay in `default`.
    pub const VECTOR_TENANT: &str = include_str!("sql/vector_0002_tenant.sql");
    /// Tables of [`PostgresQueue`](crate::PostgresQueue).
    pub const QUEUE: &str = include_str!("sql/queue.sql");
    /// Trace tables of [`PostgresStore`](crate::PostgresStore), its
    /// [`TraceStore`](krusta_core::connector::TraceStore) (trace version 1, RFC 0013).
    pub const TRACE: &str = include_str!("sql/trace.sql");
    /// Dataset tables of [`PostgresStore`](crate::PostgresStore), its
    /// [`DatasetStore`](krusta_core::connector::DatasetStore) (dataset version 1, RFC 0017).
    pub const DATASET: &str = include_str!("sql/dataset.sql");
    /// Score table of [`PostgresStore`](crate::PostgresStore), its
    /// [`ScoreStore`](krusta_core::connector::ScoreStore) (score version 1, RFC 0017).
    pub const SCORE: &str = include_str!("sql/score.sql");
    /// Adds the annotation queue tables, `krusta_annotation_queues` and
    /// `krusta_queue_entries` (score version 2, RFC 0017).
    pub const SCORE_ANNOTATION_QUEUES: &str = include_str!("sql/score_0002_annotation_queues.sql");
    /// Experiment tables of [`PostgresStore`](crate::PostgresStore), its
    /// [`ExperimentStore`](krusta_core::connector::ExperimentStore) (experiment version 1,
    /// RFC 0017).
    pub const EXPERIMENT: &str = include_str!("sql/experiment.sql");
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

/// The server-side `statement_timeout` a pool from [`connect_pool`] sets when the URL sets
/// none: a statement (lock waits included) that runs longer is cancelled by the server.
const STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// The `statement_timeout` [`migrate`] sets for its own transaction, which may wait for
/// another process's migration and rewrite whole tables.
const MIGRATION_STATEMENT_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// How long sent data may stay unacknowledged before the kernel drops the connection
/// (`TCP_USER_TIMEOUT`), when the URL sets none.
const TCP_USER_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle time before the first TCP keepalive probe, in place of `tokio-postgres`'s 2 hours,
/// so a dead peer is noticed on an idle connection.
const KEEPALIVES_IDLE: Duration = Duration::from_secs(60);

/// `tokio-postgres`'s default [`KEEPALIVES_IDLE`].
const DEFAULT_KEEPALIVES_IDLE: Duration = Duration::from_secs(2 * 60 * 60);

/// A bound query parameter.
type Param<'a> = &'a (dyn ToSql + Sync);

/// Opens a pool of at most 10 connections to `url` (a `postgres://` URL or a libpq
/// `key=value` string) and checks that one connection succeeds. TLS follows the URL's
/// `sslmode` (see the [crate docs](crate#tls)).
///
/// Getting a connection from the pool fails with a `timeout` error instead of waiting
/// forever: after 30 seconds when all 10 connections are in use, and after 10 seconds when
/// opening a new connection hangs.
///
/// Once a connection is checked out, statements are bounded too, unless the URL sets its
/// own values:
///
/// - the server cancels a statement that runs (or waits for a lock) longer than 30 seconds
///   (`statement_timeout`, sent as `-c statement_timeout=30000` in the connection's
///   `options`), and the call fails with a `timeout` error; set another value with
///   `options=-c statement_timeout=<ms>` in the URL. Migrations allow 15 minutes;
/// - a connection whose sent data stays unacknowledged for 30 seconds is closed
///   (`tcp_user_timeout`, where the OS supports it), and TCP keepalives start after
///   60 seconds idle (`keepalives_idle`) instead of 2 hours, so a dead server is noticed.
///
/// For other limits, build the pool yourself with [`deadpool_postgres`].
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
    let (mut config, tls) = tokio::task::spawn_blocking(move || tls::config(&url))
        .await
        .map_err(Error::backend)??;
    bound_statements(&mut config);
    let pool = build_pool(config, tls, pool_timeouts())?;
    drop(pool.get().await.map_err(pool_error)?);
    Ok(pool)
}

/// Adds [`STATEMENT_TIMEOUT`], [`TCP_USER_TIMEOUT`] and [`KEEPALIVES_IDLE`] to `config`,
/// keeping each value the URL already sets.
fn bound_statements(config: &mut tokio_postgres::Config) {
    let options = config.get_options().unwrap_or_default();
    if !options.contains("statement_timeout") {
        let timeout = format!("-c statement_timeout={}", STATEMENT_TIMEOUT.as_millis());
        let options = if options.trim().is_empty() {
            timeout
        } else {
            format!("{options} {timeout}")
        };
        config.options(options);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(TCP_USER_TIMEOUT);
    }
    if config.get_keepalives_idle() == DEFAULT_KEEPALIVES_IDLE {
        config.keepalives_idle(KEEPALIVES_IDLE);
    }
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
        .map_err(Error::backend)
}

/// A group of tables that is migrated together and has its own schema version.
#[derive(Clone, Copy, Debug)]
enum Component {
    /// Tables of [`PostgresStore`].
    Store,
    /// Tables of [`PostgresVectorStore`].
    Vector,
    /// Tables of [`PostgresQueue`].
    Queue,
    /// Trace tables of [`PostgresStore`] (RFC 0013), versioned apart from its other
    /// tables so they can be managed (or dropped) on their own.
    Trace,
    /// Dataset tables of [`PostgresStore`] (RFC 0017), versioned apart like the traces.
    Dataset,
    /// Score and annotation queue tables of [`PostgresStore`] (RFC 0017), versioned apart
    /// like the datasets.
    Score,
    /// Experiment tables of [`PostgresStore`] (RFC 0017), versioned apart like the scores.
    Experiment,
}

impl Component {
    /// Key of the component in `krusta_schema_versions`.
    fn name(self) -> &'static str {
        match self {
            Self::Store => "store",
            Self::Vector => "vector",
            Self::Queue => "queue",
            Self::Trace => "trace",
            Self::Dataset => "dataset",
            Self::Score => "score",
            Self::Experiment => "experiment",
        }
    }

    /// The component's migrations, in order. Migration `i` (from 0) brings the component
    /// from version `i` to `i + 1`. Never edit one that has shipped: add a new one instead.
    ///
    /// Migration 1 only uses `IF NOT EXISTS`, so it also adopts databases created before
    /// versions were recorded.
    ///
    /// `krusta-laravel` tests its store on these store tables: a new store migration is also
    /// added to `KRUSTA_POSTGRES_STORE` in `krusta-laravel/src/store/tests/tenants.rs`.
    fn migrations(self) -> &'static [&'static str] {
        match self {
            Self::Store => &[
                schema::STORE,
                schema::STORE_THREAD_OWNER,
                schema::STORE_QUEUED_RUNS,
                schema::STORE_TENANT,
                schema::STORE_RUN_CLAIMS,
                schema::STORE_CHECKPOINT_JOURNAL,
                schema::STORE_RUN_JOURNAL,
            ],
            Self::Vector => &[schema::VECTOR, schema::VECTOR_TENANT],
            Self::Queue => &[schema::QUEUE],
            Self::Trace => &[schema::TRACE],
            Self::Dataset => &[schema::DATASET],
            Self::Score => &[schema::SCORE, schema::SCORE_ANNOTATION_QUEUES],
            Self::Experiment => &[schema::EXPERIMENT],
        }
    }

    /// For each migration that moved rows to tenants, the version it brings the component
    /// to and the tables whose `tenant_id` it computed.
    fn tenant_tables(self) -> &'static [(i64, &'static [&'static str])] {
        match self {
            Self::Store => &[(
                4,
                &[
                    "krusta_threads",
                    "krusta_runs",
                    "krusta_checkpoints",
                    "krusta_queued_runs",
                ],
            )],
            Self::Vector
            | Self::Queue
            | Self::Trace
            | Self::Dataset
            | Self::Score
            | Self::Experiment => &[],
        }
    }
}

/// Checks every tenant id a tenant migration wrote to `tables`. Earlier releases stored
/// tenants as free-form strings; a row moved to a tenant that
/// [`TenantId`](krusta_core::id::TenantId) rejects could never be read, so the migration
/// fails (and rolls back) instead, naming the table and value, for the operator to fix the
/// stored owner and migrate again.
async fn check_migrated_tenants(
    tx: &deadpool_postgres::Transaction<'_>,
    tables: &[&str],
) -> Result<()> {
    for table in tables {
        let rows = tx
            .query(&format!("SELECT DISTINCT tenant_id FROM {table}"), &[])
            .await
            .map_err(db_error)?;
        for row in &rows {
            let tenant: String = get(row, 0)?;
            if let Err(err) = krusta_core::id::TenantId::try_from(tenant.as_str()) {
                return Err(Error::new(
                    ErrorCode::Backend,
                    format!(
                        "cannot migrate {table} to tenants: `{tenant}`, recorded in an \
                         earlier owner, context or run body, is not a valid tenant id; fix it and \
                         migrate again"
                    ),
                )
                .with_source(err));
            }
        }
    }
    Ok(())
}

/// Table holding the schema version of each [`Component`].
const SCHEMA_VERSIONS: &str = "
CREATE TABLE IF NOT EXISTS krusta_schema_versions (
    component TEXT PRIMARY KEY,
    version   BIGINT NOT NULL CHECK (version >= 0)
);";

/// Applies the migrations of `component` newer than its recorded version, and records
/// the new version, in one transaction. Holds the migration lock so that concurrent
/// callers apply each migration once. A version newer than this crate knows (written by
/// a newer release) is an error instead of a guess.
async fn migrate(pool: &PgPool, component: Component) -> Result<()> {
    let migrations = component.migrations();
    let latest = i64::try_from(migrations.len()).map_err(Error::backend)?;
    let mut client = pool.get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    tx.batch_execute(&format!(
        "SET LOCAL statement_timeout = {}",
        MIGRATION_STATEMENT_TIMEOUT.as_millis()
    ))
    .await
    .map_err(db_error)?;
    tx.execute(
        "SELECT pg_advisory_xact_lock($1::BIGINT)",
        &[&MIGRATION_LOCK],
    )
    .await
    .map_err(db_error)?;
    tx.batch_execute(SCHEMA_VERSIONS).await.map_err(db_error)?;
    let current: i64 = tx
        .query_opt(
            "SELECT version FROM krusta_schema_versions WHERE component = $1",
            &[&component.name()],
        )
        .await
        .map_err(db_error)?
        .map(|row| get(&row, 0))
        .transpose()?
        .unwrap_or(0);
    if current == latest {
        // Nothing to apply; dropping the transaction rolls it back.
        return Ok(());
    }
    if current < 0 || current > latest {
        return Err(Error::new(
            ErrorCode::Backend,
            format!(
                "{} schema version {current} is not supported by this version of \
             krusta-postgres (latest is {latest})",
                component.name()
            ),
        ));
    }
    let applied = usize::try_from(current).map_err(Error::backend)?;
    for sql in &migrations[applied..] {
        tx.batch_execute(sql).await.map_err(db_error)?;
    }
    for (version, tables) in component.tenant_tables() {
        if current < *version {
            check_migrated_tenants(&tx, tables).await?;
        }
    }
    tx.execute(
        "INSERT INTO krusta_schema_versions (component, version) VALUES ($1, $2)
         ON CONFLICT (component) DO UPDATE SET version = EXCLUDED.version",
        &[&component.name(), &latest],
    )
    .await
    .map_err(db_error)?;
    tx.commit().await.map_err(db_error)
}

/// Runs a statement (prepared once per connection) and returns the number of rows changed.
async fn execute(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<u64> {
    let client = pool.get().await.map_err(pool_error)?;
    let statement = client.prepare_cached(sql).await.map_err(db_error)?;
    client.execute(&statement, params).await.map_err(db_error)
}

/// Runs a query (prepared once per connection) and returns all rows.
async fn query(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<Vec<Row>> {
    let client = pool.get().await.map_err(pool_error)?;
    let statement = client.prepare_cached(sql).await.map_err(db_error)?;
    client.query(&statement, params).await.map_err(db_error)
}

/// Runs a query (prepared once per connection) that returns at most one row.
async fn query_opt(pool: &PgPool, sql: &str, params: &[Param<'_>]) -> Result<Option<Row>> {
    let client = pool.get().await.map_err(pool_error)?;
    let statement = client.prepare_cached(sql).await.map_err(db_error)?;
    client.query_opt(&statement, params).await.map_err(db_error)
}

/// Maps an error from Postgres: a statement the server cancelled (`query_canceled`,
/// SQLSTATE 57014, raised by `statement_timeout`) is [`ErrorCode::Timeout`], anything
/// else [`ErrorCode::Backend`].
fn db_error(err: tokio_postgres::Error) -> Error {
    if err.code() == Some(&SqlState::QUERY_CANCELED) {
        Error::new(ErrorCode::Timeout, "Postgres cancelled the statement").with_source(err)
    } else {
        Error::backend(err)
    }
}

/// Maps an error getting a connection from the pool: running out of time waiting for a
/// free connection or opening a new one is [`ErrorCode::Timeout`], anything else (the
/// server refused the connection, for example) is [`ErrorCode::Backend`].
fn pool_error(err: PoolError) -> Error {
    match err {
        PoolError::Timeout(kind) => {
            let what = match kind {
                TimeoutType::Wait => "waiting for a free Postgres connection",
                TimeoutType::Create => "opening a Postgres connection",
                TimeoutType::Recycle => "recycling a Postgres connection",
            };
            Error::new(ErrorCode::Timeout, format!("timed out {what}")).with_source(err)
        }
        _ => Error::backend(err),
    }
}

/// Runs CPU-heavy work (decoding stored JSON, building records) on the blocking thread
/// pool, off the runtime (AGENTS.md rule 13).
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| Error::internal("work on the blocking pool failed").with_source(err))?
}

/// [`MAX_PAGE_BYTES`](krusta_core::page::MAX_PAGE_BYTES) as a SQL parameter. Queries of
/// large records keep a row only while the rows before it fit in this budget, or among
/// the first two (so an oversized first row still gets a next cursor): the same rows a
/// reader that stops at the budget would see, so the database sends no more.
#[expect(
    clippy::cast_possible_wrap,
    reason = "8 MiB fits in i64; the assertion below keeps it so"
)]
const PAGE_BYTES: i64 = krusta_core::page::MAX_PAGE_BYTES as i64;
const _: () = assert!(PAGE_BYTES > 0);

/// Reads column `idx` of `row`.
fn get<'a, T: FromSql<'a>>(row: &'a Row, idx: usize) -> Result<T> {
    row.try_get(idx).map_err(Error::backend)
}

/// Converts an unsigned count or position to the `BIGINT` Postgres stores.
fn to_i64(value: u64, what: &str) -> Result<i64> {
    i64::try_from(value).map_err(|err| {
        Error::invalid_input(format!("{what} {value} is too large")).with_source(err)
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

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
        let Ok(Err(err)) = result else {
            panic!("connect_pool did not time out");
        };
        assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
        assert!(start.elapsed() >= CREATE_TIMEOUT);
    }

    #[test]
    fn pool_timeouts_are_timeout_errors() {
        for kind in [TimeoutType::Wait, TimeoutType::Create, TimeoutType::Recycle] {
            let err = pool_error(PoolError::Timeout(kind));
            assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
            assert!(std::error::Error::source(&err).is_some());
        }
        assert_eq!(pool_error(PoolError::Closed).code(), ErrorCode::Backend);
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
    fn statements_are_bounded_by_default() {
        let (mut config, _) = tls::config("postgres://localhost/app").unwrap();
        bound_statements(&mut config);
        assert_eq!(config.get_options(), Some("-c statement_timeout=30000"));
        assert_eq!(config.get_tcp_user_timeout(), Some(&TCP_USER_TIMEOUT));
        assert_eq!(config.get_keepalives_idle(), KEEPALIVES_IDLE);
    }

    #[test]
    fn timeouts_set_in_the_url_are_kept() {
        let (mut config, _) = tls::config(
            "host=localhost options='-c search_path=app -c statement_timeout=5000' \
             tcp_user_timeout=7 keepalives_idle=9",
        )
        .unwrap();
        bound_statements(&mut config);
        assert_eq!(
            config.get_options(),
            Some("-c search_path=app -c statement_timeout=5000")
        );
        assert_eq!(
            config.get_tcp_user_timeout(),
            Some(&Duration::from_millis(7))
        );
        assert_eq!(config.get_keepalives_idle(), Duration::from_secs(9));
    }

    #[test]
    fn other_options_get_the_statement_timeout_added() {
        let (mut config, _) = tls::config("host=localhost options='-c search_path=app'").unwrap();
        bound_statements(&mut config);
        assert_eq!(
            config.get_options(),
            Some("-c search_path=app -c statement_timeout=30000")
        );
    }

    /// `KRUSTA_TEST_POSTGRES_URL` with `options` added, or `None` (and a note) without it.
    #[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
    fn test_url_with_options(options: &str) -> Option<String> {
        let Ok(url) = std::env::var("KRUSTA_TEST_POSTGRES_URL") else {
            eprintln!("skipped: set KRUSTA_TEST_POSTGRES_URL to run the Postgres tests");
            return None;
        };
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            let separator = if url.contains('?') { '&' } else { '?' };
            let options = options.replace(' ', "%20").replace('=', "%3D");
            Some(format!("{url}{separator}options={options}"))
        } else {
            Some(format!("{url} options='{options}'"))
        }
    }

    #[tokio::test]
    async fn a_pool_from_connect_pool_has_a_statement_timeout() {
        let Some(url) = test_url_with_options("-c application_name=krusta_test") else {
            return;
        };
        let pool = connect_pool(&url).await.unwrap();
        let row = query_opt(&pool, "SHOW statement_timeout", &[])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(get::<String>(&row, 0).unwrap(), "30s");
    }

    #[tokio::test]
    async fn a_statement_that_runs_too_long_fails_with_timeout() {
        let Some(url) = test_url_with_options("-c statement_timeout=200") else {
            return;
        };
        let pool = connect_pool(&url).await.unwrap();
        let start = Instant::now();
        let err = query(&pool, "SELECT pg_sleep(5)", &[]).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
        assert!(start.elapsed() < Duration::from_secs(4));
    }

    #[test]
    fn connect_pool_sets_wait_and_create_timeouts() {
        let timeouts = pool_timeouts();
        assert_eq!(timeouts.wait, Some(WAIT_TIMEOUT));
        assert_eq!(timeouts.create, Some(CREATE_TIMEOUT));
    }
}
