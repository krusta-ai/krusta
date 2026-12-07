//! [`LaravelStore`]: a Krusta store on the app's own database connection.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::claim::{ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim};
use krusta_core::connector::{
    Checkpoint, QueuedRun, Resource, RunStore, Thread, ThreadStore, decode_stored,
    ensure_same_tenant, resource_owner_key,
};
use krusta_core::id::{LeaseName, ResourceId, RunId, TenantId, ThreadId, WorkerId};
use krusta_core::journal::StepRecord;
use krusta_core::message::Message;
use krusta_core::page::{MessageCursor, Page, PageRequest, ThreadCursor};
use krusta_core::principal::{PrincipalKey, StoredOwner};
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use laravel::db::{self, AnyConnection, AnyRow, AnyTransaction, Driver, Json, Value};
use serde_json::Map;

/// The `UPDATE` of [`RunStore::transition_run`] on `$executor` (a connection or a
/// transaction): replaces run `$id` of `$tenant` with `$to` when its stored status is
/// `$from`. The status is a top-level string of the stored run (`RunStatus::as_str`).
///
/// Defined before `mod claims;`, which uses it: a `macro_rules!` is visible only below
/// its definition. A macro rather than a function because `query!` takes the SQL as a
/// literal and runs on a connection or a transaction alike.
macro_rules! transition_query {
    ($executor:expr, $dialect:expr, $tenant:expr, $id:expr, $from:expr, $to:expr) => {{
        let (tenant, id) = ($tenant.as_str(), $id.as_str());
        let from = $from.as_str();
        let body = ::laravel::db::Value::json($to);
        match $dialect {
            $crate::store::Dialect::Postgres => ::laravel::db::query!(
                $executor,
                "UPDATE krusta_runs SET body = {body} \
                 WHERE tenant_id = {tenant} AND id = {id} AND body ->> 'status' = {from}"
            ),
            // `JSON_UNQUOTE(JSON_EXTRACT(...))`: MariaDB has no `->>`.
            $crate::store::Dialect::MySql => ::laravel::db::query!(
                $executor,
                "UPDATE krusta_runs SET body = {body} \
                 WHERE tenant_id = {tenant} AND id = {id} \
                   AND JSON_UNQUOTE(JSON_EXTRACT(body, '$.status')) = {from}"
            ),
            $crate::store::Dialect::Sqlite => ::laravel::db::query!(
                $executor,
                "UPDATE krusta_runs SET body = {body} \
                 WHERE tenant_id = {tenant} AND id = {id} \
                   AND json_extract(body, '$.status') = {from}"
            ),
        }
    }};
}

/// Returns the `Err` of a domain check from a transaction callback, which answers
/// `laravel::Result<Result<T>>`: the outer error is the database's (it rolls back and may
/// retry), the inner one the store's answer. Each callback writes only after its last check,
/// so committing after an inner error writes nothing. Defined before `mod claims;` and
/// `mod journal;`, which use it.
macro_rules! check {
    ($result:expr) => {
        match $result {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        }
    };
}

mod claims;
mod journal;
pub(crate) mod schema;
#[cfg(test)]
mod tests;

laravel::db::migrations!(pub(crate) fn migrations = "database/migrations");

/// Attempts of a write transaction that the database cancels for a deadlock, a
/// serialization failure or a busy SQLite file (`transaction_with_attempts`).
const ATTEMPTS: u32 = 3;

/// Rows written by one `INSERT` in [`append_messages`](ThreadStore::append_messages). Each row
/// binds 3 values, far below the parameter limits of every driver (SQLite: 32,766).
const MESSAGE_CHUNK: usize = 500;

/// A [`Store`](krusta_core::connector::Store) on a Laravel Rust database connection
/// (PostgreSQL, MySQL, MariaDB or SQLite), sharing the app's pool.
///
/// The tables come from the package migrations, which [`KrustaServiceProvider`] registers
/// and `laravel migrate` runs: `krusta_threads`, `krusta_messages`, `krusta_runs`,
/// `krusta_checkpoints`, `krusta_queued_runs`, `krusta_resources`, `krusta_run_claims`,
/// `krusta_leases` and `krusta_steps`. On PostgreSQL they match the tables of
/// `krusta-postgres`, so an app can switch between the two stores on one database.
///
/// - Every table is keyed by tenant first (RFC 0011): each method works in one tenant, and
///   the same id in two tenants names two records.
/// - Resources (`put_resource`, `get_resource`) are JSON documents keyed by tenant, owner
///   key and id.
/// - Messages are numbered per thread. `append_messages` runs in one transaction that
///   locks the thread row, so it writes all messages or none and concurrent appends never
///   interleave.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(tenant_id, run_id, seq)`: of two writers racing on the same `seq`, exactly one wins and the
///   other gets `conflict`. On MySQL and MariaDB such a race can deadlock; the store
///   retries the insert (3 attempts) so the loser sees the winner's row.
/// - `transition_run` is one conditional `UPDATE ... WHERE id = ? AND <stored status> = ?`
///   (the status read from the stored JSON), so the database compares and replaces in one
///   atomic step; the affected-row count says whether it did. On MySQL and MariaDB the count
///   is of matched rows, not changed ones (sqlx's `CLIENT_FOUND_ROWS`, on by default and
///   kept by Laravel Rust), so a transition that writes the same run again still answers
///   `true`. A connection built with `found_rows(false)` would answer `false` there.
/// - Run claims (RFC 0012) are one row per run in `krusta_run_claims`, kept after a release
///   so generations keep growing. Every claim method that reads before it writes runs in
///   one transaction (retried like checkpoints) that locks what it reads: `claim_run` and
///   `transition_fenced_run` the run row, then the claim row; `renew_claim` and
///   `put_fenced_checkpoint` the claim row. So a takeover and a fenced write never
///   interleave, and of several workers claiming one run, exactly one wins. SQLite has no
///   row locks: there the transaction takes the database's write lock first. Expiry is read
///   from the database clock on PostgreSQL, MySQL and MariaDB, and from the process clock
///   on SQLite. Named leases are rows of `krusta_leases`.
/// - The run journal (RFC 0012) is one row per record in `krusta_steps`, which references
///   its run. Each journal write runs in one transaction (retried like checkpoints) that holds
///   the claim row of its fence with a shared lock until it commits; `begin_step` and
///   `finish_step` lock the run row first, in the order of `claim_run`, which also
///   serializes the writers of one run's journal. `retry_step` and `finish_step` update a
///   record only while it is `started` at the expected attempt, so of two writers racing on
///   one `seq` or attempt exactly one wins. `retry_step` starts the new attempt at the
///   database clock (the process clock on SQLite).
/// - Queued-run records (`put_queued_run`, ...) are one JSON document per run id in
///   `krusta_queued_runs`, independent of `krusta_runs` (no foreign key): like checkpoints,
///   they are never deleted with a run, only by `delete_queued_run`.
/// - Pagination uses keyset cursors (stable while rows are added).
/// - Reads go to the connection's writer, so a read always sees the store's own writes,
///   even when the app sends its reads to replicas.
/// - Queries made while the current task has a Laravel transaction open on the same
///   connection join that transaction, like the app's own queries. Inside one, write
///   transactions become savepoints and are not retried, so a MySQL deadlock is returned
///   as `backend` (and `InnoDB` rolls back the enclosing transaction).
///
/// Timeouts and pool sizes are the connection's own (`acquire_timeout` and
/// `max_connections` in `src/config/database.rs`). A call that runs out of time fails with
/// [`ErrorCode::Timeout`]: getting a connection past `acquire_timeout`, a statement
/// PostgreSQL cancelled (`statement_timeout`), a MySQL or MariaDB lock wait past
/// `innodb_lock_wait_timeout`, and SQLite still busy after its busy timeout (the last two
/// after the retries of a write that retries). Every other database error is
/// [`ErrorCode::Backend`].
/// Cloning is cheap: clones share the connection's pools.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use krusta_core::connector::Store;
/// use krusta_laravel::LaravelStore;
///
/// // Inside a booted Laravel Rust app, such as a service factory.
/// fn store() -> krusta_core::Result<Arc<dyn Store>> {
///     Ok(Arc::new(LaravelStore::default_connection()?))
/// }
/// ```
///
/// [`KrustaServiceProvider`]: crate::KrustaServiceProvider
#[derive(Clone)]
pub struct LaravelStore {
    connection: AnyConnection,
}

impl fmt::Debug for LaravelStore {
    /// Shows the driver and the connection name, never the configuration (it may hold
    /// credentials).
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LaravelStore")
            .field("driver", &self.connection.driver())
            .field("connection", &self.connection.name())
            .finish()
    }
}

impl LaravelStore {
    /// A store on the app's default database connection.
    ///
    /// Call it inside a booted Laravel Rust app, for example in a service factory. Opens
    /// nothing: the pool connects on the first query.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside a Laravel Rust app, or when the default connection is not
    /// defined or its driver's feature is not enabled.
    pub fn default_connection() -> Result<Self> {
        ensure_app("LaravelStore::default_connection")?;
        db::default_connection().map(Self::new).map_err(|error| {
            Error::invalid_input("the default database connection is unavailable")
                .with_source(error)
        })
    }

    /// A store on the connection named `name` in `src/config/database.rs`.
    ///
    /// Call it inside a booted Laravel Rust app, for example in a service factory. Opens
    /// nothing: the pool connects on the first query.
    ///
    /// # Errors
    ///
    /// `invalid_input` outside a Laravel Rust app, or when no connection is named `name` or
    /// its driver's feature is not enabled.
    pub fn connection(name: &str) -> Result<Self> {
        ensure_app("LaravelStore::connection")?;
        db::connection(name).map(Self::new).map_err(|error| {
            Error::invalid_input(format!("database connection `{name}` is unavailable"))
                .with_source(error)
        })
    }

    /// Wraps a connection handle. Kept private: the RFC 0007 constructors resolve the
    /// connection from the app, and tests build one without an app.
    fn new(connection: AnyConnection) -> Self {
        Self { connection }
    }

    fn dialect(&self) -> Dialect {
        Dialect::of(self.connection.driver())
    }
}

/// Fails outside a Laravel Rust app, where `laravel::db` would panic.
fn ensure_app(caller: &str) -> Result<()> {
    if laravel::context::Context::current().is_some() {
        Ok(())
    } else {
        Err(Error::invalid_input(format!(
            "{caller} must be called inside a Laravel Rust app (a request, command, job or \
             service factory)"
        )))
    }
}

/// Where the SQL of the store differs between databases.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Dialect {
    /// PostgreSQL: `ON CONFLICT`, `UPDATE ... RETURNING`.
    Postgres,
    /// MySQL and MariaDB: `ON DUPLICATE KEY`, no `UPDATE ... RETURNING`.
    MySql,
    /// SQLite: `ON CONFLICT`, `UPDATE ... RETURNING`.
    Sqlite,
}

impl Dialect {
    const fn of(driver: Driver) -> Self {
        match driver {
            Driver::Postgres => Self::Postgres,
            Driver::MySql | Driver::MariaDb => Self::MySql,
            Driver::Sqlite => Self::Sqlite,
        }
    }
}

/// A database failure: the store's own SQL is fixed, so every error is the backend's,
/// except one that ran out of time, which is [`ErrorCode::Timeout`] (see [`timed_out`]).
fn backend(error: laravel::Error) -> Error {
    match timed_out(&error) {
        Some(what) => {
            Error::new(ErrorCode::Timeout, format!("timed out {what}")).with_source(error)
        }
        None => Error::backend(error),
    }
}

/// What `error` timed out doing, when it is one of the database's timeouts:
///
/// - no connection could be taken from the pool or opened within the connection's
///   `acquire_timeout` (`PoolTimedOut`);
/// - PostgreSQL cancelled a statement (`query_canceled`, SQLSTATE 57014, raised by
///   `statement_timeout`, and also by an explicit cancel, which this cannot tell apart);
/// - MySQL or MariaDB gave up waiting for a row lock (error 1205,
///   `innodb_lock_wait_timeout`);
/// - SQLite was still locked by another connection after its busy timeout (`SQLITE_BUSY`).
fn timed_out(error: &laravel::Error) -> Option<&'static str> {
    use laravel::db::sqlx;

    let error = error.downcast_ref::<sqlx::Error>()?;
    if matches!(error, sqlx::Error::PoolTimedOut) {
        return Some("getting a database connection");
    }
    let database = error.as_database_error()?;
    #[cfg(feature = "postgres")]
    if database
        .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
        .is_some_and(|error| error.code() == "57014")
    {
        return Some("running a statement: PostgreSQL cancelled it");
    }
    #[cfg(feature = "mysql")]
    if database
        .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
        .is_some_and(|error| error.number() == 1205)
    {
        return Some("waiting for a row lock");
    }
    #[cfg(feature = "sqlite")]
    if database
        .try_downcast_ref::<sqlx::sqlite::SqliteError>()
        .and_then(sqlx::error::DatabaseError::code)
        .and_then(|code| code.parse::<i32>().ok())
        // An extended result code keeps its primary code in the low byte.
        .is_some_and(|code| code & 0xff == SQLITE_BUSY)
    {
        return Some("waiting for another connection to release the SQLite database");
    }
    None
}

/// SQLite's primary result code for a database locked by another connection.
#[cfg(feature = "sqlite")]
const SQLITE_BUSY: i32 = 5;

fn get<T: db::Decode>(row: &AnyRow, index: usize) -> Result<T> {
    row.try_get(index).map_err(backend)
}

fn to_i64(value: usize, what: &str) -> Result<i64> {
    i64::try_from(value).map_err(|err| {
        Error::invalid_input(format!("{what} {value} is too large")).with_source(err)
    })
}

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order:
/// `id, resource_id, title, metadata, created_at, owner, tenant_id`.
fn thread_from_row(row: &AnyRow) -> Result<Thread> {
    let Json(metadata): Json<Map<String, serde_json::Value>> = get(row, 3)?;
    Ok(Thread {
        id: decode_stored::<ThreadId>(get(row, 0)?, "thread id", "LaravelStore")?,
        tenant_id: decode_stored::<TenantId>(get(row, 6)?, "tenant id", "LaravelStore")?,
        resource_id: decode_stored::<ResourceId>(get(row, 1)?, "resource id", "LaravelStore")?,
        title: get(row, 2)?,
        metadata,
        created_at: Timestamp(get(row, 4)?),
        owner: get::<Option<Json<StoredOwner>>>(row, 5)?.and_then(|Json(StoredOwner(owner))| owner),
    })
}

/// One row of `krusta_messages`, for the multi-row `INSERT` of `append_messages`.
struct MessageRow<'a> {
    tenant_id: &'a str,
    thread_id: &'a str,
    position: i64,
    body: Value<'static>,
}

#[async_trait]
impl ThreadStore for LaravelStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let conn = &self.connection;
        let tenant = thread.tenant_id.as_str();
        let (id, resource_id) = (thread.id.as_str(), thread.resource_id.as_str());
        let title = thread.title.as_deref();
        let metadata = Value::json(&thread.metadata);
        let created_at = thread.created_at.as_millis();
        // SQL NULL, not JSON `null`, for a thread without an owner.
        let owner = thread.owner.as_ref().map_or(Value::Json(None), Value::json);
        let result = match self.dialect() {
            // `DO NOTHING` instead of an error: on PostgreSQL a failed statement would also
            // abort a Laravel transaction that the caller has open on this connection.
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "INSERT INTO krusta_threads \
                 (tenant_id, id, resource_id, title, metadata, created_at, owner) \
                 VALUES ({tenant}, {id}, {resource_id}, {title}, {metadata}, {created_at}, \
                         {owner}) \
                 ON CONFLICT (tenant_id, id) DO NOTHING"
            ),
            // A plain insert that the primary key rejects: an `ON DUPLICATE KEY` no-op cannot
            // be told apart, because sqlx's CLIENT_FOUND_ROWS counts it as one affected row.
            // A failed statement does not abort a MySQL transaction.
            Dialect::MySql => db::query!(
                conn,
                "INSERT INTO krusta_threads \
                 (tenant_id, id, resource_id, title, metadata, created_at, owner) \
                 VALUES ({tenant}, {id}, {resource_id}, {title}, {metadata}, {created_at}, \
                         {owner})"
            ),
        }
        .insert()
        .await;
        let conflict = || Error::conflict(format!("thread `{}` already exists", thread.id));
        match result {
            Ok(result) if result.rows_affected() == 1 => Ok(()),
            Ok(_) => Err(conflict()),
            // MySQL and MariaDB: the plain insert hit the primary key.
            Err(error) if db::is_unique_violation(&error) => Err(conflict().with_source(error)),
            Err(error) => Err(backend(error)),
        }
    }

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        let conn = &self.connection;
        let (tenant, id) = (tenant.as_str(), id.as_str());
        db::query!(
            conn,
            "SELECT id, resource_id, title, metadata, created_at, owner, tenant_id \
             FROM krusta_threads WHERE tenant_id = {tenant} AND id = {id}"
        )
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?
        .as_ref()
        .map(thread_from_row)
        .transpose()
    }

    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let after = page
            .cursor
            .as_deref()
            .map(ThreadCursor::try_from)
            .transpose()?;
        let conn = &self.connection;
        let (tenant, resource) = (tenant.as_str(), resource.as_str());
        let limit = page.limit_plus_one();
        // Newest first, the id breaks ties, served by the index on
        // (tenant_id, resource_id, created_at DESC, id). Ties follow the column's
        // collation: bytes on SQLite and MySQL (`utf8mb4_bin`), the database's default on
        // PostgreSQL (like `krusta-postgres`). The cursor compares with the same collation,
        // so pages never skip or repeat a thread.
        let query = match &after {
            None => db::query!(
                conn,
                "SELECT id, resource_id, title, metadata, created_at, owner, tenant_id \
                 FROM krusta_threads WHERE tenant_id = {tenant} AND resource_id = {resource} \
                 ORDER BY created_at DESC, id ASC LIMIT {limit}"
            ),
            Some(ThreadCursor { created_at, id }) => {
                let created_at = created_at.as_millis();
                db::query!(
                    conn,
                    "SELECT id, resource_id, title, metadata, created_at, owner, tenant_id \
                     FROM krusta_threads WHERE tenant_id = {tenant} AND resource_id = {resource} \
                       AND (created_at < {created_at} \
                            OR (created_at = {created_at} AND id > {id})) \
                     ORDER BY created_at DESC, id ASC LIMIT {limit}"
                )
            }
        };
        let rows = query
            .use_write_connection()
            .select()
            .await
            .map_err(backend)?;
        let threads = rows
            .iter()
            .map(thread_from_row)
            .collect::<Result<Vec<_>>>()?;
        let (items, next_cursor) =
            page.split_overfetch(threads, |thread| ThreadCursor::after(thread).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        let (tenant, id) = (tenant.as_str(), id.as_str());
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // The thread first: deleting its row waits for an append in progress (which
                // holds the row lock) to commit, so its messages are deleted too. Messages are
                // deleted explicitly because SQLite enforces `ON DELETE CASCADE` only with
                // foreign keys on.
                db::query!(
                    tx,
                    "DELETE FROM krusta_threads WHERE tenant_id = {tenant} AND id = {id}"
                )
                .delete()
                .await?;
                db::query!(
                    tx,
                    "DELETE FROM krusta_messages WHERE tenant_id = {tenant} AND thread_id = {id}"
                )
                .delete()
                .await?;
                Ok(())
            })
            .await
            .map_err(backend)
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        let count = to_i64(messages.len(), "message count")?;
        let (tenant_id, thread_id) = (tenant.as_str(), thread.as_str());
        let appended = self
            .connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // Reserves `count` positions and locks the thread row until commit, so appends
                // to one thread are serialized and positions follow commit order. The update
                // comes first so that a SQLite transaction takes the write lock right away.
                db::query!(
                    tx,
                    "UPDATE krusta_threads SET next_message = next_message + {count} \
                     WHERE tenant_id = {tenant_id} AND id = {thread_id}"
                )
                .update()
                .await?;
                // Read back in the same transaction (MySQL has no `UPDATE ... RETURNING`).
                let next: Option<i64> = db::query!(
                    tx,
                    "SELECT next_message FROM krusta_threads \
                     WHERE tenant_id = {tenant_id} AND id = {thread_id}"
                )
                .scalar()
                .await?;
                let Some(next) = next else {
                    return Ok(false);
                };
                let positions = (next - count)..;
                let mut rows = positions
                    .zip(messages)
                    .map(|(position, message)| MessageRow {
                        tenant_id,
                        thread_id,
                        position,
                        body: Value::json(message),
                    });
                loop {
                    let chunk = rows.by_ref().take(MESSAGE_CHUNK).collect::<Vec<_>>();
                    if chunk.is_empty() {
                        return Ok(true);
                    }
                    db::query!(
                        tx,
                        "INSERT INTO krusta_messages (tenant_id, thread_id, position, body) \
                         VALUES {...chunk(tenant_id, thread_id, position, body)}"
                    )
                    .insert()
                    .await?;
                }
            })
            .await
            .map_err(backend)?;
        if appended {
            Ok(())
        } else {
            Err(Error::not_found("thread", thread))
        }
    }

    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        let after = page
            .cursor
            .as_deref()
            .map(MessageCursor::try_from)
            .transpose()?;
        let conn = &self.connection;
        let (tenant, thread) = (tenant.as_str(), thread.as_str());
        let limit = page.limit_plus_one();
        // Seeks the primary key (tenant_id, thread_id, position).
        let query = match after {
            None => db::query!(
                conn,
                "SELECT position, body FROM krusta_messages \
                 WHERE tenant_id = {tenant} AND thread_id = {thread} \
                 ORDER BY position LIMIT {limit}"
            ),
            Some(MessageCursor(position)) => db::query!(
                conn,
                "SELECT position, body FROM krusta_messages \
                 WHERE tenant_id = {tenant} AND thread_id = {thread} AND position > {position} \
                 ORDER BY position LIMIT {limit}"
            ),
        };
        let rows = query
            .use_write_connection()
            .select()
            .await
            .map_err(backend)?
            .iter()
            .map(|row| {
                let Json(message): Json<Message> = get(row, 1)?;
                Ok((get::<i64>(row, 0)?, message))
            })
            .collect::<Result<Vec<_>>>()?;
        let (rows, next_cursor) =
            page.split_overfetch(rows, |(position, _)| MessageCursor(*position).to_string());
        let items = rows.into_iter().map(|(_, message)| message).collect();
        Ok(Page { items, next_cursor })
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner_key = resource.owner_key()?;
        let conn = &self.connection;
        let (tenant, id) = (resource.tenant_id.as_str(), resource.id.as_str());
        let owner_key = owner_key.as_str();
        let body = Value::json(resource);
        match self.dialect() {
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "INSERT INTO krusta_resources (tenant_id, owner_key, id, body) \
                 VALUES ({tenant}, {owner_key}, {id}, {body}) \
                 ON CONFLICT (tenant_id, owner_key, id) DO UPDATE SET body = excluded.body"
            ),
            Dialect::MySql => db::query!(
                conn,
                "INSERT INTO krusta_resources (tenant_id, owner_key, id, body) \
                 VALUES ({tenant}, {owner_key}, {id}, {body}) \
                 ON DUPLICATE KEY UPDATE body = VALUES(body)"
            ),
        }
        .statement()
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let conn = &self.connection;
        let (tenant, owner_key, id) = (tenant.as_str(), resource_owner_key(owner), id.as_str());
        let row = db::query!(
            conn,
            "SELECT body FROM krusta_resources \
             WHERE tenant_id = {tenant} AND owner_key = {owner_key} AND id = {id}"
        )
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?;
        row.map(|row| get::<Json<Resource>>(&row, 0).map(|Json(resource)| resource))
            .transpose()
    }
}

#[async_trait]
impl RunStore for LaravelStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        let conn = &self.connection;
        let (tenant, id) = (run.tenant_id.as_str(), run.id.as_str());
        let body = Value::json(run);
        match self.dialect() {
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "INSERT INTO krusta_runs (tenant_id, id, body) VALUES ({tenant}, {id}, {body}) \
                 ON CONFLICT (tenant_id, id) DO UPDATE SET body = excluded.body"
            ),
            // `VALUES(body)` works on MySQL and MariaDB alike (MariaDB has no row alias).
            Dialect::MySql => db::query!(
                conn,
                "INSERT INTO krusta_runs (tenant_id, id, body) VALUES ({tenant}, {id}, {body}) \
                 ON DUPLICATE KEY UPDATE body = VALUES(body)"
            ),
        }
        .statement()
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let conn = &self.connection;
        let (tenant, id) = (tenant.as_str(), id.as_str());
        let row = db::query!(
            conn,
            "SELECT body FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id}"
        )
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?;
        row.map(|row| get::<Json<Run>>(&row, 0).map(|Json(run)| run))
            .transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        let numbers = checkpoint_numbers(checkpoint)?;
        let dialect = self.dialect();
        // In a transaction only to retry it: on MySQL two writers racing on the same `seq`
        // can deadlock on the primary key, and the retry then sees the winner's row.
        let result = self
            .connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                insert_checkpoint(tx, dialect, tenant.as_str(), checkpoint, numbers)
                    .await
                    .map(Ok)
            })
            .await;
        checkpoint_written(result, checkpoint)
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let conn = &self.connection;
        let (tenant, run_id) = (tenant.as_str(), run.as_str());
        let row = db::query!(
            conn,
            "SELECT seq, state, created_at, journal_seq, state_version FROM krusta_checkpoints \
             WHERE tenant_id = {tenant} AND run_id = {run_id} \
             ORDER BY seq DESC LIMIT 1"
        )
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?;
        row.map(|row| {
            let Json(state): Json<serde_json::Value> = get(&row, 1)?;
            let journal_seq: Option<i64> = get(&row, 3)?;
            Ok(Checkpoint {
                run_id: run.clone(),
                seq: stored_number(get(&row, 0)?, "checkpoint seq")?,
                state,
                created_at: Timestamp(get(&row, 2)?),
                journal_seq: journal_seq
                    .map(|seq| stored_number(seq, "checkpoint journal_seq"))
                    .transpose()?,
                state_version: stored_number(get(&row, 4)?, "checkpoint state_version")?,
            })
        })
        .transpose()
    }

    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        let conn = &self.connection;
        // One statement: the database compares the stored status and replaces the body
        // atomically, under the row lock it takes for the update.
        let updated = transition_query!(conn, self.dialect(), tenant, id, from, to)
            .update()
            .await
            .map_err(backend)?;
        // The primary key matches at most one row. MySQL counts matched rows (see the type's
        // docs), so writing an identical run is still `1`.
        Ok(updated == 1)
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        let conn = &self.connection;
        let (tenant, id) = (tenant.as_str(), id.as_str());
        let body = Value::json(queued);
        match self.dialect() {
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
                 VALUES ({tenant}, {id}, {body}) \
                 ON CONFLICT (tenant_id, run_id) DO UPDATE SET body = excluded.body"
            ),
            Dialect::MySql => db::query!(
                conn,
                "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
                 VALUES ({tenant}, {id}, {body}) \
                 ON DUPLICATE KEY UPDATE body = VALUES(body)"
            ),
        }
        .statement()
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        let conn = &self.connection;
        let (tenant, id) = (tenant.as_str(), id.as_str());
        let row = db::query!(
            conn,
            "SELECT body FROM krusta_queued_runs WHERE tenant_id = {tenant} AND run_id = {id}"
        )
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?;
        // A body that is not a `QueuedRun` fails to decode: `backend`, with the cause.
        row.map(|row| get::<Json<QueuedRun>>(&row, 0).map(|Json(queued)| queued))
            .transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        let conn = &self.connection;
        let (tenant, id) = (tenant.as_str(), id.as_str());
        db::query!(
            conn,
            "DELETE FROM krusta_queued_runs WHERE tenant_id = {tenant} AND run_id = {id}"
        )
        .delete()
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        self.claim(tenant, id, owner, ttl).await
    }

    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        self.renew(tenant, fence, ttl).await
    }

    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        self.release(tenant, fence).await
    }

    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        self.fenced_checkpoint(tenant, checkpoint, fence).await
    }

    async fn transition_fenced_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
        fence: &Fence,
    ) -> Result<bool> {
        self.transition_fenced(tenant, id, from, to, fence).await
    }

    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        self.lapsed_claims(grace, after, limit).await
    }

    async fn hold_lease(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        self.hold(name, owner, ttl).await
    }

    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        self.free_lease(name, owner).await
    }

    async fn begin_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        self.begin(tenant, record, fence).await
    }

    async fn retry_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
        expected_attempt: u32,
        fence: &Fence,
    ) -> Result<()> {
        self.retry(tenant, run, seq, expected_attempt, fence).await
    }

    async fn finish_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        self.finish(tenant, record, run, fence).await
    }

    async fn get_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        self.step(tenant, run, seq).await
    }

    async fn list_steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        self.steps(tenant, run, after, page).await
    }
}

/// The `invalid_input` of a transition whose `to` is not run `id`, then the tenant check.
fn check_transition(tenant: &TenantId, id: &RunId, to: &Run) -> Result<()> {
    if to.id != *id {
        return Err(Error::invalid_input(format!(
            "transition_run: run `{}` given for id `{id}`",
            to.id
        )));
    }
    ensure_same_tenant(tenant, &to.tenant_id)
}

/// Inserts `checkpoint` when its `seq` is the next one of its run; how many rows it wrote.
async fn insert_checkpoint(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &str,
    checkpoint: &Checkpoint,
    numbers: CheckpointNumbers,
) -> laravel::Result<u64> {
    let CheckpointNumbers {
        seq,
        journal_seq,
        state_version,
    } = numbers;
    let run_id = checkpoint.run_id.as_str();
    let state = Value::json(&checkpoint.state);
    let created_at = checkpoint.created_at.as_millis();
    let result = match dialect {
        Dialect::Postgres | Dialect::Sqlite => db::query!(
            tx,
            "INSERT INTO krusta_checkpoints \
             (tenant_id, run_id, seq, state, created_at, journal_seq, state_version) \
             SELECT {tenant}, {run_id}, {seq}, {state}, {created_at}, {journal_seq}, \
                    {state_version} \
             WHERE {seq} = (SELECT COALESCE(MAX(seq) + 1, 0) \
                            FROM krusta_checkpoints \
                            WHERE tenant_id = {tenant} AND run_id = {run_id})"
        ),
        Dialect::MySql => db::query!(
            tx,
            "INSERT INTO krusta_checkpoints \
             (tenant_id, run_id, seq, state, created_at, journal_seq, state_version) \
             SELECT {tenant}, {run_id}, {seq}, {state}, {created_at}, {journal_seq}, \
                    {state_version} FROM DUAL \
             WHERE {seq} = (SELECT COALESCE(MAX(seq) + 1, 0) \
                            FROM krusta_checkpoints \
                            WHERE tenant_id = {tenant} AND run_id = {run_id})"
        ),
    }
    .insert()
    .await?;
    Ok(result.rows_affected())
}

/// The number columns of a checkpoint, as `BIGINT`s.
#[derive(Debug, Clone, Copy)]
struct CheckpointNumbers {
    seq: i64,
    journal_seq: Option<i64>,
    state_version: i64,
}

/// The number columns of `checkpoint`; `invalid_input` for one a `BIGINT` cannot hold.
fn checkpoint_numbers(checkpoint: &Checkpoint) -> Result<CheckpointNumbers> {
    let to_i64 = |value: u64, what: &str| {
        i64::try_from(value).map_err(|err| {
            Error::invalid_input(format!("checkpoint {what} {value} is too large")).with_source(err)
        })
    };
    Ok(CheckpointNumbers {
        seq: to_i64(checkpoint.seq, "seq")?,
        journal_seq: checkpoint
            .journal_seq
            .map(|seq| to_i64(seq, "journal_seq"))
            .transpose()?,
        state_version: i64::from(checkpoint.state_version),
    })
}

/// A number column read back from storage, which must fit `T`; `backend`
/// otherwise.
fn stored_number<T: TryFrom<i64>>(value: i64, what: &str) -> Result<T>
where
    T::Error: std::error::Error + Send + Sync + 'static,
{
    T::try_from(value).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("stored {what} {value} is out of range"),
        )
        .with_source(err)
    })
}

/// `Ok` when [`insert_checkpoint`] wrote the row; `conflict` when another writer did, or the
/// `seq` is not the next one.
fn checkpoint_written(result: laravel::Result<Result<u64>>, checkpoint: &Checkpoint) -> Result<()> {
    let inserted = match result {
        Ok(inserted) => inserted?,
        // Two writers racing on the same `seq` both pass the check, but the primary key lets
        // only one insert: the other fails with a unique violation, which is the same answer.
        Err(error) if db::is_unique_violation(&error) => 0,
        Err(error) => return Err(backend(error)),
    };
    if inserted == 1 {
        Ok(())
    } else {
        Err(Error::conflict(format!(
            "checkpoint seq {} for run `{}` is not the next one",
            checkpoint.seq, checkpoint.run_id
        )))
    }
}
