use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::claim::{
    ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim, ensure_fence_for,
    lapse_grace,
};
use krusta_core::connector::{
    Checkpoint, QueuedRun, Resource, RunStore, Thread, ThreadStore, decode_stored,
    ensure_same_tenant, resource_owner_key, stored_number,
};
use krusta_core::id::{LeaseName, ResourceId, RunId, TenantId, ThreadId, WorkerId};
use krusta_core::journal::{StepRecord, check_begin_step, check_finish_step};
use krusta_core::message::Message;
use krusta_core::page::{MessageCursor, Page, PageRequest, ThreadCursor};
use krusta_core::principal::{PrincipalKey, StoredOwner};
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value};

mod journal;

/// Embedded migrations, in order. Migration `i` brings the schema from `user_version = i`
/// to `i + 1`. Never edit one that has shipped: add a new file instead.
const MIGRATIONS: &[&str] = &[
    include_str!("sql/0001_store.sql"),
    include_str!("sql/0002_thread_owner.sql"),
    include_str!("sql/0003_queued_runs.sql"),
    include_str!("sql/0004_tenant.sql"),
    include_str!("sql/0005_run_claims.sql"),
    include_str!("sql/0006_traces.sql"),
    include_str!("sql/0007_checkpoint_journal.sql"),
    include_str!("sql/0008_datasets.sql"),
    include_str!("sql/0009_run_journal.sql"),
    include_str!("sql/0010_scores.sql"),
    include_str!("sql/0011_experiments.sql"),
    include_str!("sql/0012_annotation_queues.sql"),
];

/// How long a write waits for another connection to release the database.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A [`Store`](krusta_core::connector::Store) on `SQLite`.
///
/// - Every key starts with the tenant (RFC 0011): the same id in two tenants names two
///   records, and every query is bound to one tenant.
/// - Messages are numbered per thread. `append_messages` runs in one write transaction,
///   so it writes all messages or none and concurrent appends never interleave.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(tenant_id, run_id, seq)`, in a write transaction: of several writers racing on the
///   same `seq`, exactly one wins and the others get `conflict`.
/// - `transition_run` reads the stored run, compares its status with `from` and replaces
///   it inside one `BEGIN IMMEDIATE` transaction, which holds the database write lock
///   from the read to the commit: of several writers racing from the same status, exactly
///   one sees it and wins.
/// - Queued-run records are JSON documents in their own table, keyed by tenant and run
///   id, and independent of the run row (a record may exist without its run and the other
///   way round). Like checkpoints, they are only removed explicitly, by `delete_queued_run`.
/// - Resources are JSON documents keyed by `(tenant_id, owner key, id)`, the owner key
///   empty for a resource with no owner.
/// - Run claims (RFC 0012) are one row per run in `krusta_run_claims`, keyed by tenant and
///   run id and kept after a release so generations keep growing. Every claim method
///   reads and writes in one `BEGIN IMMEDIATE` transaction, so a claim and a fenced write
///   never interleave; of several workers claiming one run, exactly one wins. Expiry is
///   measured by the process clock: processes that share the file should keep their
///   clocks in sync (NTP). `list_lapsed_claims` reads `krusta_run_claims` through an index
///   on unreleased claims by expiry, and named leases are rows of `krusta_leases`.
/// - The run journal (RFC 0012) is `krusta_steps`, keyed by `(tenant_id, run_id, seq)`
///   and deleted with its run. Each journal write checks the fence and writes in one
///   `BEGIN IMMEDIATE` transaction, and `finish_step` writes the step and the run
///   together. `retry_step` starts the new attempt at the process clock.
/// - Scores (RFC 0017) are JSON rows in `krusta_scores`, keyed by `(tenant_id, id)`.
///   `put_scores` writes a batch in one `BEGIN IMMEDIATE` transaction, and a write that
///   replaces a score keeps its stored `created_at`.
/// - Pagination uses keyset cursors (stable while rows are added).
///
/// Cloning is cheap: clones share the connection. Dropping the last clone of a store on a
/// file closes the connection, which checkpoints the write-ahead log into the database
/// file. Inside a Tokio runtime that close runs on the blocking thread pool, so the drop
/// does not block an async worker. See the [crate docs](crate) for migrations and
/// concurrency.
#[derive(Debug, Clone)]
pub struct SqliteStore {
    conn: Arc<Mutex<OwnedConnection>>,
}

/// The store's connection, closed off the async runtime when dropped.
///
/// Closing a connection on a file checkpoints the write-ahead log, which is blocking disk
/// I/O. When a Tokio runtime is available, `Drop` moves the connection to the blocking
/// thread pool (`spawn_blocking`) and closes it there; otherwise it closes it inline.
/// While the runtime shuts down, Tokio may refuse or cancel the blocking task; it then
/// drops the closure, which still closes the connection (no leak, no panic).
#[derive(Debug)]
struct OwnedConnection {
    /// Always `Some` until `Drop` takes it.
    conn: Option<Connection>,
    /// Test hook: receives the id of the thread that closed the connection.
    #[cfg(test)]
    closed: Option<std::sync::mpsc::Sender<std::thread::ThreadId>>,
}

impl OwnedConnection {
    fn new(conn: Connection) -> Self {
        Self {
            conn: Some(conn),
            #[cfg(test)]
            closed: None,
        }
    }

    /// The open connection.
    fn get_mut(&mut self) -> Result<&mut Connection> {
        self.conn
            .as_mut()
            .ok_or_else(|| Error::new(ErrorCode::Backend, "SQLite connection already closed"))
    }
}

impl Drop for OwnedConnection {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else {
            return;
        };
        #[cfg(test)]
        let closed = self.closed.take();
        let close = move || {
            drop(conn);
            #[cfg(test)]
            if let Some(closed) = closed {
                let _ = closed.send(std::thread::current().id());
            }
        };
        match tokio::runtime::Handle::try_current() {
            // Detached: nothing waits for the close.
            Ok(runtime) => drop(runtime.spawn_blocking(close)),
            Err(_) => close(),
        }
    }
}

impl SqliteStore {
    /// Opens the database file at `path`, creating it if needed, and applies the
    /// migrations. Uses WAL journaling, a 5 second busy timeout and foreign keys.
    ///
    /// # Errors
    ///
    /// `backend` if the file cannot be opened, if `SQLite` refuses WAL journaling for it
    /// (for example `":memory:"` or a file system without shared memory support), or if
    /// the migrations fail or the schema is newer than this crate supports.
    ///
    /// ```no_run
    /// # async fn run() -> krusta_core::Result<()> {
    /// let store = krusta_sqlite::SqliteStore::open("krusta.db").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_owned();
        let conn = tokio::task::spawn_blocking(move || -> Result<Connection> {
            let mut conn = Connection::open(&path).map_err(Error::backend)?;
            conn.busy_timeout(BUSY_TIMEOUT).map_err(Error::backend)?;
            enable_wal(&conn)?;
            configure(&mut conn)?;
            Ok(conn)
        })
        .await
        .map_err(Error::backend)??;
        Ok(Self::from_connection(conn))
    }

    /// Opens a private in-memory database and applies the migrations. Its data is lost
    /// when the last clone of the store is dropped.
    ///
    /// ```
    /// let store = krusta_sqlite::SqliteStore::in_memory()?;
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn in_memory() -> Result<Self> {
        let mut conn = Connection::open_in_memory().map_err(Error::backend)?;
        configure(&mut conn)?;
        Ok(Self::from_connection(conn))
    }

    fn from_connection(conn: Connection) -> Self {
        Self {
            conn: Arc::new(Mutex::new(OwnedConnection::new(conn))),
        }
    }

    /// Runs `f` with the connection on the blocking thread pool.
    pub(crate) async fn call<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    {
        let conn = Arc::clone(&self.conn);
        tokio::task::spawn_blocking(move || {
            let mut conn = conn
                .lock()
                .map_err(|_| Error::new(ErrorCode::Backend, "SQLite connection lock poisoned"))?;
            f(conn.get_mut()?)
        })
        .await
        .map_err(Error::backend)?
    }

    /// Runs `f` in a `BEGIN IMMEDIATE` transaction, committed when `f` succeeds and rolled
    /// back otherwise. Waiting longer than [`BUSY_TIMEOUT`] for another connection's write
    /// lock fails with [`ErrorCode::Timeout`].
    pub(crate) async fn write<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(busy_error)?;
            let value = f(&tx)?;
            tx.commit().map_err(busy_error)?;
            Ok(value)
        })
        .await
    }
}

/// Maps an error from `SQLite`: a database still locked by another connection after
/// [`BUSY_TIMEOUT`] (`SQLITE_BUSY`) is [`ErrorCode::Timeout`], anything else
/// [`ErrorCode::Backend`].
fn busy_error(err: rusqlite::Error) -> Error {
    if err.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy) {
        Error::new(
            ErrorCode::Timeout,
            "timed out waiting for another SQLite connection to release the database",
        )
        .with_source(err)
    } else {
        Error::backend(err)
    }
}

/// Switches the connection to write-ahead logging and checks that `SQLite` agreed: the
/// pragma reports the resulting mode instead of failing when WAL is not available.
fn enable_wal(conn: &Connection) -> Result<()> {
    let mode: String = conn
        .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
        .map_err(Error::backend)?;
    if mode.eq_ignore_ascii_case("wal") {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Backend,
            format!("SQLite could not enable WAL journaling (journal_mode is `{mode}`)"),
        ))
    }
}

/// Turns on foreign keys and applies the pending migrations.
fn configure(conn: &mut Connection) -> Result<()> {
    conn.pragma_update(None, "foreign_keys", true)
        .map_err(Error::backend)?;
    migrate(conn)
}

/// Applies the migrations newer than the database's `user_version`, in one write
/// transaction, so concurrent openers cannot both apply the same one.
///
/// The version is read first without a transaction, so opening an up-to-date database
/// never waits for the write lock. Only when migrations are pending does it take the
/// lock, then read the version again, since another opener may have migrated meanwhile.
fn migrate(conn: &mut Connection) -> Result<()> {
    if schema_is_current(user_version(conn)?)? {
        return Ok(());
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(Error::backend)?;
    let current = user_version(&tx)?;
    if schema_is_current(current)? {
        // Dropping the transaction rolls it back: nothing was written.
        return Ok(());
    }
    // A fresh database (version 0) has no rows to move.
    if (1..TENANT_VERSION).contains(&current) {
        check_no_foreign_keys_into_krusta(&tx)?;
    }
    // Migration `i` (from 0) brings the schema to version `i + 1`.
    for (_, sql) in (1_i64..)
        .zip(MIGRATIONS)
        .filter(|(version, _)| *version > current)
    {
        tx.execute_batch(sql).map_err(Error::backend)?;
    }
    if current < TENANT_VERSION {
        check_migrated_tenants(&tx)?;
    }
    tx.pragma_update(None, "user_version", latest_version())
        .map_err(Error::backend)?;
    tx.commit().map_err(Error::backend)
}

/// The schema version that keys every table by tenant (`0004_tenant.sql`).
const TENANT_VERSION: i64 = 4;

/// Tables whose `tenant_id` the tenant migration computed from stored owners and contexts.
const MIGRATED_TENANT_TABLES: [&str; 4] = [
    "krusta_threads",
    "krusta_runs",
    "krusta_checkpoints",
    "krusta_queued_runs",
];

/// Fails with `backend` when an application table has a foreign key into a `krusta_`
/// table. The tenant migration drops and rebuilds those tables, which would delete
/// application rows that cascade from them, or leave keys that no longer point at a
/// unique column; the operator drops such keys first and opens the store again.
fn check_no_foreign_keys_into_krusta(tx: &Transaction<'_>) -> Result<()> {
    let found = tx
        .query_row(
            "SELECT m.name, f.\"table\" FROM sqlite_master AS m, \
             pragma_foreign_key_list(m.name) AS f \
             WHERE m.type = 'table' AND m.name NOT LIKE 'krusta\\_%' ESCAPE '\\' \
               AND f.\"table\" LIKE 'krusta\\_%' ESCAPE '\\' LIMIT 1",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
        .map_err(Error::backend)?;
    match found {
        None => Ok(()),
        Some((table, target)) => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "cannot migrate to tenants: table {table} has a foreign key into {target}, \
                 which the migration rebuilds; drop the key and open the store again"
            ),
        )),
    }
}

/// Checks every tenant id the tenant migration wrote. Earlier releases stored tenants as
/// free-form strings; a row moved to a tenant that [`TenantId`] rejects could never be
/// read, so the migration fails (and rolls back) instead, naming the table and value, for
/// the operator to fix the stored owner and open the store again.
fn check_migrated_tenants(tx: &Transaction<'_>) -> Result<()> {
    for table in MIGRATED_TENANT_TABLES {
        let mut stmt = tx
            .prepare(&format!("SELECT DISTINCT tenant_id FROM {table}"))
            .map_err(Error::backend)?;
        let mut rows = stmt.query([]).map_err(Error::backend)?;
        while let Some(row) = rows.next().map_err(Error::backend)? {
            let tenant: String = get(row, 0)?;
            if let Err(err) = TenantId::try_from(tenant.as_str()) {
                return Err(Error::new(
                    ErrorCode::Backend,
                    format!(
                        "cannot migrate {table} to tenants: `{tenant}`, recorded in an \
                         earlier owner or context, is not a valid tenant id; fix it and open \
                         the store again"
                    ),
                )
                .with_source(err));
            }
        }
    }
    Ok(())
}

/// Schema version after applying every embedded migration.
fn latest_version() -> i64 {
    i64::try_from(MIGRATIONS.len()).unwrap_or(i64::MAX)
}

/// Reads `PRAGMA user_version`.
fn user_version(conn: &Connection) -> Result<i64> {
    conn.query_row("PRAGMA user_version", [], |row| row.get(0))
        .map_err(Error::backend)
}

/// Whether schema version `current` needs no migration; an error if this crate does not
/// know it (written by a newer version, or negative).
fn schema_is_current(current: i64) -> Result<bool> {
    let latest = latest_version();
    if current > latest || current < 0 {
        return Err(Error::new(
            ErrorCode::Backend,
            format!(
                "database schema version {current} is not supported by this version of \
             krusta-sqlite (latest is {latest})"
            ),
        ));
    }
    Ok(current == latest)
}

/// Reads column `idx` of `row`.
pub(crate) fn get<T: rusqlite::types::FromSql>(row: &Row<'_>, idx: usize) -> Result<T> {
    row.get(idx).map_err(Error::backend)
}

/// Serializes a value to the JSON text stored in a column.
///
/// A value that cannot be serialized is a bug, not bad input, so the error is
/// [`ErrorCode::Internal`].
pub(crate) fn to_json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|err| {
        Error::internal(format!("cannot serialize value for SQLite: {err}")).with_source(err)
    })
}

/// Decodes the JSON text of column `what`. Text that does not decode is corrupt stored
/// data, so the error is [`ErrorCode::Backend`].
pub(crate) fn from_json<T: serde::de::DeserializeOwned>(text: &str, what: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt {what} in SQLite: {err}"),
        )
        .with_source(err)
    })
}

/// First page of `list_messages`: `?1` tenant, `?2` thread id, `?3` limit.
const FIRST_MESSAGES: &str = "SELECT position, body FROM krusta_messages \
     WHERE tenant_id = ?1 AND thread_id = ?2 ORDER BY position LIMIT ?3";

/// Following pages of `list_messages`: `?1` tenant, `?2` thread id, `?3` last position,
/// `?4` limit.
const NEXT_MESSAGES: &str = "SELECT position, body FROM krusta_messages \
     WHERE tenant_id = ?1 AND thread_id = ?2 AND position > ?3 ORDER BY position LIMIT ?4";

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order.
const THREAD_COLUMNS: &str = "id, resource_id, title, metadata, created_at, owner, tenant_id";

fn thread_from_row(row: &Row<'_>) -> Result<Thread> {
    let metadata: Map<String, Value> = from_json(&get::<String>(row, 3)?, "thread metadata")?;
    let owner = get::<Option<String>>(row, 5)?
        .map(|text| from_json::<StoredOwner>(&text, "thread owner"))
        .transpose()?
        .and_then(|StoredOwner(owner)| owner);
    Ok(Thread {
        id: decode_stored::<ThreadId>(get(row, 0)?, "thread id", "SQLite")?,
        tenant_id: decode_stored::<TenantId>(get(row, 6)?, "tenant id", "SQLite")?,
        resource_id: decode_stored::<ResourceId>(get(row, 1)?, "resource id", "SQLite")?,
        title: get(row, 2)?,
        metadata,
        owner,
        created_at: Timestamp(get(row, 4)?),
    })
}

/// Collects the rows of a query, converting each with `convert`.
pub(crate) fn collect_rows<T>(
    rows: &mut rusqlite::Rows<'_>,
    convert: impl Fn(&Row<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let mut items = Vec::new();
    while let Some(row) = rows.next().map_err(Error::backend)? {
        items.push(convert(row)?);
    }
    Ok(items)
}

/// Like [`collect_rows`] for large records: `convert` returns each row with its stored
/// size, and reading stops once the rows pass
/// [`MAX_PAGE_BYTES`](krusta_core::page::MAX_PAGE_BYTES), since
/// [`PageRequest::split_overfetch_sized`] keeps none past that. It reads at least two rows
/// when there are, so an oversized first row still gets a next cursor.
pub(crate) fn collect_sized_rows<T>(
    rows: &mut rusqlite::Rows<'_>,
    convert: impl Fn(&Row<'_>) -> Result<(T, usize)>,
) -> Result<Vec<(T, usize)>> {
    let mut items = Vec::new();
    let mut bytes = 0usize;
    while (bytes <= krusta_core::page::MAX_PAGE_BYTES || items.len() < 2)
        && let Some(row) = rows.next().map_err(Error::backend)?
    {
        let (item, size) = convert(row)?;
        bytes = bytes.saturating_add(size);
        items.push((item, size));
    }
    Ok(items)
}

#[async_trait]
impl ThreadStore for SqliteStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let metadata = to_json(&thread.metadata)?;
        let owner = thread.owner.as_ref().map(to_json).transpose()?;
        let thread = thread.clone();
        self.write(move |tx| {
            let inserted = tx
                .prepare_cached(
                    "INSERT INTO krusta_threads \
                     (tenant_id, id, resource_id, title, metadata, created_at, owner) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) ON CONFLICT (tenant_id, id) DO NOTHING",
                )
                .and_then(|mut stmt| {
                    stmt.execute(params![
                        thread.tenant_id.as_str(),
                        thread.id.as_str(),
                        thread.resource_id.as_str(),
                        thread.title,
                        metadata,
                        thread.created_at.as_millis(),
                        owner,
                    ])
                })
                .map_err(Error::backend)?;
            if inserted == 0 {
                return Err(Error::conflict(format!(
                    "thread `{}` already exists",
                    thread.id
                )));
            }
            Ok(())
        })
        .await
    }

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        let tenant = tenant.clone();
        let id = id.clone();
        self.call(move |conn| {
            conn.prepare_cached(&format!(
                "SELECT {THREAD_COLUMNS} FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2"
            ))
            .and_then(|mut stmt| {
                stmt.query_row([tenant.as_str(), id.as_str()], |row| {
                    Ok(thread_from_row(row))
                })
                .optional()
            })
            .map_err(Error::backend)?
            .transpose()
        })
        .await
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
        let tenant = tenant.clone();
        let resource = resource.clone();
        let fetch = page.limit_plus_one();
        let threads = self
            .call(move |conn| {
                // Newest first, the id breaks ties (same order as `MemoryStore`). The first
                // page and the following ones use separate statements, so the keyset bound
                // is a plain condition the index on
                // (tenant_id, resource_id, created_at DESC, id) serves.
                let mut stmt = match after {
                    None => conn.prepare_cached(&format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE tenant_id = ?1 AND resource_id = ?2 \
                         ORDER BY created_at DESC, id ASC LIMIT ?3"
                    )),
                    Some(_) => conn.prepare_cached(&format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE tenant_id = ?1 AND resource_id = ?2 \
                           AND (created_at < ?3 OR (created_at = ?3 AND id > ?4)) \
                         ORDER BY created_at DESC, id ASC LIMIT ?5"
                    )),
                }
                .map_err(Error::backend)?;
                let mut rows = match after {
                    None => stmt.query(params![tenant.as_str(), resource.as_str(), fetch]),
                    Some(ThreadCursor { created_at, id }) => stmt.query(params![
                        tenant.as_str(),
                        resource.as_str(),
                        created_at.as_millis(),
                        id,
                        fetch
                    ]),
                }
                .map_err(Error::backend)?;
                collect_rows(&mut rows, thread_from_row)
            })
            .await?;
        let (items, next_cursor) =
            page.split_overfetch(threads, |thread| ThreadCursor::after(thread).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        let tenant = tenant.clone();
        let id = id.clone();
        self.write(move |tx| {
            // `ON DELETE CASCADE` removes the messages too; deleting them explicitly keeps
            // a database opened elsewhere without foreign keys clean as well.
            tx.execute(
                "DELETE FROM krusta_messages WHERE tenant_id = ?1 AND thread_id = ?2",
                [tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            tx.execute(
                "DELETE FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2",
                [tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        let bodies = messages.iter().map(to_json).collect::<Result<Vec<_>>>()?;
        let tenant = tenant.clone();
        let thread = thread.clone();
        self.write(move |tx| {
            let exists = tx
                .prepare_cached("SELECT 1 FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2")
                .and_then(|mut stmt| stmt.exists([tenant.as_str(), thread.as_str()]))
                .map_err(Error::backend)?;
            if !exists {
                return Err(Error::not_found("thread", &thread));
            }
            // The write transaction holds the database lock until commit, so positions are
            // dense and follow commit order.
            let next: i64 = tx
                .prepare_cached(
                    "SELECT COALESCE(MAX(position) + 1, 0) FROM krusta_messages \
                     WHERE tenant_id = ?1 AND thread_id = ?2",
                )
                .and_then(|mut stmt| {
                    stmt.query_row([tenant.as_str(), thread.as_str()], |row| row.get(0))
                })
                .map_err(Error::backend)?;
            let mut insert = tx
                .prepare_cached(
                    "INSERT INTO krusta_messages (tenant_id, thread_id, position, body) \
                     VALUES (?1, ?2, ?3, ?4)",
                )
                .map_err(Error::backend)?;
            for (position, body) in (next..).zip(&bodies) {
                insert
                    .execute(params![tenant.as_str(), thread.as_str(), position, body])
                    .map_err(Error::backend)?;
            }
            Ok(())
        })
        .await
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
        let tenant = tenant.clone();
        let thread = thread.clone();
        let fetch = page.limit_plus_one();
        let rows = self
            .call(move |conn| {
                // Separate statements for the first page and the following ones, so the
                // bound is a plain `position > ?` that seeks the primary key
                // (tenant_id, thread_id, position) instead of scanning the thread from its
                // start.
                let mut stmt = match after {
                    None => conn.prepare_cached(FIRST_MESSAGES),
                    Some(_) => conn.prepare_cached(NEXT_MESSAGES),
                }
                .map_err(Error::backend)?;
                let mut rows = match after {
                    None => stmt.query(params![tenant.as_str(), thread.as_str(), fetch]),
                    Some(MessageCursor(position)) => {
                        stmt.query(params![tenant.as_str(), thread.as_str(), position, fetch])
                    }
                }
                .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    Ok((get::<i64>(row, 0)?, get::<String>(row, 1)?))
                })
            })
            .await?;
        let (rows, next_cursor) =
            page.split_overfetch(rows, |(position, _)| MessageCursor(*position).to_string());
        let items = rows
            .iter()
            .map(|(_, body)| from_json(body, "message"))
            .collect::<Result<_>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner_key = resource.owner_key()?;
        let tenant = resource.tenant_id.clone();
        let id = resource.id.clone();
        let body = to_json(resource)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "INSERT INTO krusta_resources (tenant_id, owner_key, id, body) \
                 VALUES (?1, ?2, ?3, ?4) \
                 ON CONFLICT (tenant_id, owner_key, id) DO UPDATE SET body = excluded.body",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![tenant.as_str(), owner_key, id.as_str(), body])
            })
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let tenant = tenant.clone();
        let owner_key = resource_owner_key(owner).to_owned();
        let id = id.clone();
        let body = self
            .call(move |conn| {
                conn.prepare_cached(
                    "SELECT body FROM krusta_resources \
                     WHERE tenant_id = ?1 AND owner_key = ?2 AND id = ?3",
                )
                .and_then(|mut stmt| {
                    stmt.query_row(params![tenant.as_str(), owner_key, id.as_str()], |row| {
                        row.get::<_, String>(0)
                    })
                    .optional()
                })
                .map_err(Error::backend)
            })
            .await?;
        body.map(|body| from_json(&body, "resource")).transpose()
    }
}

#[async_trait]
impl RunStore for SqliteStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        let tenant = run.tenant_id.clone();
        let id = run.id.clone();
        let body = to_json(run)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "INSERT INTO krusta_runs (tenant_id, id, body) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (tenant_id, id) DO UPDATE SET body = excluded.body",
            )
            .and_then(|mut stmt| stmt.execute(params![tenant.as_str(), id.as_str(), body]))
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let tenant = tenant.clone();
        let id = id.clone();
        let body = self
            .call(move |conn| {
                conn.prepare_cached("SELECT body FROM krusta_runs WHERE tenant_id = ?1 AND id = ?2")
                    .and_then(|mut stmt| {
                        stmt.query_row([tenant.as_str(), id.as_str()], |row| {
                            row.get::<_, String>(0)
                        })
                        .optional()
                    })
                    .map_err(Error::backend)
            })
            .await?;
        body.map(|body| from_json(&body, "run")).transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        let row = checkpoint_row(checkpoint)?;
        let tenant = tenant.clone();
        let run_id = checkpoint.run_id.clone();
        self.write(move |tx| insert_checkpoint(tx, &tenant, &run_id, &row))
            .await
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let tenant = tenant.clone();
        let run_id = run.clone();
        let row = self
            .call(move |conn| {
                conn.prepare_cached(
                    "SELECT seq, state, created_at, journal_seq, state_version \
                     FROM krusta_checkpoints \
                     WHERE tenant_id = ?1 AND run_id = ?2 ORDER BY seq DESC LIMIT 1",
                )
                .and_then(|mut stmt| {
                    stmt.query_row([tenant.as_str(), run_id.as_str()], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                            row.get::<_, Option<i64>>(3)?,
                            row.get::<_, i64>(4)?,
                        ))
                    })
                    .optional()
                })
                .map_err(Error::backend)
            })
            .await?;
        row.map(|(seq, state, created_at, journal_seq, state_version)| {
            Ok(Checkpoint {
                run_id: run.clone(),
                seq: u64::try_from(seq).map_err(|err| {
                    Error::new(ErrorCode::Backend, format!("negative checkpoint seq {seq}"))
                        .with_source(err)
                })?,
                state: from_json(&state, "checkpoint state")?,
                created_at: Timestamp(created_at),
                journal_seq: journal_seq
                    .map(|seq| stored_number(seq, "checkpoint journal_seq"))
                    .transpose()?,
                state_version: stored_number(state_version, "checkpoint state_version")?,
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
        let tenant = tenant.clone();
        let id = id.clone();
        let body = to_json(to)?;
        self.write(move |tx| transition_in(tx, &tenant, &id, from, &body))
            .await
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        let tenant = tenant.clone();
        let id = id.clone();
        let body = to_json(queued)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) VALUES (?1, ?2, ?3) \
                 ON CONFLICT (tenant_id, run_id) DO UPDATE SET body = excluded.body",
            )
            .and_then(|mut stmt| stmt.execute(params![tenant.as_str(), id.as_str(), body]))
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        let tenant = tenant.clone();
        let id = id.clone();
        let body = self
            .call(move |conn| {
                conn.prepare_cached(
                    "SELECT body FROM krusta_queued_runs WHERE tenant_id = ?1 AND run_id = ?2",
                )
                .and_then(|mut stmt| {
                    stmt.query_row([tenant.as_str(), id.as_str()], |row| {
                        row.get::<_, String>(0)
                    })
                    .optional()
                })
                .map_err(Error::backend)
            })
            .await?;
        body.map(|body| from_json(&body, "queued run")).transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        let tenant = tenant.clone();
        let id = id.clone();
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_queued_runs WHERE tenant_id = ?1 AND run_id = ?2",
                [tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        let tenant = tenant.clone();
        let id = id.clone();
        let owner = owner.clone();
        self.write(move |tx| {
            let stored = tx
                .prepare_cached("SELECT body FROM krusta_runs WHERE tenant_id = ?1 AND id = ?2")
                .and_then(|mut stmt| {
                    stmt.query_row([tenant.as_str(), id.as_str()], |row| {
                        row.get::<_, String>(0)
                    })
                    .optional()
                })
                .map_err(Error::backend)?
                .ok_or_else(|| Error::not_found("run", &id))?;
            let run: Run = from_json(&stored, "run")?;
            if run.status().is_terminal() {
                return Ok(ClaimOutcome::Finished);
            }
            let now = Timestamp::now();
            let (generation, takeovers) = match read_claim(tx, &tenant, &id)? {
                None => (1, 0),
                Some(stored) if stored.released => (stored.claim.generation + 1, 0),
                Some(stored) if now < stored.claim.expires_at => {
                    return Ok(ClaimOutcome::Held(stored.claim));
                }
                Some(stored) => (
                    stored.claim.generation + 1,
                    stored.claim.takeovers.saturating_add(1),
                ),
            };
            let claim = RunClaim::new(
                tenant.clone(),
                id.clone(),
                owner,
                generation,
                ttl.expires_at(now),
                takeovers,
            );
            tx.prepare_cached(
                "INSERT INTO krusta_run_claims \
                 (tenant_id, run_id, owner, generation, expires_at, takeovers, released) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0) \
                 ON CONFLICT (tenant_id, run_id) DO UPDATE SET owner = excluded.owner, \
                 generation = excluded.generation, expires_at = excluded.expires_at, \
                 takeovers = excluded.takeovers, released = 0",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    tenant.as_str(),
                    id.as_str(),
                    claim.owner.as_str(),
                    generation_column(claim.generation)?,
                    claim.expires_at.as_millis(),
                    claim.takeovers,
                ])
            })
            .map_err(Error::backend)?;
            Ok(ClaimOutcome::Claimed(claim))
        })
        .await
    }

    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        let tenant = tenant.clone();
        let fence = fence.clone();
        self.write(move |tx| {
            let exists = tx
                .prepare_cached("SELECT 1 FROM krusta_runs WHERE tenant_id = ?1 AND id = ?2")
                .and_then(|mut stmt| stmt.exists([tenant.as_str(), fence.run_id().as_str()]))
                .map_err(Error::backend)?;
            if !exists {
                return Err(Error::not_found("run", fence.run_id()));
            }
            let mut claim = ensure_current(tx, &tenant, &fence)?;
            claim.expires_at = ttl.expires_at(Timestamp::now());
            tx.prepare_cached(
                "UPDATE krusta_run_claims SET expires_at = ?3 \
                 WHERE tenant_id = ?1 AND run_id = ?2",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    tenant.as_str(),
                    fence.run_id().as_str(),
                    claim.expires_at.as_millis()
                ])
            })
            .map_err(Error::backend)?;
            Ok(claim)
        })
        .await
    }

    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        let tenant = tenant.clone();
        let fence = fence.clone();
        let generation = generation_column(fence.generation()).map_err(Error::backend)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "UPDATE krusta_run_claims SET released = 1, takeovers = 0 \
                 WHERE tenant_id = ?1 AND run_id = ?2 AND generation = ?3 AND released = 0",
            )
            .and_then(|mut stmt| {
                stmt.execute(params![
                    tenant.as_str(),
                    fence.run_id().as_str(),
                    generation
                ])
            })
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let row = checkpoint_row(checkpoint)?;
        let tenant = tenant.clone();
        let fence = fence.clone();
        self.write(move |tx| {
            ensure_current(tx, &tenant, &fence)?;
            insert_checkpoint(tx, &tenant, fence.run_id(), &row)
        })
        .await
    }

    async fn transition_fenced_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
        fence: &Fence,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        ensure_fence_for(fence, id)?;
        let tenant = tenant.clone();
        let id = id.clone();
        let fence = fence.clone();
        let body = to_json(to)?;
        self.write(move |tx| {
            ensure_current(tx, &tenant, &fence)?;
            transition_in(tx, &tenant, &id, from, &body)
        })
        .await
    }

    async fn begin_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        check_begin_step(tenant, record, fence)?;
        let row = journal::StartedRow::new(record)?;
        let tenant = tenant.clone();
        let fence = fence.clone();
        self.write(move |tx| journal::begin(tx, &tenant, &fence, &row))
            .await
    }

    async fn retry_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
        expected_attempt: u32,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, run)?;
        let tenant = tenant.clone();
        let fence = fence.clone();
        self.write(move |tx| journal::retry(tx, &tenant, &fence, seq, expected_attempt))
            .await
    }

    async fn finish_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        check_finish_step(tenant, record, run, fence)?;
        let row = journal::OutcomeRow::new(record, run)?;
        let tenant = tenant.clone();
        let fence = fence.clone();
        self.write(move |tx| journal::finish(tx, &tenant, &fence, &row))
            .await
    }

    async fn get_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        let tenant = tenant.clone();
        let run = run.clone();
        self.call(move |conn| journal::get_step(conn, &tenant, &run, seq))
            .await
    }

    async fn list_steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        let tenant = tenant.clone();
        let run = run.clone();
        let page = page.clone();
        self.call(move |conn| journal::list_steps(conn, &tenant, &run, after, &page))
            .await
    }

    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        let grace = lapse_grace(grace)?;
        let now = Timestamp::now().as_millis();
        let limit = i64::from(limit);
        let after_expiry = after.map(|after| after.expires_at.as_millis());
        let after_tenant = after.map(|after| after.tenant_id.as_str().to_owned());
        let after_run = after.map(|after| after.run_id.as_str().to_owned());
        let rows = self
            .call(move |conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT c.tenant_id, c.run_id, c.owner, c.generation, c.expires_at, \
                         c.takeovers, c.released \
                         FROM krusta_run_claims AS c \
                         JOIN krusta_runs AS r ON r.tenant_id = c.tenant_id AND r.id = c.run_id \
                         WHERE c.released = 0 AND c.expires_at <= ?1 - ?2 \
                         AND json_extract(r.body, '$.status') NOT IN (?4, ?5, ?6) \
                         AND (?7 IS NULL OR (c.expires_at >= ?7 AND (c.expires_at > ?7 \
                              OR (c.tenant_id, c.run_id) > (?8, ?9)))) \
                         ORDER BY c.expires_at, c.tenant_id, c.run_id LIMIT ?3",
                    )
                    .map_err(Error::backend)?;
                let rows = stmt
                    .query_map(
                        params![
                            now,
                            grace,
                            limit,
                            TERMINAL[0].as_str(),
                            TERMINAL[1].as_str(),
                            TERMINAL[2].as_str(),
                            after_expiry,
                            after_tenant,
                            after_run
                        ],
                        |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                ClaimRow::read(row, 2)?,
                            ))
                        },
                    )
                    .map_err(Error::backend)?
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .map_err(Error::backend)?;
                Ok(rows)
            })
            .await?;
        rows.into_iter()
            .map(|(tenant, run_id, row)| {
                let tenant = decode_stored::<TenantId>(tenant, "tenant id", "SQLite")?;
                let run_id = decode_stored::<RunId>(run_id, "run id", "SQLite")?;
                Ok(row.into_claim(tenant, run_id)?.claim)
            })
            .collect()
    }

    async fn hold_lease(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        let name = name.clone();
        let owner = owner.clone();
        self.write(move |tx| {
            let now = Timestamp::now();
            let lease = NamedLease::new(name.clone(), owner.clone(), ttl.expires_at(now));
            // Takes a free or expired lease, or keeps one `owner` holds; changes nothing
            // while another owner holds it live.
            let written = tx
                .prepare_cached(
                    "INSERT INTO krusta_leases (name, owner, expires_at) VALUES (?1, ?2, ?3) \
                     ON CONFLICT (name) DO UPDATE SET owner = excluded.owner, \
                     expires_at = excluded.expires_at \
                     WHERE krusta_leases.owner = excluded.owner OR krusta_leases.expires_at <= ?4",
                )
                .and_then(|mut stmt| {
                    stmt.execute(params![
                        name.as_str(),
                        owner.as_str(),
                        lease.expires_at.as_millis(),
                        now.as_millis()
                    ])
                })
                .map_err(Error::backend)?;
            Ok((written > 0).then_some(lease))
        })
        .await
    }

    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        let name = name.clone();
        let owner = owner.clone();
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_leases WHERE name = ?1 AND owner = ?2",
                [name.as_str(), owner.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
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

/// The columns of a checkpoint, as written.
struct CheckpointRow {
    seq: i64,
    /// The state as JSON text.
    state: String,
    created_at: i64,
    journal_seq: Option<i64>,
    state_version: i64,
}

/// The columns of `checkpoint`; `invalid_input` for a number SQLite cannot hold.
fn checkpoint_row(checkpoint: &Checkpoint) -> Result<CheckpointRow> {
    let to_i64 = |value: u64, what: &str| {
        i64::try_from(value).map_err(|err| {
            Error::invalid_input(format!("checkpoint {what} {value} is too large")).with_source(err)
        })
    };
    Ok(CheckpointRow {
        seq: to_i64(checkpoint.seq, "seq")?,
        state: to_json(&checkpoint.state)?,
        created_at: checkpoint.created_at.as_millis(),
        journal_seq: checkpoint
            .journal_seq
            .map(|seq| to_i64(seq, "journal_seq"))
            .transpose()?,
        state_version: i64::from(checkpoint.state_version),
    })
}

/// Inserts a checkpoint only when `seq` is the next one of its run; `conflict` otherwise.
fn insert_checkpoint(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    run_id: &RunId,
    row: &CheckpointRow,
) -> Result<()> {
    // The write transaction serializes writers, and the primary key backs the check up
    // (`DO NOTHING`).
    let inserted = tx
        .prepare_cached(
            "INSERT INTO krusta_checkpoints \
             (tenant_id, run_id, seq, state, created_at, journal_seq, state_version) \
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7 \
             WHERE ?3 = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_checkpoints \
                         WHERE tenant_id = ?1 AND run_id = ?2) \
             ON CONFLICT (tenant_id, run_id, seq) DO NOTHING",
        )
        .and_then(|mut stmt| {
            stmt.execute(params![
                tenant.as_str(),
                run_id.as_str(),
                row.seq,
                row.state,
                row.created_at,
                row.journal_seq,
                row.state_version
            ])
        })
        .map_err(Error::backend)?;
    if inserted == 0 {
        return Err(Error::conflict(format!(
            "checkpoint seq {} for run `{run_id}` is not the next one",
            row.seq
        )));
    }
    Ok(())
}

/// Replaces run `id` with `body` if its stored status is `from`. Runs inside an immediate
/// transaction, which holds the write lock from the read to the commit, so no other
/// writer can change the run in between.
fn transition_in(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &RunId,
    from: RunStatus,
    body: &str,
) -> Result<bool> {
    let stored = tx
        .prepare_cached("SELECT body FROM krusta_runs WHERE tenant_id = ?1 AND id = ?2")
        .and_then(|mut stmt| {
            stmt.query_row([tenant.as_str(), id.as_str()], |row| {
                row.get::<_, String>(0)
            })
            .optional()
        })
        .map_err(Error::backend)?;
    let Some(stored) = stored else {
        return Ok(false);
    };
    // Decoded like `get_run`, so the status compared is the one it would return.
    let current: Run = from_json(&stored, "run")?;
    if current.status() != from {
        return Ok(false);
    }
    tx.prepare_cached("UPDATE krusta_runs SET body = ?3 WHERE tenant_id = ?1 AND id = ?2")
        .and_then(|mut stmt| stmt.execute(params![tenant.as_str(), id.as_str(), body]))
        .map_err(Error::backend)?;
    Ok(true)
}

/// A run's latest claim and whether it was released.
struct StoredClaim {
    claim: RunClaim,
    released: bool,
}

/// A claim generation as an `INTEGER` column.
fn generation_column(generation: u64) -> rusqlite::Result<i64> {
    i64::try_from(generation).map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))
}

/// The statuses for which [`RunStatus::is_terminal`] holds, for SQL that filters on the
/// stored status (checked by `terminal_statuses_match_is_terminal`).
const TERMINAL: [RunStatus; 3] = [
    RunStatus::Completed,
    RunStatus::Failed,
    RunStatus::Cancelled,
];

/// The claim columns `owner, generation, expires_at, takeovers, released`, as read.
struct ClaimRow {
    owner: String,
    generation: i64,
    expires_at: i64,
    takeovers: i64,
    released: i64,
}

impl ClaimRow {
    /// Reads the five claim columns of `row` from column `first` on.
    fn read(row: &Row<'_>, first: usize) -> rusqlite::Result<Self> {
        Ok(Self {
            owner: row.get(first)?,
            generation: row.get(first + 1)?,
            expires_at: row.get(first + 2)?,
            takeovers: row.get(first + 3)?,
            released: row.get(first + 4)?,
        })
    }

    /// The claim of run `id` in `tenant`; a value out of range is corrupt stored data.
    fn into_claim(self, tenant: TenantId, id: RunId) -> Result<StoredClaim> {
        let corrupt = |what: &str, err: std::num::TryFromIntError| {
            Error::new(
                ErrorCode::Backend,
                format!("corrupt claim {what} of run `{id}` in SQLite"),
            )
            .with_source(err)
        };
        let owner = decode_stored::<WorkerId>(self.owner, "claim owner", "SQLite")?;
        let generation =
            u64::try_from(self.generation).map_err(|err| corrupt("generation", err))?;
        let takeovers = u32::try_from(self.takeovers).map_err(|err| corrupt("takeovers", err))?;
        Ok(StoredClaim {
            claim: RunClaim::new(
                tenant,
                id,
                owner,
                generation,
                Timestamp(self.expires_at),
                takeovers,
            ),
            released: self.released != 0,
        })
    }
}

/// Reads the latest claim of run `id`, released or not.
fn read_claim(tx: &Transaction<'_>, tenant: &TenantId, id: &RunId) -> Result<Option<StoredClaim>> {
    tx.prepare_cached(
        "SELECT owner, generation, expires_at, takeovers, released FROM krusta_run_claims \
         WHERE tenant_id = ?1 AND run_id = ?2",
    )
    .and_then(|mut stmt| {
        stmt.query_row([tenant.as_str(), id.as_str()], |row| ClaimRow::read(row, 0))
            .optional()
    })
    .map_err(Error::backend)?
    .map(|row| row.into_claim(tenant.clone(), id.clone()))
    .transpose()
}

/// The run's claim when `fence` is current (its generation, not released); `conflict`
/// otherwise.
fn ensure_current(tx: &Transaction<'_>, tenant: &TenantId, fence: &Fence) -> Result<RunClaim> {
    match read_claim(tx, tenant, fence.run_id())? {
        Some(stored) if !stored.released && stored.claim.generation == fence.generation() => {
            Ok(stored.claim)
        }
        _ => Err(Error::conflict(format!(
            "the claim {fence} is no longer held"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread::{self, ThreadId};
    use std::time::Duration;

    use krusta_core::connector::{RunStore, Thread, ThreadStore};
    use krusta_core::id::{AgentId, ResourceId, RunId, TenantId};
    use krusta_core::run::{Run, RunStatus};
    use krusta_core::{Error, ErrorCode};
    use rusqlite::params;

    use super::{FIRST_MESSAGES, NEXT_MESSAGES, SqliteStore};

    /// Installs the close hook on `store` and returns the receiving end.
    fn watch_close(store: &SqliteStore) -> mpsc::Receiver<ThreadId> {
        let (tx, rx) = mpsc::channel();
        store.conn.lock().unwrap().closed = Some(tx);
        rx
    }

    // `#[tokio::test]` runs a current-thread runtime on the test thread, so closing inline
    // would report the test thread's id.
    #[tokio::test]
    async fn dropping_inside_a_runtime_closes_on_another_thread() {
        let store = SqliteStore::in_memory().unwrap();
        let closed = watch_close(&store);
        drop(store);
        let closed_on = closed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_ne!(closed_on, thread::current().id());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_on_a_worker_closes_on_another_thread() {
        let (worker, closed) = tokio::spawn(async {
            let store = SqliteStore::in_memory().unwrap();
            let closed = watch_close(&store);
            drop(store);
            (thread::current().id(), closed)
        })
        .await
        .unwrap();
        let closed_on = closed.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_ne!(closed_on, worker);
    }

    #[test]
    fn dropping_outside_a_runtime_closes_inline() {
        let store = SqliteStore::in_memory().unwrap();
        let closed = watch_close(&store);
        drop(store);
        assert_eq!(closed.try_recv().unwrap(), thread::current().id());
    }

    /// An id written to the database that the id newtype rejects is corrupt stored data:
    /// `backend`, not `invalid_input`.
    #[tokio::test]
    async fn corrupt_stored_ids_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let thread = Thread::new(ResourceId::try_from("r").unwrap());
        store.create_thread(&thread).await.unwrap();
        store
            .call(|conn| {
                conn.execute("UPDATE krusta_threads SET resource_id = 'not an id'", [])
                    .map_err(Error::backend)
            })
            .await
            .unwrap();

        let err = store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
    }

    /// A `seq` or `journal_seq` above `i64::MAX` is the caller's input: `invalid_input`
    /// with the conversion error as its source, and nothing is written.
    #[tokio::test]
    async fn a_too_large_checkpoint_number_keeps_the_conversion_error_as_source() {
        use krusta_core::connector::{Checkpoint, RunStore};
        use krusta_core::id::RunId;
        use krusta_core::time::Timestamp;

        let store = SqliteStore::in_memory().unwrap();
        let run_id = RunId::try_from("run_1").unwrap();
        for (seq, journal_seq) in [(u64::MAX, None), (0, Some(u64::MAX))] {
            let checkpoint = Checkpoint {
                run_id: run_id.clone(),
                seq,
                state: serde_json::Value::Null,
                created_at: Timestamp(0),
                journal_seq,
                state_version: 0,
            };
            let err = store
                .put_checkpoint(&TenantId::local(), &checkpoint)
                .await
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
            let source = std::error::Error::source(&err).expect("the conversion error is kept");
            assert!(
                source.downcast_ref::<std::num::TryFromIntError>().is_some(),
                "{source:?}"
            );
        }
        let latest = store
            .latest_checkpoint(&TenantId::local(), &run_id)
            .await
            .unwrap();
        assert_eq!(latest, None);
    }

    /// Stored run and queued-run JSON that does not decode is corrupt stored data:
    /// `backend` with the cause attached, from `get_queued_run` and `transition_run`.
    #[tokio::test]
    async fn corrupt_stored_queued_runs_and_runs_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let run = Run::for_agent(AgentId::try_from("agent").unwrap());
        store.put_run(&run).await.unwrap();
        store
            .call(|conn| {
                conn.execute_batch(
                    "UPDATE krusta_runs SET body = 'not json'; \
                     INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
                     VALUES ('default', 'x', '{');",
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();

        let err = store
            .get_queued_run(&TenantId::local(), &RunId::try_from("x").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());

        let err = store
            .transition_run(&TenantId::local(), &run.id, RunStatus::Pending, &run)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
    }

    /// An empty database at schema `version`, as that release of `SqliteStore` made it.
    fn database_at(version: usize) -> rusqlite::Connection {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.pragma_update(None, "foreign_keys", true).unwrap();
        for sql in &super::MIGRATIONS[..version] {
            conn.execute_batch(sql).unwrap();
        }
        conn.pragma_update(None, "user_version", i64::try_from(version).unwrap())
            .unwrap();
        conn
    }

    /// A database at schema version 3 (before tenants) holding records of earlier
    /// releases, as `SqliteStore` would have left them, and one corrupt record of each.
    fn database_before_tenants() -> rusqlite::Connection {
        let conn = database_at(3);
        let run = |id: &str, owner: &str| {
            let mut body =
                serde_json::to_value(Run::for_agent(AgentId::try_from("a").unwrap())).unwrap();
            body["id"] = id.into();
            body.as_object_mut().unwrap().remove("tenant_id");
            body["owner"] = serde_json::from_str(owner).unwrap();
            body.to_string()
        };
        conn.execute_batch(
            r#"
            INSERT INTO krusta_threads (id, resource_id, metadata, created_at, owner) VALUES
                ('t_acme', 'r', '{}', 1, '{"user_id": "ana", "tenant_id": "acme"}'),
                ('t_tenant', 'r', '{}', 2, '{"tenant_id": "globex"}'),
                ('t_user', 'r', '{}', 3, '{"user_id": "bia"}'),
                ('t_new', 'r', '{}', 4, '{"type": "user", "user_id": "caio"}'),
                ('t_none', 'r', '{}', 5, NULL),
                ('t_bad', 'r', '{}', 6, 'not json'),
                ('t_string', 'r', '{}', 7, '"ana"');
            INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) VALUES
                ('run_acme', 0, '{}', 1), ('run_gone', 0, '{}', 1);
            INSERT INTO krusta_queued_runs (run_id, body) VALUES
                ('q_acme', '{"request": {"messages": []},
                             "context": {"user_id": "ana", "tenant_id": "acme"}}'),
                ('q_user', '{"request": {"messages": []}, "context": {"user_id": "bia"}}'),
                ('q_bad', 'not json');
            "#,
        )
        .unwrap();
        conn.execute(
            "INSERT INTO krusta_messages (thread_id, position, body) VALUES ('t_acme', 0, ?1)",
            [serde_json::to_string(&krusta_core::message::Message::user("oi")).unwrap()],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO krusta_runs (id, body) \
             VALUES ('run_acme', ?1), ('run_user', ?2), ('run_bad', 'not json')",
            [
                run("run_acme", r#"{"user_id": "ana", "tenant_id": "acme"}"#),
                run("run_user", r#"{"user_id": "bia"}"#),
            ],
        )
        .unwrap();
        conn
    }

    /// The tenant migration moves every record of an earlier release to the tenant its
    /// owner or context names, or `default`, and rewrites earlier owners and contexts so
    /// they read back.
    #[tokio::test]
    async fn the_tenant_migration_moves_records_to_their_owners_tenant() {
        use krusta_core::id::{ThreadId, UserId};
        use krusta_core::page::PageRequest;
        use krusta_core::principal::Principal;

        let mut conn = database_before_tenants();
        super::configure(&mut conn).unwrap();
        let store = SqliteStore::from_connection(conn);
        let tenant = |id: &str| TenantId::try_from(id).unwrap();
        let user = |id: &str| Principal::User {
            user_id: UserId::try_from(id).unwrap(),
        };
        let thread = |id: &str| ThreadId::try_from(id).unwrap();
        let run_id = |id: &str| RunId::try_from(id).unwrap();
        let local = TenantId::local();

        let read = store
            .get_thread(&tenant("acme"), &thread("t_acme"))
            .await
            .unwrap()
            .expect("moved to acme");
        assert_eq!(
            (read.tenant_id, read.owner),
            (tenant("acme"), Some(user("ana")))
        );
        assert_eq!(
            store.get_thread(&local, &thread("t_acme")).await.unwrap(),
            None
        );
        let messages = store
            .list_messages(&tenant("acme"), &thread("t_acme"), &PageRequest::first(10))
            .await
            .unwrap();
        assert_eq!(messages.items.len(), 1);
        let read = store
            .get_thread(&tenant("globex"), &thread("t_tenant"))
            .await
            .unwrap()
            .expect("moved to globex");
        assert_eq!(read.owner, None);
        for (id, owner) in [
            ("t_user", Some(user("bia"))),
            ("t_new", Some(user("caio"))),
            ("t_none", None),
        ] {
            let read = store.get_thread(&local, &thread(id)).await.unwrap();
            assert_eq!(read.expect(id).owner, owner, "{id}");
        }

        let read = store
            .get_run(&tenant("acme"), &run_id("run_acme"))
            .await
            .unwrap()
            .expect("run moved to acme");
        assert_eq!(
            (read.tenant_id, read.owner),
            (tenant("acme"), Some(user("ana")))
        );
        assert_eq!(
            store.get_run(&local, &run_id("run_acme")).await.unwrap(),
            None
        );
        let read = store.get_run(&local, &run_id("run_user")).await.unwrap();
        assert_eq!(read.expect("run_user").owner, Some(user("bia")));
        let checkpoint = store
            .latest_checkpoint(&tenant("acme"), &run_id("run_acme"))
            .await
            .unwrap();
        assert_eq!(checkpoint.map(|c| c.seq), Some(0));
        let checkpoint = store
            .latest_checkpoint(&local, &run_id("run_gone"))
            .await
            .unwrap();
        assert_eq!(checkpoint.map(|c| c.seq), Some(0));
    }

    /// The tenant migration moves a queued run of an earlier release to the tenant its
    /// context names, and gives it a `caller` that reads back.
    #[tokio::test]
    async fn the_tenant_migration_moves_queued_runs_to_their_contexts_tenant() {
        let mut conn = database_before_tenants();
        super::configure(&mut conn).unwrap();
        let store = SqliteStore::from_connection(conn);
        let tenant = |id: &str| TenantId::try_from(id).unwrap();
        let user = |id: &str| krusta_core::principal::Principal::User {
            user_id: krusta_core::id::UserId::try_from(id).unwrap(),
        };
        let run_id = |id: &str| RunId::try_from(id).unwrap();
        let local = TenantId::local();
        let queued = store
            .get_queued_run(&tenant("acme"), &run_id("q_acme"))
            .await
            .unwrap()
            .expect("queued run moved to acme");
        assert_eq!(queued.context.caller.scope.tenant_id, tenant("acme"));
        assert_eq!(queued.context.caller.principal, Some(user("ana")));
        let queued = store
            .get_queued_run(&local, &run_id("q_user"))
            .await
            .unwrap()
            .expect("q_user");
        assert_eq!(queued.context.caller.principal, Some(user("bia")));
    }

    /// Corrupt records keep failing their own reads after the tenant migration, as
    /// before it, and the rebuilt tables keep their foreign keys.
    #[tokio::test]
    async fn the_tenant_migration_keeps_corrupt_records_and_foreign_keys() {
        let mut conn = database_before_tenants();
        super::configure(&mut conn).unwrap();
        let store = SqliteStore::from_connection(conn);
        let local = TenantId::local();
        let thread = |id: &str| krusta_core::id::ThreadId::try_from(id).unwrap();
        let run_id = |id: &str| RunId::try_from(id).unwrap();
        let err = store
            .get_thread(&local, &thread("t_bad"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        let err = store.get_run(&local, &run_id("run_bad")).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        // Valid JSON that is not an owner object is not an earlier owner either.
        let err = store
            .get_thread(&local, &thread("t_string"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        let err = store
            .get_queued_run(&local, &run_id("q_bad"))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);

        let violations = store
            .call(|conn| {
                let mut stmt = conn
                    .prepare("PRAGMA foreign_key_check")
                    .map_err(Error::backend)?;
                let mut rows = stmt.query([]).map_err(Error::backend)?;
                Ok(rows.next().map_err(Error::backend)?.is_some())
            })
            .await
            .unwrap();
        assert!(!violations, "foreign keys hold after the migration");
    }

    /// An earlier owner whose tenant `TenantId` rejects fails the migration, which rolls
    /// back: the database stays at version 3, nothing moved out of reach.
    #[test]
    fn an_earlier_tenant_that_is_not_valid_fails_the_migration() {
        let mut conn = database_before_tenants();
        conn.execute(
            "UPDATE krusta_threads SET owner = ?1 WHERE id = 't_user'",
            [r#"{"user_id": "bia", "tenant_id": "a@b.com"}"#],
        )
        .unwrap();
        let err = super::configure(&mut conn).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(err.message().contains("a@b.com"), "{}", err.message());
        assert!(std::error::Error::source(&err).is_some());
        assert_eq!(super::user_version(&conn).unwrap(), 3);
    }

    #[test]
    fn the_tenant_version_names_the_tenant_migration() {
        let index = usize::try_from(super::TENANT_VERSION - 1).unwrap();
        assert_eq!(
            super::MIGRATIONS[index],
            include_str!("sql/0004_tenant.sql")
        );
    }

    /// An application table with a foreign key into a `krusta_` table stops the tenant
    /// migration before it drops anything, so no application row is deleted.
    #[test]
    fn a_foreign_key_into_krusta_tables_stops_the_tenant_migration() {
        let mut conn = database_before_tenants();
        conn.execute_batch(
            "CREATE TABLE app_notes (thread_id TEXT REFERENCES krusta_threads (id) \
             ON DELETE CASCADE); INSERT INTO app_notes VALUES ('t_user');",
        )
        .unwrap();
        let err = super::configure(&mut conn).unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(err.message().contains("app_notes"), "{}", err.message());
        assert_eq!(super::user_version(&conn).unwrap(), 3);
        let notes: i64 = conn
            .query_row("SELECT COUNT(*) FROM app_notes", [], |row| row.get(0))
            .unwrap();
        assert_eq!(notes, 1);
    }

    /// A database at schema version 2 (before queued runs) gets every later table on open.
    #[tokio::test]
    async fn a_version_2_database_is_upgraded() {
        use krusta_core::connector::QueuedRun;
        use krusta_core::runner::RequestContext;

        let mut conn = database_at(2);
        super::configure(&mut conn).unwrap();
        let store = SqliteStore::from_connection(conn);
        let id = RunId::generate();
        let queued = QueuedRun::new(
            serde_json::from_str(r#"{"messages": []}"#).unwrap(),
            RequestContext::default(),
        );
        store
            .put_queued_run(&TenantId::local(), &id, &queued)
            .await
            .unwrap();
        let read = store.get_queued_run(&TenantId::local(), &id).await.unwrap();
        assert_eq!(read, Some(queued));
    }

    #[test]
    fn terminal_statuses_match_is_terminal() {
        let all = [
            RunStatus::Pending,
            RunStatus::Running,
            RunStatus::Suspended,
            RunStatus::Completed,
            RunStatus::Failed,
            RunStatus::Cancelled,
        ];
        for status in all {
            assert_eq!(
                status.is_terminal(),
                super::TERMINAL.contains(&status),
                "{status:?}"
            );
        }
    }

    /// A database at schema version 4 (before run claims) holding a run gets the claims
    /// table on open, and the run can be claimed.
    #[tokio::test]
    async fn a_version_4_database_gets_run_claims() {
        use krusta_core::claim::{ClaimOutcome, ClaimTtl};
        use krusta_core::id::WorkerId;

        let conn = database_at(4);
        let run = Run::for_agent(AgentId::try_from("a").unwrap());
        conn.execute(
            "INSERT INTO krusta_runs (tenant_id, id, body) VALUES ('default', ?1, ?2)",
            [run.id.as_str(), &serde_json::to_string(&run).unwrap()],
        )
        .unwrap();
        let mut conn = conn;
        super::configure(&mut conn).unwrap();
        assert_eq!(super::user_version(&conn).unwrap(), super::latest_version());
        let store = SqliteStore::from_connection(conn);
        let outcome = store
            .claim_run(
                &TenantId::local(),
                &run.id,
                &WorkerId::generate(),
                ClaimTtl::DEFAULT,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, ClaimOutcome::Claimed(claim) if claim.generation == 1));
    }

    /// Corrupt claim rows are `backend` errors that keep their cause.
    #[tokio::test]
    async fn corrupt_stored_claims_are_backend_errors() {
        use krusta_core::claim::{ClaimTtl, Fence};
        use krusta_core::id::WorkerId;

        let store = SqliteStore::in_memory().unwrap();
        let run = Run::for_agent(AgentId::try_from("a").unwrap());
        store.put_run(&run).await.unwrap();
        store
            .claim_run(
                &TenantId::local(),
                &run.id,
                &WorkerId::generate(),
                ClaimTtl::DEFAULT,
            )
            .await
            .unwrap();
        for corruption in [
            "UPDATE krusta_run_claims SET owner = 'not an id'",
            "UPDATE krusta_run_claims SET owner = 'wrk_a', takeovers = 5000000000",
        ] {
            store
                .call(move |conn| conn.execute(corruption, []).map_err(Error::backend))
                .await
                .unwrap();
            let err = store
                .renew_claim(
                    &TenantId::local(),
                    &Fence::new(run.id.clone(), 1),
                    ClaimTtl::DEFAULT,
                )
                .await
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::Backend, "{corruption}");
            assert!(std::error::Error::source(&err).is_some(), "{corruption}");
        }
    }

    /// A stored step that no longer decodes is corrupt stored data: `backend` with the
    /// cause attached, from `get_step` and `list_steps`. A write that only needs to know
    /// the step is no longer `started` still answers `conflict`.
    #[tokio::test]
    async fn corrupt_stored_steps_are_backend_errors() {
        use krusta_core::claim::{ClaimOutcome, ClaimTtl};
        use krusta_core::id::WorkerId;
        use krusta_core::journal::{StepKind, StepRecord};
        use krusta_core::page::PageRequest;
        use krusta_core::time::Timestamp;

        let store = SqliteStore::in_memory().unwrap();
        let run = Run::for_agent(AgentId::try_from("a").unwrap());
        store.put_run(&run).await.unwrap();
        let tenant = TenantId::local();
        let ClaimOutcome::Claimed(claim) = store
            .claim_run(&tenant, &run.id, &WorkerId::generate(), ClaimTtl::DEFAULT)
            .await
            .unwrap()
        else {
            panic!("the first claim was not taken");
        };
        let step = StepRecord::started(
            tenant.clone(),
            run.id.clone(),
            0,
            StepKind::ModelCall { model: "m".into() },
            Timestamp::now(),
        );
        store
            .begin_step(&tenant, &step, &claim.fence())
            .await
            .unwrap();
        for corruption in [
            "UPDATE krusta_steps SET kind = 'not json'",
            "UPDATE krusta_steps SET kind = '{\"type\":\"model_call\",\"model\":\"m\"}', \
             state = '{\"type\":\"completed\"}'",
            "UPDATE krusta_steps SET state = '{\"type\":\"started\"}', usage = '[]'",
        ] {
            store
                .call(move |conn| conn.execute(corruption, []).map_err(Error::backend))
                .await
                .unwrap();
            let read = store.get_step(&tenant, &run.id, 0).await.map(|_| ());
            let listed = store
                .list_steps(&tenant, &run.id, None, &PageRequest::default())
                .await
                .map(|_| ());
            for result in [read, listed] {
                let err = result.unwrap_err();
                assert_eq!(err.code(), ErrorCode::Backend, "{corruption}: {err}");
                assert!(std::error::Error::source(&err).is_some(), "{corruption}");
            }
        }
        store
            .call(|conn| {
                conn.execute(
                    "UPDATE krusta_steps SET state = '{\"type\":\"completed\"}', usage = NULL",
                    [],
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();
        let fence = claim.fence();
        let retried = store.retry_step(&tenant, &run.id, 0, 1, &fence).await;
        let mut outcome = step;
        outcome.state = krusta_core::journal::StepState::Cancelled;
        outcome.finished_at = Some(Timestamp::now());
        let finished = store.finish_step(&tenant, &outcome, &run, &fence).await;
        for result in [retried, finished] {
            assert_eq!(result.unwrap_err().code(), ErrorCode::Conflict);
        }
    }

    /// The `detail` column of `EXPLAIN QUERY PLAN sql`, one line per step.
    fn query_plan(store: &SqliteStore, sql: &str, params: impl rusqlite::Params) -> String {
        let mut guard = store.conn.lock().unwrap();
        let conn = guard.get_mut().unwrap();
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let details = stmt
            .query_map(params, |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        details.join("\n")
    }

    #[test]
    fn list_messages_seeks_the_primary_key_index() {
        let store = SqliteStore::in_memory().unwrap();
        assert_eq!(
            query_plan(&store, FIRST_MESSAGES, params!["default", "thr_1", 51]),
            "SEARCH krusta_messages USING INDEX sqlite_autoindex_krusta_messages_1 (tenant_id=? AND thread_id=?)"
        );
        // The bound on `position` is part of the index seek, not a filter on a scan of
        // the whole thread.
        assert_eq!(
            query_plan(&store, NEXT_MESSAGES, params!["default", "thr_1", 10, 51]),
            "SEARCH krusta_messages USING INDEX sqlite_autoindex_krusta_messages_1 (tenant_id=? AND thread_id=? AND position>?)"
        );
    }
}
