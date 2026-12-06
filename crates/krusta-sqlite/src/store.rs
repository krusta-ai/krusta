use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::connector::{
    Checkpoint, QueuedRun, RunStore, Thread, ThreadStore, ensure_local_tenant, ensure_same_tenant,
};
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{MessageCursor, Page, PageRequest, ThreadCursor};
use krusta_core::principal::StoredOwner;
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use serde_json::{Map, Value};

/// Embedded migrations, in order. Migration `i` brings the schema from `user_version = i`
/// to `i + 1`. Never edit one that has shipped: add a new file instead.
const MIGRATIONS: &[&str] = &[
    include_str!("sql/0001_store.sql"),
    include_str!("sql/0002_thread_owner.sql"),
    include_str!("sql/0003_queued_runs.sql"),
];

/// How long a write waits for another connection to release the database.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// A [`Store`](krusta_core::connector::Store) on `SQLite`.
///
/// - Messages are numbered per thread. `append_messages` runs in one write transaction,
///   so it writes all messages or none and concurrent appends never interleave.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(run_id, seq)`, in a write transaction: of several writers racing on the same `seq`,
///   exactly one wins and the others get `conflict`.
/// - `transition_run` reads the stored run, compares its status with `from` and replaces
///   it inside one `BEGIN IMMEDIATE` transaction, which holds the database write lock
///   from the read to the commit: of several writers racing from the same status, exactly
///   one sees it and wins.
/// - Queued-run records are JSON documents in their own table, keyed by run id and
///   independent of the run row (a record may exist without its run and the other way
///   round). Like checkpoints, they are only removed explicitly, by `delete_queued_run`.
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
    async fn call<T, F>(&self, f: F) -> Result<T>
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
    /// back otherwise.
    async fn write<T, F>(&self, f: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    {
        self.call(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(Error::backend)?;
            let value = f(&tx)?;
            tx.commit().map_err(Error::backend)?;
            Ok(value)
        })
        .await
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
    // Migration `i` (from 0) brings the schema to version `i + 1`.
    for (_, sql) in (1_i64..)
        .zip(MIGRATIONS)
        .filter(|(version, _)| *version > current)
    {
        tx.execute_batch(sql).map_err(Error::backend)?;
    }
    tx.pragma_update(None, "user_version", latest_version())
        .map_err(Error::backend)?;
    tx.commit().map_err(Error::backend)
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
fn get<T: rusqlite::types::FromSql>(row: &Row<'_>, idx: usize) -> Result<T> {
    row.get(idx).map_err(Error::backend)
}

/// Serializes a value to the JSON text stored in a column.
///
/// A value that cannot be serialized is a bug, not bad input, so the error is
/// [`ErrorCode::Internal`].
fn to_json(value: &impl serde::Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|err| {
        Error::internal(format!("cannot serialize value for SQLite: {err}")).with_source(err)
    })
}

/// Decodes the JSON text of column `what`. Text that does not decode is corrupt stored
/// data, so the error is [`ErrorCode::Backend`].
fn from_json<T: serde::de::DeserializeOwned>(text: &str, what: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt {what} in SQLite: {err}"),
        )
        .with_source(err)
    })
}

/// Re-validates an id read back from column `what`. An id that the newtype rejects is
/// corrupt stored data, so the error is [`ErrorCode::Backend`], not
/// [`ErrorCode::InvalidInput`].
fn stored_id<T: TryFrom<String, Error = Error>>(
    row: &Row<'_>,
    idx: usize,
    what: &str,
) -> Result<T> {
    T::try_from(get::<String>(row, idx)?).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt {what} in SQLite: {}", err.message()),
        )
        .with_source(err)
    })
}

/// First page of `list_messages`: `?1` thread id, `?2` limit.
const FIRST_MESSAGES: &str = "SELECT position, body FROM krusta_messages \
     WHERE thread_id = ?1 ORDER BY position LIMIT ?2";

/// Following pages of `list_messages`: `?1` thread id, `?2` last position, `?3` limit.
const NEXT_MESSAGES: &str = "SELECT position, body FROM krusta_messages \
     WHERE thread_id = ?1 AND position > ?2 ORDER BY position LIMIT ?3";

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order.
const THREAD_COLUMNS: &str = "id, resource_id, title, metadata, created_at, owner";

fn thread_from_row(row: &Row<'_>) -> Result<Thread> {
    let metadata: Map<String, Value> = from_json(&get::<String>(row, 3)?, "thread metadata")?;
    let owner = get::<Option<String>>(row, 5)?
        .map(|text| from_json::<StoredOwner>(&text, "thread owner"))
        .transpose()?
        .and_then(|StoredOwner(owner)| owner);
    Ok(Thread {
        id: stored_id::<ThreadId>(row, 0, "thread id")?,
        // No tenant column until the backend keys by tenant (RFC 0011); `create_thread`
        // stores threads of `default` only.
        tenant_id: TenantId::local(),
        resource_id: stored_id::<ResourceId>(row, 1, "resource id")?,
        title: get(row, 2)?,
        metadata,
        owner,
        created_at: Timestamp(get(row, 4)?),
    })
}

/// Collects the rows of a query, converting each with `convert`.
fn collect_rows<T>(
    rows: &mut rusqlite::Rows<'_>,
    convert: impl Fn(&Row<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let mut items = Vec::new();
    while let Some(row) = rows.next().map_err(Error::backend)? {
        items.push(convert(row)?);
    }
    Ok(items)
}

#[async_trait]
impl ThreadStore for SqliteStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        ensure_local_tenant(&thread.tenant_id, "SqliteStore")?;
        let metadata = to_json(&thread.metadata)?;
        let owner = thread.owner.as_ref().map(to_json).transpose()?;
        let thread = thread.clone();
        self.write(move |tx| {
            let inserted = tx
                .prepare_cached(
                    "INSERT INTO krusta_threads \
                     (id, resource_id, title, metadata, created_at, owner) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT (id) DO NOTHING",
                )
                .and_then(|mut stmt| {
                    stmt.execute(params![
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
        if !tenant.is_local() {
            return Ok(None);
        }
        let id = id.clone();
        self.call(move |conn| {
            conn.prepare_cached(&format!(
                "SELECT {THREAD_COLUMNS} FROM krusta_threads WHERE id = ?1"
            ))
            .and_then(|mut stmt| {
                stmt.query_row([id.as_str()], |row| Ok(thread_from_row(row)))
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
        if !tenant.is_local() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let after = page
            .cursor
            .as_deref()
            .map(ThreadCursor::try_from)
            .transpose()?;
        let resource = resource.clone();
        let limit = page.effective_limit();
        let fetch = page.limit_plus_one();
        let mut items = self
            .call(move |conn| {
                // Newest first, the id breaks ties (same order as `MemoryStore`). The first
                // page and the following ones use separate statements, so the keyset bound
                // is a plain condition the index on (resource_id, created_at DESC, id) serves.
                let mut stmt = match after {
                    None => conn.prepare_cached(&format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads WHERE resource_id = ?1 \
                         ORDER BY created_at DESC, id ASC LIMIT ?2"
                    )),
                    Some(_) => conn.prepare_cached(&format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE resource_id = ?1 \
                           AND (created_at < ?2 OR (created_at = ?2 AND id > ?3)) \
                         ORDER BY created_at DESC, id ASC LIMIT ?4"
                    )),
                }
                .map_err(Error::backend)?;
                let mut rows = match after {
                    None => stmt.query(params![resource.as_str(), fetch]),
                    Some(ThreadCursor { created_at, id }) => stmt.query(params![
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
        let next_cursor = if items.len() > limit {
            items.truncate(limit);
            items
                .last()
                .map(|thread| ThreadCursor::after(thread).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        ensure_local_tenant(tenant, "SqliteStore")?;
        let id = id.clone();
        self.write(move |tx| {
            // `ON DELETE CASCADE` removes the messages too; deleting them explicitly keeps
            // a database opened elsewhere without foreign keys clean as well.
            tx.execute(
                "DELETE FROM krusta_messages WHERE thread_id = ?1",
                [id.as_str()],
            )
            .map_err(Error::backend)?;
            tx.execute("DELETE FROM krusta_threads WHERE id = ?1", [id.as_str()])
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
        ensure_local_tenant(tenant, "SqliteStore")?;
        let bodies = messages.iter().map(to_json).collect::<Result<Vec<_>>>()?;
        let thread = thread.clone();
        self.write(move |tx| {
            let exists = tx
                .prepare_cached("SELECT 1 FROM krusta_threads WHERE id = ?1")
                .and_then(|mut stmt| stmt.exists([thread.as_str()]))
                .map_err(Error::backend)?;
            if !exists {
                return Err(Error::not_found("thread", &thread));
            }
            // The write transaction holds the database lock until commit, so positions are
            // dense and follow commit order.
            let next: i64 = tx
                .prepare_cached(
                    "SELECT COALESCE(MAX(position) + 1, 0) FROM krusta_messages \
                     WHERE thread_id = ?1",
                )
                .and_then(|mut stmt| stmt.query_row([thread.as_str()], |row| row.get(0)))
                .map_err(Error::backend)?;
            let mut insert = tx
                .prepare_cached(
                    "INSERT INTO krusta_messages (thread_id, position, body) VALUES (?1, ?2, ?3)",
                )
                .map_err(Error::backend)?;
            for (position, body) in (next..).zip(&bodies) {
                insert
                    .execute(params![thread.as_str(), position, body])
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
        if !tenant.is_local() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let after = page
            .cursor
            .as_deref()
            .map(MessageCursor::try_from)
            .transpose()?;
        let thread = thread.clone();
        let limit = page.effective_limit();
        let fetch = page.limit_plus_one();
        let rows = self
            .call(move |conn| {
                // Separate statements for the first page and the following ones, so the
                // bound is a plain `position > ?` that seeks the primary key
                // (thread_id, position) instead of scanning the thread from its start.
                let mut stmt = match after {
                    None => conn.prepare_cached(FIRST_MESSAGES),
                    Some(_) => conn.prepare_cached(NEXT_MESSAGES),
                }
                .map_err(Error::backend)?;
                let mut rows = match after {
                    None => stmt.query(params![thread.as_str(), fetch]),
                    Some(MessageCursor(position)) => {
                        stmt.query(params![thread.as_str(), position, fetch])
                    }
                }
                .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    Ok((get::<i64>(row, 0)?, get::<String>(row, 1)?))
                })
            })
            .await?;
        let next_cursor = if rows.len() > limit {
            rows.get(limit - 1)
                .map(|(position, _)| MessageCursor(*position).to_string())
        } else {
            None
        };
        let items = rows
            .iter()
            .take(limit)
            .map(|(_, body)| from_json(body, "message"))
            .collect::<Result<_>>()?;
        Ok(Page { items, next_cursor })
    }
}

#[async_trait]
impl RunStore for SqliteStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        ensure_local_tenant(&run.tenant_id, "SqliteStore")?;
        let id = run.id.clone();
        let body = to_json(run)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "INSERT INTO krusta_runs (id, body) VALUES (?1, ?2) \
                 ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            )
            .and_then(|mut stmt| stmt.execute(params![id.as_str(), body]))
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        let id = id.clone();
        let body = self
            .call(move |conn| {
                conn.prepare_cached("SELECT body FROM krusta_runs WHERE id = ?1")
                    .and_then(|mut stmt| {
                        stmt.query_row([id.as_str()], |row| row.get::<_, String>(0))
                            .optional()
                    })
                    .map_err(Error::backend)
            })
            .await?;
        body.map(|body| from_json(&body, "run")).transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        ensure_local_tenant(tenant, "SqliteStore")?;
        let seq = i64::try_from(checkpoint.seq).map_err(|err| {
            Error::invalid_input(format!("checkpoint seq {} is too large", checkpoint.seq))
                .with_source(err)
        })?;
        let state = to_json(&checkpoint.state)?;
        let run_id = checkpoint.run_id.clone();
        let created_at = checkpoint.created_at.as_millis();
        self.write(move |tx| {
            // Inserts only when `seq` is the next one. The write transaction serializes
            // writers, and the primary key backs the check up (`DO NOTHING`).
            let inserted = tx
                .prepare_cached(
                    "INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) \
                     SELECT ?1, ?2, ?3, ?4 \
                     WHERE ?2 = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_checkpoints \
                                 WHERE run_id = ?1) \
                     ON CONFLICT (run_id, seq) DO NOTHING",
                )
                .and_then(|mut stmt| stmt.execute(params![run_id.as_str(), seq, state, created_at]))
                .map_err(Error::backend)?;
            if inserted == 0 {
                return Err(Error::conflict(format!(
                    "checkpoint seq {seq} for run `{run_id}` is not the next one"
                )));
            }
            Ok(())
        })
        .await
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        let run_id = run.clone();
        let row = self
            .call(move |conn| {
                conn.prepare_cached(
                    "SELECT seq, state, created_at FROM krusta_checkpoints WHERE run_id = ?1 \
                     ORDER BY seq DESC LIMIT 1",
                )
                .and_then(|mut stmt| {
                    stmt.query_row([run_id.as_str()], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    })
                    .optional()
                })
                .map_err(Error::backend)
            })
            .await?;
        row.map(|(seq, state, created_at)| {
            Ok(Checkpoint {
                run_id: run.clone(),
                seq: u64::try_from(seq).map_err(|err| {
                    Error::new(ErrorCode::Backend, format!("negative checkpoint seq {seq}"))
                        .with_source(err)
                })?,
                state: from_json(&state, "checkpoint state")?,
                created_at: Timestamp(created_at),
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
        if to.id != *id {
            return Err(Error::invalid_input(format!(
                "transition_run: run `{}` given for id `{id}`",
                to.id
            )));
        }
        ensure_same_tenant(tenant, &to.tenant_id)?;
        ensure_local_tenant(tenant, "SqliteStore")?;
        let id = id.clone();
        let body = to_json(to)?;
        self.write(move |tx| {
            // The immediate transaction holds the write lock from this read to the commit,
            // so no other writer can change the run in between.
            let stored = tx
                .prepare_cached("SELECT body FROM krusta_runs WHERE id = ?1")
                .and_then(|mut stmt| {
                    stmt.query_row([id.as_str()], |row| row.get::<_, String>(0))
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
            tx.prepare_cached("UPDATE krusta_runs SET body = ?2 WHERE id = ?1")
                .and_then(|mut stmt| stmt.execute(params![id.as_str(), body]))
                .map_err(Error::backend)?;
            Ok(true)
        })
        .await
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        ensure_local_tenant(tenant, "SqliteStore")?;
        let id = id.clone();
        let body = to_json(queued)?;
        self.write(move |tx| {
            tx.prepare_cached(
                "INSERT INTO krusta_queued_runs (run_id, body) VALUES (?1, ?2) \
                 ON CONFLICT (run_id) DO UPDATE SET body = excluded.body",
            )
            .and_then(|mut stmt| stmt.execute(params![id.as_str(), body]))
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        let id = id.clone();
        let body = self
            .call(move |conn| {
                conn.prepare_cached("SELECT body FROM krusta_queued_runs WHERE run_id = ?1")
                    .and_then(|mut stmt| {
                        stmt.query_row([id.as_str()], |row| row.get::<_, String>(0))
                            .optional()
                    })
                    .map_err(Error::backend)
            })
            .await?;
        body.map(|body| from_json(&body, "queued run")).transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        ensure_local_tenant(tenant, "SqliteStore")?;
        let id = id.clone();
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_queued_runs WHERE run_id = ?1",
                [id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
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

    #[tokio::test]
    async fn a_too_large_checkpoint_seq_keeps_the_conversion_error_as_source() {
        use krusta_core::connector::{Checkpoint, RunStore};
        use krusta_core::id::RunId;
        use krusta_core::time::Timestamp;

        let store = SqliteStore::in_memory().unwrap();
        let checkpoint = Checkpoint {
            run_id: RunId::try_from("run_1").unwrap(),
            seq: u64::MAX,
            state: serde_json::Value::Null,
            created_at: Timestamp(0),
        };
        let err = store
            .put_checkpoint(&TenantId::local(), &checkpoint)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput);
        let source = std::error::Error::source(&err).expect("the conversion error is kept");
        assert!(
            source.downcast_ref::<std::num::TryFromIntError>().is_some(),
            "{source:?}"
        );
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
                     INSERT INTO krusta_queued_runs (run_id, body) VALUES ('x', '{');",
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

    /// Owners and queued contexts stored by earlier releases: a user alone still reads,
    /// one that names a tenant is a `backend` error until the tenant migration.
    #[tokio::test]
    async fn earlier_owners_and_contexts_read_or_fail_as_backend() {
        let store = SqliteStore::in_memory().unwrap();
        let thread = Thread::new(ResourceId::try_from("r1").unwrap());
        store.create_thread(&thread).await.unwrap();
        let set_owner = |owner: &'static str| {
            store.call(move |conn| {
                conn.execute("UPDATE krusta_threads SET owner = ?1", [owner])
                    .map_err(Error::backend)
            })
        };

        set_owner(r#"{"user_id": "ana"}"#).await.unwrap();
        let read = store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap()
            .unwrap();
        let ana = krusta_core::principal::Principal::User {
            user_id: krusta_core::id::UserId::from_static("ana"),
        };
        assert_eq!(read.owner, Some(ana));
        let read_owner = read.owner;

        set_owner(r#"{"user_id": "ana", "tenant_id": "acme"}"#)
            .await
            .unwrap();
        let err = store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);

        let set_context = |context: &'static str| {
            let body = format!(r#"{{"request": {{"messages": []}}, "context": {context}}}"#);
            store.call(move |conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO krusta_queued_runs (run_id, body) VALUES ('q', ?1)",
                    [body],
                )
                .map_err(Error::backend)
            })
        };
        let queued = RunId::try_from("q").unwrap();
        set_context(r#"{"user_id": "ana"}"#).await.unwrap();
        let read = store
            .get_queued_run(&TenantId::local(), &queued)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.context.caller.owner(), read_owner);
        set_context(r#"{"user_id": "ana", "tenant_id": "acme"}"#)
            .await
            .unwrap();
        let err = store
            .get_queued_run(&TenantId::local(), &queued)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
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
            query_plan(&store, FIRST_MESSAGES, params!["thr_1", 51]),
            "SEARCH krusta_messages USING INDEX sqlite_autoindex_krusta_messages_1 (thread_id=?)"
        );
        // The bound on `position` is part of the index seek, not a filter on a scan of
        // the whole thread.
        assert_eq!(
            query_plan(&store, NEXT_MESSAGES, params!["thr_1", 10, 51]),
            "SEARCH krusta_messages USING INDEX sqlite_autoindex_krusta_messages_1 (thread_id=? AND position>?)"
        );
    }
}
