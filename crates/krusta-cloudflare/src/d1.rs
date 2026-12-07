//! [`D1Store`]: threads, messages, runs, checkpoints, queued-run records and resources in
//! a Cloudflare D1 database, over the D1 REST API.

use async_trait::async_trait;
use krusta_core::connector::{
    Checkpoint, QueuedRun, Resource, RunStore, Thread, ThreadFilter, ThreadStore,
    ensure_same_tenant, resource_owner_key,
};
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{MessageCursor, Page, PageRequest, ThreadCursor};
use krusta_core::principal::PrincipalKey;
use krusta_core::run::{Run, RunStatus};
use krusta_core::{Error, ErrorCode, Result};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::client::{ApiFailure, CloudflareClient};

/// The schema version this release writes into `krusta_schema`. Version 1 is the schema
/// of earlier releases, which recorded no version; version 2 keys every table by tenant;
/// version 3 keeps each thread's owner key ([`OWNER_KEY_MIGRATION`]).
const SCHEMA_VERSION: i64 = 3;

/// The version [`TENANT_MIGRATION`] brings the schema to.
const TENANT_VERSION: i64 = 2;

/// Schema version 3 (RFC 0011): threads are listed per resource, and a resource is keyed
/// by tenant, owner and id, so `owner_key` keeps the owner part of that key next to the
/// thread and `list_threads` filters by owner in the query. It holds the owner's key
/// (`user:<id>`, `service_account:<id>`), an empty string for a thread with no owner, and
/// NULL for an owner without a key (`unknown`, or a body this release cannot read), which
/// no listing returns. An agent gets NULL too, as in `Thread::owner_key`. A second process
/// running it at the same time fails on the `ALTER TABLE` and changes nothing. Stop
/// processes of earlier releases first: a thread they create later has no owner key, and
/// no listing returns it.
const OWNER_KEY_MIGRATION: &[&str] = &[
    "ALTER TABLE krusta_threads ADD COLUMN owner_key TEXT",
    "UPDATE krusta_threads SET owner_key =
        CASE
            WHEN NOT json_valid(body) OR json_type(body) <> 'object' THEN NULL
            WHEN json_type(body, '$.owner') IS NULL OR json_type(body, '$.owner') = 'null'
                THEN ''
            WHEN json_extract(body, '$.owner.type') = 'user'
                 AND json_type(body, '$.owner.user_id') = 'text'
                THEN 'user:' || json_extract(body, '$.owner.user_id')
            WHEN json_extract(body, '$.owner.type') = 'service_account'
                 AND json_type(body, '$.owner.service_account_id') = 'text'
                THEN 'service_account:' || json_extract(body, '$.owner.service_account_id')
        END",
    // Serves `list_threads`: per tenant, owner and resource, newest first, id as
    // tie-breaker.
    "DROP INDEX IF EXISTS krusta_threads_by_tenant_resource",
    "CREATE INDEX krusta_threads_by_tenant_owner_resource
        ON krusta_threads (tenant_id, owner_key, resource_id, created_at DESC, id)",
    "UPDATE krusta_schema SET version = 3 WHERE id = 0",
];

/// The tables of schema version 1, as earlier releases created them. Every statement is
/// idempotent; [`D1Store::migrate`] runs them before [`TENANT_MIGRATION`] so a fresh
/// database and an earlier one take the same path. Released statements never change.
const SCHEMA_V1: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_threads (
        id TEXT PRIMARY KEY,
        resource_id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        body TEXT NOT NULL
    )",
    "CREATE INDEX IF NOT EXISTS krusta_threads_by_resource
        ON krusta_threads (resource_id, created_at DESC, id)",
    "CREATE TABLE IF NOT EXISTS krusta_messages (
        thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
        pos INTEGER NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (thread_id, pos)
    )",
    "CREATE TABLE IF NOT EXISTS krusta_runs (
        id TEXT PRIMARY KEY,
        body TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS krusta_checkpoints (
        run_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (run_id, seq)
    )",
    "CREATE TABLE IF NOT EXISTS krusta_queued_runs (
        run_id TEXT PRIMARY KEY,
        body TEXT NOT NULL
    )",
];

/// Whether `$1` (a JSON column) holds an owner of an earlier release at `$2` (a JSON
/// path): an object without `type`, `{"user_id"?, "tenant_id"?}`. `CASE` evaluates
/// `json_type` only for valid JSON, which it needs.
macro_rules! earlier_owner {
    ($body:literal, $path:literal) => {
        concat!(
            "CASE WHEN json_valid(",
            $body,
            ") THEN json_type(",
            $body,
            ", '",
            $path,
            "') = 'object' AND json_type(",
            $body,
            ", '",
            $path,
            ".type') IS NULL ELSE 0 END"
        )
    };
}

/// Threads and runs of schema version 1 with the tenant each one moves to: the tenant of
/// an earlier owner, else the `tenant_id` of the body, else `default`. Columns: `tenant`
/// plus the table's own columns and `earlier`. A body that is not JSON goes to `default`.
macro_rules! v1_with_tenant {
    ($table:literal, $columns:literal) => {
        concat!(
            "SELECT ",
            $columns,
            ", earlier, CAST(
                 CASE WHEN earlier
                      THEN COALESCE(json_extract(body, '$.owner.tenant_id'),
                                    json_extract(body, '$.tenant_id'), 'default')
                      WHEN json_valid(body)
                      THEN COALESCE(json_extract(body, '$.tenant_id'), 'default')
                      ELSE 'default' END AS TEXT) AS tenant
             FROM (SELECT ",
            $columns,
            ", ",
            earlier_owner!("body", "$.owner"),
            " AS earlier FROM ",
            $table,
            ")"
        )
    };
}

/// Threads of schema version 1 with their tenant ([`v1_with_tenant!`]).
macro_rules! v1_threads {
    () => {
        v1_with_tenant!("krusta_threads", "id, resource_id, created_at, body")
    };
}

/// Runs of schema version 1 with their tenant ([`v1_with_tenant!`]).
macro_rules! v1_runs {
    () => {
        v1_with_tenant!("krusta_runs", "id, body")
    };
}

/// Queued runs of schema version 1 with the tenant of their context: an earlier context
/// (`user_id` and `tenant_id` instead of `caller`) gives its `tenant_id`, a current one
/// its caller's tenant, else `default`.
macro_rules! v1_queued_runs {
    () => {
        "SELECT run_id, body, earlier, CAST(
             CASE WHEN earlier
                  THEN COALESCE(json_extract(body, '$.context.tenant_id'), 'default')
                  WHEN json_valid(body)
                  THEN COALESCE(json_extract(body, '$.context.caller.scope.tenant_id'),
                                'default')
                  ELSE 'default' END AS TEXT) AS tenant
         FROM (
             SELECT run_id, body,
                 CASE WHEN json_valid(body)
                      THEN json_type(body, '$.context.caller') IS NULL
                           AND (json_type(body, '$.context.user_id') IS NOT NULL
                                OR json_type(body, '$.context.tenant_id') IS NOT NULL)
                      ELSE 0 END AS earlier
             FROM krusta_queued_runs
         )"
    };
}

/// The body of an earlier thread or run in the current shape: `tenant_id` set to the
/// row's tenant, and an earlier owner rewritten as a `Principal` (`{"type": "user", ...}`
/// with its `user_id`, or `null` when it had only a tenant).
macro_rules! current_body {
    () => {
        "CASE WHEN earlier
              THEN json_set(body, '$.tenant_id', tenant, '$.owner', json(
                       CASE WHEN json_extract(body, '$.owner.user_id') IS NOT NULL
                            THEN json_object('type', 'user',
                                             'user_id', json_extract(body, '$.owner.user_id'))
                            END))
              WHEN json_valid(body) THEN json_set(body, '$.tenant_id', tenant)
              ELSE body END"
    };
}

/// The tenant each row of `krusta_threads` of schema version 1 moves to, as one `tenant`
/// column ([`v1_threads!`]). With [`V1_RUN_TENANTS`] and [`V1_QUEUED_RUN_TENANTS`], every
/// tenant the tenant migration writes: checkpoints and messages follow their run and
/// thread, so they add none. Each one reads only its own table, so
/// [`D1Store::migrate`] can leave out a table an earlier release had not created yet.
const V1_THREAD_TENANTS: &str = concat!("SELECT tenant FROM (", v1_threads!(), ")");

/// The tenant of each row of `krusta_runs` of schema version 1 ([`V1_THREAD_TENANTS`]).
const V1_RUN_TENANTS: &str = concat!("SELECT tenant FROM (", v1_runs!(), ")");

/// The tenant of each row of `krusta_queued_runs` of schema version 1
/// ([`V1_THREAD_TENANTS`]).
const V1_QUEUED_RUN_TENANTS: &str = concat!("SELECT tenant FROM (", v1_queued_runs!(), ")");

/// The tables of schema version 1 that hold a tenant, each with the query of its tenants.
const V1_TENANT_SOURCES: [(&str, &str); 3] = [
    ("krusta_threads", V1_THREAD_TENANTS),
    ("krusta_runs", V1_RUN_TENANTS),
    ("krusta_queued_runs", V1_QUEUED_RUN_TENANTS),
];

/// The distinct tenants of the given queries of [`V1_TENANT_SOURCES`].
fn distinct_tenants<'a>(queries: impl IntoIterator<Item = &'a str>) -> String {
    let union = queries.into_iter().collect::<Vec<_>>().join(" UNION ");
    format!("SELECT DISTINCT tenant FROM ({union})")
}

/// The guard of the tenant migration, run inside its batch after the tables of schema
/// version 1 exist: it fails the batch (a `CHECK` violation on `krusta_schema`) when a
/// row names a tenant outside `?1`, the JSON array of tenants that
/// [`D1Store::migrate`] checked before. A process of an earlier release that wrote such a
/// row after the checks makes the migration fail instead of moving the row into a tenant
/// nobody can read. `{tenants}` is replaced by the [`distinct_tenants`] of every source.
const TENANT_GUARD: &str = "INSERT INTO krusta_schema (id, version)
    SELECT 1, 0 WHERE EXISTS (
        SELECT 1 FROM ({tenants})
        WHERE tenant NOT IN (SELECT value FROM json_each(?1)))";

/// Application tables whose schema names a `krusta_` table after `REFERENCES`: the
/// tenant migration drops and rebuilds the store's tables, which would delete rows that
/// cascade from them. `sqlite_master` is the one schema source D1 documents.
const FOREIGN_KEYS_INTO_KRUSTA: &str = "SELECT name FROM sqlite_master
    WHERE type = 'table' AND name NOT LIKE 'krusta\\_%' ESCAPE '\\'
      AND lower(sql) LIKE '%references%krusta\\_%' ESCAPE '\\'
    LIMIT 1";

/// The first statement of every migration: it creates `krusta_schema` without
/// `IF NOT EXISTS`, so a migration that raced another one fails before it runs anything
/// else, even [`SCHEMA_V1`] (whose index would otherwise land on the new tables).
const CREATE_SCHEMA_TABLE: &str = "CREATE TABLE krusta_schema (
    id INTEGER PRIMARY KEY CHECK (id = 0),
    version INTEGER NOT NULL
)";

/// Schema version 2 (RFC 0011): `tenant_id` becomes the first column of every key, so the
/// same id in two tenants names two records. `SQLite` cannot change a primary key in
/// place, so each table is rebuilt: create the new table, copy the rows, drop the old one,
/// rename. Existing rows go to the tenant recorded in their owner (or a queued run's
/// context), or `default`; messages and checkpoints follow their thread and run; earlier
/// owners and contexts are rewritten in the current shape.
///
/// [`D1Store::migrate`] sends [`CREATE_SCHEMA_TABLE`], [`SCHEMA_V1`], [`TENANT_GUARD`]
/// and these statements in one `batch` request to the REST `/query` endpoint, and relies
/// on D1 running that batch as one SQL transaction, so that if one statement fails none is
/// kept. Cloudflare documents this for the Workers binding's `db.batch()`, not for the
/// REST endpoint: the live test `a_failed_batch_changes_nothing_live` (in
/// `tests/d1_live.rs`) checks it on a real database, with the same kinds of statements.
const TENANT_MIGRATION: &[&str] = &[
    "CREATE TABLE krusta_threads_v2 (
        tenant_id TEXT NOT NULL,
        id TEXT NOT NULL,
        resource_id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, id)
    )",
    concat!(
        "INSERT INTO krusta_threads_v2 (tenant_id, id, resource_id, created_at, body)
         SELECT tenant, id, resource_id, created_at, ",
        current_body!(),
        " FROM (",
        v1_threads!(),
        ")"
    ),
    "CREATE TABLE krusta_messages_v2 (
        tenant_id TEXT NOT NULL,
        thread_id TEXT NOT NULL,
        pos INTEGER NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, thread_id, pos),
        FOREIGN KEY (tenant_id, thread_id)
            REFERENCES krusta_threads_v2 (tenant_id, id) ON DELETE CASCADE
    )",
    // Messages without a thread could never be read, and are not copied. Thread ids were
    // unique before this migration, so the join finds at most one thread.
    "INSERT INTO krusta_messages_v2 (tenant_id, thread_id, pos, body)
     SELECT t.tenant_id, m.thread_id, m.pos, m.body
     FROM krusta_messages AS m JOIN krusta_threads_v2 AS t ON t.id = m.thread_id",
    "CREATE TABLE krusta_runs_v2 (
        tenant_id TEXT NOT NULL,
        id TEXT NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, id)
    )",
    concat!(
        "INSERT INTO krusta_runs_v2 (tenant_id, id, body) SELECT tenant, id, ",
        current_body!(),
        " FROM (",
        v1_runs!(),
        ")"
    ),
    "CREATE TABLE krusta_checkpoints_v2 (
        tenant_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, run_id, seq)
    )",
    // Run ids were unique before this migration, so the join finds at most one run.
    "INSERT INTO krusta_checkpoints_v2 (tenant_id, run_id, seq, body)
     SELECT COALESCE(r.tenant_id, 'default'), c.run_id, c.seq, c.body
     FROM krusta_checkpoints AS c LEFT JOIN krusta_runs_v2 AS r ON r.id = c.run_id",
    "CREATE TABLE krusta_queued_runs_v2 (
        tenant_id TEXT NOT NULL,
        run_id TEXT NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, run_id)
    )",
    concat!(
        "INSERT INTO krusta_queued_runs_v2 (tenant_id, run_id, body)
         SELECT tenant, run_id,
             CASE WHEN earlier
                  THEN json_set(
                           json_remove(body, '$.context.user_id', '$.context.tenant_id'),
                           '$.context.caller',
                           json_object(
                               'principal', json(
                                   CASE WHEN json_extract(body, '$.context.user_id') IS NOT NULL
                                        THEN json_object('type', 'user', 'user_id',
                                                         json_extract(body, '$.context.user_id'))
                                        END),
                               'scope', json_object('tenant_id', tenant),
                               'roles', json_array()))
                  ELSE body END
         FROM (",
        v1_queued_runs!(),
        ")"
    ),
    // Messages first: they reference the old threads.
    "DROP TABLE krusta_messages",
    "DROP TABLE krusta_threads",
    "DROP TABLE krusta_runs",
    "DROP TABLE krusta_checkpoints",
    "DROP TABLE krusta_queued_runs",
    // Renaming a table also renames it in the foreign keys that point at it.
    "ALTER TABLE krusta_threads_v2 RENAME TO krusta_threads",
    "ALTER TABLE krusta_messages_v2 RENAME TO krusta_messages",
    "ALTER TABLE krusta_runs_v2 RENAME TO krusta_runs",
    "ALTER TABLE krusta_checkpoints_v2 RENAME TO krusta_checkpoints",
    "ALTER TABLE krusta_queued_runs_v2 RENAME TO krusta_queued_runs",
    // Serves `list_threads`: per tenant and resource, newest first, id as tie-breaker.
    "CREATE INDEX krusta_threads_by_tenant_resource
        ON krusta_threads (tenant_id, resource_id, created_at DESC, id)",
    // Resources (RFC 0011): keyed by tenant, owner key (empty for no owner) and id. The
    // body is the JSON `Resource`.
    "CREATE TABLE krusta_resources (
        tenant_id TEXT NOT NULL,
        owner_key TEXT NOT NULL,
        id TEXT NOT NULL,
        body TEXT NOT NULL,
        PRIMARY KEY (tenant_id, owner_key, id)
    )",
    "INSERT INTO krusta_schema (id, version) VALUES (0, 2)",
];

/// Appends all messages in one statement, so the append is atomic on its own (see the
/// type docs). `?1` is the tenant, `?3` a JSON array of serialized messages; positions
/// continue after the thread's last one. Nothing is written when the thread does not
/// exist in the tenant.
const APPEND_MESSAGES: &str = "INSERT INTO krusta_messages (tenant_id, thread_id, pos, body)
    SELECT ?1, ?2,
           (SELECT COALESCE(MAX(pos), -1) FROM krusta_messages
            WHERE tenant_id = ?1 AND thread_id = ?2)
               + 1 + CAST(j.key AS INTEGER),
           j.value
    FROM json_each(?3) AS j
    WHERE EXISTS (SELECT 1 FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2)";

/// Writes checkpoint `?3` of tenant `?1` only if it is exactly `latest + 1` (0 for the
/// first). The primary key on `(tenant_id, run_id, seq)` backs this up: a duplicate is
/// ignored, never written.
const PUT_CHECKPOINT: &str = "INSERT INTO krusta_checkpoints (tenant_id, run_id, seq, body)
    SELECT ?1, ?2, CAST(?3 AS INTEGER), ?4
    WHERE (SELECT COALESCE(MAX(seq), -1) + 1 FROM krusta_checkpoints
           WHERE tenant_id = ?1 AND run_id = ?2)
          = CAST(?3 AS INTEGER)
    ON CONFLICT DO NOTHING";

/// Replaces run `?2` of tenant `?1` with body `?4` only if the status stored in its body
/// is `?3`. One statement, so the comparison and the write are atomic; zero rows changed
/// means the run is missing or has another status.
const TRANSITION_RUN: &str = "UPDATE krusta_runs SET body = ?4
    WHERE tenant_id = ?1 AND id = ?2 AND json_extract(body, '$.status') = ?3";

/// A [`Store`](krusta_core::connector::Store) in a Cloudflare D1 database, for apps
/// running outside Workers (servers, CLIs, sandboxes).
///
/// It talks to `POST /accounts/{account_id}/d1/database/{database_id}/query` with bound
/// parameters. Call [`migrate`](Self::migrate) once (it is idempotent) to create or
/// upgrade the `krusta_*` tables.
///
/// # How the contract is kept
///
/// - **Tenants** (RFC 0011): every key starts with `tenant_id`, so the same id in two
///   tenants names two records, and every statement is bound to one tenant.
/// - **Checkpoints**: `PRIMARY KEY (tenant_id, run_id, seq)` plus one conditional
///   `INSERT ... SELECT ... WHERE seq = latest + 1 ON CONFLICT DO NOTHING`. D1 runs one
///   statement at a time on the database's primary, so the check and the write cannot
///   interleave with another writer; zero rows written (or a constraint error) is a
///   `conflict`.
/// - **Atomic appends**: `append_messages` is a single `INSERT ... SELECT` over
///   `json_each(?)`, and a single `SQLite` statement is always atomic, so it does not
///   depend on how D1 groups the statements of a request. It writes nothing when the
///   thread is missing, which is reported as `not_found`.
/// - **Deletes**: messages reference their thread with `ON DELETE CASCADE` (D1 enforces
///   foreign keys by default), and the same request also deletes the messages explicitly,
///   so a database with foreign keys disabled is cleaned up too.
/// - **Conditional run writes**: `transition_run` is a single
///   `UPDATE ... WHERE tenant_id = ? AND id = ? AND json_extract(body, '$.status') = ?`,
///   atomic like any single `SQLite` statement; the `changes` count in the response's
///   `meta` says whether it wrote. A run row whose body is not JSON fails the statement
///   (`backend`).
/// - **Queued runs**: records live in their own `krusta_queued_runs` table (body = the
///   record as JSON), with no foreign key to the run, like checkpoints: deleting one never
///   touches the run, and nothing but `delete_queued_run` removes one.
/// - **Resources**: JSON documents keyed by `(tenant_id, owner key, id)`, the owner key
///   empty for a resource with no owner.
///
/// Parameters are always sent as strings, as the REST API documents them; the SQL casts
/// them to integers where needed.
///
/// ```no_run
/// use krusta_cloudflare::{CloudflareClient, D1Store};
/// use krusta_core::connector::{Thread, ThreadStore};
/// use krusta_core::id::ResourceId;
///
/// # async fn demo() -> krusta_core::Result<()> {
/// let client = CloudflareClient::from_env()?;
/// let store = D1Store::new(client, "your-d1-database-id")?;
/// store.migrate().await?;
///
/// let thread = Thread::new(ResourceId::try_from("user_1")?);
/// store.create_thread(&thread).await?;
/// assert_eq!(store.get_thread(&thread.tenant_id, &thread.id).await?, Some(thread));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct D1Store {
    client: CloudflareClient,
    database_id: String,
}

/// One statement of a request.
#[derive(Debug, Serialize)]
struct Statement<'a> {
    sql: &'a str,
    params: Vec<String>,
}

impl<'a> Statement<'a> {
    fn new(sql: &'a str, params: Vec<String>) -> Self {
        Self { sql, params }
    }
}

/// Body of a multi-statement request.
#[derive(Debug, Serialize)]
struct Batch<'a> {
    batch: Vec<Statement<'a>>,
}

/// The result of one statement, as documented for the `query` endpoint.
#[derive(Debug, Default, Deserialize)]
struct QueryResult {
    #[serde(default)]
    results: Vec<Map<String, Value>>,
    #[serde(default)]
    meta: QueryMeta,
}

/// The part of the `meta` object this store reads.
#[derive(Debug, Default, Deserialize)]
struct QueryMeta {
    #[serde(default)]
    changes: u64,
}

/// Longest D1 database id accepted (a UUID has 36 characters).
const MAX_DATABASE_ID_LEN: usize = 64;

impl D1Store {
    /// A store over the D1 database `database_id` of the client's account.
    ///
    /// Fails with `invalid_input` when `database_id` is empty, longer than
    /// 64 characters or has characters other than ASCII letters, digits and `-` (D1 ids
    /// are UUIDs such as `xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`).
    pub fn new(client: CloudflareClient, database_id: impl Into<String>) -> Result<Self> {
        let database_id = database_id.into();
        let valid = (1..=MAX_DATABASE_ID_LEN).contains(&database_id.len())
            && database_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-');
        if !valid {
            return Err(Error::invalid_input(format!(
                "D1 database id must be 1 to {MAX_DATABASE_ID_LEN} ASCII letters, digits or `-`"
            )));
        }
        Ok(Self {
            client,
            database_id,
        })
    }

    /// The D1 database id.
    pub fn database_id(&self) -> &str {
        &self.database_id
    }

    /// Creates the `krusta_*` tables and indexes, or brings those of an earlier release up
    /// to date. Safe to run on every start, and from several processes at once: an
    /// up-to-date database only reads `sqlite_master` and `krusta_schema`.
    ///
    /// The schema version lives in the `krusta_schema` table. The tables of earlier
    /// releases (which recorded no version) are keyed by tenant (RFC 0011). Their rows go
    /// to the tenant recorded in their owner (or a queued run's context), or `default`, and
    /// earlier owners and contexts are rewritten in the current shape; messages and
    /// checkpoints follow their thread and run. Version 3 then gives each thread the key of
    /// its stored owner (RFC 0011), so threads are listed per owner and resource in the
    /// query, in the same request.
    ///
    /// # All or nothing
    ///
    /// The whole migration is one `batch` request to the REST `/query` endpoint, and it
    /// relies on D1 running a batch as one SQL transaction: if a statement fails, none is
    /// kept. Cloudflare documents that for the Workers binding's `db.batch()`, not for the
    /// REST endpoint this store uses; the live test `a_failed_batch_changes_nothing_live`
    /// checks it on a real database. The first statement creates `krusta_schema`, so a
    /// migration that races another one fails before it changes anything, and returns
    /// `Ok` once it sees the other one's version.
    ///
    /// Fails with `backend`, before it changes anything, when:
    /// - the database was written by a newer release (a higher schema version);
    /// - an earlier owner or context names a tenant that [`TenantId`] rejects (fix the
    ///   stored value and migrate again);
    /// - an application table has a foreign key into a `krusta_` table: the migration
    ///   rebuilds those tables, which would delete rows that cascade from them (drop the key
    ///   and migrate again).
    ///
    /// Stop processes running an earlier release before migrating: their statements are
    /// not bound to a tenant. A row they write after the checks that names a tenant the
    /// checks did not see fails the migration with `backend` (it changes nothing; migrate
    /// again), and rows they write after the migration fail on the new tables.
    ///
    /// # Large databases
    ///
    /// D1 limits every statement to 30 seconds, and the client waits 60 seconds for a
    /// whole request by default
    /// ([`DEFAULT_REQUEST_TIMEOUT`](crate::client::DEFAULT_REQUEST_TIMEOUT); see
    /// [`CloudflareClient::with_request_timeout`]). The migration copies each table in one
    /// statement and runs them all in one request, so a database with many rows can fail
    /// with `backend` (a statement over D1's limit) or `timeout`. Either way the batch is
    /// rolled back (see above) and nothing changed, but a request that timed out on the
    /// client may still finish on D1: call `migrate` again, which then finds the migrated
    /// schema or migrates it. For a database too large for one request, export it, migrate
    /// a copy with this store elsewhere, and import it.
    pub async fn migrate(&self) -> Result<()> {
        let version = self.schema_version().await?;
        if version == SCHEMA_VERSION {
            return Ok(());
        }
        if version > SCHEMA_VERSION {
            return Err(Error::new(
                ErrorCode::Backend,
                format!(
                    "D1 schema version {version} is newer than {SCHEMA_VERSION}, the newest \
                     this release knows; upgrade krusta-cloudflare"
                ),
            ));
        }
        let owner_keys = OWNER_KEY_MIGRATION
            .iter()
            .map(|sql| Statement::new(sql, Vec::new()));
        if version == TENANT_VERSION {
            return match self.batch(owner_keys.collect()).await {
                Ok(_) => Ok(()),
                // Another process migrated first: ours failed on `ALTER TABLE` and changed
                // nothing.
                Err(err) => match self.schema_version().await {
                    Ok(SCHEMA_VERSION) => Ok(()),
                    _ => Err(err),
                },
            };
        }
        let tenants = self.check_tenant_migration().await?;
        let tenants = Value::from(tenants).to_string();
        let guard = TENANT_GUARD.replace(
            "{tenants}",
            &distinct_tenants(V1_TENANT_SOURCES.iter().map(|(_, query)| *query)),
        );
        let statements = std::iter::once(Statement::new(CREATE_SCHEMA_TABLE, Vec::new()))
            .chain(SCHEMA_V1.iter().map(|sql| Statement::new(sql, Vec::new())))
            .chain(std::iter::once(Statement::new(&guard, vec![tenants])))
            .chain(
                TENANT_MIGRATION
                    .iter()
                    .map(|sql| Statement::new(sql, Vec::new())),
            )
            .chain(owner_keys)
            .collect();
        match self.batch(statements).await {
            Ok(_) => Ok(()),
            // Another process migrated first: its batch created `krusta_schema`, so ours
            // failed on its first statement and changed nothing.
            Err(err) => match self.schema_version().await {
                Ok(SCHEMA_VERSION) => Ok(()),
                // `TENANT_GUARD` breaks the `CHECK` on `krusta_schema`; the copies keep
                // unique keys. Any other constraint (such as a foreign key into these tables
                // created since the checks) also rolls the batch back.
                _ if err.code() == ErrorCode::Conflict => {
                    let message = if err.message().contains("CHECK constraint failed") {
                        "D1 tenant migration rolled back: a row written since its checks \
                         names a tenant they did not see; stop processes of earlier releases \
                         and migrate again"
                    } else {
                        "D1 tenant migration rolled back: a constraint failed, such as a \
                         foreign key into its tables created since its checks"
                    };
                    Err(Error::new(ErrorCode::Backend, message).with_source(err))
                }
                _ => Err(err),
            },
        }
    }

    /// The schema version: the one recorded in `krusta_schema`, else 1 when tables of an
    /// earlier release exist, else 0 (a fresh database).
    async fn schema_version(&self) -> Result<i64> {
        let tables = self
            .query(
                "SELECT name FROM sqlite_master WHERE type = 'table'
                   AND name IN ('krusta_schema', 'krusta_threads', 'krusta_messages',
                                'krusta_runs', 'krusta_checkpoints', 'krusta_queued_runs')",
                Vec::new(),
            )
            .await?
            .results;
        let has = |table: &str| {
            tables
                .iter()
                .any(|row| row.get("name").and_then(Value::as_str) == Some(table))
        };
        if has("krusta_schema") {
            let rows = self
                .query("SELECT version FROM krusta_schema WHERE id = 0", Vec::new())
                .await?
                .results;
            return match rows.first() {
                Some(row) => integer_column(row, "version"),
                None => Err(Error::new(
                    ErrorCode::Backend,
                    "D1 table krusta_schema has no version row",
                )),
            };
        }
        Ok(i64::from(!tables.is_empty()))
    }

    /// The checks of the tenant migration, before it changes anything: no application
    /// table references a `krusta_` table, and every tenant it would write is a valid
    /// [`TenantId`]. Earlier releases stored tenants as free-form strings; a row moved to a
    /// tenant that `TenantId` rejects could never be read. Returns the tenants checked,
    /// for [`TENANT_GUARD`].
    ///
    /// It only reads: the tenant query names only the tables that exist, as listed in the
    /// same request. Creating missing tables here, in a request of its own, could put the
    /// index of schema version 1 on the tables of a migration that another process ran
    /// since [`schema_version`](Self::schema_version).
    async fn check_tenant_migration(&self) -> Result<Vec<String>> {
        let mut results = self
            .batch(vec![
                Statement::new(FOREIGN_KEYS_INTO_KRUSTA, Vec::new()),
                Statement::new(
                    "SELECT name FROM sqlite_master WHERE type = 'table'
                       AND name IN ('krusta_threads', 'krusta_runs', 'krusta_queued_runs')",
                    Vec::new(),
                ),
            ])
            .await?
            .into_iter();
        let (Some(foreign_keys), Some(tables)) = (results.next(), results.next()) else {
            return Err(Error::new(
                ErrorCode::Backend,
                "D1 returned fewer results than statements",
            ));
        };
        if let Some(row) = foreign_keys.results.first() {
            let table = row.get("name").and_then(Value::as_str).unwrap_or("?");
            return Err(Error::new(
                ErrorCode::Backend,
                format!(
                    "cannot migrate to tenants: table {table} has a foreign key into a \
                     krusta_ table, which the migration rebuilds; drop the key and migrate \
                     again"
                ),
            ));
        }
        let queries: Vec<&str> = V1_TENANT_SOURCES
            .iter()
            .filter(|(table, _)| {
                tables
                    .results
                    .iter()
                    .any(|row| row.get("name").and_then(Value::as_str) == Some(*table))
            })
            .map(|(_, query)| *query)
            .collect();
        if queries.is_empty() {
            return Ok(Vec::new());
        }
        let rows = self.query(&distinct_tenants(queries), Vec::new()).await?;
        rows.results
            .iter()
            .map(|row| {
                let tenant = row.get("tenant").and_then(Value::as_str).ok_or_else(|| {
                    Error::new(ErrorCode::Backend, "D1 row without text column `tenant`")
                })?;
                match TenantId::try_from(tenant) {
                    Ok(_) => Ok(tenant.to_owned()),
                    Err(err) => Err(Error::new(
                        ErrorCode::Backend,
                        format!(
                            "cannot migrate D1 to tenants: `{tenant}`, recorded in an earlier \
                             owner or context, is not a valid tenant id; fix it and migrate \
                             again"
                        ),
                    )
                    .with_source(err)),
                }
            })
            .collect()
    }

    /// Runs one statement and returns its result.
    async fn query(&self, sql: &str, params: Vec<String>) -> Result<QueryResult> {
        let results: Vec<QueryResult> = self.post(&Statement { sql, params }).await?;
        results
            .into_iter()
            .next()
            .ok_or_else(|| Error::new(ErrorCode::Backend, "D1 returned no result for a statement"))
    }

    /// Runs several statements in one request, in order.
    async fn batch(&self, statements: Vec<Statement<'_>>) -> Result<Vec<QueryResult>> {
        self.post(&Batch { batch: statements }).await
    }

    async fn post<B: Serialize + Sync>(&self, body: &B) -> Result<Vec<QueryResult>> {
        let path = format!(
            "d1/database/{}/query",
            crate::client::path_segment(&self.database_id)
        );
        let request = self.client.account_request(Method::POST, &path).json(body);
        self.client.send_with(request, d1_error).await
    }

    /// Runs a query and decodes the JSON `body` column of every row.
    async fn bodies<T: DeserializeOwned>(&self, sql: &str, params: Vec<String>) -> Result<Vec<T>> {
        self.query(sql, params)
            .await?
            .results
            .iter()
            .map(|row| decode_column(row, "body"))
            .collect()
    }

    async fn thread_exists(&self, tenant: &TenantId, id: &ThreadId) -> Result<bool> {
        let result = self
            .query(
                "SELECT 1 AS found FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2",
                vec![tenant.to_string(), id.to_string()],
            )
            .await?;
        Ok(!result.results.is_empty())
    }
}

/// D1 answers SQL errors with HTTP 400 and code 7500. Our SQL is fixed, so a SQL error is
/// a backend problem, except constraint violations, which are `conflict`s.
fn d1_error(failure: ApiFailure) -> Error {
    let message = failure.message();
    if message.contains("constraint failed") || message.contains("SQLITE_CONSTRAINT") {
        return Error::conflict(format!("D1: {message}"));
    }
    let error = failure.into_error();
    if error.code() == ErrorCode::InvalidInput {
        Error::new(ErrorCode::Backend, error.message())
    } else {
        error
    }
}

/// Decodes a JSON text column.
fn decode_column<T: DeserializeOwned>(row: &Map<String, Value>, column: &str) -> Result<T> {
    let text = row.get(column).and_then(Value::as_str).ok_or_else(|| {
        Error::new(
            ErrorCode::Backend,
            format!("D1 row without text column `{column}`"),
        )
    })?;
    serde_json::from_str(text).map_err(|err| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt `{column}` in D1: {err}"),
        )
        .with_source(err)
    })
}

fn integer_column(row: &Map<String, Value>, column: &str) -> Result<i64> {
    row.get(column).and_then(Value::as_i64).ok_or_else(|| {
        Error::new(
            ErrorCode::Backend,
            format!("D1 row without integer column `{column}`"),
        )
    })
}

fn to_json(value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value)
        .map_err(|err| Error::internal(format!("cannot serialize: {err}")).with_source(err))
}

/// Page size plus one as a statement parameter, to detect whether another page follows.
fn fetch_limit(page: &PageRequest) -> String {
    page.limit_plus_one().to_string()
}

#[async_trait]
impl ThreadStore for D1Store {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let owner_key = thread.owner_key();
        let result = self
            .query(
                // Parameters are strings, so `?7` says whether `?6` is a key or SQL NULL
                // (an owner without a key, which no listing returns).
                "INSERT INTO krusta_threads
                     (tenant_id, id, resource_id, created_at, body, owner_key)
                 VALUES (?1, ?2, ?3, CAST(?4 AS INTEGER), ?5, CASE ?7 WHEN 'key' THEN ?6 END)
                 ON CONFLICT DO NOTHING",
                vec![
                    thread.tenant_id.to_string(),
                    thread.id.to_string(),
                    thread.resource_id.to_string(),
                    thread.created_at.as_millis().to_string(),
                    to_json(thread)?,
                    owner_key.clone().unwrap_or_default(),
                    if owner_key.is_some() { "key" } else { "none" }.to_owned(),
                ],
            )
            .await?;
        if result.meta.changes == 0 {
            return Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )));
        }
        Ok(())
    }

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        let threads = self
            .bodies(
                "SELECT body FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2",
                vec![tenant.to_string(), id.to_string()],
            )
            .await?;
        Ok(threads.into_iter().next())
    }

    async fn list_threads(
        &self,
        tenant: &TenantId,
        filter: &ThreadFilter,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        // Separate statements for the first page and the following ones, so the keyset
        // bound is a plain condition the index on
        // (tenant_id, owner_key, resource_id, created_at DESC, id) serves.
        let mut threads: Vec<Thread> = match page.cursor.as_deref() {
            None => {
                self.bodies(
                    "SELECT body FROM krusta_threads
                     WHERE tenant_id = ?1 AND owner_key = ?2 AND resource_id = ?3
                     ORDER BY created_at DESC, id ASC LIMIT CAST(?4 AS INTEGER)",
                    vec![
                        tenant.to_string(),
                        filter.owner_key().to_owned(),
                        filter.resource_id.to_string(),
                        fetch_limit(page),
                    ],
                )
                .await?
            }
            Some(cursor) => {
                let ThreadCursor { created_at, id } = ThreadCursor::try_from(cursor)?;
                self.bodies(
                    "SELECT body FROM krusta_threads
                     WHERE tenant_id = ?1 AND owner_key = ?2 AND resource_id = ?3
                       AND (created_at < CAST(?4 AS INTEGER)
                            OR (created_at = CAST(?4 AS INTEGER) AND id > ?5))
                     ORDER BY created_at DESC, id ASC LIMIT CAST(?6 AS INTEGER)",
                    vec![
                        tenant.to_string(),
                        filter.owner_key().to_owned(),
                        filter.resource_id.to_string(),
                        created_at.as_millis().to_string(),
                        id,
                        fetch_limit(page),
                    ],
                )
                .await?
            }
        };
        let next_cursor = if threads.len() > page.effective_limit() {
            threads.truncate(page.effective_limit());
            threads
                .last()
                .map(|thread| ThreadCursor::after(thread).to_string())
        } else {
            None
        };
        Ok(Page {
            items: threads,
            next_cursor,
        })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        let params = || vec![tenant.to_string(), id.to_string()];
        self.batch(vec![
            Statement::new(
                "DELETE FROM krusta_threads WHERE tenant_id = ?1 AND id = ?2",
                params(),
            ),
            Statement::new(
                "DELETE FROM krusta_messages WHERE tenant_id = ?1 AND thread_id = ?2",
                params(),
            ),
        ])
        .await
        .map(drop)
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        if messages.is_empty() {
            return if self.thread_exists(tenant, thread).await? {
                Ok(())
            } else {
                Err(Error::not_found("thread", thread))
            };
        }
        let bodies = messages.iter().map(to_json).collect::<Result<Vec<_>>>()?;
        let result = self
            .query(
                APPEND_MESSAGES,
                vec![tenant.to_string(), thread.to_string(), to_json(&bodies)?],
            )
            .await?;
        if result.meta.changes == 0 {
            return Err(Error::not_found("thread", thread));
        }
        Ok(())
    }

    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        // Positions start at 0, so the first page is everything after -1: one statement
        // whose plain `pos > ?3` bound seeks the primary key (tenant_id, thread_id, pos).
        let MessageCursor(after) = match page.cursor.as_deref() {
            Some(cursor) => MessageCursor::try_from(cursor)?,
            None => MessageCursor(-1),
        };
        let result = self
            .query(
                "SELECT pos, body FROM krusta_messages
                 WHERE tenant_id = ?1 AND thread_id = ?2 AND pos > CAST(?3 AS INTEGER)
                 ORDER BY pos LIMIT CAST(?4 AS INTEGER)",
                vec![
                    tenant.to_string(),
                    thread.to_string(),
                    after.to_string(),
                    fetch_limit(page),
                ],
            )
            .await?;
        let mut rows = result.results;
        let next_cursor = if rows.len() > page.effective_limit() {
            rows.truncate(page.effective_limit());
            rows.last()
                .map(|row| integer_column(row, "pos"))
                .transpose()?
                .map(|pos| MessageCursor(pos).to_string())
        } else {
            None
        };
        let items = rows
            .iter()
            .map(|row| decode_column(row, "body"))
            .collect::<Result<_>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner_key = resource.owner_key()?;
        self.query(
            "INSERT INTO krusta_resources (tenant_id, owner_key, id, body)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (tenant_id, owner_key, id) DO UPDATE SET body = excluded.body",
            vec![
                resource.tenant_id.to_string(),
                owner_key,
                resource.id.to_string(),
                to_json(resource)?,
            ],
        )
        .await
        .map(drop)
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let resources = self
            .bodies(
                "SELECT body FROM krusta_resources
                 WHERE tenant_id = ?1 AND owner_key = ?2 AND id = ?3",
                vec![
                    tenant.to_string(),
                    resource_owner_key(owner).to_owned(),
                    id.to_string(),
                ],
            )
            .await?;
        Ok(resources.into_iter().next())
    }
}

#[async_trait]
impl RunStore for D1Store {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.query(
            "INSERT INTO krusta_runs (tenant_id, id, body) VALUES (?1, ?2, ?3)
             ON CONFLICT (tenant_id, id) DO UPDATE SET body = excluded.body",
            vec![run.tenant_id.to_string(), run.id.to_string(), to_json(run)?],
        )
        .await
        .map(drop)
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let runs = self
            .bodies(
                "SELECT body FROM krusta_runs WHERE tenant_id = ?1 AND id = ?2",
                vec![tenant.to_string(), id.to_string()],
            )
            .await?;
        Ok(runs.into_iter().next())
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        // SQLite integers are signed 64-bit.
        if i64::try_from(checkpoint.seq).is_err() {
            return Err(Error::invalid_input(format!(
                "checkpoint seq {} does not fit in a signed 64-bit integer",
                checkpoint.seq
            )));
        }
        let result = self
            .query(
                PUT_CHECKPOINT,
                vec![
                    tenant.to_string(),
                    checkpoint.run_id.to_string(),
                    checkpoint.seq.to_string(),
                    to_json(checkpoint)?,
                ],
            )
            .await?;
        if result.meta.changes == 0 {
            return Err(Error::conflict(format!(
                "checkpoint seq {} for run `{}` is not the next one",
                checkpoint.seq, checkpoint.run_id
            )));
        }
        Ok(())
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let checkpoints = self
            .bodies(
                "SELECT body FROM krusta_checkpoints WHERE tenant_id = ?1 AND run_id = ?2
                 ORDER BY seq DESC LIMIT 1",
                vec![tenant.to_string(), run.to_string()],
            )
            .await?;
        Ok(checkpoints.into_iter().next())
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
        let result = self
            .query(
                TRANSITION_RUN,
                vec![
                    tenant.to_string(),
                    id.to_string(),
                    from.as_str().to_owned(),
                    to_json(to)?,
                ],
            )
            .await?;
        Ok(result.meta.changes > 0)
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        self.query(
            "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) VALUES (?1, ?2, ?3)
             ON CONFLICT (tenant_id, run_id) DO UPDATE SET body = excluded.body",
            vec![tenant.to_string(), id.to_string(), to_json(queued)?],
        )
        .await
        .map(drop)
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        let records = self
            .bodies(
                "SELECT body FROM krusta_queued_runs WHERE tenant_id = ?1 AND run_id = ?2",
                vec![tenant.to_string(), id.to_string()],
            )
            .await?;
        Ok(records.into_iter().next())
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.query(
            "DELETE FROM krusta_queued_runs WHERE tenant_id = ?1 AND run_id = ?2",
            vec![tenant.to_string(), id.to_string()],
        )
        .await
        .map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ApiError;
    use reqwest::StatusCode;

    #[test]
    fn corrupt_columns_keep_the_parse_error_as_source() {
        let mut row = Map::new();
        row.insert("data".to_owned(), Value::String("not json".to_owned()));
        let err = decode_column::<Value>(&row, "data").unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        let source = std::error::Error::source(&err).expect("the parse error is kept");
        assert!(
            source.downcast_ref::<serde_json::Error>().is_some(),
            "{source:?}"
        );
    }

    #[test]
    fn database_ids_are_validated() {
        let client = CloudflareClient::new("0123456789abcdef0123456789abcdef", "token").unwrap();
        let uuid = "0b1c2d3e-4f50-6172-8394-a5b6c7d8e9f0";
        assert_eq!(
            D1Store::new(client.clone(), uuid).unwrap().database_id(),
            uuid
        );
        assert!(D1Store::new(client.clone(), "a".repeat(64)).is_ok());
        for bad in ["", "a/b", "../x", "db?x", &"a".repeat(65)] {
            let err = D1Store::new(client.clone(), bad).unwrap_err();
            assert_eq!(err.code(), krusta_core::ErrorCode::InvalidInput, "{bad}");
        }
    }

    fn failure(status: u16, message: &str) -> ApiFailure {
        ApiFailure {
            status: StatusCode::from_u16(status).unwrap(),
            errors: vec![ApiError {
                code: 7500,
                message: message.to_owned(),
            }],
        }
    }

    #[test]
    fn constraint_errors_are_conflicts() {
        let err = d1_error(failure(
            400,
            "UNIQUE constraint failed: krusta_threads.id: SQLITE_CONSTRAINT",
        ));
        assert_eq!(err.code(), ErrorCode::Conflict);
    }

    #[test]
    fn sql_errors_are_backend_errors() {
        let err = d1_error(failure(400, "no such table: krusta_threads: SQLITE_ERROR"));
        assert_eq!(err.code(), ErrorCode::Backend);
        assert_eq!(
            d1_error(failure(401, "nope")).code(),
            ErrorCode::Unauthorized
        );
        assert_eq!(
            d1_error(failure(429, "slow")).code(),
            ErrorCode::RateLimited
        );
    }

    #[test]
    fn result_shape_matches_the_docs() {
        let json = serde_json::json!([{
            "results": [{ "body": "{}" }],
            "success": true,
            "meta": { "changed_db": true, "changes": 1, "duration": 0.1,
                      "last_row_id": 1, "rows_read": 0, "rows_written": 2,
                      "served_by_primary": true, "size_after": 8192 }
        }]);
        let results: Vec<QueryResult> = serde_json::from_value(json).unwrap();
        assert_eq!(results[0].meta.changes, 1);
        assert_eq!(results[0].results.len(), 1);
    }
}
