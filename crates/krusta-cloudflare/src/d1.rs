//! [`D1Store`]: threads, messages, runs, checkpoints and queued-run records in a
//! Cloudflare D1 database, over the D1 REST API.

use async_trait::async_trait;
use krusta_core::connector::{
    Checkpoint, QueuedRun, RunStore, Thread, ThreadStore, ensure_local_tenant, ensure_same_tenant,
};
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{MessageCursor, Page, PageRequest, ThreadCursor};
use krusta_core::run::{Run, RunStatus};
use krusta_core::{Error, ErrorCode, Result};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::client::{ApiFailure, CloudflareClient};

/// Statements run by [`D1Store::migrate`], in order. Every one is idempotent; new ones are
/// appended, released ones never change.
const MIGRATIONS: &[&str] = &[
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

/// Appends all messages in one statement, so the append is atomic on its own (see the
/// type docs). `?2` is a JSON array of serialized messages; positions continue after the
/// thread's last one. Nothing is written when the thread does not exist.
const APPEND_MESSAGES: &str = "INSERT INTO krusta_messages (thread_id, pos, body)
    SELECT ?1,
           (SELECT COALESCE(MAX(pos), -1) FROM krusta_messages WHERE thread_id = ?1)
               + 1 + CAST(j.key AS INTEGER),
           j.value
    FROM json_each(?2) AS j
    WHERE EXISTS (SELECT 1 FROM krusta_threads WHERE id = ?1)";

/// Writes checkpoint `?2` only if it is exactly `latest + 1` (0 for the first). The
/// primary key on `(run_id, seq)` backs this up: a duplicate is ignored, never written.
const PUT_CHECKPOINT: &str = "INSERT INTO krusta_checkpoints (run_id, seq, body)
    SELECT ?1, CAST(?2 AS INTEGER), ?3
    WHERE (SELECT COALESCE(MAX(seq), -1) + 1 FROM krusta_checkpoints WHERE run_id = ?1)
          = CAST(?2 AS INTEGER)
    ON CONFLICT DO NOTHING";

/// Replaces run `?1` with body `?3` only if the status stored in its body is `?2`. One
/// statement, so the comparison and the write are atomic; zero rows changed means the
/// run is missing or has another status.
const TRANSITION_RUN: &str = "UPDATE krusta_runs SET body = ?3
    WHERE id = ?1 AND json_extract(body, '$.status') = ?2";

/// A [`Store`](krusta_core::connector::Store) in a Cloudflare D1 database, for apps
/// running outside Workers (servers, CLIs, sandboxes).
///
/// It talks to `POST /accounts/{account_id}/d1/database/{database_id}/query` with bound
/// parameters. Call [`migrate`](Self::migrate) once (it is idempotent) to create the
/// `krusta_*` tables.
///
/// # How the contract is kept
///
/// - **Checkpoints**: `PRIMARY KEY (run_id, seq)` plus one conditional
///   `INSERT ... SELECT ... WHERE seq = latest + 1 ON CONFLICT DO NOTHING`. D1 runs one
///   statement at a time on the database's primary, so the check and the write cannot
///   interleave with another writer; zero rows written (or a constraint error) is a
///   `conflict`.
/// - **Atomic appends**: the D1 REST docs do not say whether several statements in one
///   request (`sql` with `;` or the `batch` form) run in one transaction, so this store
///   does not rely on it. `append_messages` is a single `INSERT ... SELECT` over
///   `json_each(?)`, and a single `SQLite` statement is always atomic. It writes nothing
///   when the thread is missing, which is reported as `not_found`.
/// - **Deletes**: messages reference their thread with `ON DELETE CASCADE` (D1 enforces
///   foreign keys by default), and the same request also deletes the messages explicitly,
///   so a database with foreign keys disabled is cleaned up too.
/// - **Conditional run writes**: `transition_run` is a single
///   `UPDATE ... WHERE id = ? AND json_extract(body, '$.status') = ?`, atomic like any
///   single `SQLite` statement; the `changes` count in the response's `meta` says whether
///   it wrote. A run row whose body is not JSON fails the statement (`backend`).
/// - **Queued runs**: records live in their own `krusta_queued_runs` table (body = the
///   record as JSON), with no foreign key to the run, like checkpoints: deleting one never
///   touches the run, and nothing but `delete_queued_run` removes one.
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

    /// Creates the `krusta_*` tables and indexes if they do not exist. Safe to run on
    /// every start.
    pub async fn migrate(&self) -> Result<()> {
        let statements = MIGRATIONS
            .iter()
            .map(|sql| Statement {
                sql,
                params: Vec::new(),
            })
            .collect();
        self.batch(statements).await.map(drop)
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

    async fn thread_exists(&self, id: &ThreadId) -> Result<bool> {
        let result = self
            .query(
                "SELECT 1 AS found FROM krusta_threads WHERE id = ?1",
                vec![id.to_string()],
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
        // No tenant in the keys until the backend keys by tenant (RFC 0011).
        ensure_local_tenant(&thread.tenant_id, "D1Store")?;
        let result = self
            .query(
                "INSERT INTO krusta_threads (id, resource_id, created_at, body)
                 VALUES (?1, ?2, CAST(?3 AS INTEGER), ?4) ON CONFLICT DO NOTHING",
                vec![
                    thread.id.to_string(),
                    thread.resource_id.to_string(),
                    thread.created_at.as_millis().to_string(),
                    to_json(thread)?,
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
        if !tenant.is_local() {
            return Ok(None);
        }
        let threads = self
            .bodies(
                "SELECT body FROM krusta_threads WHERE id = ?1",
                vec![id.to_string()],
            )
            .await?;
        Ok(threads.into_iter().next())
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
        let mut threads: Vec<Thread> = match page.cursor.as_deref() {
            None => {
                self.bodies(
                    "SELECT body FROM krusta_threads WHERE resource_id = ?1
                     ORDER BY created_at DESC, id ASC LIMIT CAST(?2 AS INTEGER)",
                    vec![resource.to_string(), fetch_limit(page)],
                )
                .await?
            }
            Some(cursor) => {
                let ThreadCursor { created_at, id } = ThreadCursor::try_from(cursor)?;
                self.bodies(
                    "SELECT body FROM krusta_threads WHERE resource_id = ?1
                       AND (created_at < CAST(?2 AS INTEGER)
                            OR (created_at = CAST(?2 AS INTEGER) AND id > ?3))
                     ORDER BY created_at DESC, id ASC LIMIT CAST(?4 AS INTEGER)",
                    vec![
                        resource.to_string(),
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
        ensure_local_tenant(tenant, "D1Store")?;
        self.batch(vec![
            Statement {
                sql: "DELETE FROM krusta_threads WHERE id = ?1",
                params: vec![id.to_string()],
            },
            Statement {
                sql: "DELETE FROM krusta_messages WHERE thread_id = ?1",
                params: vec![id.to_string()],
            },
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
        ensure_local_tenant(tenant, "D1Store")?;
        if messages.is_empty() {
            return if self.thread_exists(thread).await? {
                Ok(())
            } else {
                Err(Error::not_found("thread", thread))
            };
        }
        let bodies = messages.iter().map(to_json).collect::<Result<Vec<_>>>()?;
        let result = self
            .query(APPEND_MESSAGES, vec![thread.to_string(), to_json(&bodies)?])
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
        if !tenant.is_local() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        // Positions start at 0, so the first page is everything after -1: one statement
        // whose plain `pos > ?2` bound seeks the primary key (thread_id, pos).
        let MessageCursor(after) = match page.cursor.as_deref() {
            Some(cursor) => MessageCursor::try_from(cursor)?,
            None => MessageCursor(-1),
        };
        let result = self
            .query(
                "SELECT pos, body FROM krusta_messages
                 WHERE thread_id = ?1 AND pos > CAST(?2 AS INTEGER)
                 ORDER BY pos LIMIT CAST(?3 AS INTEGER)",
                vec![thread.to_string(), after.to_string(), fetch_limit(page)],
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
}

#[async_trait]
impl RunStore for D1Store {
    async fn put_run(&self, run: &Run) -> Result<()> {
        ensure_local_tenant(&run.tenant_id, "D1Store")?;
        self.query(
            "INSERT INTO krusta_runs (id, body) VALUES (?1, ?2)
             ON CONFLICT (id) DO UPDATE SET body = excluded.body",
            vec![run.id.to_string(), to_json(run)?],
        )
        .await
        .map(drop)
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        let runs = self
            .bodies(
                "SELECT body FROM krusta_runs WHERE id = ?1",
                vec![id.to_string()],
            )
            .await?;
        Ok(runs.into_iter().next())
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        ensure_local_tenant(tenant, "D1Store")?;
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
        if !tenant.is_local() {
            return Ok(None);
        }
        let checkpoints = self
            .bodies(
                "SELECT body FROM krusta_checkpoints WHERE run_id = ?1
                 ORDER BY seq DESC LIMIT 1",
                vec![run.to_string()],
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
        ensure_local_tenant(tenant, "D1Store")?;
        let result = self
            .query(
                TRANSITION_RUN,
                vec![id.to_string(), from.as_str().to_owned(), to_json(to)?],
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
        ensure_local_tenant(tenant, "D1Store")?;
        self.query(
            "INSERT INTO krusta_queued_runs (run_id, body) VALUES (?1, ?2)
             ON CONFLICT (run_id) DO UPDATE SET body = excluded.body",
            vec![id.to_string(), to_json(queued)?],
        )
        .await
        .map(drop)
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        let records = self
            .bodies(
                "SELECT body FROM krusta_queued_runs WHERE run_id = ?1",
                vec![id.to_string()],
            )
            .await?;
        Ok(records.into_iter().next())
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        ensure_local_tenant(tenant, "D1Store")?;
        self.query(
            "DELETE FROM krusta_queued_runs WHERE run_id = ?1",
            vec![id.to_string()],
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
