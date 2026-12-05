use async_trait::async_trait;
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::id::{ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::Run;
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use serde_json::{Map, Value};
use sqlx::types::Json;
use sqlx::{PgPool, Row};

use crate::{backend, schema, to_i64};

/// A [`Store`](krusta_core::connector::Store) on Postgres.
///
/// - Messages are numbered per thread; appending locks the thread row, so concurrent
///   appends never interleave and `append_messages` writes all messages or none.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(run_id, seq)`: of two writers racing on the same `seq`, exactly one wins and the
///   other gets `conflict`.
/// - Pagination uses keyset cursors (stable while rows are added).
///
/// See the [crate docs](crate) for constructors and migrations.
#[derive(Debug, Clone)]
pub struct PostgresStore {
    pool: PgPool,
}

impl PostgresStore {
    /// Connects to `url` and runs [`migrate`](Self::migrate).
    pub async fn connect(url: &str) -> Result<Self> {
        let store = Self::from_pool(crate::connect(url).await?);
        store.migrate().await?;
        Ok(store)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Creates the tables if they do not exist. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, schema::STORE).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Cursor of `list_threads`: the last thread's `created_at` and id.
fn thread_cursor(thread: &Thread) -> String {
    format!("{}:{}", thread.created_at.as_millis(), thread.id)
}

fn parse_thread_cursor(cursor: &str) -> Result<(i64, String)> {
    cursor
        .split_once(':')
        .and_then(|(millis, id)| Some((millis.parse().ok()?, id.to_owned())))
        .ok_or_else(|| Error::invalid_input("invalid cursor"))
}

fn parse_message_cursor(cursor: &str) -> Result<i64> {
    cursor
        .parse()
        .map_err(|_| Error::invalid_input("invalid cursor"))
}

/// Page size as a SQL `LIMIT`, plus one extra row to know whether a next page exists.
fn limit_plus_one(page: &PageRequest) -> i64 {
    // `effective_limit` is at most `MAX_PAGE_SIZE`, so this never saturates.
    i64::try_from(page.effective_limit()).unwrap_or(i64::MAX) + 1
}

fn thread_from_row(row: &sqlx::postgres::PgRow) -> Result<Thread> {
    let id: String = row.try_get("id").map_err(backend)?;
    let resource_id: String = row.try_get("resource_id").map_err(backend)?;
    let Json(metadata): Json<Map<String, Value>> = row.try_get("metadata").map_err(backend)?;
    Ok(Thread {
        id: ThreadId::try_from(id)?,
        resource_id: ResourceId::try_from(resource_id)?,
        title: row.try_get("title").map_err(backend)?,
        metadata,
        created_at: Timestamp(row.try_get("created_at").map_err(backend)?),
    })
}

#[async_trait]
impl ThreadStore for PostgresStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let inserted = sqlx::query(
            "INSERT INTO krusta_threads (id, resource_id, title, metadata, created_at) \
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (id) DO NOTHING",
        )
        .bind(thread.id.as_str())
        .bind(thread.resource_id.as_str())
        .bind(thread.title.as_deref())
        .bind(Json(&thread.metadata))
        .bind(thread.created_at.as_millis())
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected();
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )));
        }
        Ok(())
    }

    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        sqlx::query(
            "SELECT id, resource_id, title, metadata, created_at FROM krusta_threads \
             WHERE id = $1",
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .as_ref()
        .map(thread_from_row)
        .transpose()
    }

    async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        let after = page
            .cursor
            .as_deref()
            .map(parse_thread_cursor)
            .transpose()?;
        let (after_millis, after_id) = after.unzip();
        // Newest first, the id breaks ties (same order as `MemoryStore`). Without a cursor
        // the keyset condition is skipped.
        let rows = sqlx::query(
            "SELECT id, resource_id, title, metadata, created_at FROM krusta_threads \
             WHERE resource_id = $1 \
               AND ($2::BIGINT IS NULL OR created_at < $2 OR (created_at = $2 AND id > $3)) \
             ORDER BY created_at DESC, id ASC LIMIT $4",
        )
        .bind(resource.as_str())
        .bind(after_millis)
        .bind(after_id)
        .bind(limit_plus_one(page))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut items = rows
            .iter()
            .map(thread_from_row)
            .collect::<Result<Vec<_>>>()?;
        let next_cursor = if items.len() > page.effective_limit() {
            items.truncate(page.effective_limit());
            items.last().map(thread_cursor)
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        // Messages go with the thread (`ON DELETE CASCADE`).
        sqlx::query("DELETE FROM krusta_threads WHERE id = $1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        let bodies = messages
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<Value>, _>>()?;
        let count = to_i64(bodies.len() as u64, "message count")?;

        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Reserves `count` positions and locks the thread row until commit, so appends to
        // one thread are serialized and positions follow commit order.
        let first: Option<i64> = sqlx::query_scalar(
            "UPDATE krusta_threads SET next_message = next_message + $2 \
             WHERE id = $1 RETURNING next_message - $2",
        )
        .bind(thread.as_str())
        .bind(count)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(first) = first else {
            return Err(Error::not_found("thread", thread));
        };
        if !bodies.is_empty() {
            sqlx::query(
                "INSERT INTO krusta_messages (thread_id, position, body) \
                 SELECT $1, $2 + ord - 1, body FROM UNNEST($3::JSONB[]) WITH ORDINALITY \
                 AS t(body, ord)",
            )
            .bind(thread.as_str())
            .bind(first)
            .bind(bodies)
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        tx.commit().await.map_err(backend)
    }

    async fn list_messages(&self, thread: &ThreadId, page: &PageRequest) -> Result<Page<Message>> {
        let after = page
            .cursor
            .as_deref()
            .map(parse_message_cursor)
            .transpose()?;
        let rows: Vec<(i64, Json<Message>)> = sqlx::query_as(
            "SELECT position, body FROM krusta_messages \
             WHERE thread_id = $1 AND ($2::BIGINT IS NULL OR position > $2) \
             ORDER BY position LIMIT $3",
        )
        .bind(thread.as_str())
        .bind(after)
        .bind(limit_plus_one(page))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let has_more = rows.len() > page.effective_limit();
        let rows = rows.into_iter().take(page.effective_limit());
        let mut last = None;
        let items = rows
            .map(|(position, Json(message))| {
                last = Some(position);
                message
            })
            .collect();
        let next_cursor = if has_more {
            last.map(|position| position.to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }
}

#[async_trait]
impl RunStore for PostgresStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        sqlx::query(
            "INSERT INTO krusta_runs (id, body) VALUES ($1, $2) \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
        )
        .bind(run.id.as_str())
        .bind(Json(run))
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<Option<Run>> {
        let row: Option<Json<Run>> =
            sqlx::query_scalar("SELECT body FROM krusta_runs WHERE id = $1")
                .bind(id.as_str())
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        Ok(row.map(|Json(run)| run))
    }

    async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()> {
        let seq = to_i64(checkpoint.seq, "checkpoint seq")?;
        // Inserts only when `seq` is the next one. Two writers racing on the same `seq`
        // both pass the check, but the primary key lets only one insert: the other waits
        // for it to commit and then skips (`DO NOTHING`).
        let inserted = sqlx::query(
            "INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) \
             SELECT $1, $2, $3, $4 \
             WHERE $2 = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_checkpoints \
                         WHERE run_id = $1) \
             ON CONFLICT (run_id, seq) DO NOTHING",
        )
        .bind(checkpoint.run_id.as_str())
        .bind(seq)
        .bind(Json(&checkpoint.state))
        .bind(checkpoint.created_at.as_millis())
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected();
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "checkpoint seq {} for run `{}` is not the next one",
                checkpoint.seq, checkpoint.run_id
            )));
        }
        Ok(())
    }

    async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>> {
        let row: Option<(i64, Json<Value>, i64)> = sqlx::query_as(
            "SELECT seq, state, created_at FROM krusta_checkpoints WHERE run_id = $1 \
             ORDER BY seq DESC LIMIT 1",
        )
        .bind(run.as_str())
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(|(seq, Json(state), created_at)| {
            Ok(Checkpoint {
                run_id: run.clone(),
                seq: u64::try_from(seq)
                    .map_err(|_| Error::backend(format!("negative checkpoint seq {seq}")))?,
                state,
                created_at: Timestamp(created_at),
            })
        })
        .transpose()
    }
}
