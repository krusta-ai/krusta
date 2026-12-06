use async_trait::async_trait;
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::id::{ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::Run;
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::{Map, Value};
use tokio_postgres::Row;
use tokio_postgres::types::Json;

use crate::{PgPool, backend, execute, get, query, query_opt, stored_id, to_i64};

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
        let store = Self::from_pool(crate::connect_pool(url).await?);
        store.migrate().await?;
        Ok(store)
    }

    /// Uses an existing pool. Does not touch the schema: call [`migrate`](Self::migrate).
    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Applies the pending schema migrations and records the schema version. Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, crate::Component::Store).await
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

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order.
const THREAD_COLUMNS: &str = "id, resource_id, title, metadata, created_at";

fn thread_from_row(row: &Row) -> Result<Thread> {
    let Json(metadata): Json<Map<String, Value>> = get(row, 3)?;
    Ok(Thread {
        id: stored_id::<ThreadId>(row, 0, "thread id")?,
        resource_id: stored_id::<ResourceId>(row, 1, "resource id")?,
        title: get(row, 2)?,
        metadata,
        created_at: Timestamp(get(row, 4)?),
    })
}

#[async_trait]
impl ThreadStore for PostgresStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let inserted = execute(
            &self.pool,
            "INSERT INTO krusta_threads (id, resource_id, title, metadata, created_at) \
             VALUES ($1::TEXT, $2::TEXT, $3::TEXT, $4::JSONB, $5::BIGINT) \
             ON CONFLICT (id) DO NOTHING",
            &[
                &thread.id.as_str(),
                &thread.resource_id.as_str(),
                &thread.title.as_deref(),
                &Json(&thread.metadata),
                &thread.created_at.as_millis(),
            ],
        )
        .await?;
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "thread `{}` already exists",
                thread.id
            )));
        }
        Ok(())
    }

    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        query_opt(
            &self.pool,
            &format!("SELECT {THREAD_COLUMNS} FROM krusta_threads WHERE id = $1::TEXT"),
            &[&id.as_str()],
        )
        .await?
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
        let rows = query(
            &self.pool,
            &format!(
                "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                 WHERE resource_id = $1::TEXT \
                   AND ($2::BIGINT IS NULL OR created_at < $2 \
                        OR (created_at = $2 AND id > $3::TEXT)) \
                 ORDER BY created_at DESC, id ASC LIMIT $4::BIGINT"
            ),
            &[
                &resource.as_str(),
                &after_millis,
                &after_id,
                &limit_plus_one(page),
            ],
        )
        .await?;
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
        execute(
            &self.pool,
            "DELETE FROM krusta_threads WHERE id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?;
        Ok(())
    }

    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        let bodies = messages
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<Value>, _>>()
            .map_err(|err| {
                // A message that cannot be serialized is a bug, not bad input.
                Error::new(
                    ErrorCode::Internal,
                    format!("cannot serialize message: {err}"),
                )
                .with_source(err)
            })?;
        let count = i64::try_from(bodies.len()).map_err(|_| {
            Error::invalid_input(format!("message count {} is too large", bodies.len()))
        })?;

        let mut client = self.pool.get().await.map_err(backend)?;
        let tx = client.transaction().await.map_err(backend)?;
        // Reserves `count` positions and locks the thread row until commit, so appends to
        // one thread are serialized and positions follow commit order.
        let reserve = tx
            .prepare_cached(
                "UPDATE krusta_threads SET next_message = next_message + $2::BIGINT \
                 WHERE id = $1::TEXT RETURNING next_message - $2::BIGINT",
            )
            .await
            .map_err(backend)?;
        let first = tx
            .query_opt(&reserve, &[&thread.as_str(), &count])
            .await
            .map_err(backend)?;
        let Some(first) = first else {
            return Err(Error::not_found("thread", thread));
        };
        let first: i64 = get(&first, 0)?;
        if !bodies.is_empty() {
            let insert = tx
                .prepare_cached(
                    "INSERT INTO krusta_messages (thread_id, position, body) \
                     SELECT $1::TEXT, $2::BIGINT + ord - 1, body \
                     FROM UNNEST($3::JSONB[]) WITH ORDINALITY AS t(body, ord)",
                )
                .await
                .map_err(backend)?;
            tx.execute(&insert, &[&thread.as_str(), &first, &bodies])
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
        let rows = query(
            &self.pool,
            "SELECT position, body FROM krusta_messages \
             WHERE thread_id = $1::TEXT AND ($2::BIGINT IS NULL OR position > $2) \
             ORDER BY position LIMIT $3::BIGINT",
            &[&thread.as_str(), &after, &limit_plus_one(page)],
        )
        .await?
        .iter()
        .map(|row| Ok((get::<i64>(row, 0)?, get::<Json<Message>>(row, 1)?)))
        .collect::<Result<Vec<_>>>()?;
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
        execute(
            &self.pool,
            "INSERT INTO krusta_runs (id, body) VALUES ($1::TEXT, $2::JSONB) \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
            &[&run.id.as_str(), &Json(run)],
        )
        .await?;
        Ok(())
    }

    async fn get_run(&self, id: &RunId) -> Result<Option<Run>> {
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_runs WHERE id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?
        .map(|row| get::<Json<Run>>(&row, 0).map(|Json(run)| run))
        .transpose()
    }

    async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()> {
        let seq = to_i64(checkpoint.seq, "checkpoint seq")?;
        // Inserts only when `seq` is the next one. Two writers racing on the same `seq`
        // both pass the check, but the primary key lets only one insert: the other waits
        // for it to commit and then skips (`DO NOTHING`).
        let inserted = execute(
            &self.pool,
            "INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) \
             SELECT $1::TEXT, $2::BIGINT, $3::JSONB, $4::BIGINT \
             WHERE $2 = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_checkpoints \
                         WHERE run_id = $1) \
             ON CONFLICT (run_id, seq) DO NOTHING",
            &[
                &checkpoint.run_id.as_str(),
                &seq,
                &Json(&checkpoint.state),
                &checkpoint.created_at.as_millis(),
            ],
        )
        .await?;
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "checkpoint seq {} for run `{}` is not the next one",
                checkpoint.seq, checkpoint.run_id
            )));
        }
        Ok(())
    }

    async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>> {
        let row = query_opt(
            &self.pool,
            "SELECT seq, state, created_at FROM krusta_checkpoints WHERE run_id = $1::TEXT \
             ORDER BY seq DESC LIMIT 1",
            &[&run.as_str()],
        )
        .await?;
        row.map(|row| {
            let seq: i64 = get(&row, 0)?;
            let Json(state): Json<Value> = get(&row, 1)?;
            let created_at: i64 = get(&row, 2)?;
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
