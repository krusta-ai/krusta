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
use serde_json::{Map, Value};
use tokio_postgres::Row;
use tokio_postgres::types::Json;

use crate::{PgPool, execute, get, query, query_opt, stored_id, to_i64};

/// A [`Store`](krusta_core::connector::Store) on Postgres.
///
/// - Messages are numbered per thread; appending locks the thread row, so concurrent
///   appends never interleave and `append_messages` writes all messages or none.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(run_id, seq)`: of two writers racing on the same `seq`, exactly one wins and the
///   other gets `conflict`.
/// - `transition_run` is one conditional `UPDATE ... WHERE body->>'status' = $from`: the
///   row lock makes a concurrent writer wait and re-check the status against the row it
///   committed, so of two transitions from the same status exactly one wins.
/// - Queued-run records live in their own table, keyed by run id, with no foreign key to
///   the run: `delete_queued_run` never touches the run, and nothing deletes a record but
///   `delete_queued_run` (the store has no run deletion; checkpoints are kept the same way).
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

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order.
const THREAD_COLUMNS: &str = "id, resource_id, title, metadata, created_at, owner";

fn thread_from_row(row: &Row) -> Result<Thread> {
    let Json(metadata): Json<Map<String, Value>> = get(row, 3)?;
    let owner: Option<Json<StoredOwner>> = get(row, 5)?;
    Ok(Thread {
        id: stored_id::<ThreadId>(row, 0, "thread id")?,
        // No tenant column until the backend keys by tenant (RFC 0011); `create_thread`
        // stores threads of `default` only.
        tenant_id: TenantId::local(),
        resource_id: stored_id::<ResourceId>(row, 1, "resource id")?,
        title: get(row, 2)?,
        metadata,
        owner: owner.and_then(|Json(StoredOwner(owner))| owner),
        created_at: Timestamp(get(row, 4)?),
    })
}

#[async_trait]
impl ThreadStore for PostgresStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        ensure_local_tenant(&thread.tenant_id, "PostgresStore")?;
        let inserted = execute(
            &self.pool,
            "INSERT INTO krusta_threads (id, resource_id, title, metadata, created_at, owner) \
             VALUES ($1::TEXT, $2::TEXT, $3::TEXT, $4::JSONB, $5::BIGINT, $6::JSONB) \
             ON CONFLICT (id) DO NOTHING",
            &[
                &thread.id.as_str(),
                &thread.resource_id.as_str(),
                &thread.title.as_deref(),
                &Json(&thread.metadata),
                &thread.created_at.as_millis(),
                &thread.owner.as_ref().map(Json),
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

    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        if !tenant.is_local() {
            return Ok(None);
        }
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
        // Newest first, the id breaks ties (same order as `MemoryStore`). The first page and
        // the following ones use separate statements, so the keyset bound is a plain
        // condition the index on (resource_id, created_at DESC, id) serves, even with a
        // generic plan.
        let rows = match after {
            None => {
                query(
                    &self.pool,
                    &format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE resource_id = $1::TEXT \
                         ORDER BY created_at DESC, id ASC LIMIT $2::BIGINT"
                    ),
                    &[&resource.as_str(), &page.limit_plus_one()],
                )
                .await?
            }
            Some(ThreadCursor { created_at, id }) => {
                query(
                    &self.pool,
                    &format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE resource_id = $1::TEXT \
                           AND (created_at < $2::BIGINT \
                                OR (created_at = $2::BIGINT AND id > $3::TEXT)) \
                         ORDER BY created_at DESC, id ASC LIMIT $4::BIGINT"
                    ),
                    &[
                        &resource.as_str(),
                        &created_at.as_millis(),
                        &id,
                        &page.limit_plus_one(),
                    ],
                )
                .await?
            }
        };
        let mut items = rows
            .iter()
            .map(thread_from_row)
            .collect::<Result<Vec<_>>>()?;
        let next_cursor = if items.len() > page.effective_limit() {
            items.truncate(page.effective_limit());
            items
                .last()
                .map(|thread| ThreadCursor::after(thread).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        ensure_local_tenant(tenant, "PostgresStore")?;
        // Messages go with the thread (`ON DELETE CASCADE`).
        execute(
            &self.pool,
            "DELETE FROM krusta_threads WHERE id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?;
        Ok(())
    }

    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        ensure_local_tenant(tenant, "PostgresStore")?;
        let bodies = messages
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<Value>, _>>()
            .map_err(|err| {
                // A message that cannot be serialized is a bug, not bad input.
                Error::internal(format!("cannot serialize message: {err}")).with_source(err)
            })?;
        let count = i64::try_from(bodies.len()).map_err(|err| {
            Error::invalid_input(format!("message count {} is too large", bodies.len()))
                .with_source(err)
        })?;

        let mut client = self.pool.get().await.map_err(Error::backend)?;
        let tx = client.transaction().await.map_err(Error::backend)?;
        // Reserves `count` positions and locks the thread row until commit, so appends to
        // one thread are serialized and positions follow commit order.
        let reserve = tx
            .prepare_cached(
                "UPDATE krusta_threads SET next_message = next_message + $2::BIGINT \
                 WHERE id = $1::TEXT RETURNING next_message - $2::BIGINT",
            )
            .await
            .map_err(Error::backend)?;
        let first = tx
            .query_opt(&reserve, &[&thread.as_str(), &count])
            .await
            .map_err(Error::backend)?;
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
                .map_err(Error::backend)?;
            tx.execute(&insert, &[&thread.as_str(), &first, &bodies])
                .await
                .map_err(Error::backend)?;
        }
        tx.commit().await.map_err(Error::backend)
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
        // Separate statements for the first page and the following ones, so the bound is a
        // plain `position > $2` that seeks the primary key (thread_id, position), even with
        // a generic plan.
        let rows = match after {
            None => {
                query(
                    &self.pool,
                    "SELECT position, body FROM krusta_messages WHERE thread_id = $1::TEXT \
                     ORDER BY position LIMIT $2::BIGINT",
                    &[&thread.as_str(), &page.limit_plus_one()],
                )
                .await?
            }
            Some(MessageCursor(position)) => {
                query(
                    &self.pool,
                    "SELECT position, body FROM krusta_messages \
                     WHERE thread_id = $1::TEXT AND position > $2::BIGINT \
                     ORDER BY position LIMIT $3::BIGINT",
                    &[&thread.as_str(), &position, &page.limit_plus_one()],
                )
                .await?
            }
        }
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
            last.map(|position| MessageCursor(position).to_string())
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }
}

#[async_trait]
impl RunStore for PostgresStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        ensure_local_tenant(&run.tenant_id, "PostgresStore")?;
        execute(
            &self.pool,
            "INSERT INTO krusta_runs (id, body) VALUES ($1::TEXT, $2::JSONB) \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body",
            &[&run.id.as_str(), &Json(run)],
        )
        .await?;
        Ok(())
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_runs WHERE id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?
        .map(|row| get::<Json<Run>>(&row, 0).map(|Json(run)| run))
        .transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        ensure_local_tenant(tenant, "PostgresStore")?;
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

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        if !tenant.is_local() {
            return Ok(None);
        }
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
                seq: u64::try_from(seq).map_err(|err| {
                    Error::new(ErrorCode::Backend, format!("negative checkpoint seq {seq}"))
                        .with_source(err)
                })?,
                state,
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
        ensure_local_tenant(tenant, "PostgresStore")?;
        // One statement, so compare and replace are atomic: under READ COMMITTED a
        // concurrent update of the same row makes this one wait, then re-evaluate the
        // status against the committed row (and skip it if the status changed).
        let updated = execute(
            &self.pool,
            "UPDATE krusta_runs SET body = $3::JSONB \
             WHERE id = $1::TEXT AND body->>'status' = $2::TEXT",
            &[&id.as_str(), &from.as_str(), &Json(to)],
        )
        .await?;
        Ok(updated > 0)
    }

    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        ensure_same_tenant(tenant, &queued.context.caller.scope.tenant_id)?;
        ensure_local_tenant(tenant, "PostgresStore")?;
        execute(
            &self.pool,
            "INSERT INTO krusta_queued_runs (run_id, body) VALUES ($1::TEXT, $2::JSONB) \
             ON CONFLICT (run_id) DO UPDATE SET body = EXCLUDED.body",
            &[&id.as_str(), &Json(queued)],
        )
        .await?;
        Ok(())
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        // A stored body that no longer parses is a `backend` error (from `get`).
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_queued_runs WHERE run_id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?
        .map(|row| get::<Json<QueuedRun>>(&row, 0).map(|Json(queued)| queued))
        .transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        ensure_local_tenant(tenant, "PostgresStore")?;
        execute(
            &self.pool,
            "DELETE FROM krusta_queued_runs WHERE run_id = $1::TEXT",
            &[&id.as_str()],
        )
        .await?;
        Ok(())
    }
}
