use std::time::Duration;

use async_trait::async_trait;
use deadpool_postgres::Transaction;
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
use serde_json::{Map, Value};
use tokio_postgres::Row;
use tokio_postgres::types::Json;

use crate::{Param, PgPool, execute, get, query, query_opt, to_i64};

mod journal;

/// A [`Store`](krusta_core::connector::Store) on Postgres.
///
/// - Every key starts with the tenant (RFC 0011): the same id in two tenants names two
///   records, and every statement is bound to one tenant.
/// - Messages are numbered per thread; appending locks the thread row, so concurrent
///   appends never interleave and `append_messages` writes all messages or none.
/// - `put_checkpoint` is a conditional insert guarded by the primary key on
///   `(tenant_id, run_id, seq)`: of two writers racing on the same `seq`, exactly one
///   wins and the other gets `conflict`.
/// - `transition_run` is one conditional `UPDATE ... WHERE body->>'status' = $from`: the
///   row lock makes a concurrent writer wait and re-check the status against the row it
///   committed, so of two transitions from the same status exactly one wins.
/// - Run claims (RFC 0012) are one row per run in `krusta_run_claims`, kept after a
///   release so generations keep growing. Expiry is measured by the database clock
///   (`clock_timestamp()`), so workers' clocks never have to agree. `claim_run` locks the
///   run row, then the claim row (`FOR UPDATE`), before it reads them, so claims of one
///   run are serialized and a renewal or release racing a takeover is either seen by it
///   or finds the new generation; the fenced writes lock the claim row (`FOR SHARE`) in
///   the transaction of the write (`transition_fenced_run` locks the run row first, in
///   the same order as `claim_run`), so a claim waits for them and they never write
///   under a generation that is no longer current. `list_lapsed_claims` reads the claims through an index on
///   unreleased claims by expiry; named leases are rows of `krusta_leases`, taken with one
///   conditional upsert.
/// - The run journal (RFC 0012) is `krusta_steps`, keyed by `(tenant_id, run_id, seq)` and
///   deleted with its run. Each journal write locks the claim row `FOR SHARE` like the
///   fenced writes and then writes conditionally, so of two writers of one `seq` or
///   attempt exactly one wins. `begin_step` and `finish_step` lock the run row first, in
///   the order of `claim_run`, and `finish_step` writes the step and the run in one
///   transaction. `retry_step` starts the new attempt at the database clock.
/// - Queued-run records live in their own table, keyed by tenant and run id, with no
///   foreign key to the run: `delete_queued_run` never touches the run, and nothing
///   deletes a record but `delete_queued_run` (the store has no run deletion; checkpoints
///   are kept the same way).
/// - Resources are JSON documents keyed by `(tenant_id, owner key, id)`, the owner key
///   empty for a resource with no owner.
/// - Scores (RFC 0017) are JSON rows in `krusta_scores`, keyed by `(tenant_id, id)`.
///   `put_scores` writes a batch in one statement, and a write that replaces a score keeps
///   its stored `created_at`.
/// - Experiments (RFC 0017) are JSON rows in `krusta_experiments`, with their lease and
///   the last `seq` they gave; item results are rows of `krusta_experiment_results`
///   (output apart) and purge tombstones rows of `krusta_experiment_tombstones`. Writes
///   lock the experiment row until they commit, so results become visible in `seq`
///   order.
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

    /// Applies the pending schema migrations and records the schema versions (of the
    /// store tables, then of the trace, dataset, score and experiment tables). Idempotent.
    pub async fn migrate(&self) -> Result<()> {
        crate::migrate(&self.pool, crate::Component::Store).await?;
        crate::migrate(&self.pool, crate::Component::Trace).await?;
        crate::migrate(&self.pool, crate::Component::Dataset).await?;
        crate::migrate(&self.pool, crate::Component::Score).await?;
        crate::migrate(&self.pool, crate::Component::Experiment).await
    }

    /// The underlying pool.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Columns of `krusta_threads` that [`thread_from_row`] reads, in order.
const THREAD_COLUMNS: &str = "id, resource_id, title, metadata, created_at, owner, tenant_id";

fn thread_from_row(row: &Row) -> Result<Thread> {
    let Json(metadata): Json<Map<String, Value>> = get(row, 3)?;
    let owner: Option<Json<StoredOwner>> = get(row, 5)?;
    Ok(Thread {
        id: decode_stored::<ThreadId>(get(row, 0)?, "thread id", "Postgres")?,
        tenant_id: decode_stored::<TenantId>(get(row, 6)?, "tenant id", "Postgres")?,
        resource_id: decode_stored::<ResourceId>(get(row, 1)?, "resource id", "Postgres")?,
        title: get(row, 2)?,
        metadata,
        owner: owner.and_then(|Json(StoredOwner(owner))| owner),
        created_at: Timestamp(get(row, 4)?),
    })
}

#[async_trait]
impl ThreadStore for PostgresStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        let inserted = execute(
            &self.pool,
            "INSERT INTO krusta_threads \
             (id, resource_id, title, metadata, created_at, owner, tenant_id) \
             VALUES ($1::TEXT, $2::TEXT, $3::TEXT, $4::JSONB, $5::BIGINT, $6::JSONB, $7::TEXT) \
             ON CONFLICT (tenant_id, id) DO NOTHING",
            &[
                &thread.id.as_str(),
                &thread.resource_id.as_str(),
                &thread.title.as_deref(),
                &Json(&thread.metadata),
                &thread.created_at.as_millis(),
                &thread.owner.as_ref().map(Json),
                &thread.tenant_id.as_str(),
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
        query_opt(
            &self.pool,
            &format!(
                "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                 WHERE tenant_id = $1::TEXT AND id = $2::TEXT"
            ),
            &[&tenant.as_str(), &id.as_str()],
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
        let after = page
            .cursor
            .as_deref()
            .map(ThreadCursor::try_from)
            .transpose()?;
        // Newest first, the id breaks ties (same order as `MemoryStore`). The first page and
        // the following ones use separate statements, so the keyset bound is a plain
        // condition the index on (tenant_id, resource_id, created_at DESC, id) serves, even
        // with a generic plan.
        let rows = match after {
            None => {
                query(
                    &self.pool,
                    &format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE tenant_id = $1::TEXT AND resource_id = $2::TEXT \
                         ORDER BY created_at DESC, id ASC LIMIT $3::BIGINT"
                    ),
                    &[&tenant.as_str(), &resource.as_str(), &page.limit_plus_one()],
                )
                .await?
            }
            Some(ThreadCursor { created_at, id }) => {
                query(
                    &self.pool,
                    &format!(
                        "SELECT {THREAD_COLUMNS} FROM krusta_threads \
                         WHERE tenant_id = $1::TEXT AND resource_id = $2::TEXT \
                           AND (created_at < $3::BIGINT \
                                OR (created_at = $3::BIGINT AND id > $4::TEXT)) \
                         ORDER BY created_at DESC, id ASC LIMIT $5::BIGINT"
                    ),
                    &[
                        &tenant.as_str(),
                        &resource.as_str(),
                        &created_at.as_millis(),
                        &id,
                        &page.limit_plus_one(),
                    ],
                )
                .await?
            }
        };
        let threads = rows
            .iter()
            .map(thread_from_row)
            .collect::<Result<Vec<_>>>()?;
        let (items, next_cursor) =
            page.split_overfetch(threads, |thread| ThreadCursor::after(thread).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        // Messages go with the thread (`ON DELETE CASCADE`).
        execute(
            &self.pool,
            "DELETE FROM krusta_threads WHERE tenant_id = $1::TEXT AND id = $2::TEXT",
            &[&tenant.as_str(), &id.as_str()],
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

        let mut client = self.pool.get().await.map_err(crate::pool_error)?;
        let tx = client.transaction().await.map_err(crate::db_error)?;
        // Reserves `count` positions and locks the thread row until commit, so appends to
        // one thread are serialized and positions follow commit order.
        let reserve = tx
            .prepare_cached(
                "UPDATE krusta_threads SET next_message = next_message + $3::BIGINT \
                 WHERE tenant_id = $1::TEXT AND id = $2::TEXT \
                 RETURNING next_message - $3::BIGINT",
            )
            .await
            .map_err(crate::db_error)?;
        let first = tx
            .query_opt(&reserve, &[&tenant.as_str(), &thread.as_str(), &count])
            .await
            .map_err(crate::db_error)?;
        let Some(first) = first else {
            return Err(Error::not_found("thread", thread));
        };
        let first: i64 = get(&first, 0)?;
        if !bodies.is_empty() {
            let insert = tx
                .prepare_cached(
                    "INSERT INTO krusta_messages (tenant_id, thread_id, position, body) \
                     SELECT $1::TEXT, $2::TEXT, $3::BIGINT + ord - 1, body \
                     FROM UNNEST($4::JSONB[]) WITH ORDINALITY AS t(body, ord)",
                )
                .await
                .map_err(crate::db_error)?;
            tx.execute(
                &insert,
                &[&tenant.as_str(), &thread.as_str(), &first, &bodies],
            )
            .await
            .map_err(crate::db_error)?;
        }
        tx.commit().await.map_err(crate::db_error)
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
        // Separate statements for the first page and the following ones, so the bound is a
        // plain `position > $3` that seeks the primary key (tenant_id, thread_id, position),
        // even with a generic plan.
        let rows = match after {
            None => {
                query(
                    &self.pool,
                    "SELECT position, body FROM krusta_messages \
                     WHERE tenant_id = $1::TEXT AND thread_id = $2::TEXT \
                     ORDER BY position LIMIT $3::BIGINT",
                    &[&tenant.as_str(), &thread.as_str(), &page.limit_plus_one()],
                )
                .await?
            }
            Some(MessageCursor(position)) => {
                query(
                    &self.pool,
                    "SELECT position, body FROM krusta_messages \
                     WHERE tenant_id = $1::TEXT AND thread_id = $2::TEXT \
                       AND position > $3::BIGINT \
                     ORDER BY position LIMIT $4::BIGINT",
                    &[
                        &tenant.as_str(),
                        &thread.as_str(),
                        &position,
                        &page.limit_plus_one(),
                    ],
                )
                .await?
            }
        }
        .iter()
        .map(|row| Ok((get::<i64>(row, 0)?, get::<Json<Message>>(row, 1)?)))
        .collect::<Result<Vec<_>>>()?;
        let (rows, next_cursor) =
            page.split_overfetch(rows, |(position, _)| MessageCursor(*position).to_string());
        let items = rows.into_iter().map(|(_, Json(message))| message).collect();
        Ok(Page { items, next_cursor })
    }

    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let owner_key = resource.owner_key()?;
        execute(
            &self.pool,
            "INSERT INTO krusta_resources (tenant_id, owner_key, id, body) \
             VALUES ($1::TEXT, $2::TEXT, $3::TEXT, $4::JSONB) \
             ON CONFLICT (tenant_id, owner_key, id) DO UPDATE SET body = EXCLUDED.body",
            &[
                &resource.tenant_id.as_str(),
                &owner_key,
                &resource.id.as_str(),
                &Json(resource),
            ],
        )
        .await?;
        Ok(())
    }

    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_resources \
             WHERE tenant_id = $1::TEXT AND owner_key = $2::TEXT AND id = $3::TEXT",
            &[&tenant.as_str(), &resource_owner_key(owner), &id.as_str()],
        )
        .await?
        .map(|row| get::<Json<Resource>>(&row, 0).map(|Json(resource)| resource))
        .transpose()
    }
}

#[async_trait]
impl RunStore for PostgresStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        execute(
            &self.pool,
            "INSERT INTO krusta_runs (tenant_id, id, body) VALUES ($1::TEXT, $2::TEXT, $3::JSONB) \
             ON CONFLICT (tenant_id, id) DO UPDATE SET body = EXCLUDED.body",
            &[&run.tenant_id.as_str(), &run.id.as_str(), &Json(run)],
        )
        .await?;
        Ok(())
    }

    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await?
        .map(|row| get::<Json<Run>>(&row, 0).map(|Json(run)| run))
        .transpose()
    }

    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        let (seq, journal_seq, state_version) = checkpoint_numbers(checkpoint)?;
        let inserted = execute(
            &self.pool,
            INSERT_CHECKPOINT,
            &[
                &checkpoint.run_id.as_str(),
                &seq,
                &Json(&checkpoint.state),
                &checkpoint.created_at.as_millis(),
                &tenant.as_str(),
                &journal_seq,
                &state_version,
            ],
        )
        .await?;
        checkpoint_inserted(inserted, checkpoint)
    }

    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        let row = query_opt(
            &self.pool,
            "SELECT seq, state, created_at, journal_seq, state_version FROM krusta_checkpoints \
             WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT ORDER BY seq DESC LIMIT 1",
            &[&tenant.as_str(), &run.as_str()],
        )
        .await?;
        row.map(|row| {
            let seq: i64 = get(&row, 0)?;
            let Json(state): Json<Value> = get(&row, 1)?;
            let created_at: i64 = get(&row, 2)?;
            let journal_seq: Option<i64> = get(&row, 3)?;
            let state_version: i64 = get(&row, 4)?;
            Ok(Checkpoint {
                run_id: run.clone(),
                seq: u64::try_from(seq).map_err(|err| {
                    Error::new(ErrorCode::Backend, format!("negative checkpoint seq {seq}"))
                        .with_source(err)
                })?,
                state,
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
        let updated = execute(
            &self.pool,
            TRANSITION_RUN,
            &[&id.as_str(), &from.as_str(), &Json(to), &tenant.as_str()],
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
        execute(
            &self.pool,
            "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
             VALUES ($1::TEXT, $2::TEXT, $3::JSONB) \
             ON CONFLICT (tenant_id, run_id) DO UPDATE SET body = EXCLUDED.body",
            &[&tenant.as_str(), &id.as_str(), &Json(queued)],
        )
        .await?;
        Ok(())
    }

    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        // A stored body that no longer parses is a `backend` error (from `get`).
        query_opt(
            &self.pool,
            "SELECT body FROM krusta_queued_runs WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await?
        .map(|row| get::<Json<QueuedRun>>(&row, 0).map(|Json(queued)| queued))
        .transpose()
    }

    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        execute(
            &self.pool,
            "DELETE FROM krusta_queued_runs WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await?;
        Ok(())
    }

    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        let mut client = self.pool.get().await.map_err(crate::pool_error)?;
        let tx = client.transaction().await.map_err(crate::db_error)?;
        // Locks the run row, then the claim row, until commit (the order of every fenced
        // write too): claims of one run are serialized, a run that turns terminal
        // meanwhile is seen as terminal, and a renewal or release of the claim either
        // commits first and is seen, or waits and then finds the new generation.
        let run = query_tx(
            &tx,
            "SELECT body FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT \
             FOR UPDATE",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await?
        .ok_or_else(|| Error::not_found("run", id))?;
        let Json(stored): Json<Run> = get(&run, 0)?;
        if stored.status().is_terminal() {
            return Ok(ClaimOutcome::Finished);
        }
        let current = lock_claim(&tx, tenant, id).await?;
        // Read after the locks, so time spent waiting for them is not lost.
        let now = Timestamp(get(
            &query_tx(
                &tx,
                "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
                &[],
            )
            .await?
            .ok_or_else(|| Error::internal("the clock query returned no row"))?,
            0,
        )?);
        let (generation, takeovers) = match current {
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
            owner.clone(),
            generation,
            ttl.expires_at(now),
            takeovers,
        );
        execute_tx(
            &tx,
            "INSERT INTO krusta_run_claims \
             (tenant_id, run_id, owner, generation, expires_at, takeovers, released) \
             VALUES ($1::TEXT, $2::TEXT, $3::TEXT, $4::BIGINT, $5::BIGINT, $6::BIGINT, FALSE) \
             ON CONFLICT (tenant_id, run_id) DO UPDATE SET owner = EXCLUDED.owner, \
             generation = EXCLUDED.generation, expires_at = EXCLUDED.expires_at, \
             takeovers = EXCLUDED.takeovers, released = FALSE",
            &[
                &tenant.as_str(),
                &id.as_str(),
                &owner.as_str(),
                &to_i64(generation, "claim generation")?,
                &claim.expires_at.as_millis(),
                &i64::from(takeovers),
            ],
        )
        .await?;
        tx.commit().await.map_err(crate::db_error)?;
        Ok(ClaimOutcome::Claimed(claim))
    }

    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        // One statement: the row lock serializes it with a concurrent claim, which it
        // then sees (and skips the row whose generation changed).
        let renewed = query_opt(
            &self.pool,
            "UPDATE krusta_run_claims \
             SET expires_at = (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT + $4::BIGINT \
             WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND generation = $3::BIGINT \
             AND NOT released \
             RETURNING owner, generation, expires_at, takeovers, released",
            &[
                &tenant.as_str(),
                &fence.run_id().as_str(),
                &to_i64(fence.generation(), "claim generation")?,
                &ttl.as_millis(),
            ],
        )
        .await?;
        if let Some(row) = renewed {
            return Ok(claim_from_row(&row, tenant, fence.run_id())?.claim);
        }
        let exists = query_opt(
            &self.pool,
            "SELECT 1 FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT",
            &[&tenant.as_str(), &fence.run_id().as_str()],
        )
        .await?;
        match exists {
            Some(_) => Err(stale(fence)),
            None => Err(Error::not_found("run", fence.run_id())),
        }
    }

    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        execute(
            &self.pool,
            "UPDATE krusta_run_claims SET released = TRUE, takeovers = 0 \
             WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND generation = $3::BIGINT \
             AND NOT released",
            &[
                &tenant.as_str(),
                &fence.run_id().as_str(),
                &to_i64(fence.generation(), "claim generation")?,
            ],
        )
        .await?;
        Ok(())
    }

    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let (seq, journal_seq, state_version) = checkpoint_numbers(checkpoint)?;
        let mut client = self.pool.get().await.map_err(crate::pool_error)?;
        let tx = client.transaction().await.map_err(crate::db_error)?;
        lock_current(&tx, tenant, fence).await?;
        let inserted = execute_tx(
            &tx,
            INSERT_CHECKPOINT,
            &[
                &checkpoint.run_id.as_str(),
                &seq,
                &Json(&checkpoint.state),
                &checkpoint.created_at.as_millis(),
                &tenant.as_str(),
                &journal_seq,
                &state_version,
            ],
        )
        .await?;
        checkpoint_inserted(inserted, checkpoint)?;
        tx.commit().await.map_err(crate::db_error)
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
        let mut client = self.pool.get().await.map_err(crate::pool_error)?;
        let tx = client.transaction().await.map_err(crate::db_error)?;
        // The run row first, then the claim row: the order of `claim_run`, so a takeover
        // and this write never wait on each other in a cycle.
        execute_tx(
            &tx,
            "SELECT 1 FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT \
             FOR NO KEY UPDATE",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await?;
        lock_current(&tx, tenant, fence).await?;
        let updated = execute_tx(
            &tx,
            TRANSITION_RUN,
            &[&id.as_str(), &from.as_str(), &Json(to), &tenant.as_str()],
        )
        .await?;
        tx.commit().await.map_err(crate::db_error)?;
        Ok(updated > 0)
    }

    async fn begin_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        check_begin_step(tenant, record, fence)?;
        journal::begin(&self.pool, tenant, record, fence).await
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
        journal::retry(&self.pool, tenant, seq, expected_attempt, fence).await
    }

    async fn finish_step(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        check_finish_step(tenant, record, run, fence)?;
        journal::finish(&self.pool, tenant, record, run, fence).await
    }

    async fn get_step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        journal::get_step(&self.pool, tenant, run, seq).await
    }

    async fn list_steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        journal::list_steps(&self.pool, tenant, run, after, page).await
    }

    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        let grace = lapse_grace(grace)?;
        let after_expiry = after.map(|after| after.expires_at.as_millis());
        let after_tenant = after.map(|after| after.tenant_id.as_str());
        let after_run = after.map(|after| after.run_id.as_str());
        let rows = query(
            &self.pool,
            "SELECT c.owner, c.generation, c.expires_at, c.takeovers, c.released, \
             c.tenant_id, c.run_id \
             FROM krusta_run_claims AS c \
             JOIN krusta_runs AS r ON r.tenant_id = c.tenant_id AND r.id = c.run_id \
             WHERE NOT c.released \
             AND c.expires_at <= (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT - $1::BIGINT \
             AND r.body->>'status' <> ALL($3::TEXT[]) \
             AND ($4::BIGINT IS NULL OR (c.expires_at >= $4::BIGINT \
                  AND (c.expires_at > $4::BIGINT \
                       OR (c.tenant_id, c.run_id) > ($5::TEXT, $6::TEXT)))) \
             ORDER BY c.expires_at, c.tenant_id, c.run_id LIMIT $2::BIGINT",
            &[
                &grace,
                &i64::from(limit),
                &terminal_statuses(),
                &after_expiry,
                &after_tenant,
                &after_run,
            ],
        )
        .await?;
        rows.iter()
            .map(|row| {
                let tenant: TenantId = decode_stored(get(row, 5)?, "claim tenant", "Postgres")?;
                let run_id: RunId = decode_stored(get(row, 6)?, "claim run id", "Postgres")?;
                Ok(claim_from_row(row, &tenant, &run_id)?.claim)
            })
            .collect()
    }

    async fn hold_lease(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        // One statement: takes a free or expired lease, or keeps one `owner` holds, and
        // changes nothing while another owner holds it live. Two workers racing on a new
        // name both insert; the primary key makes one wait and then take the update path.
        let row = query_opt(
            &self.pool,
            "INSERT INTO krusta_leases AS l (name, owner, expires_at) \
             VALUES ($1::TEXT, $2::TEXT, \
                     (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT + $3::BIGINT) \
             ON CONFLICT (name) DO UPDATE SET owner = EXCLUDED.owner, \
             expires_at = EXCLUDED.expires_at \
             WHERE l.owner = EXCLUDED.owner \
             OR l.expires_at <= (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT \
             RETURNING expires_at",
            &[&name.as_str(), &owner.as_str(), &ttl.as_millis()],
        )
        .await?;
        row.map(|row| {
            Ok(NamedLease::new(
                name.clone(),
                owner.clone(),
                Timestamp(get(&row, 0)?),
            ))
        })
        .transpose()
    }

    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        execute(
            &self.pool,
            "DELETE FROM krusta_leases WHERE name = $1::TEXT AND owner = $2::TEXT",
            &[&name.as_str(), &owner.as_str()],
        )
        .await?;
        Ok(())
    }
}

/// The wire names of the statuses for which [`RunStatus::is_terminal`] holds, for SQL that
/// filters on the stored status.
fn terminal_statuses() -> Vec<&'static str> {
    [
        RunStatus::Completed,
        RunStatus::Failed,
        RunStatus::Cancelled,
    ]
    .into_iter()
    .map(RunStatus::as_str)
    .collect()
}

/// Inserts checkpoint `$2` of run `$1` in tenant `$5` only when it is the next one. Two
/// writers racing on the same `seq` both pass the check, but the primary key lets only
/// one insert: the other waits for it to commit and then skips (`DO NOTHING`).
const INSERT_CHECKPOINT: &str = "INSERT INTO krusta_checkpoints \
     (tenant_id, run_id, seq, state, created_at, journal_seq, state_version) \
     SELECT $5::TEXT, $1::TEXT, $2::BIGINT, $3::JSONB, $4::BIGINT, $6::BIGINT, $7::BIGINT \
     WHERE $2 = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_checkpoints \
                 WHERE tenant_id = $5 AND run_id = $1) \
     ON CONFLICT (tenant_id, run_id, seq) DO NOTHING";

/// Replaces run `$1` of tenant `$4` with `$3` if its status is `$2`. One statement, so
/// compare and replace are atomic: under READ COMMITTED a concurrent update of the same
/// row makes this one wait, then re-evaluate the status against the committed row (and
/// skip it if the status changed).
const TRANSITION_RUN: &str = "UPDATE krusta_runs SET body = $3::JSONB \
     WHERE tenant_id = $4::TEXT AND id = $1::TEXT AND body->>'status' = $2::TEXT";

/// The number columns of `checkpoint`: `seq`, `journal_seq` and `state_version`.
fn checkpoint_numbers(checkpoint: &Checkpoint) -> Result<(i64, Option<i64>, i64)> {
    Ok((
        to_i64(checkpoint.seq, "checkpoint seq")?,
        checkpoint
            .journal_seq
            .map(|seq| to_i64(seq, "checkpoint journal_seq"))
            .transpose()?,
        i64::from(checkpoint.state_version),
    ))
}

/// The `conflict` of a checkpoint insert that changed no row.
fn checkpoint_inserted(inserted: u64, checkpoint: &Checkpoint) -> Result<()> {
    if inserted == 0 {
        return Err(Error::conflict(format!(
            "checkpoint seq {} for run `{}` is not the next one",
            checkpoint.seq, checkpoint.run_id
        )));
    }
    Ok(())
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

/// The `conflict` of a write under a fence that is no longer current.
fn stale(fence: &Fence) -> Error {
    Error::conflict(format!("the claim {fence} is no longer held"))
}

/// Runs a statement inside `tx` and returns the number of rows changed.
async fn execute_tx(tx: &Transaction<'_>, sql: &str, params: &[Param<'_>]) -> Result<u64> {
    let statement = tx.prepare_cached(sql).await.map_err(crate::db_error)?;
    tx.execute(&statement, params)
        .await
        .map_err(crate::db_error)
}

/// Runs a query inside `tx` that returns at most one row.
async fn query_tx(tx: &Transaction<'_>, sql: &str, params: &[Param<'_>]) -> Result<Option<Row>> {
    let statement = tx.prepare_cached(sql).await.map_err(crate::db_error)?;
    tx.query_opt(&statement, params)
        .await
        .map_err(crate::db_error)
}

/// A run's latest claim and whether it was released.
struct StoredClaim {
    claim: RunClaim,
    released: bool,
}

/// Decodes `owner, generation, expires_at, takeovers, released`.
fn claim_from_row(row: &Row, tenant: &TenantId, id: &RunId) -> Result<StoredClaim> {
    let generation: i64 = get(row, 1)?;
    let takeovers: i64 = get(row, 3)?;
    let corrupt = |what: &str, err: std::num::TryFromIntError| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt claim {what} of run `{id}` in Postgres"),
        )
        .with_source(err)
    };
    let claim = RunClaim::new(
        tenant.clone(),
        id.clone(),
        decode_stored::<WorkerId>(get(row, 0)?, "claim owner", "Postgres")?,
        u64::try_from(generation).map_err(|err| corrupt("generation", err))?,
        Timestamp(get(row, 2)?),
        u32::try_from(takeovers).map_err(|err| corrupt("takeovers", err))?,
    );
    Ok(StoredClaim {
        claim,
        released: get(row, 4)?,
    })
}

/// Reads and locks (`FOR UPDATE`) the latest claim of run `id`, released or not, until
/// `tx` ends. The caller already holds the run row's lock.
async fn lock_claim(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &RunId,
) -> Result<Option<StoredClaim>> {
    query_tx(
        tx,
        "SELECT owner, generation, expires_at, takeovers, released FROM krusta_run_claims \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT FOR UPDATE",
        &[&tenant.as_str(), &id.as_str()],
    )
    .await?
    .map(|row| claim_from_row(&row, tenant, id))
    .transpose()
}

/// Locks the claim row of `fence` until `tx` ends, or fails with `conflict` when `fence`
/// is not current. The lock (`FOR SHARE`) makes a concurrent `claim_run`, which locks the
/// row `FOR UPDATE` before it changes it, wait for this write to commit; under READ
/// COMMITTED a claim committed before this statement is seen, and this one then finds no
/// current row. A first claim inserts the row instead, but a fence of a run never claimed
/// is never current. A caller that also writes the run row locks it first, in the order
/// `claim_run` takes them, so the two never deadlock.
async fn lock_current(tx: &Transaction<'_>, tenant: &TenantId, fence: &Fence) -> Result<()> {
    let row = query_tx(
        tx,
        "SELECT 1 FROM krusta_run_claims \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND generation = $3::BIGINT \
         AND NOT released FOR SHARE",
        &[
            &tenant.as_str(),
            &fence.run_id().as_str(),
            &to_i64(fence.generation(), "claim generation")?,
        ],
    )
    .await?;
    row.map(|_| ()).ok_or_else(|| stale(fence))
}
