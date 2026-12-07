//! Run claims and named leases (RFC 0012) of [`LaravelStore`](super::LaravelStore).
//!
//! Every claim method that reads before it writes runs in one transaction and locks the
//! rows it reads: the run row first, then the claim row, the order of `krusta-postgres`, so
//! a claim and a fenced write never wait on each other in a cycle. PostgreSQL, MySQL and
//! MariaDB lock with `SELECT ... FOR UPDATE` (or a shared lock where the row only has to stay
//! current). SQLite has no row locks: a first statement that writes takes the database's
//! write lock for the whole transaction, so two writers never both read and then fail to
//! upgrade.
//!
//! Expiry is read from the database clock on PostgreSQL, MySQL and MariaDB, so every app
//! server compares against one clock, and from the process clock on SQLite, whose database
//! lives on one machine.

use std::time::Duration;

use krusta_core::claim::{
    ClaimOutcome, ClaimTtl, Fence, LapsedCursor, NamedLease, RunClaim, ensure_fence_for,
    lapse_grace,
};
use krusta_core::connector::{Checkpoint, decode_stored};
use krusta_core::id::{LeaseName, RunId, TenantId, WorkerId};
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use laravel::db::{self, AnyRow, AnyTransaction, Json, Value};

use super::{ATTEMPTS, Dialect, LaravelStore, backend, get};

/// Returns the `Err` of a domain check from a transaction callback, which answers
/// `laravel::Result<Result<T>>`: the outer error is the database's (it rolls back and may
/// retry), the inner one the store's answer. Each callback writes only after its last check,
/// so committing after an inner error writes nothing.
macro_rules! check {
    ($result:expr) => {
        match $result {
            Ok(value) => value,
            Err(error) => return Ok(Err(error)),
        }
    };
}

/// The statuses for which [`RunStatus::is_terminal`] holds, for SQL that filters on the
/// stored status (checked by `terminal_statuses_match_is_terminal`).
const TERMINAL: [RunStatus; 3] = [
    RunStatus::Completed,
    RunStatus::Failed,
    RunStatus::Cancelled,
];

/// A run's latest claim and whether it was released.
struct StoredClaim {
    claim: RunClaim,
    released: bool,
}

impl StoredClaim {
    /// Whether `fence` is this claim, still held.
    fn is_current(&self, fence: &Fence) -> bool {
        !self.released && self.claim.generation == fence.generation()
    }
}

/// The claim columns `owner, generation, expires_at, takeovers, released`, from column
/// `first` of `row` on. `released` is selected as an integer: it is a `BOOLEAN` on
/// PostgreSQL, a `TINYINT` on MySQL and MariaDB and an `INTEGER` on SQLite.
fn claim_from_row(row: &AnyRow, first: usize, tenant: TenantId, id: RunId) -> Result<StoredClaim> {
    let corrupt = |what: &str, err: std::num::TryFromIntError| {
        Error::new(
            ErrorCode::Backend,
            format!("corrupt claim {what} of run `{id}` in the Laravel store"),
        )
        .with_source(err)
    };
    let owner: String = get(row, first)?;
    let owner = decode_stored::<WorkerId>(owner, "claim owner", "the Laravel store")?;
    let generation: i64 = get(row, first + 1)?;
    let generation = u64::try_from(generation).map_err(|err| corrupt("generation", err))?;
    let expires_at = Timestamp(get(row, first + 2)?);
    let takeovers: i64 = get(row, first + 3)?;
    let takeovers = u32::try_from(takeovers).map_err(|err| corrupt("takeovers", err))?;
    let released: i64 = get(row, first + 4)?;
    Ok(StoredClaim {
        claim: RunClaim::new(tenant, id, owner, generation, expires_at, takeovers),
        released: released != 0,
    })
}

/// A claim generation as a `BIGINT` column.
fn generation_column(generation: u64) -> Result<i64> {
    i64::try_from(generation).map_err(|err| {
        Error::invalid_input(format!("claim generation {generation} is too large")).with_source(err)
    })
}

/// The `conflict` of a fenced call whose claim is no longer held.
fn stale(fence: &Fence) -> Error {
    Error::conflict(format!("the claim {fence} is no longer held"))
}

/// The time the claims of `tx` compare against: the database clock, read after the locks so
/// time spent waiting for them is not lost; the process clock on SQLite.
async fn now(tx: &mut AnyTransaction<'_>, dialect: Dialect) -> laravel::Result<Result<Timestamp>> {
    let sql = match dialect {
        Dialect::Postgres => "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
        Dialect::MySql => "SELECT CAST(ROUND(UNIX_TIMESTAMP(NOW(3)) * 1000) AS SIGNED)",
        Dialect::Sqlite => return Ok(Ok(Timestamp::now())),
    };
    let Some(row) = tx.query(sql).select_one().await? else {
        return Ok(Err(Error::internal("the clock query returned no row")));
    };
    Ok(get(&row, 0).map(Timestamp))
}

/// Takes SQLite's write lock for the rest of `tx`; the other databases lock rows instead.
async fn lock_sqlite(tx: &mut AnyTransaction<'_>, dialect: Dialect) -> laravel::Result<()> {
    if dialect == Dialect::Sqlite {
        // Writes nothing, but a statement that may write starts the write transaction.
        tx.query("UPDATE krusta_leases SET owner = owner WHERE 0 = 1")
            .update()
            .await?;
    }
    Ok(())
}

/// Locks run `id` until `tx` ends and returns its body, `None` when there is no such run.
async fn lock_run(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &str,
    id: &str,
) -> laravel::Result<Option<AnyRow>> {
    lock_sqlite(tx, dialect).await?;
    match dialect {
        // `FOR NO KEY UPDATE` like a plain `UPDATE` of the body: it still lets the claim
        // row's foreign key check pass.
        Dialect::Postgres => db::query!(
            tx,
            "SELECT body FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id} \
             FOR NO KEY UPDATE"
        ),
        Dialect::MySql => db::query!(
            tx,
            "SELECT body FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id} FOR UPDATE"
        ),
        Dialect::Sqlite => db::query!(
            tx,
            "SELECT body FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id}"
        ),
    }
    .select_one()
    .await
}

/// Reads the claim of run `id`, released or not, locked until `tx` ends: `share` for a
/// shared lock (enough to keep a fence current), otherwise an exclusive one.
async fn lock_claim(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &TenantId,
    id: &RunId,
    share: bool,
) -> laravel::Result<Result<Option<StoredClaim>>> {
    lock_sqlite(tx, dialect).await?;
    let (tenant_id, run_id) = (tenant.as_str(), id.as_str());
    let query = match (dialect, share) {
        (Dialect::Postgres, true) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id} FOR SHARE"
        ),
        // `LOCK IN SHARE MODE`: MariaDB has no `FOR SHARE`.
        (Dialect::MySql, true) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id} LOCK IN SHARE MODE"
        ),
        (Dialect::Postgres | Dialect::MySql, false) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id} FOR UPDATE"
        ),
        (Dialect::Sqlite, _) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id}"
        ),
    };
    let row = query.select_one().await?;
    Ok(row
        .map(|row| claim_from_row(&row, 0, tenant.clone(), id.clone()))
        .transpose())
}

/// Locks the claim of `fence` until `tx` ends; `conflict` when `fence` is not current.
async fn lock_current(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &TenantId,
    fence: &Fence,
) -> laravel::Result<Result<RunClaim>> {
    let stored = check!(lock_claim(tx, dialect, tenant, fence.run_id(), true).await?);
    Ok(match stored {
        Some(stored) if stored.is_current(fence) => Ok(stored.claim),
        _ => Err(stale(fence)),
    })
}

/// The `invalid_input` of a transition whose `to` is not run `id`, then the tenant check.
fn check_transition(tenant: &TenantId, id: &RunId, to: &Run) -> Result<()> {
    if to.id != *id {
        return Err(Error::invalid_input(format!(
            "transition_run: run `{}` given for id `{id}`",
            to.id
        )));
    }
    krusta_core::connector::ensure_same_tenant(tenant, &to.tenant_id)
}

/// Replaces run `id` with `body` when its stored status is `from`; whether it did. The
/// statement of [`RunStore::transition_run`](krusta_core::connector::RunStore::transition_run),
/// which runs it outside a transaction.
async fn transition_in(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &str,
    id: &str,
    from: RunStatus,
    body: Value<'_>,
) -> laravel::Result<bool> {
    let from = from.as_str();
    // The status is a top-level string of the stored run (`RunStatus::as_str`).
    let updated = match dialect {
        Dialect::Postgres => db::query!(
            tx,
            "UPDATE krusta_runs SET body = {body} \
             WHERE tenant_id = {tenant} AND id = {id} AND body ->> 'status' = {from}"
        ),
        // `JSON_UNQUOTE(JSON_EXTRACT(...))`: MariaDB has no `->>`.
        Dialect::MySql => db::query!(
            tx,
            "UPDATE krusta_runs SET body = {body} \
             WHERE tenant_id = {tenant} AND id = {id} \
               AND JSON_UNQUOTE(JSON_EXTRACT(body, '$.status')) = {from}"
        ),
        Dialect::Sqlite => db::query!(
            tx,
            "UPDATE krusta_runs SET body = {body} \
             WHERE tenant_id = {tenant} AND id = {id} \
               AND json_extract(body, '$.status') = {from}"
        ),
    }
    .update()
    .await?;
    // The primary key matches at most one row. MySQL counts matched rows, so writing an
    // identical run is still `1`.
    Ok(updated == 1)
}

/// Inserts `checkpoint` when its `seq` is the next one of its run; how many rows it wrote.
pub(super) async fn insert_checkpoint(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &str,
    checkpoint: &Checkpoint,
    seq: i64,
) -> laravel::Result<u64> {
    let run_id = checkpoint.run_id.as_str();
    let state = Value::json(&checkpoint.state);
    let created_at = checkpoint.created_at.as_millis();
    let result = match dialect {
        Dialect::Postgres | Dialect::Sqlite => db::query!(
            tx,
            "INSERT INTO krusta_checkpoints \
             (tenant_id, run_id, seq, state, created_at) \
             SELECT {tenant}, {run_id}, {seq}, {state}, {created_at} \
             WHERE {seq} = (SELECT COALESCE(MAX(seq) + 1, 0) \
                            FROM krusta_checkpoints \
                            WHERE tenant_id = {tenant} AND run_id = {run_id})"
        ),
        Dialect::MySql => db::query!(
            tx,
            "INSERT INTO krusta_checkpoints \
             (tenant_id, run_id, seq, state, created_at) \
             SELECT {tenant}, {run_id}, {seq}, {state}, {created_at} FROM DUAL \
             WHERE {seq} = (SELECT COALESCE(MAX(seq) + 1, 0) \
                            FROM krusta_checkpoints \
                            WHERE tenant_id = {tenant} AND run_id = {run_id})"
        ),
    }
    .insert()
    .await?;
    Ok(result.rows_affected())
}

/// The `seq` of `checkpoint` as a `BIGINT` column.
pub(super) fn checkpoint_seq(checkpoint: &Checkpoint) -> Result<i64> {
    i64::try_from(checkpoint.seq).map_err(|err| {
        Error::invalid_input(format!("checkpoint seq {} is too large", checkpoint.seq))
            .with_source(err)
    })
}

/// `Ok` when [`insert_checkpoint`] wrote the row; `conflict` when another writer did, or the
/// `seq` is not the next one.
pub(super) fn checkpoint_written(
    result: laravel::Result<Result<u64>>,
    checkpoint: &Checkpoint,
) -> Result<()> {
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

impl LaravelStore {
    pub(super) async fn claim(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ClaimOutcome> {
        let dialect = self.dialect();
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // The run row first: claims of one run are serialized, and a run that turns
                // terminal meanwhile is seen as terminal.
                let Some(run) = lock_run(tx, dialect, tenant.as_str(), id.as_str()).await? else {
                    return Ok(Err(Error::not_found("run", id)));
                };
                let Json(run) = check!(get::<Json<Run>>(&run, 0));
                if run.status().is_terminal() {
                    return Ok(Ok(ClaimOutcome::Finished));
                }
                let current = check!(lock_claim(tx, dialect, tenant, id, false).await?);
                let now = check!(now(tx, dialect).await?);
                let (generation, takeovers) = match current {
                    None => (1, 0),
                    Some(stored) if stored.released => (stored.claim.generation + 1, 0),
                    Some(stored) if now < stored.claim.expires_at => {
                        return Ok(Ok(ClaimOutcome::Held(stored.claim)));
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
                let generation = check!(generation_column(generation));
                let (tenant_id, run_id) = (tenant.as_str(), id.as_str());
                let owner = owner.as_str();
                let expires_at = claim.expires_at.as_millis();
                let takeovers = i64::from(takeovers);
                // The claim row is locked (or absent, and the run row's lock keeps another
                // claim from inserting it), so a plain `UPDATE` or `INSERT` is safe and the
                // same on every database.
                if claim.generation == 1 {
                    db::query!(
                        tx,
                        "INSERT INTO krusta_run_claims \
                         (tenant_id, run_id, owner, generation, expires_at, takeovers, released) \
                         VALUES ({tenant_id}, {run_id}, {owner}, {generation}, {expires_at}, \
                                 {takeovers}, FALSE)"
                    )
                    .insert()
                    .await?;
                } else {
                    db::query!(
                        tx,
                        "UPDATE krusta_run_claims SET owner = {owner}, generation = {generation}, \
                         expires_at = {expires_at}, takeovers = {takeovers}, released = FALSE \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id}"
                    )
                    .update()
                    .await?;
                }
                Ok(Ok(ClaimOutcome::Claimed(claim)))
            })
            .await
            .map_err(backend)?
    }

    pub(super) async fn renew(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: ClaimTtl,
    ) -> Result<RunClaim> {
        let dialect = self.dialect();
        let generation = generation_column(fence.generation())?;
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                let stored = check!(lock_claim(tx, dialect, tenant, fence.run_id(), false).await?);
                let mut claim = match stored {
                    Some(stored) if stored.is_current(fence) => stored.claim,
                    _ => {
                        let (tenant_id, run_id) = (tenant.as_str(), fence.run_id().as_str());
                        let run = db::query!(
                            tx,
                            "SELECT 1 FROM krusta_runs WHERE tenant_id = {tenant_id} \
                             AND id = {run_id}"
                        )
                        .select_one()
                        .await?;
                        return Ok(Err(match run {
                            Some(_) => stale(fence),
                            None => Error::not_found("run", fence.run_id()),
                        }));
                    }
                };
                claim.expires_at = ttl.expires_at(check!(now(tx, dialect).await?));
                let (tenant_id, run_id) = (tenant.as_str(), fence.run_id().as_str());
                let expires_at = claim.expires_at.as_millis();
                db::query!(
                    tx,
                    "UPDATE krusta_run_claims SET expires_at = {expires_at} \
                     WHERE tenant_id = {tenant_id} AND run_id = {run_id} \
                     AND generation = {generation}"
                )
                .update()
                .await?;
                Ok(Ok(claim))
            })
            .await
            .map_err(backend)?
    }

    pub(super) async fn release(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        let conn = &self.connection;
        let (tenant, run_id) = (tenant.as_str(), fence.run_id().as_str());
        let generation = generation_column(fence.generation())?;
        // One statement: a claim taken again meanwhile has another generation and stays.
        db::query!(
            conn,
            "UPDATE krusta_run_claims SET released = TRUE, takeovers = 0 \
             WHERE tenant_id = {tenant} AND run_id = {run_id} \
             AND generation = {generation} AND released = FALSE"
        )
        .update()
        .await
        .map_err(backend)?;
        Ok(())
    }

    pub(super) async fn fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let seq = checkpoint_seq(checkpoint)?;
        let dialect = self.dialect();
        let result = self
            .connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // A shared lock: a takeover, which locks the claim exclusively, waits for this
                // write to commit, and a takeover that committed first is seen here.
                check!(lock_current(tx, dialect, tenant, fence).await?);
                insert_checkpoint(tx, dialect, tenant.as_str(), checkpoint, seq)
                    .await
                    .map(Ok)
            })
            .await;
        checkpoint_written(result, checkpoint)
    }

    pub(super) async fn transition_fenced(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
        fence: &Fence,
    ) -> Result<bool> {
        check_transition(tenant, id, to)?;
        ensure_fence_for(fence, id)?;
        let dialect = self.dialect();
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // The run row, then the claim row: the order of `claim`. A run that is gone
                // took its claim with it, so the fence check answers for it.
                lock_run(tx, dialect, tenant.as_str(), id.as_str()).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                let body = Value::json(to);
                transition_in(tx, dialect, tenant.as_str(), id.as_str(), from, body)
                    .await
                    .map(Ok)
            })
            .await
            .map_err(backend)?
    }

    pub(super) async fn lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<RunClaim>> {
        let grace = lapse_grace(grace)?;
        let dialect = self.dialect();
        let limit = i64::from(limit);
        // Without a cursor, one before every claim: no stored expiry is `i64::MIN`, so the
        // filter keeps every row and the SQL stays the same.
        let (after_expiry, after_tenant, after_run) = after.map_or((i64::MIN, "", ""), |after| {
            (
                after.expires_at.as_millis(),
                after.tenant_id.as_str(),
                after.run_id.as_str(),
            )
        });
        let [completed, failed, cancelled] = TERMINAL.map(RunStatus::as_str);
        let rows = self
            .connection
            .transaction(async |tx| {
                let now = check!(now(tx, dialect).await?);
                let cutoff = now.as_millis().saturating_sub(grace);
                let rows = match dialect {
                    Dialect::Postgres => db::query!(
                        tx,
                        "SELECT c.tenant_id, c.run_id, c.owner, c.generation, c.expires_at, \
                         c.takeovers, CASE WHEN c.released THEN 1 ELSE 0 END \
                         FROM krusta_run_claims AS c \
                         JOIN krusta_runs AS r ON r.tenant_id = c.tenant_id AND r.id = c.run_id \
                         WHERE NOT c.released AND c.expires_at <= {cutoff} \
                         AND r.body ->> 'status' NOT IN ({completed}, {failed}, {cancelled}) \
                         AND c.expires_at >= {after_expiry} AND (c.expires_at > {after_expiry} \
                              OR (c.tenant_id, c.run_id) > ({after_tenant}, {after_run})) \
                         ORDER BY c.expires_at, c.tenant_id, c.run_id LIMIT {limit}"
                    ),
                    Dialect::MySql => db::query!(
                        tx,
                        "SELECT c.tenant_id, c.run_id, c.owner, c.generation, c.expires_at, \
                         c.takeovers, CASE WHEN c.released THEN 1 ELSE 0 END \
                         FROM krusta_run_claims AS c \
                         JOIN krusta_runs AS r ON r.tenant_id = c.tenant_id AND r.id = c.run_id \
                         WHERE c.released = FALSE AND c.expires_at <= {cutoff} \
                         AND JSON_UNQUOTE(JSON_EXTRACT(r.body, '$.status')) \
                             NOT IN ({completed}, {failed}, {cancelled}) \
                         AND c.expires_at >= {after_expiry} AND (c.expires_at > {after_expiry} \
                              OR (c.tenant_id, c.run_id) > ({after_tenant}, {after_run})) \
                         ORDER BY c.expires_at, c.tenant_id, c.run_id LIMIT {limit}"
                    ),
                    Dialect::Sqlite => db::query!(
                        tx,
                        "SELECT c.tenant_id, c.run_id, c.owner, c.generation, c.expires_at, \
                         c.takeovers, c.released \
                         FROM krusta_run_claims AS c \
                         JOIN krusta_runs AS r ON r.tenant_id = c.tenant_id AND r.id = c.run_id \
                         WHERE c.released = 0 AND c.expires_at <= {cutoff} \
                         AND json_extract(r.body, '$.status') \
                             NOT IN ({completed}, {failed}, {cancelled}) \
                         AND c.expires_at >= {after_expiry} AND (c.expires_at > {after_expiry} \
                              OR (c.tenant_id, c.run_id) > ({after_tenant}, {after_run})) \
                         ORDER BY c.expires_at, c.tenant_id, c.run_id LIMIT {limit}"
                    ),
                }
                .select()
                .await?;
                Ok(Ok(rows))
            })
            .await
            .map_err(backend)??;
        rows.iter()
            .map(|row| {
                let tenant: String = get(row, 0)?;
                let tenant =
                    decode_stored::<TenantId>(tenant, "claim tenant", "the Laravel store")?;
                let run_id: String = get(row, 1)?;
                let run_id = decode_stored::<RunId>(run_id, "claim run id", "the Laravel store")?;
                Ok(claim_from_row(row, 2, tenant, run_id)?.claim)
            })
            .collect()
    }

    pub(super) async fn hold(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        // Two workers taking a new name both find no row and insert: the primary key fails
        // one of them, and its second attempt finds the winner's row.
        match self.hold_once(name, owner, ttl).await {
            Err(error) if db::is_unique_violation(&error) => {
                self.hold_once(name, owner, ttl).await.map_err(backend)?
            }
            result => result.map_err(backend)?,
        }
    }

    /// Takes a free or expired lease, or keeps one `owner` holds; changes nothing while
    /// another owner holds it live.
    async fn hold_once(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> laravel::Result<Result<Option<NamedLease>>> {
        let dialect = self.dialect();
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                lock_sqlite(tx, dialect).await?;
                let lease_name = name.as_str();
                let held = match dialect {
                    Dialect::Postgres | Dialect::MySql => db::query!(
                        tx,
                        "SELECT owner, expires_at FROM krusta_leases WHERE name = {lease_name} \
                         FOR UPDATE"
                    ),
                    Dialect::Sqlite => db::query!(
                        tx,
                        "SELECT owner, expires_at FROM krusta_leases WHERE name = {lease_name}"
                    ),
                }
                .select_one()
                .await?;
                let now = check!(now(tx, dialect).await?);
                let lease = NamedLease::new(name.clone(), owner.clone(), ttl.expires_at(now));
                let (holder, expires_at) = (owner.as_str(), lease.expires_at.as_millis());
                match held {
                    None => {
                        db::query!(
                            tx,
                            "INSERT INTO krusta_leases (name, owner, expires_at) \
                             VALUES ({lease_name}, {holder}, {expires_at})"
                        )
                        .insert()
                        .await?;
                    }
                    Some(row) => {
                        let stored_owner: String = check!(get(&row, 0));
                        let stored_expiry: i64 = check!(get(&row, 1));
                        if stored_owner != holder && now.as_millis() < stored_expiry {
                            return Ok(Ok(None));
                        }
                        db::query!(
                            tx,
                            "UPDATE krusta_leases SET owner = {holder}, \
                             expires_at = {expires_at} WHERE name = {lease_name}"
                        )
                        .update()
                        .await?;
                    }
                }
                Ok(Ok(Some(lease)))
            })
            .await
    }

    pub(super) async fn release_lease_of(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
        let conn = &self.connection;
        let (name, owner) = (name.as_str(), owner.as_str());
        db::query!(
            conn,
            "DELETE FROM krusta_leases WHERE name = {name} AND owner = {owner}"
        )
        .delete()
        .await
        .map_err(backend)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::TERMINAL;
    use krusta_core::run::RunStatus;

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
                TERMINAL.contains(&status),
                status.is_terminal(),
                "{status:?}"
            );
        }
    }
}
