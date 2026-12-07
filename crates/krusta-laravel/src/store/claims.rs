//! Run claims and named leases (RFC 0012) of [`LaravelStore`](super::LaravelStore).
//!
//! Every claim method that reads before it writes runs in one transaction and locks the
//! rows it reads. `claim_run` and `transition_fenced_run` lock the run row, then the claim
//! row (the order of `krusta-postgres`); `renew_claim` and `put_fenced_checkpoint` lock only
//! the claim row. So a takeover and a fenced write never wait on each other in a cycle.
//! PostgreSQL, MySQL and MariaDB lock with `SELECT ... FOR UPDATE`, or a shared lock where
//! the claim only has to stay current. On MySQL and MariaDB `claim_run` locks the claim row
//! only once a plain read found it: a locking read of a missing row takes a gap lock, and
//! two first claims of runs in the same gap would then deadlock on their inserts. SQLite
//! has no row locks: a first statement that may write takes the database's write lock for
//! the whole transaction, so two writers never both read and then fail to upgrade.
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
use laravel::db::{self, AnyRow, AnyTransaction, Json};

use super::{
    ATTEMPTS, Dialect, LaravelStore, backend, check_transition, checkpoint_numbers,
    checkpoint_written, get, insert_checkpoint,
};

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
/// time spent waiting for them is not lost (except in `hold_lease`, which takes its row lock
/// in the upsert, after the clock: a wait only shortens the lease); the process clock on
/// SQLite.
async fn now(tx: &mut AnyTransaction<'_>, dialect: Dialect) -> laravel::Result<Result<Timestamp>> {
    let sql = match dialect {
        Dialect::Postgres => "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT",
        // UTC and integer arithmetic: independent of the session time zone (a repeated
        // daylight-saving hour) and of the 2038 limit of `UNIX_TIMESTAMP` on MariaDB.
        Dialect::MySql => {
            "SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP(6)) DIV 1000"
        }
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

/// Locks run `id` until `tx` ends and returns its body, `None` when there is no such run. On
/// SQLite the caller took the write lock first ([`lock_sqlite`]).
async fn lock_run(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &str,
    id: &str,
) -> laravel::Result<Option<AnyRow>> {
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

/// How [`lock_claim`] locks the claim row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimLock {
    /// Keeps the claim as it is until the transaction ends: enough for a fenced write.
    Shared,
    /// Lets only this transaction change the claim.
    Exclusive,
}

/// Reads the claim of run `id`, released or not, locked until `tx` ends. On SQLite the
/// caller took the write lock first ([`lock_sqlite`]).
async fn lock_claim(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &TenantId,
    id: &RunId,
    lock: ClaimLock,
) -> laravel::Result<Result<Option<StoredClaim>>> {
    let (tenant_id, run_id) = (tenant.as_str(), id.as_str());
    let query = match (dialect, lock) {
        (Dialect::Postgres, ClaimLock::Shared) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id} FOR SHARE"
        ),
        // `LOCK IN SHARE MODE`: MariaDB has no `FOR SHARE`.
        (Dialect::MySql, ClaimLock::Shared) => db::query!(
            tx,
            "SELECT owner, generation, expires_at, takeovers, \
             CASE WHEN released THEN 1 ELSE 0 END FROM krusta_run_claims \
             WHERE tenant_id = {tenant_id} AND run_id = {run_id} LOCK IN SHARE MODE"
        ),
        (Dialect::Postgres | Dialect::MySql, ClaimLock::Exclusive) => db::query!(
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

/// Whether run `id` has a claim row, read without a lock.
async fn claim_exists(
    tx: &mut AnyTransaction<'_>,
    tenant: &TenantId,
    id: &RunId,
) -> laravel::Result<bool> {
    let (tenant_id, run_id) = (tenant.as_str(), id.as_str());
    let found = db::query!(
        tx,
        "SELECT 1 FROM krusta_run_claims WHERE tenant_id = {tenant_id} AND run_id = {run_id}"
    )
    .select_one()
    .await?;
    Ok(found.is_some())
}

/// Locks the claim of `fence` until `tx` ends; `conflict` when `fence` is not current. On
/// SQLite the caller took the write lock first ([`lock_sqlite`]).
async fn lock_current(
    tx: &mut AnyTransaction<'_>,
    dialect: Dialect,
    tenant: &TenantId,
    fence: &Fence,
) -> laravel::Result<Result<RunClaim>> {
    let stored = check!(lock_claim(tx, dialect, tenant, fence.run_id(), ClaimLock::Shared).await?);
    Ok(match stored {
        Some(stored) if stored.is_current(fence) => Ok(stored.claim),
        _ => Err(stale(fence)),
    })
}

impl LaravelStore {
    /// Claims run `id` for `owner` (see `RunStore::claim_run`).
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
                lock_sqlite(tx, dialect).await?;
                // The run row first: claims of one run are serialized, and a run that turns
                // terminal meanwhile is seen as terminal.
                let Some(run) = lock_run(tx, dialect, tenant.as_str(), id.as_str()).await? else {
                    return Ok(Err(Error::not_found("run", id)));
                };
                let Json(run) = check!(get::<Json<Run>>(&run, 0));
                if run.status().is_terminal() {
                    return Ok(Ok(ClaimOutcome::Finished));
                }
                // On MySQL and MariaDB a plain read first: a locking read of a missing row
                // takes a gap lock, and two first claims of runs in one gap would deadlock on
                // their inserts. The run row's lock keeps another claim from inserting this
                // row meanwhile. (MariaDB 11.6+ may still answer the locking read with error
                // 1020 when a renewal changed the row since the plain read; it is retried.)
                let current = if dialect == Dialect::MySql && !claim_exists(tx, tenant, id).await? {
                    None
                } else {
                    check!(lock_claim(tx, dialect, tenant, id, ClaimLock::Exclusive).await?)
                };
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

    /// Extends the claim of `fence` by `ttl` from now.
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
                lock_sqlite(tx, dialect).await?;
                let stored = check!(
                    lock_claim(tx, dialect, tenant, fence.run_id(), ClaimLock::Exclusive).await?
                );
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

    /// Gives up the claim of `fence`; nothing when it is no longer held.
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

    /// Writes the next checkpoint while `fence` is current.
    pub(super) async fn fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, &checkpoint.run_id)?;
        let numbers = checkpoint_numbers(checkpoint)?;
        let dialect = self.dialect();
        let result = self
            .connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                // A shared lock: a takeover, which locks the claim exclusively, waits for this
                // write to commit, and a takeover that committed first is seen here.
                lock_sqlite(tx, dialect).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                insert_checkpoint(tx, dialect, tenant.as_str(), checkpoint, numbers)
                    .await
                    .map(Ok)
            })
            .await;
        checkpoint_written(result, checkpoint)
    }

    /// Transitions run `id` while `fence` is current.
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
                lock_sqlite(tx, dialect).await?;
                lock_run(tx, dialect, tenant.as_str(), id.as_str()).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                let updated = transition_query!(tx, dialect, tenant, id, from, to)
                    .update()
                    .await?;
                Ok(Ok(updated == 1))
            })
            .await
            .map_err(backend)?
    }

    /// Claims that lapsed at least `grace` ago, after `after`, oldest first.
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

    /// Takes a free or expired lease, or keeps one `owner` holds; changes nothing while
    /// another owner holds it live.
    pub(super) async fn hold(
        &self,
        name: &LeaseName,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<Option<NamedLease>> {
        let dialect = self.dialect();
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                let now = check!(now(tx, dialect).await?);
                let lease = NamedLease::new(name.clone(), owner.clone(), ttl.expires_at(now));
                let (lease_name, holder) = (name.as_str(), owner.as_str());
                let (expires_at, now) = (lease.expires_at.as_millis(), now.as_millis());
                // One upsert, like `krusta-postgres`: two workers taking a new name both
                // insert, and the primary key makes one of them update instead.
                match dialect {
                    Dialect::Postgres | Dialect::Sqlite => db::query!(
                        tx,
                        "INSERT INTO krusta_leases (name, owner, expires_at) \
                         VALUES ({lease_name}, {holder}, {expires_at}) \
                         ON CONFLICT (name) DO UPDATE SET owner = excluded.owner, \
                         expires_at = excluded.expires_at \
                         WHERE krusta_leases.owner = excluded.owner \
                         OR krusta_leases.expires_at <= {now}"
                    ),
                    // Both assignments test the full condition, so the result does not depend
                    // on their evaluation order (MariaDB's `SIMULTANEOUS_ASSIGNMENT` mode
                    // evaluates them on the old row). `VALUES(col)` is deprecated on MySQL
                    // 8.0.20+, but MariaDB has no row alias to use instead.
                    Dialect::MySql => db::query!(
                        tx,
                        "INSERT INTO krusta_leases (name, owner, expires_at) \
                         VALUES ({lease_name}, {holder}, {expires_at}) \
                         ON DUPLICATE KEY UPDATE \
                         owner = IF(owner = VALUES(owner) OR expires_at <= {now}, \
                                    VALUES(owner), owner), \
                         expires_at = IF(owner = VALUES(owner) OR expires_at <= {now}, \
                                         VALUES(expires_at), expires_at)"
                    ),
                }
                .statement()
                .await?;
                // The upsert's row count differs between databases (MySQL counts an update
                // as 2), so the row says who holds the lease now.
                let held = db::query!(
                    tx,
                    "SELECT owner FROM krusta_leases WHERE name = {lease_name}"
                )
                .select_one()
                .await?;
                let Some(row) = held else {
                    return Ok(Err(Error::internal("the lease upsert left no row")));
                };
                let held_by: String = check!(get(&row, 0));
                Ok(Ok((held_by == holder).then_some(lease)))
            })
            .await
            .map_err(backend)?
    }

    /// Frees lease `name` if `owner` holds it.
    pub(super) async fn free_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()> {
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
