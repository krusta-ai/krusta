//! The run journal (RFC 0012) of [`LaravelStore`](super::LaravelStore), in `krusta_steps`.
//!
//! Each write runs in one transaction (retried like the claims) that locks the claim row of
//! its fence with a shared lock ([`lock_current`]) before it writes, so a takeover waits for
//! it and it never writes under a generation that is no longer current. `begin_step` and
//! `finish_step` lock the run row first ([`lock_run`]), the order of `claim_run`: the
//! foreign key of a new step locks the run row when it is checked, which after the claim
//! row would deadlock with a takeover. The run row's lock also serializes the writers of
//! one run's journal, so `begin_step` reads the run's last `seq` with a plain read and
//! inserts the next one with a plain `INSERT` (a locking read would take gap locks on
//! MySQL and MariaDB, and two runs in one gap would deadlock on their inserts).
//! `retry_step` and `finish_step` update only a `started` record at the expected attempt:
//! a concurrent writer of the same row waits for the row lock, then sees the committed
//! row, so of two writers racing on one attempt exactly one wins. SQLite has no row locks:
//! there every write takes the database's write lock first ([`lock_sqlite`]).
//!
//! A write changes only the columns the contract names, so a `kind` written by a newer
//! release is never rewritten. `usage` is a reserved word on MySQL and MariaDB, where it is
//! quoted.

use krusta_core::claim::{Fence, ensure_fence_for};
use krusta_core::connector::stored_number;
use krusta_core::id::{RunId, TenantId};
use krusta_core::journal::{
    StepKind, StepRecord, StepState, check_begin_step, check_finish_step, first_listed_seq,
    next_attempt, no_attempts_left, step_cursor, step_not_found, step_not_started,
    unexpected_step_seq,
};
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, Usage};
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use laravel::db::{self, AnyRow, AnyTransaction, Json, Value};

use super::claims::{lock_current, lock_run, lock_sqlite, now};
use super::{ATTEMPTS, Dialect, LaravelStore, backend, get};

impl LaravelStore {
    /// Inserts `record`, a `started` record at attempt 1, when its `seq` is the run's next
    /// one, while `fence` is current.
    pub(super) async fn begin(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        fence: &Fence,
    ) -> Result<()> {
        check_begin_step(tenant, record, fence)?;
        let dialect = self.dialect();
        let run = fence.run_id();
        let (tenant_id, run_id) = (tenant.as_str(), run.as_str());
        let started_at = record.started_at.as_millis();
        let result = self
            .connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                lock_sqlite(tx, dialect).await?;
                // A run that is gone took its claim with it, so the fence check answers
                // for it.
                lock_run(tx, dialect, tenant_id, run_id).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                // `MAX` of no rows is one `NULL`.
                let last: Option<Option<i64>> = db::query!(
                    tx,
                    "SELECT MAX(seq) FROM krusta_steps \
                     WHERE tenant_id = {tenant_id} AND run_id = {run_id}"
                )
                .scalar()
                .await?;
                let next = match last.flatten() {
                    Some(last) => check!(stored_number::<u64>(last, "step seq")).saturating_add(1),
                    None => 0,
                };
                // A `seq` above `i64::MAX` is never the next one: the column holds no larger
                // value.
                let seq = match i64::try_from(record.seq) {
                    Ok(seq) if record.seq == next => seq,
                    _ => return Ok(Err(unexpected_step_seq(run, record.seq, next))),
                };
                let (kind, state) = (Value::json(&record.kind), Value::json(&record.state));
                db::query!(
                    tx,
                    "INSERT INTO krusta_steps \
                     (tenant_id, run_id, seq, kind, state, attempt, started_at) \
                     VALUES ({tenant_id}, {run_id}, {seq}, {kind}, {state}, 1, {started_at})"
                )
                .insert()
                .await?;
                Ok(Ok(()))
            })
            .await;
        match result {
            Ok(began) => began,
            // A writer that read before the other one committed (inside a caller's own
            // transaction, say) inserts a `seq` that the primary key already holds.
            Err(error) if db::is_unique_violation(&error) => {
                // The other writer took `seq`, so the next one is the one after it.
                let next = record.seq.saturating_add(1);
                Err(unexpected_step_seq(run, record.seq, next).with_source(error))
            }
            Err(error) => Err(backend(error)),
        }
    }

    /// Moves the `started` record `seq` of run `run` from `expected_attempt` to the next
    /// attempt, started at the database clock (the process clock on SQLite), while `fence`
    /// is current.
    pub(super) async fn retry(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
        expected_attempt: u32,
        fence: &Fence,
    ) -> Result<()> {
        ensure_fence_for(fence, run)?;
        let dialect = self.dialect();
        let (tenant_id, run_id) = (tenant.as_str(), run.as_str());
        let expected = i64::from(expected_attempt);
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                lock_sqlite(tx, dialect).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                let Ok(column) = i64::try_from(seq) else {
                    return Ok(Err(step_not_found(run, seq)));
                };
                let Ok(attempt) = next_attempt(run, seq, expected_attempt) else {
                    let error = missed(
                        tx,
                        tenant,
                        run,
                        seq,
                        expected_attempt,
                        no_attempts_left(run, seq),
                    );
                    return Ok(Err(error.await?));
                };
                let attempt = i64::from(attempt);
                let started_at = check!(now(tx, dialect).await?).as_millis();
                let updated = match dialect {
                    Dialect::Postgres => db::query!(
                        tx,
                        "UPDATE krusta_steps SET attempt = {attempt}, started_at = {started_at} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {expected} AND state ->> 'type' = 'started'"
                    ),
                    Dialect::MySql => db::query!(
                        tx,
                        "UPDATE krusta_steps SET attempt = {attempt}, started_at = {started_at} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {expected} \
                           AND JSON_UNQUOTE(JSON_EXTRACT(state, '$.type')) = 'started'"
                    ),
                    Dialect::Sqlite => db::query!(
                        tx,
                        "UPDATE krusta_steps SET attempt = {attempt}, started_at = {started_at} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {expected} AND json_extract(state, '$.type') = 'started'"
                    ),
                }
                .update()
                .await?;
                if updated == 0 {
                    let error = missed(
                        tx,
                        tenant,
                        run,
                        seq,
                        expected_attempt,
                        step_not_started(run, seq, expected_attempt),
                    );
                    return Ok(Err(error.await?));
                }
                Ok(Ok(()))
            })
            .await
            .map_err(backend)?
    }

    /// Writes the outcome of the `started` record of `record` and replaces the run with
    /// `run`, while `fence` is current.
    pub(super) async fn finish(
        &self,
        tenant: &TenantId,
        record: &StepRecord,
        run: &Run,
        fence: &Fence,
    ) -> Result<()> {
        check_finish_step(tenant, record, run, fence)?;
        let dialect = self.dialect();
        let id = fence.run_id();
        let (tenant_id, run_id) = (tenant.as_str(), id.as_str());
        let attempt = i64::from(record.attempt);
        let finished_at = record.finished_at.map(Timestamp::as_millis);
        self.connection
            .transaction_with_attempts(ATTEMPTS, async |tx| {
                lock_sqlite(tx, dialect).await?;
                lock_run(tx, dialect, tenant_id, run_id).await?;
                check!(lock_current(tx, dialect, tenant, fence).await?);
                let Ok(column) = i64::try_from(record.seq) else {
                    return Ok(Err(step_not_found(id, record.seq)));
                };
                let state = Value::json(&record.state);
                // SQL NULL, not JSON `null`, for a record without usage.
                let usage = record.usage.as_ref().map_or(Value::Json(None), Value::json);
                let updated = match dialect {
                    Dialect::Postgres => db::query!(
                        tx,
                        "UPDATE krusta_steps \
                         SET state = {state}, finished_at = {finished_at}, usage = {usage} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {attempt} AND state ->> 'type' = 'started'"
                    ),
                    Dialect::MySql => db::query!(
                        tx,
                        "UPDATE krusta_steps \
                         SET state = {state}, finished_at = {finished_at}, `usage` = {usage} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {attempt} \
                           AND JSON_UNQUOTE(JSON_EXTRACT(state, '$.type')) = 'started'"
                    ),
                    Dialect::Sqlite => db::query!(
                        tx,
                        "UPDATE krusta_steps \
                         SET state = {state}, finished_at = {finished_at}, usage = {usage} \
                         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column} \
                           AND attempt = {attempt} AND json_extract(state, '$.type') = 'started'"
                    ),
                }
                .update()
                .await?;
                if updated == 0 {
                    let error = missed(
                        tx,
                        tenant,
                        id,
                        record.seq,
                        record.attempt,
                        step_not_started(id, record.seq, record.attempt),
                    );
                    return Ok(Err(error.await?));
                }
                // The claim references the run, so a current fence means the run exists.
                let body = Value::json(run);
                db::query!(
                    tx,
                    "UPDATE krusta_runs SET body = {body} \
                     WHERE tenant_id = {tenant_id} AND id = {run_id}"
                )
                .update()
                .await?;
                Ok(Ok(()))
            })
            .await
            .map_err(backend)?
    }

    /// Reads record `seq` of run `run`.
    pub(super) async fn step(
        &self,
        tenant: &TenantId,
        run: &RunId,
        seq: u64,
    ) -> Result<Option<StepRecord>> {
        // No record has a `seq` above `i64::MAX`, the largest `begin_step` accepts.
        let Ok(seq) = i64::try_from(seq) else {
            return Ok(None);
        };
        let conn = &self.connection;
        let (tenant_id, run_id) = (tenant.as_str(), run.as_str());
        match self.dialect() {
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "SELECT seq, kind, state, attempt, started_at, finished_at, usage \
                 FROM krusta_steps \
                 WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {seq}"
            ),
            Dialect::MySql => db::query!(
                conn,
                "SELECT seq, kind, state, attempt, started_at, finished_at, `usage` \
                 FROM krusta_steps \
                 WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {seq}"
            ),
        }
        .use_write_connection()
        .select_one()
        .await
        .map_err(backend)?
        .map(|row| read_record(&row, tenant, run))
        .transpose()
    }

    /// The records of run `run` with `seq` above `after` and above the page's cursor, in
    /// `seq` order.
    pub(super) async fn steps(
        &self,
        tenant: &TenantId,
        run: &RunId,
        after: Option<u64>,
        page: &PageRequest,
    ) -> Result<Page<StepRecord>> {
        // No record has a `seq` above `i64::MAX`, the largest `begin_step` accepts.
        let Some(from) = first_listed_seq(after, page.cursor.as_deref())?
            .and_then(|from| i64::try_from(from).ok())
        else {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        };
        let conn = &self.connection;
        let (tenant_id, run_id) = (tenant.as_str(), run.as_str());
        let limit = page.limit_plus_one();
        let rows = match self.dialect() {
            Dialect::Postgres | Dialect::Sqlite => db::query!(
                conn,
                "SELECT seq, kind, state, attempt, started_at, finished_at, usage \
                 FROM krusta_steps \
                 WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq >= {from} \
                 ORDER BY seq LIMIT {limit}"
            ),
            Dialect::MySql => db::query!(
                conn,
                "SELECT seq, kind, state, attempt, started_at, finished_at, `usage` \
                 FROM krusta_steps \
                 WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq >= {from} \
                 ORDER BY seq LIMIT {limit}"
            ),
        }
        .use_write_connection()
        .select()
        .await
        .map_err(backend)?;
        let records = rows
            .iter()
            .map(|row| read_record(row, tenant, run))
            .collect::<Result<Vec<_>>>()?;
        let (items, next_cursor) = page.split_overfetch(records, step_cursor);
        Ok(Page { items, next_cursor })
    }
}

/// Why a write of record `seq` at `attempt` did not happen: `not_found` when it is
/// missing, `if_started` when it is still `started` at `attempt` (no attempts left, for a
/// retry at `u32::MAX`; for an update that changed nothing, a `begin_step` that won a race
/// since), `step_not_started` otherwise.
async fn missed(
    tx: &mut AnyTransaction<'_>,
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
    attempt: u32,
    if_started: Error,
) -> laravel::Result<Error> {
    let Ok(column) = i64::try_from(seq) else {
        return Ok(step_not_found(run, seq));
    };
    let (tenant_id, run_id) = (tenant.as_str(), run.as_str());
    let found = db::query!(
        tx,
        "SELECT state, attempt FROM krusta_steps \
         WHERE tenant_id = {tenant_id} AND run_id = {run_id} AND seq = {column}"
    )
    .select_one()
    .await?;
    let Some(row) = found else {
        return Ok(step_not_found(run, seq));
    };
    // Only the state's `type` is read, so an outcome that no longer decodes still answers.
    let Json(state): Json<serde_json::Value> = row.try_get(0)?;
    let stored: i64 = row.try_get(1)?;
    let started = state.get("type").and_then(serde_json::Value::as_str) == Some("started");
    Ok(if started && stored == i64::from(attempt) {
        if_started
    } else {
        step_not_started(run, seq, attempt)
    })
}

/// A record read as `seq, kind, state, attempt, started_at, finished_at, usage`. JSON that
/// does not decode is `backend` (from `get`).
fn read_record(row: &AnyRow, tenant: &TenantId, run: &RunId) -> Result<StepRecord> {
    let Json(kind): Json<StepKind> = get(row, 1)?;
    let Json(state): Json<StepState> = get(row, 2)?;
    let finished_at: Option<i64> = get(row, 5)?;
    let usage: Option<Json<Usage>> = get(row, 6)?;
    let mut record = StepRecord::started(
        tenant.clone(),
        run.clone(),
        stored_number(get(row, 0)?, "step seq")?,
        kind,
        Timestamp(get(row, 4)?),
    );
    record.state = state;
    record.attempt = stored_number(get(row, 3)?, "step attempt")?;
    record.finished_at = finished_at.map(Timestamp);
    record.usage = usage.map(|Json(usage)| usage);
    Ok(record)
}
