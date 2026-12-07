//! The run journal (RFC 0012) of [`PostgresStore`](super::PostgresStore), in
//! `krusta_steps`.
//!
//! Each write runs in one transaction that locks the claim row of its fence (`FOR SHARE`,
//! [`lock_current`]) before it writes, so a takeover waits for it and it never writes
//! under a generation that is no longer current. `begin_step` and `finish_step` lock the
//! run row before the claim row, the order of `claim_run`: the foreign key of a new step
//! locks the run row (`FOR KEY SHARE`) when it is checked, which after the claim row
//! would deadlock with a takeover. `retry_step` changes no key column and never touches
//! the run row, so it takes no run lock; a change that makes it write the run must lock
//! the run row first too. The writes themselves are conditional:
//! `begin_step` inserts only the run's next `seq` (`ON CONFLICT DO NOTHING`), and
//! `retry_step` and `finish_step` update only a `started` record at the expected
//! attempt. Under READ COMMITTED a concurrent writer of the same row waits, then
//! re-evaluates the condition against the committed row, so of two writers racing on one
//! `seq` or attempt exactly one wins. A write changes only the columns the contract names,
//! so a `kind` written by a newer release is never rewritten.

use krusta_core::claim::Fence;
use krusta_core::connector::stored_number;
use krusta_core::id::{RunId, TenantId};
use krusta_core::journal::{
    StepKind, StepRecord, StepState, first_listed_seq, next_attempt, no_attempts_left, step_cursor,
    step_not_found, step_not_started, unexpected_step_seq,
};
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, Usage};
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use tokio_postgres::Row;
use tokio_postgres::types::Json;

use super::{execute_tx, lock_current, query_tx};
use crate::{PgPool, get, query, query_opt};

/// The columns of a [`StepRecord`] in the order every `SELECT` here reads them.
const COLUMNS: &str = "seq, kind, state, attempt, started_at, finished_at, usage";

/// Inserts `record`, `started` at attempt 1 (checked by the caller), when its `seq` is the
/// run's next one, while `fence` is current.
pub(super) async fn begin(
    pool: &PgPool,
    tenant: &TenantId,
    record: &StepRecord,
    fence: &Fence,
) -> Result<()> {
    let mut client = pool.get().await.map_err(crate::pool_error)?;
    let tx = client.transaction().await.map_err(crate::db_error)?;
    let run = fence.run_id();
    // The lock the foreign key of the new step takes anyway, taken before the claim row.
    execute_tx(
        &tx,
        "SELECT 1 FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT \
         FOR KEY SHARE",
        &[&tenant.as_str(), &run.as_str()],
    )
    .await?;
    lock_current(&tx, tenant, fence).await?;
    // A `seq` above `i64::MAX` is never the next one: the column holds no larger value.
    let inserted = match i64::try_from(record.seq) {
        Ok(seq) => {
            execute_tx(
                &tx,
                "INSERT INTO krusta_steps \
                 (tenant_id, run_id, seq, kind, state, attempt, started_at) \
                 SELECT $1::TEXT, $2::TEXT, $3::BIGINT, $4::JSONB, $5::JSONB, 1, $6::BIGINT \
                 WHERE $3::BIGINT = (SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_steps \
                                     WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT) \
                 ON CONFLICT (tenant_id, run_id, seq) DO NOTHING",
                &[
                    &tenant.as_str(),
                    &run.as_str(),
                    &seq,
                    &Json(&record.kind),
                    &Json(&record.state),
                    &record.started_at.as_millis(),
                ],
            )
            .await?
        }
        Err(_) => 0,
    };
    if inserted == 0 {
        let next = query_tx(
            &tx,
            "SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_steps \
             WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT",
            &[&tenant.as_str(), &run.as_str()],
        )
        .await?
        .map(|row| stored_number::<u64>(get(&row, 0)?, "step seq"))
        .transpose()?
        .unwrap_or(0);
        return Err(unexpected_step_seq(run, record.seq, next));
    }
    tx.commit().await.map_err(crate::db_error)
}

/// Moves the `started` record `seq` from `expected_attempt` to the next attempt, started
/// at the database clock, while `fence` is current.
pub(super) async fn retry(
    pool: &PgPool,
    tenant: &TenantId,
    seq: u64,
    expected_attempt: u32,
    fence: &Fence,
) -> Result<()> {
    let mut client = pool.get().await.map_err(crate::pool_error)?;
    let tx = client.transaction().await.map_err(crate::db_error)?;
    lock_current(&tx, tenant, fence).await?;
    let run = fence.run_id();
    let column = seq_column(run, seq)?;
    // A record at the last attempt cannot be retried: `not_found` when it is missing,
    // `conflict` otherwise.
    let Ok(attempt) = next_attempt(run, seq, expected_attempt) else {
        return Err(missed(
            &tx,
            tenant,
            run,
            seq,
            expected_attempt,
            no_attempts_left(run, seq),
        )
        .await);
    };
    let updated = execute_tx(
        &tx,
        "UPDATE krusta_steps SET attempt = $5::BIGINT, \
         started_at = (extract(epoch FROM clock_timestamp()) * 1000)::BIGINT \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND seq = $3::BIGINT \
           AND attempt = $4::BIGINT AND state->>'type' = 'started'",
        &[
            &tenant.as_str(),
            &run.as_str(),
            &column,
            &i64::from(expected_attempt),
            &i64::from(attempt),
        ],
    )
    .await?;
    if updated == 0 {
        return Err(missed(
            &tx,
            tenant,
            run,
            seq,
            expected_attempt,
            step_not_started(run, seq, expected_attempt),
        )
        .await);
    }
    tx.commit().await.map_err(crate::db_error)
}

/// Writes the outcome of the `started` record of `record` and replaces the run with `run`,
/// while `fence` is current.
pub(super) async fn finish(
    pool: &PgPool,
    tenant: &TenantId,
    record: &StepRecord,
    run: &Run,
    fence: &Fence,
) -> Result<()> {
    let mut client = pool.get().await.map_err(crate::pool_error)?;
    let tx = client.transaction().await.map_err(crate::db_error)?;
    let id = fence.run_id();
    // The run row first, then the claim row: the order of `claim_run`, so a takeover and
    // this write never wait on each other in a cycle.
    execute_tx(
        &tx,
        "SELECT 1 FROM krusta_runs WHERE tenant_id = $1::TEXT AND id = $2::TEXT \
         FOR NO KEY UPDATE",
        &[&tenant.as_str(), &id.as_str()],
    )
    .await?;
    lock_current(&tx, tenant, fence).await?;
    let column = seq_column(id, record.seq)?;
    let updated = execute_tx(
        &tx,
        "UPDATE krusta_steps SET state = $5::JSONB, finished_at = $6::BIGINT, \
         usage = $7::JSONB \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND seq = $3::BIGINT \
           AND attempt = $4::BIGINT AND state->>'type' = 'started'",
        &[
            &tenant.as_str(),
            &id.as_str(),
            &column,
            &i64::from(record.attempt),
            &Json(&record.state),
            &record.finished_at.map(Timestamp::as_millis),
            &record.usage.as_ref().map(Json),
        ],
    )
    .await?;
    if updated == 0 {
        return Err(missed(
            &tx,
            tenant,
            id,
            record.seq,
            record.attempt,
            step_not_started(id, record.seq, record.attempt),
        )
        .await);
    }
    // The claim references the run, so a current fence means the run exists.
    execute_tx(
        &tx,
        "UPDATE krusta_runs SET body = $3::JSONB WHERE tenant_id = $1::TEXT AND id = $2::TEXT",
        &[&tenant.as_str(), &id.as_str(), &Json(run)],
    )
    .await?;
    tx.commit().await.map_err(crate::db_error)
}

/// The `seq` column of record `seq`; `not_found` above `i64::MAX`, where no record is.
fn seq_column(run: &RunId, seq: u64) -> Result<i64> {
    i64::try_from(seq).map_err(|_| step_not_found(run, seq))
}

/// Why a write of record `seq` at `attempt` did not happen: `not_found` when it is
/// missing, `if_started` when it is still `started` at `attempt` (no attempts left, for a
/// retry at `u32::MAX`; for an update that changed nothing, a `begin_step` that won a race
/// since), `step_not_started` otherwise.
async fn missed(
    tx: &deadpool_postgres::Transaction<'_>,
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
    attempt: u32,
    if_started: Error,
) -> Error {
    let Ok(column) = i64::try_from(seq) else {
        return step_not_found(run, seq);
    };
    let found = query_tx(
        tx,
        "SELECT state->>'type' = 'started' AND attempt = $4::BIGINT FROM krusta_steps \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND seq = $3::BIGINT",
        &[
            &tenant.as_str(),
            &run.as_str(),
            &column,
            &i64::from(attempt),
        ],
    )
    .await
    .and_then(|row| row.map(|row| get::<Option<bool>>(&row, 0)).transpose());
    match found {
        Ok(Some(Some(true))) => if_started,
        Ok(Some(_)) => step_not_started(run, seq, attempt),
        Ok(None) => step_not_found(run, seq),
        Err(err) => err,
    }
}

/// Reads record `seq` of run `run`.
pub(super) async fn get_step(
    pool: &PgPool,
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
) -> Result<Option<StepRecord>> {
    // No record has a `seq` above `i64::MAX`, the largest `begin_step` accepts.
    let Ok(seq) = i64::try_from(seq) else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT {COLUMNS} FROM krusta_steps \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND seq = $3::BIGINT"
    );
    query_opt(pool, &sql, &[&tenant.as_str(), &run.as_str(), &seq])
        .await?
        .map(|row| read_record(&row, tenant, run))
        .transpose()
}

/// The records of run `run` with `seq` above `after` and above the page's cursor, in `seq`
/// order.
pub(super) async fn list_steps(
    pool: &PgPool,
    tenant: &TenantId,
    run: &RunId,
    after: Option<u64>,
    page: &PageRequest,
) -> Result<Page<StepRecord>> {
    // No record has a `seq` above `i64::MAX`, the largest `begin_step` accepts.
    let Some(from) =
        first_listed_seq(after, page.cursor.as_deref())?.and_then(|from| i64::try_from(from).ok())
    else {
        return Ok(Page {
            items: Vec::new(),
            next_cursor: None,
        });
    };
    let sql = format!(
        "SELECT {COLUMNS} FROM krusta_steps \
         WHERE tenant_id = $1::TEXT AND run_id = $2::TEXT AND seq >= $3::BIGINT \
         ORDER BY seq LIMIT $4::BIGINT"
    );
    let records = query(
        pool,
        &sql,
        &[
            &tenant.as_str(),
            &run.as_str(),
            &from,
            &page.limit_plus_one(),
        ],
    )
    .await?
    .iter()
    .map(|row| read_record(row, tenant, run))
    .collect::<Result<Vec<_>>>()?;
    let (items, next_cursor) = page.split_overfetch(records, step_cursor);
    Ok(Page { items, next_cursor })
}

/// A record read with [`COLUMNS`]. JSON that does not decode is `backend` (from `get`).
fn read_record(row: &Row, tenant: &TenantId, run: &RunId) -> Result<StepRecord> {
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
