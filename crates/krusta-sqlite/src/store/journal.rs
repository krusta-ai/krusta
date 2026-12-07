//! The run journal (RFC 0012) of [`SqliteStore`](super::SqliteStore), in `krusta_steps`.
//!
//! Each write runs in the store's `BEGIN IMMEDIATE` transaction, which holds the write lock
//! from the fence check to the commit: a takeover cannot commit in between, and two
//! writers of the same `seq` or attempt are serialized, so only the first one wins.
//! `kind`, `state` and `usage` are JSON columns; a write changes only the columns the
//! contract names, so a `kind` written by a newer release is never rewritten.

use krusta_core::claim::Fence;
use krusta_core::id::{RunId, TenantId};
use krusta_core::journal::StepRecord;
use krusta_core::page::{MessageCursor, Page, PageRequest};
use krusta_core::run::Run;
use krusta_core::time::Timestamp;
use krusta_core::{Error, Result};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};

use super::{collect_rows, ensure_current, from_json, get, stored_number, to_json};

/// The `type` of [`StepState::Started`](krusta_core::journal::StepState::Started) in the `state` JSON column.
const STARTED: &str = "started";

/// The columns of a [`StepRecord`] in the order every `SELECT` here reads them.
const COLUMNS: &str = "seq, kind, state, attempt, started_at, finished_at, usage";

/// The columns `begin_step` writes, converted before the transaction starts.
pub(super) struct StartedRow {
    seq: u64,
    kind: String,
    state: String,
    started_at: i64,
}

impl StartedRow {
    /// The columns of `record`, a `started` record at attempt 1 (checked by the caller).
    pub(super) fn new(record: &StepRecord) -> Result<Self> {
        Ok(Self {
            seq: record.seq,
            kind: to_json(&record.kind)?,
            state: to_json(&record.state)?,
            started_at: record.started_at.as_millis(),
        })
    }
}

/// The columns `finish_step` writes, converted before the transaction starts.
pub(super) struct OutcomeRow {
    seq: u64,
    attempt: i64,
    state: String,
    finished_at: Option<i64>,
    usage: Option<String>,
    run_body: String,
}

impl OutcomeRow {
    /// The outcome of `record` and the body of `run`.
    pub(super) fn new(record: &StepRecord, run: &Run) -> Result<Self> {
        Ok(Self {
            seq: record.seq,
            attempt: i64::from(record.attempt),
            state: to_json(&record.state)?,
            finished_at: record.finished_at.map(Timestamp::as_millis),
            usage: record.usage.as_ref().map(to_json).transpose()?,
            run_body: to_json(run)?,
        })
    }
}

/// Inserts the `started` record `row` when its `seq` is the run's next one, while `fence`
/// is current.
pub(super) fn begin(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    fence: &Fence,
    row: &StartedRow,
) -> Result<()> {
    ensure_current(tx, tenant, fence)?;
    let run = fence.run_id();
    let next: i64 = tx
        .prepare_cached(
            "SELECT COALESCE(MAX(seq) + 1, 0) FROM krusta_steps \
             WHERE tenant_id = ?1 AND run_id = ?2",
        )
        .and_then(|mut stmt| stmt.query_row([tenant.as_str(), run.as_str()], |r| r.get(0)))
        .map_err(Error::backend)?;
    // A `seq` above `i64::MAX` is never the next one: the column holds no larger value.
    if i64::try_from(row.seq).ok() != Some(next) {
        return Err(Error::conflict(format!(
            "step seq {} for run `{run}`, expected {next}",
            row.seq
        )));
    }
    tx.prepare_cached(
        "INSERT INTO krusta_steps \
         (tenant_id, run_id, seq, kind, state, attempt, started_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)",
    )
    .and_then(|mut stmt| {
        stmt.execute(params![
            tenant.as_str(),
            run.as_str(),
            next,
            row.kind,
            row.state,
            row.started_at
        ])
    })
    .map_err(Error::backend)?;
    Ok(())
}

/// Moves the `started` record `seq` from `expected_attempt` to the next attempt, started
/// now, while `fence` is current.
pub(super) fn retry(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    fence: &Fence,
    seq: u64,
    expected_attempt: u32,
) -> Result<()> {
    ensure_current(tx, tenant, fence)?;
    let run = fence.run_id();
    let seq = ensure_started_at(tx, tenant, run, seq, i64::from(expected_attempt))?;
    let attempt = expected_attempt.checked_add(1).ok_or_else(|| {
        Error::conflict(format!("step {seq} of run `{run}` has no attempts left"))
    })?;
    tx.prepare_cached(
        "UPDATE krusta_steps SET attempt = ?4, started_at = ?5 \
         WHERE tenant_id = ?1 AND run_id = ?2 AND seq = ?3",
    )
    .and_then(|mut stmt| {
        stmt.execute(params![
            tenant.as_str(),
            run.as_str(),
            seq,
            i64::from(attempt),
            Timestamp::now().as_millis()
        ])
    })
    .map_err(Error::backend)?;
    Ok(())
}

/// Writes the outcome of the `started` record of `row` and replaces the run, while `fence`
/// is current.
pub(super) fn finish(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    fence: &Fence,
    row: &OutcomeRow,
) -> Result<()> {
    ensure_current(tx, tenant, fence)?;
    let run = fence.run_id();
    let seq = ensure_started_at(tx, tenant, run, row.seq, row.attempt)?;
    tx.prepare_cached(
        "UPDATE krusta_steps SET state = ?4, finished_at = ?5, usage = ?6 \
         WHERE tenant_id = ?1 AND run_id = ?2 AND seq = ?3",
    )
    .and_then(|mut stmt| {
        stmt.execute(params![
            tenant.as_str(),
            run.as_str(),
            seq,
            row.state,
            row.finished_at,
            row.usage
        ])
    })
    .map_err(Error::backend)?;
    // The claim references the run, so a current fence means the run exists.
    tx.prepare_cached("UPDATE krusta_runs SET body = ?3 WHERE tenant_id = ?1 AND id = ?2")
        .and_then(|mut stmt| stmt.execute(params![tenant.as_str(), run.as_str(), row.run_body]))
        .map_err(Error::backend)?;
    Ok(())
}

/// The `seq` column of record `seq` when it is `started` at `attempt`: `not_found` when
/// the record is missing (always above `i64::MAX`), `conflict` when it is not `started` or
/// at another attempt. Only the state's `type` is read, so an outcome that is JSON but no
/// longer decodes is still a `conflict`; text that is not JSON is `backend`.
fn ensure_started_at(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
    attempt: i64,
) -> Result<i64> {
    let missing = || Error::not_found("step", format!("{run}/{seq}"));
    let column = i64::try_from(seq).map_err(|_| missing())?;
    let stored = tx
        .prepare_cached(
            "SELECT json_extract(state, '$.type'), attempt FROM krusta_steps \
             WHERE tenant_id = ?1 AND run_id = ?2 AND seq = ?3",
        )
        .and_then(|mut stmt| {
            stmt.query_row(params![tenant.as_str(), run.as_str(), column], |r| {
                Ok((r.get::<_, Option<String>>(0)?, r.get::<_, i64>(1)?))
            })
            .optional()
        })
        .map_err(Error::backend)?;
    let Some((state, stored_attempt)) = stored else {
        return Err(missing());
    };
    if state.as_deref() != Some(STARTED) || stored_attempt != attempt {
        return Err(Error::conflict(format!(
            "step {seq} of run `{run}` is no longer started at attempt {attempt}"
        )));
    }
    Ok(column)
}

/// Reads record `seq` of run `run`.
pub(super) fn get_step(
    conn: &Connection,
    tenant: &TenantId,
    run: &RunId,
    seq: u64,
) -> Result<Option<StepRecord>> {
    // No record has a `seq` above `i64::MAX`, the largest `begin_step` accepts.
    let Ok(seq) = i64::try_from(seq) else {
        return Ok(None);
    };
    let sql = format!(
        "SELECT {COLUMNS} FROM krusta_steps WHERE tenant_id = ?1 AND run_id = ?2 AND seq = ?3"
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(Error::backend)?;
    let mut rows = stmt
        .query(params![tenant.as_str(), run.as_str(), seq])
        .map_err(Error::backend)?;
    rows.next()
        .map_err(Error::backend)?
        .map(|row| read_record(row, tenant, run))
        .transpose()
}

/// The records of run `run` with `seq` above `after` and above the page's cursor, in `seq`
/// order.
pub(super) fn list_steps(
    conn: &Connection,
    tenant: &TenantId,
    run: &RunId,
    after: Option<u64>,
    page: &PageRequest,
) -> Result<Page<StepRecord>> {
    let cursor = page
        .cursor
        .as_deref()
        .map(MessageCursor::try_from)
        .transpose()?;
    // -1 lists from `seq` 0. An `after` above `i64::MAX` lists nothing, like the largest
    // `seq` a record can have.
    let after = after.map_or(-1, |after| i64::try_from(after).unwrap_or(i64::MAX));
    let from = cursor.map_or(after, |MessageCursor(seq)| seq.max(after));
    let sql = format!(
        "SELECT {COLUMNS} FROM krusta_steps WHERE tenant_id = ?1 AND run_id = ?2 AND seq > ?3 \
         ORDER BY seq LIMIT ?4"
    );
    let mut stmt = conn.prepare_cached(&sql).map_err(Error::backend)?;
    let mut rows = stmt
        .query(params![
            tenant.as_str(),
            run.as_str(),
            from,
            page.limit_plus_one()
        ])
        .map_err(Error::backend)?;
    let records = collect_rows(&mut rows, |row| read_record(row, tenant, run))?;
    let (items, next_cursor) = page.split_overfetch(records, |record| {
        // Every stored `seq` fits an `i64`.
        MessageCursor(i64::try_from(record.seq).unwrap_or(i64::MAX)).to_string()
    });
    Ok(Page { items, next_cursor })
}

/// A record read with [`COLUMNS`].
fn read_record(row: &Row<'_>, tenant: &TenantId, run: &RunId) -> Result<StepRecord> {
    let finished_at: Option<i64> = get(row, 5)?;
    let usage: Option<String> = get(row, 6)?;
    let mut record = StepRecord::started(
        tenant.clone(),
        run.clone(),
        stored_number(get(row, 0)?, "step seq")?,
        from_json(&get::<String>(row, 1)?, "step kind")?,
        Timestamp(get(row, 4)?),
    );
    record.state = from_json(&get::<String>(row, 2)?, "step state")?;
    record.attempt = stored_number(get(row, 3)?, "step attempt")?;
    record.finished_at = finished_at.map(Timestamp);
    record.usage = usage
        .map(|usage| from_json(&usage, "step usage"))
        .transpose()?;
    Ok(record)
}
