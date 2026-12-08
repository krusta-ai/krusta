//! Annotation queues of [`ScoreStore`](krusta_core::connector::ScoreStore) for
//! [`SqliteStore`](crate::SqliteStore) (RFC 0017): queues in `krusta_annotation_queues`,
//! entries in `krusta_queue_entries`, each row with the whole record as JSON and copies of
//! the fields that keys, order and filters read.
//!
//! The functions here run inside [`SqliteStore::call`](crate::SqliteStore) or
//! [`SqliteStore::write`](crate::SqliteStore), on the blocking thread pool. Every write
//! is one `BEGIN IMMEDIATE` transaction, so `submit_review` deletes the reviewer's earlier
//! records, writes the new ones and marks the entry in one step.

use krusta_core::feedback::{AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreRecord};
use krusta_core::id::{AnnotationQueueId, TenantId};
use krusta_core::page::{EntryCursor, QueueCursor};
use krusta_core::principal::PrincipalKey;
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Transaction, params, params_from_iter};

use crate::score::upsert;
use crate::store::{collect_rows, from_json, get, to_json};

/// `not_found` unless `queue` exists in `tenant`.
fn ensure_queue(conn: &Connection, tenant: &TenantId, queue: &AnnotationQueueId) -> Result<()> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM krusta_annotation_queues WHERE tenant_id = ?1 AND id = ?2",
            params![tenant.as_str(), queue.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(Error::backend)?;
    found
        .map(|_| ())
        .ok_or_else(|| Error::not_found("annotation queue", queue))
}

/// The entry of `trace` in `queue`, `None` when the trace is not in it. The queue must
/// exist.
fn entry(
    conn: &Connection,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
) -> Result<Option<QueueEntry>> {
    let record: Option<String> = conn
        .query_row(
            "SELECT record FROM krusta_queue_entries \
             WHERE tenant_id = ?1 AND queue_id = ?2 AND trace_id = ?3",
            params![tenant.as_str(), queue.as_str(), trace.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(Error::backend)?;
    record
        .map(|text| from_json(&text, "queue entry"))
        .transpose()
}

/// Writes `entry` back over its row.
fn update_entry(tx: &Transaction<'_>, tenant: &TenantId, entry: &QueueEntry) -> Result<()> {
    let status = entry
        .status
        .as_str()
        .ok_or_else(|| Error::internal("an entry of an unknown status cannot be written"))?;
    tx.execute(
        "UPDATE krusta_queue_entries SET status = ?4, record = ?5 \
         WHERE tenant_id = ?1 AND queue_id = ?2 AND trace_id = ?3",
        params![
            tenant.as_str(),
            entry.queue_id.as_str(),
            entry.trace_id.as_str(),
            status,
            to_json(entry)?,
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// `put_queue`, inside a write. The caller checked the queue.
pub(crate) fn put_queue(tx: &Transaction<'_>, queue: &AnnotationQueue) -> Result<()> {
    tx.execute(
        "INSERT OR REPLACE INTO krusta_annotation_queues (tenant_id, id, created_at, record) \
         VALUES (?1, ?2, ?3, ?4)",
        params![
            queue.tenant_id.as_str(),
            queue.id.as_str(),
            queue.created_at.as_millis(),
            to_json(queue)?,
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// `get_queue`.
pub(crate) fn get_queue(
    conn: &Connection,
    tenant: &TenantId,
    id: &AnnotationQueueId,
) -> Result<Option<AnnotationQueue>> {
    let record: Option<String> = conn
        .query_row(
            "SELECT record FROM krusta_annotation_queues WHERE tenant_id = ?1 AND id = ?2",
            params![tenant.as_str(), id.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(Error::backend)?;
    record
        .map(|text| from_json(&text, "annotation queue"))
        .transpose()
}

/// `list_queues`: at most `limit` queues (the caller asks one more to see whether a next
/// page exists), newest first, after `cursor`.
pub(crate) fn list_queues(
    conn: &Connection,
    tenant: &TenantId,
    cursor: Option<&QueueCursor>,
    limit: i64,
) -> Result<Vec<AnnotationQueue>> {
    let mut sql = String::from("SELECT record FROM krusta_annotation_queues WHERE tenant_id = ?");
    let mut values = vec![SqlValue::from(tenant.as_str().to_owned())];
    if let Some(cursor) = cursor {
        // `created_at <= ?` first, so SQLite reads an index range.
        sql.push_str(" AND created_at <= ? AND (created_at < ? OR id > ?)");
        values.push(SqlValue::from(cursor.created_at.as_millis()));
        values.push(SqlValue::from(cursor.created_at.as_millis()));
        values.push(SqlValue::from(cursor.id.as_str().to_owned()));
    }
    sql.push_str(" ORDER BY created_at DESC, id LIMIT ?");
    values.push(SqlValue::from(limit));
    let mut stmt = conn.prepare(&sql).map_err(Error::backend)?;
    let mut rows = stmt
        .query(params_from_iter(values))
        .map_err(Error::backend)?;
    collect_rows(&mut rows, |row| {
        from_json(&get::<String>(row, 0)?, "annotation queue")
    })
}

/// `delete_queue`, inside a write: the queue and its entries, not its scores.
pub(crate) fn delete_queue(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &AnnotationQueueId,
) -> Result<()> {
    tx.execute(
        "DELETE FROM krusta_queue_entries WHERE tenant_id = ?1 AND queue_id = ?2",
        params![tenant.as_str(), id.as_str()],
    )
    .map_err(Error::backend)?;
    tx.execute(
        "DELETE FROM krusta_annotation_queues WHERE tenant_id = ?1 AND id = ?2",
        params![tenant.as_str(), id.as_str()],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// `add_to_queue`, inside a write. The caller checked the batch. Every entry gets `now`;
/// a trace already in the queue is left as it is.
pub(crate) fn add_to_queue(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    traces: &[EntryTarget],
    now: Timestamp,
) -> Result<()> {
    ensure_queue(tx, tenant, queue)?;
    let mut stmt = tx
        .prepare_cached(
            "INSERT OR IGNORE INTO krusta_queue_entries \
             (tenant_id, queue_id, trace_id, added_at, status, record) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .map_err(Error::backend)?;
    for target in traces {
        let entry = QueueEntry::new(
            queue.clone(),
            target.trace_id.clone(),
            target.span_id.clone(),
            now,
        );
        let status = entry
            .status
            .as_str()
            .ok_or_else(|| Error::internal("a new entry has no known status"))?;
        stmt.execute(params![
            tenant.as_str(),
            queue.as_str(),
            target.trace_id.as_str(),
            now.as_millis(),
            status,
            to_json(&entry)?,
        ])
        .map_err(Error::backend)?;
    }
    Ok(())
}

/// `assign`, inside a write. Only `assigned_to` in the stored record changes, so an entry
/// whose status a newer version wrote keeps that status.
pub(crate) fn assign(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    to: Option<&PrincipalKey>,
) -> Result<()> {
    ensure_queue(tx, tenant, queue)?;
    let changed = match to {
        Some(to) => tx.execute(
            "UPDATE krusta_queue_entries SET record = json_set(record, '$.assigned_to', ?4) \
             WHERE tenant_id = ?1 AND queue_id = ?2 AND trace_id = ?3",
            params![tenant.as_str(), queue.as_str(), trace.as_str(), to.as_str()],
        ),
        None => tx.execute(
            "UPDATE krusta_queue_entries SET record = json_remove(record, '$.assigned_to') \
             WHERE tenant_id = ?1 AND queue_id = ?2 AND trace_id = ?3",
            params![tenant.as_str(), queue.as_str(), trace.as_str()],
        ),
    }
    .map_err(Error::backend)?;
    if changed == 0 {
        return Err(Error::not_found("queue entry", trace));
    }
    Ok(())
}

/// `get_queue_entry`: the entry of `trace` in `queue`, `None` when the trace is not in
/// it. `not_found` for an absent queue.
pub(crate) fn get_entry(
    conn: &Connection,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
) -> Result<Option<QueueEntry>> {
    ensure_queue(conn, tenant, queue)?;
    entry(conn, tenant, queue, trace)
}

/// `list_queue_entries`: at most `limit` entries of `queue` in `status` (every status
/// when `None`), oldest first, after `cursor`. `not_found` for an absent queue.
pub(crate) fn list_entries(
    conn: &Connection,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    status: Option<&'static str>,
    cursor: Option<&EntryCursor>,
    limit: i64,
) -> Result<Vec<QueueEntry>> {
    ensure_queue(conn, tenant, queue)?;
    let mut sql = String::from(
        "SELECT record FROM krusta_queue_entries WHERE tenant_id = ? AND queue_id = ?",
    );
    let mut values = vec![
        SqlValue::from(tenant.as_str().to_owned()),
        SqlValue::from(queue.as_str().to_owned()),
    ];
    if let Some(status) = status {
        sql.push_str(" AND status = ?");
        values.push(SqlValue::from(status.to_owned()));
    }
    if let Some(cursor) = cursor {
        // `added_at >= ?` first, so SQLite reads an index range.
        sql.push_str(" AND added_at >= ? AND (added_at > ? OR trace_id > ?)");
        values.push(SqlValue::from(cursor.added_at.as_millis()));
        values.push(SqlValue::from(cursor.added_at.as_millis()));
        values.push(SqlValue::from(cursor.trace_id.as_str().to_owned()));
    }
    sql.push_str(" ORDER BY added_at, trace_id LIMIT ?");
    values.push(SqlValue::from(limit));
    let mut stmt = conn.prepare(&sql).map_err(Error::backend)?;
    let mut rows = stmt
        .query(params_from_iter(values))
        .map_err(Error::backend)?;
    collect_rows(&mut rows, |row| {
        from_json(&get::<String>(row, 0)?, "queue entry")
    })
}

/// `submit_review`, inside a write, with `reviewed_at` from the clock. The caller checked
/// the batch ([`check_review_batch`](krusta_core::feedback::check_review_batch)).
pub(crate) fn submit_review(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    reviewer: Option<&PrincipalKey>,
    scores: &[ScoreRecord],
) -> Result<()> {
    ensure_queue(tx, tenant, queue)?;
    let mut found =
        entry(tx, tenant, queue, trace)?.ok_or_else(|| Error::not_found("queue entry", trace))?;
    if found.status == ReviewStatus::Unknown {
        return Err(Error::unsupported(
            "an entry in a status this version does not know cannot be reviewed",
        ));
    }
    // `IS` matches a null author too: a review without a reviewer replaces the earlier
    // one without a reviewer.
    tx.execute(
        "DELETE FROM krusta_scores WHERE tenant_id = ?1 AND source = 'annotation' \
         AND queue_id = ?2 AND trace_id = ?3 AND author IS ?4",
        params![
            tenant.as_str(),
            queue.as_str(),
            trace.as_str(),
            reviewer.map(PrincipalKey::as_str),
        ],
    )
    .map_err(Error::backend)?;
    scores.iter().try_for_each(|score| upsert(tx, score))?;
    found.status = ReviewStatus::Reviewed;
    found.reviewed_by = reviewer.cloned();
    found.reviewed_at = Some(Timestamp::now());
    update_entry(tx, tenant, &found)
}
