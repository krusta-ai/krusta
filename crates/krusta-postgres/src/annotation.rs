//! Annotation queues of [`ScoreStore`](krusta_core::connector::ScoreStore) for
//! [`PostgresStore`] (RFC 0017): queues in `krusta_annotation_queues`, entries in
//! `krusta_queue_entries`, each row with the whole record as `json` and copies of the
//! fields that keys, order and filters read.
//!
//! Writes that need the queue to exist lock its row `FOR KEY SHARE` first (which blocks
//! deleting it, not editing it), and `delete_queue` deletes that row before the entries,
//! so an entry is never added to (or left behind by) a queue being deleted.
//! `submit_review` then locks the entry row `FOR UPDATE` and, in the same transaction,
//! deletes the reviewer's earlier records, writes the new ones and marks the entry, so two
//! reviews of one entry run one after the other. Every lock is taken queue first, then entry, so these writes cannot deadlock.

use krusta_core::feedback::{AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreRecord};
use krusta_core::id::{AnnotationQueueId, TenantId};
use krusta_core::page::{EntryCursor, QueueCursor};
use krusta_core::principal::PrincipalKey;
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use tokio_postgres::GenericClient;
use tokio_postgres::types::{Json, ToSql};

use crate::score::upsert;
use crate::{PostgresStore, db_error, get, pool_error};

/// Locks the row of `queue` against deletion until the transaction ends, or answers
/// `not_found`.
async fn lock_queue<C: GenericClient + Sync>(
    tx: &C,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
) -> Result<()> {
    tx.query_opt(
        "SELECT 1 FROM krusta_annotation_queues WHERE tenant_id = $1 AND id = $2 FOR KEY SHARE",
        &[&tenant.as_str(), &queue.as_str()],
    )
    .await
    .map_err(db_error)?
    .map(|_| ())
    .ok_or_else(|| Error::not_found("annotation queue", queue))
}

/// The wire name of a known `status`, as the `status` column stores it.
fn status_name(status: ReviewStatus) -> Result<&'static str> {
    status
        .as_str()
        .ok_or_else(|| Error::internal("an entry of an unknown status cannot be written"))
}

/// `put_queue`. The caller checked the queue.
pub(crate) async fn put_queue(store: &PostgresStore, queue: &AnnotationQueue) -> Result<()> {
    let client = store.pool().get().await.map_err(pool_error)?;
    client
        .execute(
            "INSERT INTO krusta_annotation_queues (tenant_id, id, created_at, record) \
             VALUES ($1, $2, $3, $4) ON CONFLICT (tenant_id, id) DO UPDATE \
             SET created_at = EXCLUDED.created_at, record = EXCLUDED.record",
            &[
                &queue.tenant_id.as_str(),
                &queue.id.as_str(),
                &queue.created_at.as_millis(),
                &Json(queue),
            ],
        )
        .await
        .map_err(db_error)?;
    Ok(())
}

/// `get_queue`.
pub(crate) async fn get_queue(
    store: &PostgresStore,
    tenant: &TenantId,
    id: &AnnotationQueueId,
) -> Result<Option<AnnotationQueue>> {
    let client = store.pool().get().await.map_err(pool_error)?;
    let row = client
        .query_opt(
            "SELECT record FROM krusta_annotation_queues WHERE tenant_id = $1 AND id = $2",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await
        .map_err(db_error)?;
    row.map(|row| get::<Json<AnnotationQueue>>(&row, 0).map(|Json(queue)| queue))
        .transpose()
}

/// `list_queues`: at most `limit` queues (the caller asks one more to see whether a next
/// page exists), newest first, after `cursor`.
pub(crate) async fn list_queues(
    store: &PostgresStore,
    tenant: &TenantId,
    cursor: Option<&QueueCursor>,
    limit: i64,
) -> Result<Vec<AnnotationQueue>> {
    let tenant = tenant.as_str();
    let client = store.pool().get().await.map_err(pool_error)?;
    let rows = match cursor {
        // `created_at <= $2` first, so the index is read as a range.
        Some(cursor) => {
            client
                .query(
                    "SELECT record FROM krusta_annotation_queues WHERE tenant_id = $1 \
                     AND created_at <= $2 AND (created_at < $2 OR id > $3) \
                     ORDER BY created_at DESC, id LIMIT $4",
                    &[
                        &tenant,
                        &cursor.created_at.as_millis(),
                        &cursor.id.as_str(),
                        &limit,
                    ],
                )
                .await
        }
        None => {
            client
                .query(
                    "SELECT record FROM krusta_annotation_queues WHERE tenant_id = $1 \
                     ORDER BY created_at DESC, id LIMIT $2",
                    &[&tenant, &limit],
                )
                .await
        }
    }
    .map_err(db_error)?;
    rows.iter()
        .map(|row| get::<Json<AnnotationQueue>>(row, 0).map(|Json(queue)| queue))
        .collect()
}

/// `delete_queue`: the queue and its entries, not its scores.
pub(crate) async fn delete_queue(
    store: &PostgresStore,
    tenant: &TenantId,
    id: &AnnotationQueueId,
) -> Result<()> {
    let mut client = store.pool().get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    // The queue row first: it waits for writes that locked it and fails theirs after.
    tx.execute(
        "DELETE FROM krusta_annotation_queues WHERE tenant_id = $1 AND id = $2",
        &[&tenant.as_str(), &id.as_str()],
    )
    .await
    .map_err(db_error)?;
    tx.execute(
        "DELETE FROM krusta_queue_entries WHERE tenant_id = $1 AND queue_id = $2",
        &[&tenant.as_str(), &id.as_str()],
    )
    .await
    .map_err(db_error)?;
    tx.commit().await.map_err(db_error)
}

/// `add_to_queue`. The caller checked the batch. Every entry gets `now`; a trace already
/// in the queue is left as it is.
pub(crate) async fn add_to_queue(
    store: &PostgresStore,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    traces: &[EntryTarget],
    now: Timestamp,
) -> Result<()> {
    let mut sorted: Vec<&EntryTarget> = traces.iter().collect();
    // In trace order, so concurrent adds lock their rows in the same order.
    sorted.sort_unstable_by(|a, b| a.trace_id.as_str().cmp(b.trace_id.as_str()));
    let entries: Vec<QueueEntry> = sorted
        .into_iter()
        .map(|target| {
            QueueEntry::new(
                queue.clone(),
                target.trace_id.clone(),
                target.span_id.clone(),
                now,
            )
        })
        .collect();
    let trace_ids: Vec<&str> = entries.iter().map(|e| e.trace_id.as_str()).collect();
    let statuses = entries
        .iter()
        .map(|e| status_name(e.status))
        .collect::<Result<Vec<_>>>()?;
    let records: Vec<Json<&QueueEntry>> = entries.iter().map(Json).collect();
    let mut client = store.pool().get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    lock_queue(&*tx, tenant, queue).await?;
    tx.execute(
        "INSERT INTO krusta_queue_entries \
         (tenant_id, queue_id, trace_id, added_at, status, record) \
         SELECT $1::text, $2::text, t, $3::int8, s, r \
         FROM UNNEST($4::text[], $5::text[], $6::json[]) AS n (t, s, r) \
         ON CONFLICT (tenant_id, queue_id, trace_id) DO NOTHING",
        &[
            &tenant.as_str(),
            &queue.as_str(),
            &now.as_millis(),
            &trace_ids,
            &statuses,
            &records,
        ],
    )
    .await
    .map_err(db_error)?;
    tx.commit().await.map_err(db_error)
}

/// `assign`. Only `assigned_to` in the stored record changes, so an entry whose status a
/// newer version wrote keeps that status.
pub(crate) async fn assign(
    store: &PostgresStore,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    to: Option<&PrincipalKey>,
) -> Result<()> {
    let mut client = store.pool().get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    lock_queue(&*tx, tenant, queue).await?;
    // `json` has no editing functions: the record goes through `jsonb` and back.
    let changed = tx
        .execute(
            "UPDATE krusta_queue_entries SET record = (CASE WHEN $4::text IS NULL \
             THEN record::jsonb - 'assigned_to' \
             ELSE jsonb_set(record::jsonb, '{assigned_to}', to_jsonb($4::text)) END)::json \
             WHERE tenant_id = $1 AND queue_id = $2 AND trace_id = $3",
            &[
                &tenant.as_str(),
                &queue.as_str(),
                &trace.as_str(),
                &to.map(PrincipalKey::as_str),
            ],
        )
        .await
        .map_err(db_error)?;
    if changed == 0 {
        return Err(Error::not_found("queue entry", trace));
    }
    tx.commit().await.map_err(db_error)
}

/// `list_queue_entries`: at most `limit` entries of `queue` in `status` (every status
/// when `None`), oldest first, after `cursor`. `not_found` for an absent queue.
pub(crate) async fn list_entries(
    store: &PostgresStore,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    status: Option<&'static str>,
    cursor: Option<&EntryCursor>,
    limit: i64,
) -> Result<Vec<QueueEntry>> {
    let mut values: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
    // Binds `value` and returns its placeholder.
    let mut bind = |value: Box<dyn ToSql + Sync + Send>| {
        values.push(value);
        format!("${}", values.len())
    };
    let mut conditions = vec![
        format!("tenant_id = {}", bind(Box::new(tenant.as_str().to_owned()))),
        format!("queue_id = {}", bind(Box::new(queue.as_str().to_owned()))),
    ];
    if let Some(status) = status {
        conditions.push(format!("status = {}", bind(Box::new(status))));
    }
    if let Some(cursor) = cursor {
        // `added_at >= c` first, so the index is read as a range.
        let at = bind(Box::new(cursor.added_at.as_millis()));
        let trace = bind(Box::new(cursor.trace_id.as_str().to_owned()));
        conditions.push(format!("added_at >= {at}"));
        conditions.push(format!("(added_at > {at} OR trace_id > {trace})"));
    }
    let limit = bind(Box::new(limit));
    let sql = format!(
        "SELECT record FROM krusta_queue_entries WHERE {} \
         ORDER BY added_at, trace_id LIMIT {limit}",
        conditions.join(" AND ")
    );
    let params: Vec<&(dyn ToSql + Sync)> = values
        .iter()
        .map(|value| &**value as &(dyn ToSql + Sync))
        .collect();
    let mut client = store.pool().get().await.map_err(pool_error)?;
    // One snapshot for the queue check and the page.
    let tx = client
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await
        .map_err(db_error)?;
    let found = tx
        .query_opt(
            "SELECT 1 FROM krusta_annotation_queues WHERE tenant_id = $1 AND id = $2",
            &[&tenant.as_str(), &queue.as_str()],
        )
        .await
        .map_err(db_error)?;
    if found.is_none() {
        return Err(Error::not_found("annotation queue", queue));
    }
    let rows = tx.query(&sql, &params).await.map_err(db_error)?;
    // Nothing was written: dropping `tx` rolls the read-only transaction back.
    rows.iter()
        .map(|row| get::<Json<QueueEntry>>(row, 0).map(|Json(entry)| entry))
        .collect()
}

/// `get_queue_entry`: the entry of `trace` in `queue`, `None` when the trace is not in
/// it. `not_found` for an absent queue.
pub(crate) async fn get_entry(
    store: &PostgresStore,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
) -> Result<Option<QueueEntry>> {
    let client = store.pool().get().await.map_err(pool_error)?;
    // One statement, so one snapshot: the queue check and the entry agree.
    let row = client
        .query_opt(
            "SELECT e.record FROM krusta_annotation_queues q \
             LEFT JOIN krusta_queue_entries e ON e.tenant_id = q.tenant_id \
             AND e.queue_id = q.id AND e.trace_id = $3 \
             WHERE q.tenant_id = $1 AND q.id = $2",
            &[&tenant.as_str(), &queue.as_str(), &trace.as_str()],
        )
        .await
        .map_err(db_error)?
        .ok_or_else(|| Error::not_found("annotation queue", queue))?;
    let record: Option<Json<QueueEntry>> = get(&row, 0)?;
    Ok(record.map(|Json(entry)| entry))
}

/// `submit_review`, with `reviewed_at` from the clock. The caller checked the batch
/// ([`check_review_batch`](krusta_core::feedback::check_review_batch)).
pub(crate) async fn submit_review(
    store: &PostgresStore,
    tenant: &TenantId,
    queue: &AnnotationQueueId,
    trace: &TraceId,
    reviewer: Option<&PrincipalKey>,
    scores: &[ScoreRecord],
) -> Result<()> {
    let mut client = store.pool().get().await.map_err(pool_error)?;
    let tx = client.transaction().await.map_err(db_error)?;
    lock_queue(&*tx, tenant, queue).await?;
    let row = tx
        .query_opt(
            "SELECT record FROM krusta_queue_entries \
             WHERE tenant_id = $1 AND queue_id = $2 AND trace_id = $3 FOR UPDATE",
            &[&tenant.as_str(), &queue.as_str(), &trace.as_str()],
        )
        .await
        .map_err(db_error)?
        .ok_or_else(|| Error::not_found("queue entry", trace))?;
    let Json(mut entry): Json<QueueEntry> = get(&row, 0)?;
    if entry.status == ReviewStatus::Unknown {
        return Err(Error::unsupported(
            "an entry in a status this version does not know cannot be reviewed",
        ));
    }
    let author = reviewer.map(PrincipalKey::as_str);
    // `IS NOT DISTINCT FROM` matches a null author too: a review without a reviewer
    // replaces the earlier one without a reviewer.
    tx.execute(
        "DELETE FROM krusta_scores WHERE tenant_id = $1 AND source = 'annotation' \
         AND queue_id = $2 AND trace_id = $3 AND author IS NOT DISTINCT FROM $4",
        &[&tenant.as_str(), &queue.as_str(), &trace.as_str(), &author],
    )
    .await
    .map_err(db_error)?;
    if !scores.is_empty() {
        upsert(&*tx, tenant, scores, false).await?;
    }
    entry.status = ReviewStatus::Reviewed;
    entry.reviewed_by = reviewer.cloned();
    entry.reviewed_at = Some(Timestamp::now());
    tx.execute(
        "UPDATE krusta_queue_entries SET status = $4, record = $5 \
         WHERE tenant_id = $1 AND queue_id = $2 AND trace_id = $3",
        &[
            &tenant.as_str(),
            &queue.as_str(),
            &trace.as_str(),
            &status_name(entry.status)?,
            &Json(&entry),
        ],
    )
    .await
    .map_err(db_error)?;
    tx.commit().await.map_err(db_error)
}
