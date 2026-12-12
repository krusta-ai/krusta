//! [`ScoreStore`] for [`SqliteStore`] (RFC 0017): scores in `krusta_scores`, one row per
//! record, with the whole record as JSON and copies of the fields that filters, order and
//! retention read.
//!
//! Every call runs on the blocking thread pool, the batch checks and JSON included.
//! `put_scores` writes in one `BEGIN IMMEDIATE` transaction, so a batch is written whole
//! or not at all. Every write goes through [`SqliteStore::write`], so a write that waits
//! too long for the database lock answers `timeout`. `prune_scores` deletes the oldest
//! scores first, ties broken by tenant then id, like the memory store.
//!
//! Annotation queues and their entries (`krusta_annotation_queues`,
//! `krusta_queue_entries`) live in [`crate::annotation`]; the trait methods here call it.

use async_trait::async_trait;
use krusta_core::connector::ScoreStore;
use krusta_core::feedback::{
    AnnotationQueue, EntryTarget, QueueEntry, ReviewStatus, ScoreAggregateQuery, ScoreFilter,
    ScoreRecord, ScoreSource, ScoreTarget, check_entry_batch, check_experiment_batch,
    check_prune_limit, check_review_batch, check_score_batch,
};
use krusta_core::id::{AnnotationQueueId, DatasetItemId, ExperimentId, ScoreId, TenantId};
use krusta_core::observe::AggregateResult;
use krusta_core::page::{EntryCursor, Page, PageRequest, QueueCursor, ScoreCursor};
use krusta_core::principal::PrincipalKey;
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use krusta_core::{Error, Result};
use rusqlite::types::Value as SqlValue;
use rusqlite::{OptionalExtension, Transaction, params, params_from_iter};

use crate::store::{collect_rows, from_json, get, to_json};
use crate::{SqliteStore, annotation};

mod stats;

/// Inserts or replaces one record, keeping the stored `created_at`. The caller checked
/// it.
pub(crate) fn upsert(tx: &Transaction<'_>, score: &ScoreRecord) -> Result<()> {
    let stored: Option<i64> = tx
        .query_row(
            "SELECT created_at FROM krusta_scores WHERE tenant_id = ?1 AND id = ?2",
            params![score.tenant_id.as_str(), score.id.as_str()],
            |row| row.get(0),
        )
        .optional()
        .map_err(Error::backend)?;
    let mut record = score.clone();
    if let Some(created_at) = stored {
        record.created_at = Timestamp(created_at);
    }
    let source = record
        .source
        .kind()
        .ok_or_else(|| Error::internal("an unknown score source passed the checks"))?;
    let (experiment, item) = match &record.target {
        ScoreTarget::ExperimentItem {
            experiment_id,
            item_id,
            ..
        } => (Some(experiment_id.as_str()), Some(item_id.as_str())),
        _ => (None, None),
    };
    let queue = match &record.source {
        ScoreSource::Annotation { queue_id } => Some(queue_id.as_str()),
        _ => None,
    };
    tx.execute(
        "INSERT OR REPLACE INTO krusta_scores (tenant_id, id, created_at, scorer, source, \
         trace_id, run_id, experiment_id, item_id, queue_id, author, record) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            record.tenant_id.as_str(),
            record.id.as_str(),
            record.created_at.as_millis(),
            record.score.scorer.as_str(),
            source.as_str(),
            record
                .target
                .trace_id()
                .map(krusta_core::trace::TraceId::as_str),
            record.target.run_id().map(krusta_core::id::RunId::as_str),
            experiment,
            item,
            queue,
            record
                .author
                .as_ref()
                .map(krusta_core::principal::PrincipalKey::as_str),
            to_json(&record)?,
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// The query of `list_scores` and its parameters: the tenant, every field of `filter`
/// that is set, and the keyset position of `cursor`.
fn list_query(
    tenant: &TenantId,
    filter: &ScoreFilter,
    cursor: Option<&ScoreCursor>,
) -> (String, Vec<SqlValue>) {
    let (mut sql, mut values) = filter_conditions(tenant, filter);
    sql.insert_str(0, "SELECT record FROM krusta_scores WHERE ");
    if let Some(cursor) = cursor {
        // Same rows as `created_at < ? OR (created_at = ? AND id > ?)`, written so the
        // leading `created_at <= ?` gives SQLite an index range instead of a scan from the
        // newest score.
        sql.push_str(" AND created_at <= ? AND (created_at < ? OR id > ?)");
        values.push(SqlValue::from(cursor.created_at.as_millis()));
        values.push(SqlValue::from(cursor.created_at.as_millis()));
        values.push(SqlValue::from(cursor.id.as_str().to_owned()));
    }
    sql.push_str(" ORDER BY created_at DESC, id LIMIT ?");
    (sql, values)
}

/// The conditions on `krusta_scores` for the tenant and every field of `filter` that is
/// set, joined with `AND`, and their parameters.
fn filter_conditions(tenant: &TenantId, filter: &ScoreFilter) -> (String, Vec<SqlValue>) {
    let mut sql = String::from("tenant_id = ?");
    let mut values = vec![SqlValue::from(tenant.as_str().to_owned())];
    let mut text = |sql: &mut String, column: &str, value: Option<&str>| {
        if let Some(value) = value {
            sql.push_str(" AND ");
            sql.push_str(column);
            sql.push_str(" = ?");
            values.push(SqlValue::from(value.to_owned()));
        }
    };
    text(
        &mut sql,
        "scorer",
        filter
            .scorer
            .as_ref()
            .map(krusta_core::id::ScorerName::as_str),
    );
    text(
        &mut sql,
        "source",
        filter
            .source
            .map(krusta_core::feedback::ScoreSourceKind::as_str),
    );
    text(
        &mut sql,
        "trace_id",
        filter
            .trace_id
            .as_ref()
            .map(krusta_core::trace::TraceId::as_str),
    );
    text(
        &mut sql,
        "run_id",
        filter.run_id.as_ref().map(krusta_core::id::RunId::as_str),
    );
    text(
        &mut sql,
        "experiment_id",
        filter
            .experiment_id
            .as_ref()
            .map(krusta_core::id::ExperimentId::as_str),
    );
    text(
        &mut sql,
        "queue_id",
        filter
            .queue_id
            .as_ref()
            .map(krusta_core::id::AnnotationQueueId::as_str),
    );
    text(
        &mut sql,
        "author",
        filter
            .author
            .as_ref()
            .map(krusta_core::principal::PrincipalKey::as_str),
    );
    if let Some(from) = filter.from {
        sql.push_str(" AND created_at >= ?");
        values.push(SqlValue::from(from.as_millis()));
    }
    if let Some(to) = filter.to {
        sql.push_str(" AND created_at < ?");
        values.push(SqlValue::from(to.as_millis()));
    }
    (sql, values)
}

#[async_trait]
impl ScoreStore for SqliteStore {
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
        if scores.is_empty() {
            return Ok(());
        }
        let (tenant, scores) = (tenant.clone(), scores.to_vec());
        self.write(move |tx| {
            check_score_batch(&tenant, &scores)?;
            scores.iter().try_for_each(|score| upsert(tx, score))
        })
        .await
    }

    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        let (tenant, id) = (tenant.clone(), id.clone());
        let record: Option<String> = self
            .call(move |conn| {
                conn.query_row(
                    "SELECT record FROM krusta_scores WHERE tenant_id = ?1 AND id = ?2",
                    params![tenant.as_str(), id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(Error::backend)
            })
            .await?;
        record.map(|text| from_json(&text, "score")).transpose()
    }

    async fn list_scores(
        &self,
        tenant: &TenantId,
        filter: &ScoreFilter,
        page: &PageRequest,
    ) -> Result<Page<ScoreRecord>> {
        filter.validate()?;
        let cursor = page
            .cursor
            .as_deref()
            .map(ScoreCursor::try_from)
            .transpose()?;
        let (sql, mut values) = list_query(tenant, filter, cursor.as_ref());
        values.push(SqlValue::from(page.limit_plus_one()));
        let rows = self
            .call(move |conn| {
                let mut stmt = conn.prepare(&sql).map_err(Error::backend)?;
                let mut rows = stmt
                    .query(params_from_iter(values))
                    .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    from_json::<ScoreRecord>(&get::<String>(row, 0)?, "score")
                })
            })
            .await?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| ScoreCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn score_stats(
        &self,
        tenant: &TenantId,
        query: &ScoreAggregateQuery,
    ) -> Result<AggregateResult> {
        stats::score_stats(self, tenant, query).await
    }

    async fn replace_score(&self, score: &ScoreRecord) -> Result<()> {
        let score = score.clone();
        self.write(move |tx| {
            check_score_batch(&score.tenant_id, std::slice::from_ref(&score))?;
            let exists: Option<i64> = tx
                .query_row(
                    "SELECT 1 FROM krusta_scores WHERE tenant_id = ?1 AND id = ?2",
                    params![score.tenant_id.as_str(), score.id.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(Error::backend)?;
            if exists.is_none() {
                return Err(Error::not_found("score", &score.id));
            }
            upsert(tx, &score)
        })
        .await
    }

    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_scores WHERE tenant_id = ?1 AND id = ?2",
                params![tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        let (tenant, experiment) = (tenant.clone(), experiment.clone());
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_scores WHERE tenant_id = ?1 AND experiment_id = ?2",
                params![tenant.as_str(), experiment.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn delete_item_scores(
        &self,
        tenant: &TenantId,
        experiments: &[ExperimentId],
        item: &DatasetItemId,
    ) -> Result<()> {
        check_experiment_batch(experiments)?;
        if experiments.is_empty() {
            return Ok(());
        }
        let (tenant, experiments, item) = (tenant.clone(), experiments.to_vec(), item.clone());
        self.write(move |tx| {
            let mut stmt = tx
                .prepare_cached(
                    "DELETE FROM krusta_scores \
                     WHERE tenant_id = ?1 AND experiment_id = ?2 AND item_id = ?3",
                )
                .map_err(Error::backend)?;
            for experiment in &experiments {
                stmt.execute(params![tenant.as_str(), experiment.as_str(), item.as_str()])
                    .map_err(Error::backend)?;
            }
            Ok(())
        })
        .await
    }

    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
        check_prune_limit(limit)?;
        let deleted = self
            .write(move |tx| {
                tx.execute(
                    "DELETE FROM krusta_scores WHERE rowid IN (SELECT rowid FROM krusta_scores \
                     WHERE created_at < ?1 ORDER BY created_at, tenant_id, id LIMIT ?2)",
                    params![before.as_millis(), i64::from(limit)],
                )
                .map_err(Error::backend)
            })
            .await?;
        Ok(u64::try_from(deleted).unwrap_or(u64::MAX))
    }

    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
        let queue = queue.clone();
        self.write(move |tx| {
            queue.validate()?;
            annotation::put_queue(tx, &queue)
        })
        .await
    }

    async fn get_queue(
        &self,
        tenant: &TenantId,
        id: &AnnotationQueueId,
    ) -> Result<Option<AnnotationQueue>> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.call(move |conn| annotation::get_queue(conn, &tenant, &id))
            .await
    }

    async fn list_queues(
        &self,
        tenant: &TenantId,
        page: &PageRequest,
    ) -> Result<Page<AnnotationQueue>> {
        let cursor = page
            .cursor
            .as_deref()
            .map(QueueCursor::try_from)
            .transpose()?;
        let (tenant, limit) = (tenant.clone(), page.limit_plus_one());
        let rows = self
            .call(move |conn| annotation::list_queues(conn, &tenant, cursor.as_ref(), limit))
            .await?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| QueueCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.write(move |tx| annotation::delete_queue(tx, &tenant, &id))
            .await
    }

    async fn add_to_queue(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        traces: &[EntryTarget],
    ) -> Result<()> {
        let (tenant, queue, traces) = (tenant.clone(), queue.clone(), traces.to_vec());
        let now = Timestamp::now();
        self.write(move |tx| {
            check_entry_batch(&traces)?;
            annotation::add_to_queue(tx, &tenant, &queue, &traces, now)
        })
        .await
    }

    async fn assign(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        to: Option<&PrincipalKey>,
    ) -> Result<()> {
        let (tenant, queue, trace, to) =
            (tenant.clone(), queue.clone(), trace.clone(), to.cloned());
        self.write(move |tx| annotation::assign(tx, &tenant, &queue, &trace, to.as_ref()))
            .await
    }

    async fn get_queue_entry(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
    ) -> Result<Option<QueueEntry>> {
        let (tenant, queue, trace) = (tenant.clone(), queue.clone(), trace.clone());
        self.call(move |conn| annotation::get_entry(conn, &tenant, &queue, &trace))
            .await
    }

    async fn list_queue_entries(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        status: Option<ReviewStatus>,
        page: &PageRequest,
    ) -> Result<Page<QueueEntry>> {
        let status = status
            .map(|status| {
                status
                    .as_str()
                    .ok_or_else(|| Error::invalid_input("cannot list entries of an unknown status"))
            })
            .transpose()?;
        let cursor = page
            .cursor
            .as_deref()
            .map(EntryCursor::try_from)
            .transpose()?;
        let (tenant, queue, limit) = (tenant.clone(), queue.clone(), page.limit_plus_one());
        let rows = self
            .call(move |conn| {
                annotation::list_entries(conn, &tenant, &queue, status, cursor.as_ref(), limit)
            })
            .await?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| EntryCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn submit_review(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        reviewer: Option<&PrincipalKey>,
        scores: &[ScoreRecord],
    ) -> Result<()> {
        let (tenant, queue, trace, reviewer, scores) = (
            tenant.clone(),
            queue.clone(),
            trace.clone(),
            reviewer.cloned(),
            scores.to_vec(),
        );
        self.write(move |tx| {
            check_review_batch(&tenant, &queue, &trace, reviewer.as_ref(), &scores)?;
            annotation::submit_review(tx, &tenant, &queue, &trace, reviewer.as_ref(), &scores)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use krusta_core::ErrorCode;
    use krusta_core::id::{RunId, ScorerName};
    use krusta_core::score::{Score, ScoreDirection, ScoreValue, ScorerKind};

    use super::*;

    fn record(tenant: &TenantId, run: &str, at: i64) -> ScoreRecord {
        let score = Score::new(
            ScorerName::try_from("relevance").unwrap(),
            ScoreValue::try_from(0.5).unwrap(),
            ScoreDirection::HigherIsBetter,
            ScorerKind::Code,
        );
        let target = ScoreTarget::Run {
            run_id: RunId::try_from(run).unwrap(),
        };
        ScoreRecord::new(
            tenant.clone(),
            target,
            ScoreSource::Online,
            score,
            None,
            Timestamp(at),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn corrupt_stored_scores_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let stored = record(&tenant, "run_a", 10);
        store
            .put_scores(&tenant, std::slice::from_ref(&stored))
            .await
            .unwrap();
        store
            .call(|conn| {
                conn.execute("UPDATE krusta_scores SET record = 'not json'", [])
                    .map_err(Error::backend)
            })
            .await
            .unwrap();
        let err = store.get_score(&tenant, &stored.id).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
        let err = store
            .list_scores(&tenant, &ScoreFilter::default(), &PageRequest::first(10))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());
    }

    /// A score whose source a newer version wrote groups as `null` by source, as the
    /// reference aggregation in `krusta-core` does (`ScoreStore` contract).
    #[tokio::test]
    async fn an_unknown_source_groups_as_null() {
        use krusta_core::feedback::{ScoreAggregateQuery, ScoreDimension, ScoreMeasure};
        use krusta_core::observe::GroupValue;

        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let records = [record(&tenant, "run_a", 10), record(&tenant, "run_b", 20)];
        store.put_scores(&tenant, &records).await.unwrap();
        let later = records[1].id.clone();
        store
            .call(move |conn| {
                conn.execute(
                    "UPDATE krusta_scores SET source = 'later', \
                     record = json_set(record, '$.source', json('{\"type\":\"later\"}')) \
                     WHERE id = ?1",
                    [later.as_str()],
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();
        let mut range = ScoreFilter::default();
        range.from = Some(Timestamp(0));
        range.to = Some(Timestamp(1_000));
        let query = ScoreAggregateQuery::new(range, vec![ScoreMeasure::Count])
            .and_then(|q| q.with_group_by(vec![ScoreDimension::Source]))
            .unwrap();
        let stats = store.score_stats(&tenant, &query).await.unwrap();
        let groups: Vec<_> = stats
            .rows
            .iter()
            .map(|row| (row.group.clone(), row.values.clone()))
            .collect();
        assert_eq!(
            groups,
            [
                (
                    vec![Some(GroupValue::String("online".into()))],
                    vec![Some(1.0)]
                ),
                (vec![None], vec![Some(1.0)]),
            ]
        );
    }

    /// A store with one queue and one entry whose status (`skipped`) a newer version wrote.
    async fn queue_with_a_skipped_entry() -> (SqliteStore, TenantId, AnnotationQueue, TraceId) {
        use krusta_core::feedback::{CreateQueueRequest, RubricField, RubricKind};

        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let field = RubricField::new(ScorerName::try_from("ok").unwrap(), RubricKind::Boolean);
        let queue = AnnotationQueue::new(
            tenant.clone(),
            AnnotationQueueId::generate(),
            CreateQueueRequest::new("review", vec![field]),
            Timestamp(1),
        );
        store.put_queue(&queue).await.unwrap();
        let trace = TraceId::from_u128(1);
        store
            .add_to_queue(&tenant, &queue.id, &[EntryTarget::new(trace.clone(), None)])
            .await
            .unwrap();
        store
            .call(|conn| {
                conn.execute(
                    "UPDATE krusta_queue_entries SET status = 'skipped', \
                     record = json_set(record, '$.status', 'skipped')",
                    [],
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();
        let page = PageRequest::first(10);
        let listed = store
            .list_queue_entries(&tenant, &queue.id, None, &page)
            .await
            .unwrap();
        assert_eq!(listed.items[0].status, ReviewStatus::Unknown);
        (store, tenant, queue, trace)
    }

    /// An entry whose status a newer version wrote cannot be reviewed, and the refused
    /// review deletes and writes nothing.
    #[tokio::test]
    async fn entries_of_an_unknown_status_are_not_reviewed() {
        let (store, tenant, queue, trace) = queue_with_a_skipped_entry().await;
        let graded = Score::new(
            ScorerName::try_from("ok").unwrap(),
            ScoreValue::ONE,
            ScoreDirection::HigherIsBetter,
            ScorerKind::Human,
        );
        let target = ScoreTarget::Trace {
            trace_id: trace.clone(),
            span_id: None,
            run_id: None,
        };
        let source = ScoreSource::Annotation {
            queue_id: queue.id.clone(),
        };
        let record =
            ScoreRecord::new(tenant.clone(), target, source, graded, None, Timestamp(2)).unwrap();
        let err = store
            .submit_review(
                &tenant,
                &queue.id,
                &trace,
                None,
                std::slice::from_ref(&record),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unsupported);
        assert_eq!(store.get_score(&tenant, &record.id).await.unwrap(), None);
    }

    /// Assigning an entry whose status a newer version wrote works and keeps that status.
    #[tokio::test]
    async fn assigning_keeps_an_unknown_status() {
        let (store, tenant, queue, trace) = queue_with_a_skipped_entry().await;
        let reviewer = PrincipalKey::try_from("user:ana").unwrap();
        store
            .assign(&tenant, &queue.id, &trace, Some(&reviewer))
            .await
            .unwrap();
        let stored = |store: SqliteStore| async move {
            store
                .call(|conn| {
                    conn.query_row(
                        "SELECT status, json_extract(record, '$.status'), \
                         json_extract(record, '$.assigned_to') FROM krusta_queue_entries",
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                    )
                    .map_err(Error::backend)
                })
                .await
                .unwrap()
        };
        let skipped = || ("skipped".to_owned(), "skipped".to_owned());
        let (status, in_record, assigned): (String, String, Option<String>) =
            stored(store.clone()).await;
        assert_eq!((status, in_record), skipped());
        assert_eq!(assigned.as_deref(), Some("user:ana"));
        store
            .assign(&tenant, &queue.id, &trace, None)
            .await
            .unwrap();
        let (status, in_record, assigned): (String, String, Option<String>) =
            stored(store.clone()).await;
        assert_eq!((status, in_record), skipped());
        assert_eq!(assigned, None);
    }

    #[tokio::test]
    async fn prune_breaks_created_ties_by_tenant_then_id() {
        let store = SqliteStore::in_memory().unwrap();
        let a = TenantId::try_from("a").unwrap();
        let b = TenantId::try_from("b").unwrap();
        let (b1, a1, a2) = (
            record(&b, "run_1", 10),
            record(&a, "run_1", 10),
            record(&a, "run_2", 10),
        );
        // The prune takes the smaller id of tenant `a` first and keeps the other.
        let kept = if a1.id.as_str() < a2.id.as_str() {
            a2.id.clone()
        } else {
            a1.id.clone()
        };
        store
            .put_scores(&b, std::slice::from_ref(&b1))
            .await
            .unwrap();
        store.put_scores(&a, &[a2, a1]).await.unwrap();
        let left = |tenant: TenantId| {
            let store = store.clone();
            async move {
                let page = store
                    .list_scores(&tenant, &ScoreFilter::default(), &PageRequest::first(10))
                    .await
                    .unwrap();
                page.items.into_iter().map(|s| s.id).collect::<Vec<_>>()
            }
        };
        assert_eq!(store.prune_scores(Timestamp(11), 1).await.unwrap(), 1);
        assert_eq!(left(a.clone()).await, [kept]);
        assert_eq!(store.prune_scores(Timestamp(11), 1).await.unwrap(), 1);
        assert_eq!(left(a).await, []);
        assert_eq!(left(b).await, [b1.id]);
    }
}
