//! [`ScoreStore`] for [`PostgresStore`] (RFC 0017): scores in `krusta_scores`, one row per
//! record, with the whole record as `json` and copies of the fields that filters, order and
//! retention read.
//!
//! `put_scores` writes a batch with one `INSERT ... SELECT FROM UNNEST(...) ON CONFLICT`,
//! a single statement, so it is written whole or not at all. The conflict update leaves
//! `created_at` alone and reads put the column back into the record, so a replaced score
//! keeps the time of its first write even when two writers race. `prune_scores` deletes
//! the oldest scores first, ties broken by tenant then id, like the memory store, and
//! skips rows another transaction holds.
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
use tokio_postgres::types::{Json, ToSql};
use tokio_postgres::{GenericClient, Row};

use crate::{PostgresStore, annotation, db_error, get, pool_error};

mod stats;

/// The columns of `krusta_scores` that [`from_row`] reads, in order.
const COLUMNS: &str = "created_at, record";

/// The record of a row read with [`COLUMNS`], with the stored `created_at`.
fn from_row(row: &Row) -> Result<ScoreRecord> {
    let created_at: i64 = get(row, 0)?;
    let Json(mut record): Json<ScoreRecord> = get(row, 1)?;
    record.created_at = Timestamp(created_at);
    Ok(record)
}

/// The columns of one record, as `put_scores` binds them.
#[derive(Default)]
struct Columns<'a> {
    ids: Vec<&'a str>,
    created: Vec<i64>,
    scorers: Vec<&'a str>,
    sources: Vec<&'static str>,
    traces: Vec<Option<&'a str>>,
    runs: Vec<Option<&'a str>>,
    experiments: Vec<Option<&'a str>>,
    items: Vec<Option<&'a str>>,
    queues: Vec<Option<&'a str>>,
    authors: Vec<Option<&'a str>>,
    records: Vec<Json<&'a ScoreRecord>>,
}

impl<'a> Columns<'a> {
    /// The columns of `scores`, which the caller checked, in id order: concurrent writes
    /// of overlapping batches then lock their rows in the same order and cannot deadlock.
    fn of(scores: &'a [ScoreRecord]) -> Result<Self> {
        let mut sorted: Vec<&ScoreRecord> = scores.iter().collect();
        sorted.sort_unstable_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        let mut columns = Self::default();
        for score in sorted {
            let source = score
                .source
                .kind()
                .ok_or_else(|| Error::internal("an unknown score source passed the checks"))?;
            let (experiment, item) = match &score.target {
                ScoreTarget::ExperimentItem {
                    experiment_id,
                    item_id,
                    ..
                } => (Some(experiment_id.as_str()), Some(item_id.as_str())),
                _ => (None, None),
            };
            let queue = match &score.source {
                ScoreSource::Annotation { queue_id } => Some(queue_id.as_str()),
                _ => None,
            };
            columns.ids.push(score.id.as_str());
            columns.created.push(score.created_at.as_millis());
            columns.scorers.push(score.score.scorer.as_str());
            columns.sources.push(source.as_str());
            columns.traces.push(
                score
                    .target
                    .trace_id()
                    .map(krusta_core::trace::TraceId::as_str),
            );
            columns
                .runs
                .push(score.target.run_id().map(krusta_core::id::RunId::as_str));
            columns.experiments.push(experiment);
            columns.items.push(item);
            columns.queues.push(queue);
            columns.authors.push(
                score
                    .author
                    .as_ref()
                    .map(krusta_core::principal::PrincipalKey::as_str),
            );
            columns.records.push(Json(score));
        }
        Ok(columns)
    }
}

/// Writes `scores` of `tenant` through `client` (a connection or a transaction), or only
/// replaces stored ones when `replace_only` (then no row is inserted). Returns how many
/// rows it wrote.
pub(crate) async fn upsert<C: GenericClient + Sync>(
    client: &C,
    tenant: &TenantId,
    scores: &[ScoreRecord],
    replace_only: bool,
) -> Result<u64> {
    let columns = Columns::of(scores)?;
    let select = "SELECT $1::text, * FROM UNNEST($2::text[], $3::int8[], $4::text[], \
                  $5::text[], $6::text[], $7::text[], $8::text[], $9::text[], $10::text[], \
                  $11::text[], $12::json[])";
    let sql = if replace_only {
        // An `UPDATE ... FROM` of the one record: no row appears when it is absent.
        format!(
            "UPDATE krusta_scores s SET scorer = n.scorer, source = n.source, \
             trace_id = n.trace_id, run_id = n.run_id, experiment_id = n.experiment_id, \
             item_id = n.item_id, queue_id = n.queue_id, author = n.author, \
             record = n.record \
             FROM ({select}) AS n (tenant_id, id, created_at, scorer, source, trace_id, \
             run_id, experiment_id, item_id, queue_id, author, record) \
             WHERE s.tenant_id = n.tenant_id AND s.id = n.id"
        )
    } else {
        format!(
            "INSERT INTO krusta_scores (tenant_id, id, created_at, scorer, source, trace_id, \
             run_id, experiment_id, item_id, queue_id, author, record) {select} \
             ON CONFLICT (tenant_id, id) DO UPDATE SET scorer = EXCLUDED.scorer, \
             source = EXCLUDED.source, trace_id = EXCLUDED.trace_id, \
             run_id = EXCLUDED.run_id, experiment_id = EXCLUDED.experiment_id, \
             item_id = EXCLUDED.item_id, queue_id = EXCLUDED.queue_id, \
             author = EXCLUDED.author, record = EXCLUDED.record"
        )
    };
    client
        .execute(
            &sql,
            &[
                &tenant.as_str(),
                &columns.ids,
                &columns.created,
                &columns.scorers,
                &columns.sources,
                &columns.traces,
                &columns.runs,
                &columns.experiments,
                &columns.items,
                &columns.queues,
                &columns.authors,
                &columns.records,
            ],
        )
        .await
        .map_err(db_error)
}

/// The query of `list_scores` and its parameters: the tenant, every field of `filter`
/// that is set, the keyset position of `cursor` and the row limit.
fn list_query(
    tenant: &TenantId,
    filter: &ScoreFilter,
    cursor: Option<&ScoreCursor>,
    limit: i64,
) -> (String, Vec<Box<dyn ToSql + Sync + Send>>) {
    let mut values: Vec<Box<dyn ToSql + Sync + Send>> = Vec::new();
    // Binds `value` and returns its placeholder.
    let mut bind = |value: Box<dyn ToSql + Sync + Send>| {
        values.push(value);
        format!("${}", values.len())
    };
    let mut conditions = filter_conditions(tenant, filter, &mut bind);
    if let Some(cursor) = cursor {
        // Same rows as `created_at < c OR (created_at = c AND id > i)`, written so the
        // leading `created_at <= c` is an index range.
        let at = bind(Box::new(cursor.created_at.as_millis()));
        let id = bind(Box::new(cursor.id.as_str().to_owned()));
        conditions.push(format!("created_at <= {at}"));
        conditions.push(format!("(created_at < {at} OR id > {id})"));
    }
    let limit = bind(Box::new(limit));
    let sql = format!(
        "SELECT {COLUMNS} FROM krusta_scores WHERE {} ORDER BY created_at DESC, id LIMIT {limit}",
        conditions.join(" AND ")
    );
    (sql, values)
}

/// A value to bind; `bind` takes it and returns its placeholder.
type Bind<'a> = dyn FnMut(Box<dyn ToSql + Sync + Send>) -> String + 'a;

/// The conditions on `krusta_scores` for the tenant and every field of `filter` that is
/// set, to join with `AND`; each value goes through `bind`.
fn filter_conditions(tenant: &TenantId, filter: &ScoreFilter, bind: &mut Bind<'_>) -> Vec<String> {
    let mut conditions = vec![format!(
        "tenant_id = {}",
        bind(Box::new(tenant.as_str().to_owned()))
    )];
    let texts = [
        ("scorer", filter.scorer.as_ref().map(ToString::to_string)),
        ("source", filter.source.map(|s| s.as_str().to_owned())),
        (
            "trace_id",
            filter.trace_id.as_ref().map(ToString::to_string),
        ),
        ("run_id", filter.run_id.as_ref().map(ToString::to_string)),
        (
            "experiment_id",
            filter.experiment_id.as_ref().map(ToString::to_string),
        ),
        (
            "queue_id",
            filter.queue_id.as_ref().map(ToString::to_string),
        ),
        ("author", filter.author.as_ref().map(ToString::to_string)),
    ];
    for (column, value) in texts {
        if let Some(value) = value {
            conditions.push(format!("{column} = {}", bind(Box::new(value))));
        }
    }
    if let Some(from) = filter.from {
        conditions.push(format!(
            "created_at >= {}",
            bind(Box::new(from.as_millis()))
        ));
    }
    if let Some(to) = filter.to {
        conditions.push(format!("created_at < {}", bind(Box::new(to.as_millis()))));
    }
    conditions
}

#[async_trait]
impl ScoreStore for PostgresStore {
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()> {
        check_score_batch(tenant, scores)?;
        if scores.is_empty() {
            return Ok(());
        }
        let client = self.pool().get().await.map_err(pool_error)?;
        upsert(&**client, tenant, scores, false).await?;
        Ok(())
    }

    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let row = client
            .query_opt(
                &format!("SELECT {COLUMNS} FROM krusta_scores WHERE tenant_id = $1 AND id = $2"),
                &[&tenant.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
        row.as_ref().map(from_row).transpose()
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
        let (sql, values) = list_query(tenant, filter, cursor.as_ref(), page.limit_plus_one());
        let params: Vec<&(dyn ToSql + Sync)> = values
            .iter()
            .map(|value| &**value as &(dyn ToSql + Sync))
            .collect();
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client.query(&sql, &params).await.map_err(db_error)?;
        let rows = rows.iter().map(from_row).collect::<Result<Vec<_>>>()?;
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
        check_score_batch(&score.tenant_id, std::slice::from_ref(score))?;
        let client = self.pool().get().await.map_err(pool_error)?;
        let written = upsert(
            &**client,
            &score.tenant_id,
            std::slice::from_ref(score),
            true,
        )
        .await?;
        if written == 0 {
            return Err(Error::not_found("score", &score.id));
        }
        Ok(())
    }

    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()> {
        let client = self.pool().get().await.map_err(pool_error)?;
        client
            .execute(
                "DELETE FROM krusta_scores WHERE tenant_id = $1 AND id = $2",
                &[&tenant.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
        Ok(())
    }

    async fn delete_experiment_scores(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
    ) -> Result<()> {
        let client = self.pool().get().await.map_err(pool_error)?;
        client
            .execute(
                "DELETE FROM krusta_scores WHERE tenant_id = $1 AND experiment_id = $2",
                &[&tenant.as_str(), &experiment.as_str()],
            )
            .await
            .map_err(db_error)?;
        Ok(())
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
        let experiments: Vec<&str> = experiments.iter().map(ExperimentId::as_str).collect();
        let client = self.pool().get().await.map_err(pool_error)?;
        client
            .execute(
                "DELETE FROM krusta_scores WHERE tenant_id = $1 \
                 AND experiment_id = ANY($2::text[]) AND item_id = $3",
                &[&tenant.as_str(), &experiments, &item.as_str()],
            )
            .await
            .map_err(db_error)?;
        Ok(())
    }

    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64> {
        check_prune_limit(limit)?;
        let client = self.pool().get().await.map_err(pool_error)?;
        client
            .execute(
                "WITH old AS MATERIALIZED (SELECT tenant_id, id FROM krusta_scores \
                 WHERE created_at < $1 ORDER BY created_at, tenant_id, id LIMIT $2 \
                 FOR UPDATE SKIP LOCKED) \
                 DELETE FROM krusta_scores s USING old \
                 WHERE s.tenant_id = old.tenant_id AND s.id = old.id",
                &[&before.as_millis(), &i64::from(limit)],
            )
            .await
            .map_err(db_error)
    }

    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()> {
        queue.validate()?;
        annotation::put_queue(self, queue).await
    }

    async fn get_queue(
        &self,
        tenant: &TenantId,
        id: &AnnotationQueueId,
    ) -> Result<Option<AnnotationQueue>> {
        annotation::get_queue(self, tenant, id).await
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
        let rows =
            annotation::list_queues(self, tenant, cursor.as_ref(), page.limit_plus_one()).await?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| QueueCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()> {
        annotation::delete_queue(self, tenant, id).await
    }

    async fn add_to_queue(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        traces: &[EntryTarget],
    ) -> Result<()> {
        check_entry_batch(traces)?;
        annotation::add_to_queue(self, tenant, queue, traces, Timestamp::now()).await
    }

    async fn assign(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
        to: Option<&PrincipalKey>,
    ) -> Result<()> {
        annotation::assign(self, tenant, queue, trace, to).await
    }

    async fn get_queue_entry(
        &self,
        tenant: &TenantId,
        queue: &AnnotationQueueId,
        trace: &TraceId,
    ) -> Result<Option<QueueEntry>> {
        annotation::get_entry(self, tenant, queue, trace).await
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
        let rows = annotation::list_entries(
            self,
            tenant,
            queue,
            status,
            cursor.as_ref(),
            page.limit_plus_one(),
        )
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
        check_review_batch(tenant, queue, trace, reviewer, scores)?;
        annotation::submit_review(self, tenant, queue, trace, reviewer, scores).await
    }
}
