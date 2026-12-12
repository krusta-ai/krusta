//! [`ExperimentStore`] for [`PostgresStore`] (RFC 0017): experiments in
//! `krusta_experiments` (the record as `json`, with copies of the fields lists and
//! recovery read, and the lease), item results in `krusta_experiment_results` (output
//! apart) and purge tombstones in `krusta_experiment_tombstones`.
//!
//! Status changes, summaries, cancels and leases lock the experiment row
//! (`SELECT ... FOR UPDATE`) before they read it, so concurrent writers never overwrite
//! each other. `put_item_result` takes the next `seq` with one conditional `UPDATE` of the
//! experiment row, which it holds until the result is written and committed, so results
//! become visible in `seq` order. Leases expire by the server's clock
//! (`clock_timestamp()`), like run claims, read after the row lock; an experiment without
//! a lease lapses by its `created_at`, which the creating process set. A comparison reads
//! every list in one `REPEATABLE READ` transaction as text, then decodes and computes on
//! the blocking pool.

use std::time::Duration;

use async_trait::async_trait;
use deadpool_postgres::Transaction;
use krusta_core::claim::{ClaimTtl, lapse_grace};
use krusta_core::connector::{ExperimentStore, decode_stored};
use krusta_core::dataset::{MAX_PURGED_TRACE_IDS, item_cursor};
use krusta_core::experiment::{
    Experiment, ExperimentClaimOutcome, ExperimentComparison, ExperimentError, ExperimentLease,
    ExperimentStatus, ExperimentSummary, ItemResult, PurgedResults, check_compared,
    check_experiment_limit, check_transition,
};
use krusta_core::id::{DatasetId, DatasetItemId, ExperimentId, TenantId, WorkerId};
use krusta_core::page::{ExperimentCursor, Page, PageRequest};
use krusta_core::time::Timestamp;
use krusta_core::trace::TraceId;
use krusta_core::{Error, ErrorCode, Result};
use serde_json::Value;
use tokio_postgres::Row;
use tokio_postgres::types::{Json, ToSql};

use crate::{PAGE_BYTES, PostgresStore, blocking, db_error, get, pool_error};

/// The server's clock in milliseconds, as leases use it.
const NOW: &str = "(extract(epoch FROM clock_timestamp()) * 1000)::BIGINT";

/// An experiment row: the record, its lease, and the server's clock read after the lock.
struct Stored {
    experiment: Experiment,
    lease: Option<ExperimentLease>,
    now: Timestamp,
}

/// Reads and locks the experiment `id` of `tenant` until `tx` ends.
async fn lock(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &ExperimentId,
) -> Result<Option<Stored>> {
    let row = tx
        .query_opt(
            "SELECT record, lease_owner, lease_expires_at FROM krusta_experiments \
             WHERE tenant_id = $1 AND id = $2 FOR UPDATE",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await
        .map_err(db_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let Json(experiment): Json<Experiment> = get(&row, 0)?;
    let owner: Option<String> = get(&row, 1)?;
    let expires_at: Option<i64> = get(&row, 2)?;
    let lease = match (owner, expires_at) {
        (Some(owner), Some(expires_at)) => Some(ExperimentLease::new(
            id.clone(),
            decode_stored::<WorkerId>(owner, "lease owner", "Postgres")?,
            Timestamp(expires_at),
        )),
        (None, None) => None,
        _ => {
            return Err(Error::new(
                ErrorCode::Backend,
                "corrupt experiment lease in Postgres: owner and expiry must be set together",
            ));
        }
    };
    // After the lock, so time spent waiting for it is not lost.
    let clock = tx
        .query_one(&format!("SELECT {NOW}"), &[])
        .await
        .map_err(db_error)?;
    Ok(Some(Stored {
        experiment,
        lease,
        now: Timestamp(get(&clock, 0)?),
    }))
}

/// Writes the record of `experiment` and its status copy.
async fn write_record(tx: &Transaction<'_>, experiment: &Experiment) -> Result<()> {
    tx.execute(
        "UPDATE krusta_experiments SET record = $3, status = $4 \
         WHERE tenant_id = $1 AND id = $2",
        &[
            &experiment.tenant_id.as_str(),
            &experiment.id.as_str(),
            &Json(experiment),
            &experiment.status.as_str(),
        ],
    )
    .await
    .map_err(db_error)?;
    Ok(())
}

/// Writes `lease` on its experiment.
async fn write_lease(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    lease: &ExperimentLease,
) -> Result<()> {
    tx.execute(
        "UPDATE krusta_experiments SET lease_owner = $3, lease_expires_at = $4 \
         WHERE tenant_id = $1 AND id = $2",
        &[
            &tenant.as_str(),
            &lease.experiment_id.as_str(),
            &lease.owner.as_str(),
            &lease.expires_at.as_millis(),
        ],
    )
    .await
    .map_err(db_error)?;
    Ok(())
}

/// The status column. A name this version does not know reads as `unknown`, which is
/// terminal, like the record's.
fn decode_status(status: String) -> Result<ExperimentStatus> {
    serde_json::from_value(Value::String(status)).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt experiment status in Postgres").with_source(err)
    })
}

/// A `seq` read back from a column; a negative one is corrupt data.
fn stored_seq(seq: i64) -> Result<u64> {
    u64::try_from(seq).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt experiment seq in Postgres").with_source(err)
    })
}

/// A stored experiment, read as text; text that does not decode is corrupt data.
fn decode_experiment(text: &str) -> Result<Experiment> {
    serde_json::from_str(text).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt experiment in Postgres").with_source(err)
    })
}

/// A stored item result, read as text; text that does not decode is corrupt data.
fn decode_result(text: &str) -> Result<ItemResult> {
    serde_json::from_str(text).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt item result in Postgres").with_source(err)
    })
}

/// A stored result as text: `record` (column 0), `output` (column 1, may be NULL) and
/// `seq` (column 2). Decoding it is CPU work for the blocking pool ([`decode_results`]).
type StoredResult = (String, Option<String>, i64);

/// The columns `SELECT record::text, output::text, seq` reads.
fn stored_result(row: &Row) -> Result<StoredResult> {
    Ok((get(row, 0)?, get(row, 1)?, get(row, 2)?))
}

/// Decodes stored results on the blocking pool: outputs can be large, and a page holds up
/// to 1001 of them. Text that does not decode is corrupt data (`backend`).
async fn decode_results(rows: Vec<StoredResult>) -> Result<Vec<ItemResult>> {
    blocking(move || {
        rows.into_iter()
            .map(|(record, output, seq)| {
                let mut result = decode_result(&record)?;
                result.output = output
                    .map(|text| {
                        serde_json::from_str::<Value>(&text).map_err(|err| {
                            Error::new(ErrorCode::Backend, "corrupt item output in Postgres")
                                .with_source(err)
                        })
                    })
                    .transpose()?;
                result.seq = stored_seq(seq)?;
                Ok(result)
            })
            .collect()
    })
    .await
}

#[async_trait]
impl ExperimentStore for PostgresStore {
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let inserted = client
            .execute(
                "INSERT INTO krusta_experiments \
                 (tenant_id, id, dataset_id, created_at, status, record) \
                 VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (tenant_id, id) DO NOTHING",
                &[
                    &experiment.tenant_id.as_str(),
                    &experiment.id.as_str(),
                    &experiment.dataset_id.as_str(),
                    &experiment.created_at.as_millis(),
                    &experiment.status.as_str(),
                    &Json(experiment),
                ],
            )
            .await
            .map_err(db_error)?;
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "experiment `{}` already exists",
                experiment.id
            )));
        }
        Ok(())
    }

    async fn transition_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        from: ExperimentStatus,
        to: ExperimentStatus,
        error: Option<&ExperimentError>,
    ) -> Result<bool> {
        check_transition(from, to, error)?;
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let Some(Stored { mut experiment, .. }) = lock(&tx, tenant, id).await? else {
            return Ok(false);
        };
        if experiment.status != from {
            return Ok(false);
        }
        experiment.apply_transition(to, error.cloned(), Timestamp::now());
        write_record(&tx, &experiment).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool> {
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let Some(Stored { mut experiment, .. }) = lock(&tx, tenant, id).await? else {
            return Ok(false);
        };
        if experiment.status != ExperimentStatus::Running {
            return Ok(false);
        }
        experiment.summary = summary.clone();
        write_record(&tx, &experiment).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let Stored { mut experiment, .. } = lock(&tx, tenant, id)
            .await?
            .ok_or_else(|| Error::not_found("experiment", id))?;
        experiment.cancel_requested = true;
        write_record(&tx, &experiment).await?;
        tx.commit().await.map_err(db_error)
    }

    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let stored = lock(&tx, tenant, id)
            .await?
            .ok_or_else(|| Error::not_found("experiment", id))?;
        if stored.experiment.status.is_terminal() {
            return Ok(ExperimentClaimOutcome::Finished);
        }
        if let Some(lease) = stored.lease
            && &lease.owner != owner
            && lease.expires_at > stored.now
        {
            return Ok(ExperimentClaimOutcome::Held(lease));
        }
        let lease = ExperimentLease::new(id.clone(), owner.clone(), ttl.expires_at(stored.now));
        write_lease(&tx, tenant, &lease).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(ExperimentClaimOutcome::Claimed(lease))
    }

    async fn renew_experiment_claim(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<bool> {
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        let Some(stored) = lock(&tx, tenant, id).await? else {
            return Ok(false);
        };
        let holds = stored
            .lease
            .is_some_and(|lease| &lease.owner == owner && lease.expires_at > stored.now);
        if stored.experiment.status.is_terminal() || !holds {
            return Ok(false);
        }
        let lease = ExperimentLease::new(id.clone(), owner.clone(), ttl.expires_at(stored.now));
        write_lease(&tx, tenant, &lease).await?;
        tx.commit().await.map_err(db_error)?;
        Ok(true)
    }

    async fn list_lapsed_experiments(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<(TenantId, ExperimentId)>> {
        let grace = lapse_grace(grace)?;
        check_experiment_limit(limit)?;
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client
            .query(
                &format!(
                    "SELECT tenant_id, id FROM krusta_experiments \
                     WHERE status IN ('pending', 'running') \
                     AND COALESCE(lease_expires_at, created_at) <= (SELECT {NOW} - $1::BIGINT) \
                     ORDER BY COALESCE(lease_expires_at, created_at), tenant_id, id \
                     LIMIT $2::BIGINT"
                ),
                &[&grace, &i64::from(limit)],
            )
            .await
            .map_err(db_error)?;
        rows.iter()
            .map(|row| {
                Ok((
                    decode_stored::<TenantId>(get(row, 0)?, "tenant id", "Postgres")?,
                    decode_stored::<ExperimentId>(get(row, 1)?, "experiment id", "Postgres")?,
                ))
            })
            .collect()
    }

    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let row = client
            .query_opt(
                "SELECT record FROM krusta_experiments WHERE tenant_id = $1 AND id = $2",
                &[&tenant.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
        row.map(|row| get::<Json<Experiment>>(&row, 0).map(|Json(experiment)| experiment))
            .transpose()
    }

    async fn list_experiments(
        &self,
        tenant: &TenantId,
        dataset: Option<&DatasetId>,
        page: &PageRequest,
    ) -> Result<Page<Experiment>> {
        let cursor = page
            .cursor
            .as_deref()
            .map(ExperimentCursor::try_from)
            .transpose()?;
        let mut values: Vec<Box<dyn ToSql + Sync + Send>> =
            vec![Box::new(tenant.as_str().to_owned())];
        let mut conditions = vec!["tenant_id = $1".to_owned()];
        if let Some(dataset) = dataset {
            values.push(Box::new(dataset.as_str().to_owned()));
            conditions.push(format!("dataset_id = ${}", values.len()));
        }
        if let Some(cursor) = &cursor {
            // `created_at < c OR (created_at = c AND id > i)`, with a leading index range.
            values.push(Box::new(cursor.created_at.as_millis()));
            let at = values.len();
            values.push(Box::new(cursor.id.as_str().to_owned()));
            let id = values.len();
            conditions.push(format!("created_at <= ${at}"));
            conditions.push(format!("(created_at < ${at} OR id > ${id})"));
        }
        values.push(Box::new(page.limit_plus_one()));
        let sql = format!(
            "SELECT record FROM krusta_experiments WHERE {} \
             ORDER BY created_at DESC, id LIMIT ${}",
            conditions.join(" AND "),
            values.len()
        );
        let params: Vec<&(dyn ToSql + Sync)> = values
            .iter()
            .map(|value| &**value as &(dyn ToSql + Sync))
            .collect();
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client.query(&sql, &params).await.map_err(db_error)?;
        let rows = rows
            .iter()
            .map(|row| get::<Json<Experiment>>(row, 0).map(|Json(experiment)| experiment))
            .collect::<Result<Vec<_>>>()?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| ExperimentCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        // The experiment row first: a concurrent `put_item_result` waits on it, then
        // finds it gone.
        tx.execute(
            "DELETE FROM krusta_experiments WHERE tenant_id = $1 AND id = $2",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await
        .map_err(db_error)?;
        tx.execute(
            "DELETE FROM krusta_experiment_results WHERE tenant_id = $1 AND experiment_id = $2",
            &[&tenant.as_str(), &id.as_str()],
        )
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)
    }

    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
        let id = &result.experiment_id;
        let mut record = result.clone();
        let output = record.output.take();
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        // Takes the next `seq` and locks the row until commit, so a later `seq` commits
        // after this one.
        let bumped = tx
            .query_opt(
                "UPDATE krusta_experiments SET last_seq = last_seq + 1 \
                 WHERE tenant_id = $1 AND id = $2 AND status IN ('pending', 'running') \
                 RETURNING last_seq",
                &[&tenant.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
        let Some(bumped) = bumped else {
            let status = tx
                .query_opt(
                    "SELECT status FROM krusta_experiments WHERE tenant_id = $1 AND id = $2",
                    &[&tenant.as_str(), &id.as_str()],
                )
                .await
                .map_err(db_error)?
                .ok_or_else(|| Error::not_found("experiment", id))?;
            let status = decode_status(get(&status, 0)?)?;
            return Err(Error::conflict(format!(
                "experiment `{id}` is {}",
                status.as_str()
            )));
        };
        let seq: i64 = get(&bumped, 0)?;
        tx.execute(
            "INSERT INTO krusta_experiment_results \
             (tenant_id, experiment_id, item_id, seq, trace_id, record, output) \
             VALUES ($1, $2, $3, $4, $5, $6, $7) \
             ON CONFLICT (tenant_id, experiment_id, item_id) DO UPDATE SET \
             seq = EXCLUDED.seq, trace_id = EXCLUDED.trace_id, record = EXCLUDED.record, \
             output = EXCLUDED.output",
            &[
                &tenant.as_str(),
                &id.as_str(),
                &result.item_id.as_str(),
                &seq,
                &result.trace_id.as_ref().map(TraceId::as_str),
                &Json(&record),
                &output.as_ref().map(Json),
            ],
        )
        .await
        .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        stored_seq(seq)
    }

    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        let cursor = page.cursor.as_deref().map(item_cursor).transpose()?;
        let after = cursor.as_ref().map_or("", DatasetItemId::as_str);
        let client = self.pool().get().await.map_err(pool_error)?;
        // The page and one more, cut where the records and outputs pass the byte budget.
        let rows = client
            .query(
                "SELECT record, output, seq FROM ( \
                   SELECT record, output, seq, item_id, size, \
                          SUM(size) OVER w AS upto, ROW_NUMBER() OVER w AS n \
                   FROM (SELECT item_id, record, output, seq, \
                                octet_length(record) + COALESCE(octet_length(output), 0) \
                                  AS size \
                         FROM (SELECT item_id, record::text AS record, \
                                      output::text AS output, seq \
                               FROM krusta_experiment_results \
                               WHERE tenant_id = $1 AND experiment_id = $2 \
                                 AND item_id > $3 \
                               ORDER BY item_id LIMIT $4) l) m \
                   WINDOW w AS (ORDER BY item_id ROWS UNBOUNDED PRECEDING)) s \
                 WHERE upto - size <= $5 OR n <= 2 ORDER BY item_id",
                &[
                    &tenant.as_str(),
                    &experiment.as_str(),
                    &after,
                    &page.limit_plus_one(),
                    &PAGE_BYTES,
                ],
            )
            .await
            .map_err(db_error)?;
        let stored = rows.iter().map(stored_result).collect::<Result<Vec<_>>>()?;
        drop((rows, client));
        // Each result counts at the length of its stored record and output against the
        // page's byte budget.
        let sizes: Vec<usize> = stored
            .iter()
            .map(|(record, output, _)| record.len() + output.as_ref().map_or(0, String::len))
            .collect();
        let rows = decode_results(stored)
            .await?
            .into_iter()
            .zip(sizes)
            .collect();
        let (items, next_cursor) =
            page.split_overfetch_sized(rows, |last| last.item_id.to_string());
        Ok(Page { items, next_cursor })
    }

    async fn item_results_since(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        after_seq: u64,
        limit: u32,
    ) -> Result<Vec<ItemResult>> {
        check_experiment_limit(limit)?;
        let after = i64::try_from(after_seq).unwrap_or(i64::MAX);
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client
            .query(
                "SELECT record::text, output::text, seq FROM krusta_experiment_results \
                 WHERE tenant_id = $1 AND experiment_id = $2 AND seq > $3 \
                 ORDER BY seq LIMIT $4",
                &[
                    &tenant.as_str(),
                    &experiment.as_str(),
                    &after,
                    &i64::from(limit),
                ],
            )
            .await
            .map_err(db_error)?;
        let stored = rows.iter().map(stored_result).collect::<Result<Vec<_>>>()?;
        drop((rows, client));
        decode_results(stored).await
    }

    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults> {
        let params: [&(dyn ToSql + Sync); 3] =
            [&tenant.as_str(), &dataset.as_str(), &item.as_str()];
        let mut client = self.pool().get().await.map_err(pool_error)?;
        let tx = client.transaction().await.map_err(db_error)?;
        tx.execute(
            "WITH purged AS (DELETE FROM krusta_experiment_results r \
             USING krusta_experiments e \
             WHERE r.tenant_id = $1 AND r.item_id = $3 \
             AND e.tenant_id = r.tenant_id AND e.id = r.experiment_id AND e.dataset_id = $2 \
             RETURNING r.trace_id) \
             INSERT INTO krusta_experiment_tombstones (tenant_id, dataset_id, item_id, trace_id) \
             SELECT DISTINCT $1, $2, $3, trace_id FROM purged WHERE trace_id IS NOT NULL \
             ON CONFLICT DO NOTHING",
            &params,
        )
        .await
        .map_err(db_error)?;
        let cap = i64::try_from(MAX_PURGED_TRACE_IDS).unwrap_or(i64::MAX - 1) + 1;
        let rows = tx
            .query(
                "SELECT trace_id FROM krusta_experiment_tombstones \
                 WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3 \
                 ORDER BY trace_id LIMIT $4",
                &[&tenant.as_str(), &dataset.as_str(), &item.as_str(), &cap],
            )
            .await
            .map_err(db_error)?;
        tx.commit().await.map_err(db_error)?;
        let ids = rows
            .iter()
            .map(|row| decode_stored::<TraceId>(get(row, 0)?, "tombstone trace id", "Postgres"))
            .collect::<Result<Vec<_>>>()?;
        Ok(PurgedResults::new(ids))
    }

    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()> {
        let client = self.pool().get().await.map_err(pool_error)?;
        client
            .execute(
                "DELETE FROM krusta_experiment_tombstones \
                 WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3",
                &[&tenant.as_str(), &dataset.as_str(), &item.as_str()],
            )
            .await
            .map_err(db_error)?;
        Ok(())
    }

    async fn compare_experiments(
        &self,
        tenant: &TenantId,
        baseline: &ExperimentId,
        others: &[ExperimentId],
        page: &PageRequest,
    ) -> Result<ExperimentComparison> {
        check_compared(baseline, others)?;
        let mut client = self.pool().get().await.map_err(pool_error)?;
        // One snapshot for every list.
        let tx = client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await
            .map_err(db_error)?;
        // Rows as text: decoding them is CPU work for the blocking pool.
        let mut stored: Vec<(String, Vec<(String, i64)>)> = Vec::with_capacity(others.len() + 1);
        for id in std::iter::once(baseline).chain(others) {
            let row = tx
                .query_opt(
                    "SELECT record::text FROM krusta_experiments \
                     WHERE tenant_id = $1 AND id = $2",
                    &[&tenant.as_str(), &id.as_str()],
                )
                .await
                .map_err(db_error)?
                .ok_or_else(|| Error::not_found("experiment", id))?;
            let rows = tx
                .query(
                    "SELECT record::text, seq FROM krusta_experiment_results \
                     WHERE tenant_id = $1 AND experiment_id = $2 ORDER BY item_id",
                    &[&tenant.as_str(), &id.as_str()],
                )
                .await
                .map_err(db_error)?;
            let results = rows
                .iter()
                .map(|row| Ok((get(row, 0)?, get(row, 1)?)))
                .collect::<Result<Vec<_>>>()?;
            stored.push((get(&row, 0)?, results));
        }
        tx.commit().await.map_err(db_error)?;
        drop(client);
        let page = page.clone();
        tokio::task::spawn_blocking(move || {
            let mut experiments = Vec::with_capacity(stored.len());
            let mut results = Vec::with_capacity(stored.len());
            for (record, rows) in stored {
                experiments.push(decode_experiment(&record)?);
                let list = rows
                    .into_iter()
                    .map(|(record, seq)| {
                        let mut result = decode_result(&record)?;
                        result.seq = stored_seq(seq)?;
                        Ok(result)
                    })
                    .collect::<Result<Vec<_>>>()?;
                results.push(list);
            }
            ExperimentComparison::compute(experiments, &results, &page)
        })
        .await
        .map_err(|err| Error::internal("the comparison task failed").with_source(err))?
    }
}
