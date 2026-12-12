//! [`ExperimentStore`] for [`SqliteStore`] (RFC 0017): experiments in `krusta_experiments`
//! (the record as JSON, with copies of the fields lists and recovery read, and the lease),
//! item results in `krusta_experiment_results` (output apart) and purge tombstones in
//! `krusta_experiment_tombstones`.
//!
//! Every call runs on the blocking thread pool. A comparison reads under the connection
//! lock, then computes in its own blocking task, so other calls need not wait for it. Every
//! write runs
//! in one `BEGIN IMMEDIATE` transaction through [`SqliteStore::write`], so a status change
//! reads and writes the record without another writer in between, and `put_item_result`
//! checks the status, takes the next `seq` and writes the result atomically. Leases expire
//! by this process's clock.

use std::time::Duration;

use async_trait::async_trait;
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
use rusqlite::types::Value as SqlValue;
use rusqlite::{Connection, OptionalExtension, Row, params, params_from_iter};
use serde_json::Value;

use crate::SqliteStore;
use crate::store::{collect_rows, collect_sized_rows, from_json, get, to_json};

/// An experiment row: the record and its lease.
struct Stored {
    experiment: Experiment,
    lease: Option<ExperimentLease>,
}

/// Reads the experiment `id` of `tenant` with its lease.
fn read(conn: &Connection, tenant: &TenantId, id: &ExperimentId) -> Result<Option<Stored>> {
    let row: Option<(String, Option<String>, Option<i64>)> = conn
        .query_row(
            "SELECT record, lease_owner, lease_expires_at FROM krusta_experiments \
             WHERE tenant_id = ?1 AND id = ?2",
            params![tenant.as_str(), id.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(Error::backend)?;
    let Some((record, owner, expires_at)) = row else {
        return Ok(None);
    };
    let experiment = from_json::<Experiment>(&record, "experiment")?;
    let lease = match (owner, expires_at) {
        (Some(owner), Some(expires_at)) => Some(ExperimentLease::new(
            id.clone(),
            decode_stored::<WorkerId>(owner, "lease owner", "SQLite")?,
            Timestamp(expires_at),
        )),
        (None, None) => None,
        _ => {
            return Err(Error::new(
                ErrorCode::Backend,
                "corrupt experiment lease in SQLite: owner and expiry must be set together",
            ));
        }
    };
    Ok(Some(Stored { experiment, lease }))
}

/// Writes the record of `experiment` and its status copy.
fn write_record(conn: &Connection, experiment: &Experiment) -> Result<()> {
    conn.execute(
        "UPDATE krusta_experiments SET record = ?3, status = ?4 \
         WHERE tenant_id = ?1 AND id = ?2",
        params![
            experiment.tenant_id.as_str(),
            experiment.id.as_str(),
            to_json(experiment)?,
            experiment.status.as_str(),
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// Writes the lease of the experiment `id`.
fn write_lease(conn: &Connection, tenant: &TenantId, lease: &ExperimentLease) -> Result<()> {
    conn.execute(
        "UPDATE krusta_experiments SET lease_owner = ?3, lease_expires_at = ?4 \
         WHERE tenant_id = ?1 AND id = ?2",
        params![
            tenant.as_str(),
            lease.experiment_id.as_str(),
            lease.owner.as_str(),
            lease.expires_at.as_millis(),
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// The `record` and `output` columns of `result`.
fn result_columns(result: &ItemResult) -> Result<(String, Option<String>)> {
    let output = result.output.as_ref().map(to_json).transpose()?;
    let mut record = result.clone();
    record.output = None;
    Ok((to_json(&record)?, output))
}

/// Reads a result from its `record` (column 0) and, when `with_output`, `output`
/// (column 1).
fn read_result(row: &Row<'_>, with_output: bool) -> Result<ItemResult> {
    let mut result = from_json::<ItemResult>(&get::<String>(row, 0)?, "item result")?;
    if with_output {
        result.output = get::<Option<String>>(row, 1)?
            .map(|text| from_json::<Value>(&text, "item result output"))
            .transpose()?;
    }
    Ok(result)
}

/// Every result of `experiment`, without outputs, by item id.
fn all_results(
    conn: &Connection,
    tenant: &TenantId,
    experiment: &ExperimentId,
) -> Result<Vec<ItemResult>> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT record, NULL, seq FROM krusta_experiment_results \
             WHERE tenant_id = ?1 AND experiment_id = ?2 ORDER BY item_id",
        )
        .map_err(Error::backend)?;
    let mut rows = stmt
        .query(params![tenant.as_str(), experiment.as_str()])
        .map_err(Error::backend)?;
    collect_rows(&mut rows, with_seq(false))
}

/// The tombstone of `item`: its trace ids, sorted, at most one past the cap so
/// [`PurgedResults::new`] can tell it was cut.
fn tombstone(
    conn: &Connection,
    tenant: &TenantId,
    dataset: &DatasetId,
    item: &DatasetItemId,
) -> Result<PurgedResults> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT trace_id FROM krusta_experiment_tombstones \
             WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3 \
             ORDER BY trace_id LIMIT ?4",
        )
        .map_err(Error::backend)?;
    let cap = i64::try_from(MAX_PURGED_TRACE_IDS).unwrap_or(i64::MAX - 1) + 1;
    let mut rows = stmt
        .query(params![
            tenant.as_str(),
            dataset.as_str(),
            item.as_str(),
            cap
        ])
        .map_err(Error::backend)?;
    let ids = collect_rows(&mut rows, |row| {
        decode_stored::<TraceId>(get(row, 0)?, "tombstone trace id", "SQLite")
    })?;
    Ok(PurgedResults::new(ids))
}

#[async_trait]
impl ExperimentStore for SqliteStore {
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()> {
        let experiment = experiment.clone();
        self.write(move |tx| {
            let inserted = tx
                .execute(
                    "INSERT OR IGNORE INTO krusta_experiments \
                     (tenant_id, id, dataset_id, created_at, status, record) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                    params![
                        experiment.tenant_id.as_str(),
                        experiment.id.as_str(),
                        experiment.dataset_id.as_str(),
                        experiment.created_at.as_millis(),
                        experiment.status.as_str(),
                        to_json(&experiment)?,
                    ],
                )
                .map_err(Error::backend)?;
            if inserted == 0 {
                return Err(Error::conflict(format!(
                    "experiment `{}` already exists",
                    experiment.id
                )));
            }
            Ok(())
        })
        .await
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
        let (tenant, id, error) = (tenant.clone(), id.clone(), error.cloned());
        self.write(move |tx| {
            let Some(Stored { mut experiment, .. }) = read(tx, &tenant, &id)? else {
                return Ok(false);
            };
            if experiment.status != from {
                return Ok(false);
            }
            experiment.apply_transition(to, error, Timestamp::now());
            write_record(tx, &experiment)?;
            Ok(true)
        })
        .await
    }

    async fn update_experiment_summary(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        summary: &ExperimentSummary,
    ) -> Result<bool> {
        let (tenant, id, summary) = (tenant.clone(), id.clone(), summary.clone());
        self.write(move |tx| match read(tx, &tenant, &id)? {
            Some(Stored { mut experiment, .. })
                if experiment.status == ExperimentStatus::Running =>
            {
                experiment.summary = summary;
                write_record(tx, &experiment)?;
                Ok(true)
            }
            _ => Ok(false),
        })
        .await
    }

    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.write(move |tx| {
            let Stored { mut experiment, .. } =
                read(tx, &tenant, &id)?.ok_or_else(|| Error::not_found("experiment", &id))?;
            experiment.cancel_requested = true;
            write_record(tx, &experiment)
        })
        .await
    }

    async fn claim_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<ExperimentClaimOutcome> {
        let (tenant, id, owner) = (tenant.clone(), id.clone(), owner.clone());
        self.write(move |tx| {
            let stored =
                read(tx, &tenant, &id)?.ok_or_else(|| Error::not_found("experiment", &id))?;
            if stored.experiment.status.is_terminal() {
                return Ok(ExperimentClaimOutcome::Finished);
            }
            let now = Timestamp::now();
            if let Some(lease) = stored.lease
                && lease.owner != owner
                && lease.expires_at > now
            {
                return Ok(ExperimentClaimOutcome::Held(lease));
            }
            let lease = ExperimentLease::new(id, owner, ttl.expires_at(now));
            write_lease(tx, &tenant, &lease)?;
            Ok(ExperimentClaimOutcome::Claimed(lease))
        })
        .await
    }

    async fn renew_experiment_claim(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
        owner: &WorkerId,
        ttl: ClaimTtl,
    ) -> Result<bool> {
        let (tenant, id, owner) = (tenant.clone(), id.clone(), owner.clone());
        self.write(move |tx| {
            let Some(stored) = read(tx, &tenant, &id)? else {
                return Ok(false);
            };
            let now = Timestamp::now();
            let holds = stored
                .lease
                .is_some_and(|lease| lease.owner == owner && lease.expires_at > now);
            if stored.experiment.status.is_terminal() || !holds {
                return Ok(false);
            }
            write_lease(
                tx,
                &tenant,
                &ExperimentLease::new(id, owner, ttl.expires_at(now)),
            )?;
            Ok(true)
        })
        .await
    }

    async fn list_lapsed_experiments(
        &self,
        grace: Duration,
        limit: u32,
    ) -> Result<Vec<(TenantId, ExperimentId)>> {
        let grace = lapse_grace(grace)?;
        check_experiment_limit(limit)?;
        let cutoff = Timestamp::now().as_millis().saturating_sub(grace);
        self.call(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT tenant_id, id FROM krusta_experiments \
                     WHERE status IN ('pending', 'running') \
                     AND COALESCE(lease_expires_at, created_at) <= ?1 \
                     ORDER BY COALESCE(lease_expires_at, created_at), tenant_id, id LIMIT ?2",
                )
                .map_err(Error::backend)?;
            let mut rows = stmt
                .query(params![cutoff, i64::from(limit)])
                .map_err(Error::backend)?;
            collect_rows(&mut rows, |row| {
                Ok((
                    decode_stored::<TenantId>(get(row, 0)?, "tenant id", "SQLite")?,
                    decode_stored::<ExperimentId>(get(row, 1)?, "experiment id", "SQLite")?,
                ))
            })
        })
        .await
    }

    async fn get_experiment(
        &self,
        tenant: &TenantId,
        id: &ExperimentId,
    ) -> Result<Option<Experiment>> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.call(move |conn| Ok(read(conn, &tenant, &id)?.map(|stored| stored.experiment)))
            .await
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
        let mut sql = String::from("SELECT record FROM krusta_experiments WHERE tenant_id = ?");
        let mut values = vec![SqlValue::from(tenant.as_str().to_owned())];
        if let Some(dataset) = dataset {
            sql.push_str(" AND dataset_id = ?");
            values.push(SqlValue::from(dataset.as_str().to_owned()));
        }
        if let Some(cursor) = &cursor {
            // `created_at < ? OR (created_at = ? AND id > ?)`, with a leading range.
            sql.push_str(" AND created_at <= ? AND (created_at < ? OR id > ?)");
            values.push(SqlValue::from(cursor.created_at.as_millis()));
            values.push(SqlValue::from(cursor.created_at.as_millis()));
            values.push(SqlValue::from(cursor.id.as_str().to_owned()));
        }
        sql.push_str(" ORDER BY created_at DESC, id LIMIT ?");
        values.push(SqlValue::from(page.limit_plus_one()));
        let rows = self
            .call(move |conn| {
                let mut stmt = conn.prepare(&sql).map_err(Error::backend)?;
                let mut rows = stmt
                    .query(params_from_iter(values))
                    .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    from_json::<Experiment>(&get::<String>(row, 0)?, "experiment")
                })
            })
            .await?;
        let (items, next_cursor) =
            page.split_overfetch(rows, |last| ExperimentCursor::after(last).to_string());
        Ok(Page { items, next_cursor })
    }

    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_experiment_results WHERE tenant_id = ?1 AND experiment_id = ?2",
                params![tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            tx.execute(
                "DELETE FROM krusta_experiments WHERE tenant_id = ?1 AND id = ?2",
                params![tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64> {
        let (record, output) = result_columns(result)?;
        let (tenant, id, item) = (
            tenant.clone(),
            result.experiment_id.clone(),
            result.item_id.clone(),
        );
        let trace = result.trace_id.clone();
        self.write(move |tx| {
            let row: Option<(String, i64)> = tx
                .query_row(
                    "SELECT status, last_seq FROM krusta_experiments \
                     WHERE tenant_id = ?1 AND id = ?2",
                    params![tenant.as_str(), id.as_str()],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .map_err(Error::backend)?;
            let (status, last_seq) = row.ok_or_else(|| Error::not_found("experiment", &id))?;
            let status = decode_status(status)?;
            if status.is_terminal() {
                return Err(Error::conflict(format!(
                    "experiment `{id}` is {}",
                    status.as_str()
                )));
            }
            let seq = stored_seq(last_seq)?
                .checked_add(1)
                .ok_or_else(|| Error::internal("experiment result sequence overflowed"))?;
            tx.execute(
                "UPDATE krusta_experiments SET last_seq = ?3 WHERE tenant_id = ?1 AND id = ?2",
                params![tenant.as_str(), id.as_str(), sql_seq(seq)?],
            )
            .map_err(Error::backend)?;
            // The stored record keeps `seq` 0: the column is the source of truth.
            tx.execute(
                "INSERT OR REPLACE INTO krusta_experiment_results \
                 (tenant_id, experiment_id, item_id, seq, trace_id, record, output) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    tenant.as_str(),
                    id.as_str(),
                    item.as_str(),
                    sql_seq(seq)?,
                    trace.as_ref().map(TraceId::as_str),
                    record,
                    output,
                ],
            )
            .map_err(Error::backend)?;
            Ok(seq)
        })
        .await
    }

    async fn list_item_results(
        &self,
        tenant: &TenantId,
        experiment: &ExperimentId,
        page: &PageRequest,
    ) -> Result<Page<ItemResult>> {
        let cursor = page.cursor.as_deref().map(item_cursor).transpose()?;
        let (tenant, experiment) = (tenant.clone(), experiment.clone());
        let limit = page.limit_plus_one();
        let rows = self
            .call(move |conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT record, output, seq FROM krusta_experiment_results \
                         WHERE tenant_id = ?1 AND experiment_id = ?2 AND item_id > ?3 \
                         ORDER BY item_id LIMIT ?4",
                    )
                    .map_err(Error::backend)?;
                let after = cursor.as_ref().map_or("", DatasetItemId::as_str);
                let mut rows = stmt
                    .query(params![tenant.as_str(), experiment.as_str(), after, limit])
                    .map_err(Error::backend)?;
                // Each result counts at the length of its stored record and output
                // against the page's byte budget.
                let read = with_seq(true);
                collect_sized_rows(&mut rows, |row| {
                    let size = text_len(row, 0)? + text_len(row, 1)?;
                    Ok((read(row)?, size))
                })
            })
            .await?;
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
        let (tenant, experiment) = (tenant.clone(), experiment.clone());
        let after = i64::try_from(after_seq).unwrap_or(i64::MAX);
        self.call(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT record, output, seq FROM krusta_experiment_results \
                     WHERE tenant_id = ?1 AND experiment_id = ?2 AND seq > ?3 \
                     ORDER BY seq LIMIT ?4",
                )
                .map_err(Error::backend)?;
            let mut rows = stmt
                .query(params![
                    tenant.as_str(),
                    experiment.as_str(),
                    after,
                    i64::from(limit)
                ])
                .map_err(Error::backend)?;
            collect_rows(&mut rows, with_seq(true))
        })
        .await
    }

    async fn purge_item_results(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<PurgedResults> {
        let (tenant, dataset, item) = (tenant.clone(), dataset.clone(), item.clone());
        self.write(move |tx| {
            tx.execute(
                "INSERT OR IGNORE INTO krusta_experiment_tombstones \
                 (tenant_id, dataset_id, item_id, trace_id) \
                 SELECT r.tenant_id, ?2, r.item_id, r.trace_id \
                 FROM krusta_experiment_results r JOIN krusta_experiments e \
                 ON e.tenant_id = r.tenant_id AND e.id = r.experiment_id \
                 WHERE r.tenant_id = ?1 AND e.dataset_id = ?2 AND r.item_id = ?3 \
                 AND r.trace_id IS NOT NULL",
                params![tenant.as_str(), dataset.as_str(), item.as_str()],
            )
            .map_err(Error::backend)?;
            tx.execute(
                "DELETE FROM krusta_experiment_results WHERE tenant_id = ?1 AND item_id = ?3 \
                 AND experiment_id IN (SELECT id FROM krusta_experiments \
                 WHERE tenant_id = ?1 AND dataset_id = ?2)",
                params![tenant.as_str(), dataset.as_str(), item.as_str()],
            )
            .map_err(Error::backend)?;
            tombstone(tx, &tenant, &dataset, &item)
        })
        .await
    }

    async fn drop_purge_tombstones(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        item: &DatasetItemId,
    ) -> Result<()> {
        let (tenant, dataset, item) = (tenant.clone(), dataset.clone(), item.clone());
        self.write(move |tx| {
            tx.execute(
                "DELETE FROM krusta_experiment_tombstones \
                 WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3",
                params![tenant.as_str(), dataset.as_str(), item.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn compare_experiments(
        &self,
        tenant: &TenantId,
        baseline: &ExperimentId,
        others: &[ExperimentId],
        page: &PageRequest,
    ) -> Result<ExperimentComparison> {
        check_compared(baseline, others)?;
        let ids: Vec<ExperimentId> = std::iter::once(baseline).chain(others).cloned().collect();
        let (tenant, page) = (tenant.clone(), page.clone());
        // One read transaction, so every list is of the same moment.
        let (experiments, results) = self
            .call(move |conn| {
                let tx = conn.transaction().map_err(Error::backend)?;
                let mut experiments = Vec::with_capacity(ids.len());
                let mut results = Vec::with_capacity(ids.len());
                for id in &ids {
                    let stored = read(&tx, &tenant, id)?
                        .ok_or_else(|| Error::not_found("experiment", id))?;
                    experiments.push(stored.experiment);
                    results.push(all_results(&tx, &tenant, id)?);
                }
                drop(tx);
                Ok((experiments, results))
            })
            .await?;
        // CPU work over every result: on the blocking pool, without the connection lock.
        tokio::task::spawn_blocking(move || {
            ExperimentComparison::compute(experiments, &results, &page)
        })
        .await
        .map_err(|err| Error::internal("the comparison task failed").with_source(err))?
    }
}

/// Reads a result row (`record`, `output`, `seq`) and sets its `seq` from the column.
fn with_seq(with_output: bool) -> impl Fn(&Row<'_>) -> Result<ItemResult> {
    move |row| {
        let mut result = read_result(row, with_output)?;
        result.seq = stored_seq(get::<i64>(row, 2)?)?;
        Ok(result)
    }
}

/// The length in bytes of the text in column `index` of `row`, without copying it; 0 for
/// `NULL`.
fn text_len(row: &Row<'_>, index: usize) -> Result<usize> {
    let value = row.get_ref(index).map_err(Error::backend)?;
    Ok(value
        .as_bytes_or_null()
        .map_err(Error::backend)?
        .map_or(0, <[u8]>::len))
}

/// A `seq` read back from a column; a negative one is corrupt data.
fn stored_seq(seq: i64) -> Result<u64> {
    u64::try_from(seq).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt experiment seq in SQLite").with_source(err)
    })
}

/// A `seq` as SQLite stores it.
fn sql_seq(seq: u64) -> Result<i64> {
    i64::try_from(seq)
        .map_err(|err| Error::internal("experiment result sequence overflowed").with_source(err))
}

/// The `status` column. A name this version does not know reads as `unknown`, which is
/// terminal, like the record's; anything that is not a name at all is corrupt.
fn decode_status(status: String) -> Result<ExperimentStatus> {
    serde_json::from_value(Value::String(status)).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt experiment status in SQLite").with_source(err)
    })
}

#[cfg(test)]
mod tests {
    use krusta_core::ErrorCode;
    use krusta_core::dataset::DatasetVersion;
    use krusta_core::experiment::{CreateExperimentRequest, ExperimentTarget, ItemStatus};
    use krusta_core::id::{AgentId, ScorerName};

    use super::*;

    fn experiment(tenant: &TenantId) -> Experiment {
        let request = CreateExperimentRequest::new(
            "corrupt",
            DatasetId::try_from("ds_1").unwrap(),
            ExperimentTarget::agent(AgentId::try_from("support").unwrap()),
            vec![ScorerName::try_from("exact_match").unwrap()],
        );
        Experiment::from_request(
            tenant.clone(),
            ExperimentId::try_from("exp_1").unwrap(),
            request,
            DatasetVersion::FIRST,
        )
    }

    async fn corrupt(store: &SqliteStore, sql: &'static str) {
        store
            .call(move |conn| conn.execute(sql, []).map_err(Error::backend))
            .await
            .unwrap();
    }

    fn assert_backend<T: std::fmt::Debug>(result: Result<T>) {
        let err = result.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend, "{err}");
        assert!(std::error::Error::source(&err).is_some());
    }

    #[tokio::test]
    async fn corrupt_stored_rows_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let stored = experiment(&tenant);
        store.create_experiment(&stored).await.unwrap();
        let mut result = ItemResult::new(
            stored.id.clone(),
            DatasetItemId::try_from("dsi_1").unwrap(),
            DatasetVersion::FIRST,
            ItemStatus::Completed,
        );
        result.output = Some(serde_json::json!("an answer"));
        store.put_item_result(&tenant, &result).await.unwrap();
        let page = PageRequest::first(10);

        corrupt(
            &store,
            "UPDATE krusta_experiment_results SET output = 'not json'",
        )
        .await;
        assert_backend(store.list_item_results(&tenant, &stored.id, &page).await);
        corrupt(
            &store,
            "UPDATE krusta_experiment_results SET record = 'not json'",
        )
        .await;
        assert_backend(store.item_results_since(&tenant, &stored.id, 0, 10).await);

        corrupt(
            &store,
            "UPDATE krusta_experiments SET lease_owner = 'not a worker id!', lease_expires_at = 1",
        )
        .await;
        assert_backend(store.get_experiment(&tenant, &stored.id).await);
        corrupt(&store, "UPDATE krusta_experiments SET record = 'not json'").await;
        assert_backend(store.list_experiments(&tenant, None, &page).await);
        corrupt(&store, "UPDATE krusta_experiments SET last_seq = -1").await;
        assert_backend(store.put_item_result(&tenant, &result).await);
    }

    #[tokio::test]
    async fn outputs_are_stored_apart_and_left_out_of_comparisons() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let base = experiment(&tenant);
        let mut other = experiment(&tenant);
        other.id = ExperimentId::try_from("exp_2").unwrap();
        for stored in [&base, &other] {
            store.create_experiment(stored).await.unwrap();
        }
        let mut result = ItemResult::new(
            base.id.clone(),
            DatasetItemId::try_from("dsi_1").unwrap(),
            DatasetVersion::FIRST,
            ItemStatus::Completed,
        );
        result.output = Some(serde_json::json!({"answer": 42}));
        let seq = store.put_item_result(&tenant, &result).await.unwrap();

        let (record, output): (String, Option<String>) = store
            .call(|conn| {
                conn.query_row(
                    "SELECT record, output FROM krusta_experiment_results",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .map_err(Error::backend)
            })
            .await
            .unwrap();
        assert!(!record.contains("answer"), "{record}");
        assert_eq!(output.as_deref(), Some(r#"{"answer":42}"#));

        let page = PageRequest::first(10);
        let listed = store
            .list_item_results(&tenant, &base.id, &page)
            .await
            .unwrap();
        result.seq = seq;
        assert_eq!(listed.items, [result.clone()]);
        let compared = store
            .compare_experiments(&tenant, &base.id, std::slice::from_ref(&other.id), &page)
            .await
            .unwrap();
        let row = &compared.items.items[0];
        let first = row.results[0].as_ref().expect("the baseline ran the item");
        assert_eq!((first.output.as_ref(), first.seq), (None, seq));
    }
}
