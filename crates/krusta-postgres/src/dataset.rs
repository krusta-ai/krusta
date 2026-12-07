//! [`DatasetStore`] for [`PostgresStore`] (RFC 0017): datasets in `krusta_datasets`, items
//! in `krusta_dataset_items`, their revisions in `krusta_dataset_revisions` and versions in
//! `krusta_dataset_versions`.
//!
//! Every change runs in one transaction that first locks the dataset row
//! (`SELECT ... FOR UPDATE`), so writes to a dataset are serialized, each gets the next
//! version, and any error rolls the whole change back. Items are validated, built and
//! serialized, and stored item revisions are decoded, on the blocking thread pool (rule
//! 13); writes go out in chunks inside the transaction. A large import holds the dataset
//! row lock while it runs, so a concurrent write to the same dataset may wait for it until
//! the pool's statement timeout and answer `timeout`. Item search runs in Rust with
//! [`ItemFilter::matches`] over the items in id order, so it gives exactly the answer of
//! every other backend.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use deadpool_postgres::Transaction;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    MAX_DATASET_ITEM_BYTES, MAX_ITEMS, NewDataset, NewItem, PurgedSources, VersionInfo,
    item_cursor, name_cursor, version_cursor,
};
use krusta_core::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
use krusta_core::page::{Page, PageRequest};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Json;

use crate::{PostgresStore, db_error, get, pool_error};

/// Most items one `INSERT` writes.
const CHUNK_ITEMS: usize = 1000;
/// Most bytes of item records one `INSERT` carries, well below the 1 GiB message limit.
const CHUNK_BYTES: usize = 64 * 1024 * 1024;
/// Rows `list_items` reads per round trip while it looks for matching items.
const SCAN_BATCH: i64 = 100;

/// A number as Postgres stores it. Versions, counts and sizes stay far below `i64::MAX`,
/// so this only fails on a bug.
fn int(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|err| {
        Error::new(ErrorCode::Internal, format!("{value} is above i64::MAX")).with_source(err)
    })
}

/// A stored count or size; a negative one is corrupt data.
fn count(value: i64, what: &str) -> Result<u64> {
    u64::try_from(value).map_err(|err| {
        Error::new(ErrorCode::Backend, format!("corrupt {what} in Postgres")).with_source(err)
    })
}

/// A stored version.
fn version(value: i64) -> Result<DatasetVersion> {
    DatasetVersion::try_from(count(value, "dataset version")?).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt dataset version in Postgres").with_source(err)
    })
}

/// A unique index that a concurrent create or rename hit first is a `conflict`.
fn unique_error(err: tokio_postgres::Error, what: &str) -> Error {
    if err.code() == Some(&SqlState::UNIQUE_VIOLATION) {
        Error::conflict(what.to_owned()).with_source(err)
    } else {
        db_error(err)
    }
}

/// Runs CPU-heavy work on the blocking thread pool.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work).await.map_err(|err| {
        Error::internal("dataset work on the blocking pool failed").with_source(err)
    })?
}

/// Keeps the code of `err` and names the item's index.
fn at_index(index: usize, err: Error) -> Error {
    Error::new(err.code(), format!("item {index}: {}", err.message())).with_source(err)
}

/// The item of a stored revision, read as text; text that does not decode, or a revision
/// without an item where one is expected, is corrupt data.
fn decode_item(record: &str) -> Result<DatasetItem> {
    decode_revision(record)?
        .item
        .ok_or_else(|| Error::new(ErrorCode::Backend, "corrupt item revision in Postgres"))
}

/// A stored revision, read as text; text that does not decode is corrupt data.
fn decode_revision(record: &str) -> Result<ItemRevision> {
    serde_json::from_str(record).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt item revision in Postgres").with_source(err)
    })
}

/// A dataset row: the record and the bytes of its items at the latest version.
struct Stored {
    dataset: Dataset,
    bytes: u64,
}

/// Reads the dataset row, locking it for the rest of the transaction when `lock`.
async fn read_dataset(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &DatasetId,
    lock: bool,
) -> Result<Option<Stored>> {
    let sql = if lock {
        "SELECT record, item_bytes FROM krusta_datasets \
         WHERE tenant_id = $1 AND id = $2 FOR UPDATE"
    } else {
        "SELECT record, item_bytes FROM krusta_datasets WHERE tenant_id = $1 AND id = $2"
    };
    let row = tx
        .query_opt(sql, &[&tenant.as_str(), &id.as_str()])
        .await
        .map_err(db_error)?;
    row.map(|row| {
        let Json(dataset): Json<Dataset> = get(&row, 0)?;
        Ok(Stored {
            dataset,
            bytes: count(get(&row, 1)?, "dataset item bytes")?,
        })
    })
    .transpose()
}

/// The dataset, or `not_found`.
async fn require(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    id: &DatasetId,
    lock: bool,
) -> Result<Stored> {
    read_dataset(tx, tenant, id, lock)
        .await?
        .ok_or_else(|| Error::not_found("dataset", id))
}

/// Writes the record, name and byte count of `stored` back to its row.
async fn save_dataset(tx: &Transaction<'_>, stored: &Stored) -> Result<()> {
    let dataset = &stored.dataset;
    tx.execute(
        "UPDATE krusta_datasets SET name = $3, item_bytes = $4, record = $5 \
         WHERE tenant_id = $1 AND id = $2",
        &[
            &dataset.tenant_id.as_str(),
            &dataset.id.as_str(),
            &dataset.name.as_str(),
            &int(stored.bytes)?,
            &Json(dataset),
        ],
    )
    .await
    .map_err(|err| unique_error(err, "a dataset with this name exists"))?;
    Ok(())
}

/// The version a read of `requested` resolves to; `Ok(None)` for the latest version of a
/// dataset with none yet.
fn resolve(dataset: &Dataset, requested: Option<DatasetVersion>) -> Result<Option<DatasetVersion>> {
    let latest = dataset.latest_version;
    match requested {
        None => Ok(latest),
        Some(v) if latest.is_some_and(|latest| v <= latest) => Ok(Some(v)),
        Some(v) => Err(Error::invalid_input(format!(
            "dataset `{}` has no version {v}",
            dataset.id
        ))),
    }
}

/// Whether the item has a row, and whether it is hidden.
async fn item_row(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    dataset: &DatasetId,
    item: &DatasetItemId,
) -> Result<Option<bool>> {
    let row = tx
        .query_opt(
            "SELECT hidden FROM krusta_dataset_items \
             WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3",
            &[&tenant.as_str(), &dataset.as_str(), &item.as_str()],
        )
        .await
        .map_err(db_error)?;
    row.map(|row| get(&row, 0)).transpose()
}

/// The sizes of the items among `ids` that are visible and present at the latest version
/// of `stored`.
async fn latest_sizes(
    tx: &Transaction<'_>,
    stored: &Stored,
    ids: &[&str],
) -> Result<HashMap<String, u64>> {
    let Some(latest) = stored.dataset.latest_version else {
        return Ok(HashMap::new());
    };
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = tx
        .query(
            "SELECT DISTINCT ON (r.item_id) r.item_id, r.deleted, r.size \
             FROM krusta_dataset_items i JOIN krusta_dataset_revisions r \
               ON r.tenant_id = i.tenant_id AND r.dataset_id = i.dataset_id \
              AND r.item_id = i.item_id \
             WHERE i.tenant_id = $1 AND i.dataset_id = $2 AND i.item_id = ANY($3::text[]) \
               AND NOT i.hidden AND r.version <= $4 \
             ORDER BY r.item_id, r.version DESC",
            &[
                &stored.dataset.tenant_id.as_str(),
                &stored.dataset.id.as_str(),
                &ids,
                &int(latest.get())?,
            ],
        )
        .await
        .map_err(db_error)?;
    let mut sizes = HashMap::new();
    for row in rows {
        let deleted: bool = get(&row, 1)?;
        if !deleted {
            sizes.insert(get(&row, 0)?, count(get(&row, 2)?, "item size")?);
        }
    }
    Ok(sizes)
}

/// One item of a write, built and serialized on the blocking pool.
struct Built {
    id: DatasetItemId,
    /// Whether it updates an item the caller named, rather than creating one.
    update: bool,
    deleted: bool,
    size: u64,
    /// The `ItemRevision` as JSON.
    record: String,
}

/// Builds the revisions of `upsert` at `version`; the first failure keeps its code and
/// names the item's index.
fn build(
    dataset: &DatasetId,
    upsert: Vec<NewItem>,
    keep_ids: bool,
    version: DatasetVersion,
    now: Timestamp,
) -> Result<Vec<Built>> {
    upsert
        .into_iter()
        .enumerate()
        .map(|(index, new)| {
            let at = |err| at_index(index, err);
            let update = new.id.is_some() && !keep_ids;
            let id = new.id.clone().unwrap_or_else(DatasetItemId::generate);
            let item = DatasetItem::from_new(new, id.clone(), dataset.clone(), version, now)
                .map_err(at)?;
            let size = u64::try_from(item.serialized_len().map_err(at)?).unwrap_or(u64::MAX);
            let revision = if update {
                ItemRevision::updated(item)
            } else {
                ItemRevision::created(item)
            };
            let record = serde_json::to_string(&revision).map_err(|err| {
                Error::internal("cannot serialize an item revision").with_source(err)
            })?;
            Ok(Built {
                id,
                update,
                deleted: false,
                size,
                record,
            })
        })
        .collect()
}

/// Inserts the revisions in `built` as `version`, in chunks.
async fn insert_revisions(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    dataset: &DatasetId,
    version: DatasetVersion,
    built: &[Built],
) -> Result<()> {
    let version = int(version.get())?;
    let mut start = 0;
    while start < built.len() {
        let mut end = start;
        let mut bytes = 0;
        while end < built.len()
            && end - start < CHUNK_ITEMS
            && (end == start || bytes + built[end].record.len() <= CHUNK_BYTES)
        {
            bytes += built[end].record.len();
            end += 1;
        }
        let chunk = &built[start..end];
        let ids: Vec<&str> = chunk.iter().map(|b| b.id.as_str()).collect();
        let deleted: Vec<bool> = chunk.iter().map(|b| b.deleted).collect();
        let sizes = chunk
            .iter()
            .map(|b| int(b.size))
            .collect::<Result<Vec<i64>>>()?;
        let records: Vec<&str> = chunk.iter().map(|b| b.record.as_str()).collect();
        tx.execute(
            "INSERT INTO krusta_dataset_revisions \
             (tenant_id, dataset_id, item_id, version, deleted, size, record) \
             SELECT $1, $2, t.item_id, $3, t.deleted, t.size, t.record::json \
             FROM unnest($4::text[], $5::bool[], $6::bigint[], $7::text[]) \
               AS t(item_id, deleted, size, record)",
            &[
                &tenant.as_str(),
                &dataset.as_str(),
                &version,
                &ids,
                &deleted,
                &sizes,
                &records,
            ],
        )
        .await
        .map_err(db_error)?;
        start = end;
    }
    Ok(())
}

/// Inserts one row per created item, in chunks; an id the dataset already has is a
/// `conflict`.
async fn insert_items(
    tx: &Transaction<'_>,
    tenant: &TenantId,
    dataset: &DatasetId,
    created: &[&str],
) -> Result<()> {
    for chunk in created.chunks(CHUNK_ITEMS) {
        let inserted = tx
            .execute(
                "INSERT INTO krusta_dataset_items (tenant_id, dataset_id, item_id) \
                 SELECT $1, $2, unnest($3::text[]) ON CONFLICT DO NOTHING",
                &[&tenant.as_str(), &dataset.as_str(), &chunk],
            )
            .await
            .map_err(db_error)?;
        if inserted != chunk.len() as u64 {
            return Err(Error::conflict(
                "an item of the write already exists in the dataset",
            ));
        }
    }
    Ok(())
}

/// One write as `version`, inside the caller's transaction (the dataset row locked):
/// checks every rule that needs the store, then writes items, revisions, the version and
/// the dataset row.
async fn apply(
    tx: &Transaction<'_>,
    mut stored: Stored,
    mut built: Vec<Built>,
    delete: &[DatasetItemId],
    version: DatasetVersion,
    now: Timestamp,
) -> Result<()> {
    let tenant = stored.dataset.tenant_id.clone();
    let dataset = stored.dataset.id.clone();
    let named: Vec<&str> = built
        .iter()
        .filter(|b| b.update)
        .map(|b| b.id.as_str())
        .chain(delete.iter().map(DatasetItemId::as_str))
        .collect();
    let sizes = latest_sizes(tx, &stored, &named).await?;
    let mut items = stored.dataset.item_count;
    let mut bytes = stored.bytes;
    let mut created = Vec::new();
    for entry in &built {
        if entry.update {
            let old = sizes
                .get(entry.id.as_str())
                .ok_or_else(|| Error::not_found("dataset item", &entry.id))?;
            bytes = bytes.saturating_sub(*old);
        } else {
            items += 1;
            created.push(entry.id.as_str());
        }
        bytes = bytes.saturating_add(entry.size);
    }
    for id in delete {
        let old = sizes
            .get(id.as_str())
            .ok_or_else(|| Error::not_found("dataset item", id))?;
        bytes = bytes.saturating_sub(*old);
        items = items.saturating_sub(1);
    }
    if items > MAX_ITEMS {
        return Err(Error::invalid_input(format!(
            "a dataset holds at most {MAX_ITEMS} items"
        )));
    }
    if bytes > MAX_DATASET_ITEM_BYTES {
        return Err(Error::invalid_input(format!(
            "a dataset holds at most {MAX_DATASET_ITEM_BYTES} bytes of items"
        )));
    }

    insert_items(tx, &tenant, &dataset, &created).await?;
    let deleted = serde_json::to_string(&ItemRevision::deleted(version))
        .map_err(|err| Error::internal("cannot serialize an item revision").with_source(err))?;
    let changed = u64::try_from(built.len() + delete.len()).unwrap_or(u64::MAX);
    built.extend(delete.iter().map(|id| Built {
        id: id.clone(),
        update: false,
        deleted: true,
        size: 0,
        record: deleted.clone(),
    }));
    insert_revisions(tx, &tenant, &dataset, version, &built).await?;
    tx.execute(
        "INSERT INTO krusta_dataset_versions \
         (tenant_id, dataset_id, version, created_at, changed) VALUES ($1, $2, $3, $4, $5)",
        &[
            &tenant.as_str(),
            &dataset.as_str(),
            &int(version.get())?,
            &now.as_millis(),
            &int(changed)?,
        ],
    )
    .await
    .map_err(db_error)?;
    stored.dataset.latest_version = Some(version);
    stored.dataset.item_count = items;
    stored.dataset.updated_at = now;
    stored.bytes = bytes;
    save_dataset(tx, &stored).await
}

/// Takes the item out of the counts of `stored` when it is visible at the latest version.
async fn uncount(tx: &Transaction<'_>, stored: &mut Stored, item: &DatasetItemId) -> Result<()> {
    let sizes = latest_sizes(tx, stored, &[item.as_str()]).await?;
    if let Some(size) = sizes.get(item.as_str()) {
        stored.dataset.item_count = stored.dataset.item_count.saturating_sub(1);
        stored.bytes = stored.bytes.saturating_sub(*size);
        save_dataset(tx, stored).await?;
    }
    Ok(())
}

/// The page of `rows` (fetched with one extra) and the cursor of the next one.
fn paged<T>(page: &PageRequest, rows: Vec<T>, cursor_of: impl FnOnce(&T) -> String) -> Page<T> {
    let (items, next_cursor) = page.split_overfetch(rows, cursor_of);
    Page { items, next_cursor }
}

/// Opens a connection and a transaction, runs `$body` with `$tx` bound to it and commits
/// when the body succeeds; on an error, or when the future is dropped, the transaction
/// rolls back.
macro_rules! in_transaction {
    ($store:expr, $tx:ident, $body:block) => {{
        let mut client = $store.pool().get().await.map_err(pool_error)?;
        let transaction = client.transaction().await.map_err(db_error)?;
        let value: Result<_> = {
            let $tx = &transaction;
            async move $body.await
        };
        let value = value?;
        transaction.commit().await.map_err(db_error)?;
        Ok::<_, Error>(value)
    }};
}

#[async_trait]
impl DatasetStore for PostgresStore {
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset> {
        new.validate()?;
        let dataset = Dataset::create(
            tenant.clone(),
            DatasetId::generate(),
            new.clone(),
            Timestamp::now(),
        )?;
        let client = self.pool().get().await.map_err(pool_error)?;
        let inserted = client
            .execute(
                "INSERT INTO krusta_datasets (tenant_id, id, name, item_bytes, record) \
                 VALUES ($1, $2, $3, 0, $4) ON CONFLICT DO NOTHING",
                &[
                    &dataset.tenant_id.as_str(),
                    &dataset.id.as_str(),
                    &dataset.name.as_str(),
                    &Json(&dataset),
                ],
            )
            .await
            .map_err(db_error)?;
        if inserted == 0 {
            return Err(Error::conflict(format!(
                "a dataset named `{}` exists",
                dataset.name
            )));
        }
        Ok(dataset)
    }

    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let row = client
            .query_opt(
                "SELECT record FROM krusta_datasets WHERE tenant_id = $1 AND id = $2",
                &[&tenant.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
        row.map(|row| get::<Json<Dataset>>(&row, 0).map(|Json(d)| d))
            .transpose()
    }

    async fn get_dataset_by_name(
        &self,
        tenant: &TenantId,
        name: &DatasetName,
    ) -> Result<Option<Dataset>> {
        let client = self.pool().get().await.map_err(pool_error)?;
        let row = client
            .query_opt(
                "SELECT record FROM krusta_datasets WHERE tenant_id = $1 AND name = $2",
                &[&tenant.as_str(), &name.as_str()],
            )
            .await
            .map_err(db_error)?;
        row.map(|row| get::<Json<Dataset>>(&row, 0).map(|Json(d)| d))
            .transpose()
    }

    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>> {
        let after = page.cursor.as_deref().map(name_cursor).transpose()?;
        let after = after.as_ref().map_or("", DatasetName::as_str);
        let client = self.pool().get().await.map_err(pool_error)?;
        let rows = client
            .query(
                "SELECT record FROM krusta_datasets WHERE tenant_id = $1 AND name > $2 \
                 ORDER BY name LIMIT $3",
                &[&tenant.as_str(), &after, &page.limit_plus_one()],
            )
            .await
            .map_err(db_error)?;
        let datasets = rows
            .iter()
            .map(|row| get::<Json<Dataset>>(row, 0).map(|Json(d)| d))
            .collect::<Result<Vec<_>>>()?;
        Ok(paged(page, datasets, |dataset| dataset.name.to_string()))
    }

    async fn update_dataset(
        &self,
        tenant: &TenantId,
        id: &DatasetId,
        patch: &DatasetPatch,
    ) -> Result<Dataset> {
        in_transaction!(self, tx, {
            let mut stored = require(tx, tenant, id, true).await?;
            patch.validate()?;
            if let Some(name) = &patch.name {
                let owner = tx
                    .query_opt(
                        "SELECT id FROM krusta_datasets WHERE tenant_id = $1 AND name = $2",
                        &[&tenant.as_str(), &name.as_str()],
                    )
                    .await
                    .map_err(db_error)?;
                if let Some(owner) = owner
                    && get::<String>(&owner, 0)? != id.as_str()
                {
                    return Err(Error::conflict(format!("a dataset named `{name}` exists")));
                }
            }
            stored.dataset.apply(patch.clone(), Timestamp::now())?;
            save_dataset(tx, &stored).await?;
            Ok(stored.dataset)
        })
    }

    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()> {
        in_transaction!(self, tx, {
            // The dataset row goes first: that waits for a write holding its lock, and
            // the deletes after it then see every row that write committed.
            for sql in [
                "DELETE FROM krusta_datasets WHERE tenant_id = $1 AND id = $2",
                "DELETE FROM krusta_dataset_revisions WHERE tenant_id = $1 AND dataset_id = $2",
                "DELETE FROM krusta_dataset_items WHERE tenant_id = $1 AND dataset_id = $2",
                "DELETE FROM krusta_dataset_versions WHERE tenant_id = $1 AND dataset_id = $2",
            ] {
                tx.execute(sql, &[&tenant.as_str(), &id.as_str()])
                    .await
                    .map_err(db_error)?;
            }
            Ok(())
        })
    }

    async fn write_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        write: &ItemWrite,
    ) -> Result<DatasetVersion> {
        in_transaction!(self, tx, {
            let stored = require(tx, tenant, dataset, true).await?;
            let owned = write.clone();
            let owned = blocking(move || owned.validate().map(|()| owned)).await?;
            let latest = stored.dataset.latest_version;
            if let Some(expected) = owned.expected_version {
                let current = latest.map_or(0, DatasetVersion::get);
                if expected != current {
                    return Err(Error::conflict(format!(
                        "dataset `{dataset}` is at version {current}, not {expected}"
                    )));
                }
            }
            let version = latest.map_or(Ok(DatasetVersion::FIRST), DatasetVersion::next)?;
            let now = Timestamp::now();
            let id = dataset.clone();
            let upsert = owned.upsert;
            let built = blocking(move || build(&id, upsert, false, version, now)).await?;
            apply(tx, stored, built, &owned.delete, version, now).await?;
            Ok(version)
        })
    }

    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion> {
        in_transaction!(self, tx, {
            let stored = require(tx, tenant, dataset, true).await?;
            if stored.dataset.latest_version.is_some() {
                return Err(Error::conflict(format!(
                    "dataset `{dataset}` already has a version"
                )));
            }
            if u64::try_from(items.len()).unwrap_or(u64::MAX) > MAX_ITEMS {
                return Err(Error::invalid_input(format!(
                    "an import holds at most {MAX_ITEMS} items"
                )));
            }
            let version = DatasetVersion::FIRST;
            let now = Timestamp::now();
            let id = dataset.clone();
            let owned = items.to_vec();
            let built = blocking(move || {
                let mut seen = HashSet::new();
                for (index, item) in owned.iter().enumerate() {
                    item.validate().map_err(|err| at_index(index, err))?;
                    if let Some(id) = &item.id
                        && !seen.insert(id.clone())
                    {
                        return Err(Error::invalid_input(format!(
                            "item `{id}` appears twice in the import"
                        )));
                    }
                }
                build(&id, owned, true, version, now)
            })
            .await?;
            apply(tx, stored, built, &[], version, now).await?;
            Ok(version)
        })
    }

    async fn get_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>> {
        in_transaction!(self, tx, {
            let stored = require(tx, tenant, dataset, false).await?;
            let Some(at) = resolve(&stored.dataset, version)? else {
                return Ok(None);
            };
            let row = tx
                .query_opt(
                    "SELECT r.record::text FROM krusta_dataset_items i \
                         JOIN krusta_dataset_revisions r \
                           ON r.tenant_id = i.tenant_id AND r.dataset_id = i.dataset_id \
                          AND r.item_id = i.item_id \
                         WHERE i.tenant_id = $1 AND i.dataset_id = $2 AND i.item_id = $3 \
                           AND NOT i.hidden AND r.version <= $4 \
                         ORDER BY r.version DESC LIMIT 1",
                    &[
                        &tenant.as_str(),
                        &dataset.as_str(),
                        &id.as_str(),
                        &int(at.get())?,
                    ],
                )
                .await
                .map_err(db_error)?;
            let Some(row) = row else {
                return Ok(None);
            };
            let record: String = get(&row, 0)?;
            Ok(blocking(move || decode_revision(&record)).await?.item)
        })
    }

    async fn list_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>> {
        let limit = page.effective_limit();
        let items = in_transaction!(self, tx, {
            let stored = require(tx, tenant, dataset, false).await?;
            let at = resolve(&stored.dataset, version)?;
            filter.validate()?;
            let after = page.cursor.as_deref().map(item_cursor).transpose()?;
            let Some(at) = at else {
                return Ok(Vec::new());
            };
            let at = int(at.get())?;
            let mut last = after.map(|id| id.as_str().to_owned()).unwrap_or_default();
            let mut items = Vec::new();
            // Items in id order with the revision in force at `at`, read in batches;
            // the filter runs in Rust until a page and one more item match.
            loop {
                let rows = tx
                    .query(
                        "SELECT i.item_id, r.record::text FROM krusta_dataset_items i \
                                 CROSS JOIN LATERAL ( \
                                   SELECT deleted, record FROM krusta_dataset_revisions r \
                                   WHERE r.tenant_id = i.tenant_id \
                                     AND r.dataset_id = i.dataset_id \
                                     AND r.item_id = i.item_id AND r.version <= $4 \
                                   ORDER BY r.version DESC LIMIT 1) r \
                                 WHERE i.tenant_id = $1 AND i.dataset_id = $2 \
                                   AND NOT i.hidden AND i.item_id > $3 AND NOT r.deleted \
                                 ORDER BY i.item_id LIMIT $5",
                        &[&tenant.as_str(), &dataset.as_str(), &last, &at, &SCAN_BATCH],
                    )
                    .await
                    .map_err(db_error)?;
                let full = rows.len() == usize::try_from(SCAN_BATCH).unwrap_or(usize::MAX);
                let mut records = Vec::with_capacity(rows.len());
                for row in &rows {
                    last = get(row, 0)?;
                    records.push(get::<String>(row, 1)?);
                }
                let wanted = limit + 1 - items.len();
                let filter = filter.clone();
                let matched = blocking(move || {
                    let mut matched = Vec::new();
                    for record in records {
                        let item = decode_item(&record)?;
                        if filter.matches(&item) {
                            matched.push(item);
                            if matched.len() == wanted {
                                break;
                            }
                        }
                    }
                    Ok(matched)
                })
                .await?;
                items.extend(matched);
                if items.len() > limit {
                    return Ok(items);
                }
                if !full {
                    return Ok(items);
                }
            }
        })?;
        Ok(paged(page, items, |item| item.id.to_string()))
    }

    async fn item_history(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>> {
        let revisions = in_transaction!(self, tx, {
            require(tx, tenant, dataset, false).await?;
            let after = page.cursor.as_deref().map(version_cursor).transpose()?;
            if item_row(tx, tenant, dataset, id).await? != Some(false) {
                return Ok(Vec::new());
            }
            let after = after.map_or(Ok(0), |v| int(v.get()))?;
            let rows = tx
                .query(
                    "SELECT record::text FROM krusta_dataset_revisions \
                             WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3 \
                               AND version > $4 ORDER BY version LIMIT $5",
                    &[
                        &tenant.as_str(),
                        &dataset.as_str(),
                        &id.as_str(),
                        &after,
                        &page.limit_plus_one(),
                    ],
                )
                .await
                .map_err(db_error)?;
            let records = rows
                .iter()
                .map(|row| get::<String>(row, 0))
                .collect::<Result<Vec<_>>>()?;
            blocking(move || {
                records
                    .iter()
                    .map(|record| decode_revision(record))
                    .collect()
            })
            .await
        })?;
        Ok(paged(page, revisions, |revision| {
            revision.version.to_string()
        }))
    }

    async fn list_versions(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        page: &PageRequest,
    ) -> Result<Page<VersionInfo>> {
        let versions = in_transaction!(self, tx, {
            require(tx, tenant, dataset, false).await?;
            let before = page.cursor.as_deref().map(version_cursor).transpose()?;
            let before = before.map_or(Ok(i64::MAX), |v| int(v.get()))?;
            let rows = tx
                .query(
                    "SELECT version, created_at, changed FROM krusta_dataset_versions \
                             WHERE tenant_id = $1 AND dataset_id = $2 AND version < $3 \
                             ORDER BY version DESC LIMIT $4",
                    &[
                        &tenant.as_str(),
                        &dataset.as_str(),
                        &before,
                        &page.limit_plus_one(),
                    ],
                )
                .await
                .map_err(db_error)?;
            rows.iter()
                .map(|row| {
                    Ok(VersionInfo::new(
                        version(get(row, 0)?)?,
                        Timestamp(get(row, 1)?),
                        count(get(row, 2)?, "changed count")?,
                    ))
                })
                .collect()
        })?;
        Ok(paged(page, versions, |info| info.version.to_string()))
    }

    async fn hide_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<()> {
        in_transaction!(self, tx, {
            let Some(mut stored) = read_dataset(tx, tenant, dataset, true).await? else {
                return Ok(());
            };
            if item_row(tx, tenant, dataset, id).await? != Some(false) {
                return Ok(());
            }
            uncount(tx, &mut stored, id).await?;
            tx.execute(
                "UPDATE krusta_dataset_items SET hidden = TRUE \
                     WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3",
                &[&tenant.as_str(), &dataset.as_str(), &id.as_str()],
            )
            .await
            .map_err(db_error)?;
            Ok(())
        })
    }

    async fn purge_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<PurgedSources> {
        in_transaction!(self, tx, {
            let Some(mut stored) = read_dataset(tx, tenant, dataset, true).await? else {
                return Ok(PurgedSources::default());
            };
            if item_row(tx, tenant, dataset, id).await?.is_none() {
                return Ok(PurgedSources::default());
            }
            uncount(tx, &mut stored, id).await?;
            let rows = tx
                .query(
                    "SELECT record::text FROM krusta_dataset_revisions \
                     WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3 AND NOT deleted",
                    &[&tenant.as_str(), &dataset.as_str(), &id.as_str()],
                )
                .await
                .map_err(db_error)?;
            let records = rows
                .iter()
                .map(|row| get::<String>(row, 0))
                .collect::<Result<Vec<_>>>()?;
            let purged = blocking(move || {
                let items = records
                    .iter()
                    .map(|record| decode_item(record))
                    .collect::<Result<Vec<_>>>()?;
                Ok(PurgedSources::from_sources(
                    items.iter().map(|item| &item.source),
                ))
            })
            .await?;
            for sql in [
                "DELETE FROM krusta_dataset_revisions \
                     WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3",
                "DELETE FROM krusta_dataset_items \
                     WHERE tenant_id = $1 AND dataset_id = $2 AND item_id = $3",
            ] {
                tx.execute(sql, &[&tenant.as_str(), &dataset.as_str(), &id.as_str()])
                    .await
                    .map_err(db_error)?;
            }
            Ok(purged)
        })
    }
}
