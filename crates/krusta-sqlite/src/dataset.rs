//! [`DatasetStore`] for [`SqliteStore`] (RFC 0017): datasets in `krusta_datasets`, items in
//! `krusta_dataset_items`, their revisions in `krusta_dataset_revisions` and versions in
//! `krusta_dataset_versions`.
//!
//! Every write runs in one `BEGIN IMMEDIATE` transaction, so writes to a dataset are
//! serialized and each gets the next version; any error rolls the whole write back. Items
//! are built, sized and checked on the blocking thread pool, like every call of this
//! store. Item search runs in Rust with [`ItemFilter::matches`], over the items in id order,
//! so it gives exactly the answer of every other backend.

use async_trait::async_trait;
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
use rusqlite::{Connection, OptionalExtension, params};

use crate::SqliteStore;
use crate::store::{collect_rows, from_json, get, to_json};

/// A number as `SQLite` stores it. Versions, counts and sizes stay far below `i64::MAX`,
/// so this only fails on a bug.
fn int(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|err| {
        Error::new(ErrorCode::Internal, format!("{value} is above i64::MAX")).with_source(err)
    })
}

/// A stored count or size; a negative one is corrupt data.
fn count(value: i64, what: &str) -> Result<u64> {
    u64::try_from(value).map_err(|err| {
        Error::new(ErrorCode::Backend, format!("corrupt {what} in SQLite")).with_source(err)
    })
}

/// A stored version.
fn version(value: i64) -> Result<DatasetVersion> {
    DatasetVersion::try_from(count(value, "dataset version")?).map_err(|err| {
        Error::new(ErrorCode::Backend, "corrupt dataset version in SQLite").with_source(err)
    })
}

/// The size of an item as `SQLite` stores it.
fn size_of(item: &DatasetItem) -> Result<u64> {
    let size = item.serialized_len()?;
    u64::try_from(size)
        .map_err(|err| Error::new(ErrorCode::Internal, "item size above u64::MAX").with_source(err))
}

/// A dataset row: the record and the bytes of its items at the latest version.
struct Stored {
    dataset: Dataset,
    bytes: u64,
}

fn read_dataset(conn: &Connection, tenant: &TenantId, id: &DatasetId) -> Result<Option<Stored>> {
    let row = conn
        .query_row(
            "SELECT record, item_bytes FROM krusta_datasets WHERE tenant_id = ?1 AND id = ?2",
            params![tenant.as_str(), id.as_str()],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()
        .map_err(Error::backend)?;
    row.map(|(record, bytes)| {
        Ok(Stored {
            dataset: from_json(&record, "dataset")?,
            bytes: count(bytes, "dataset item bytes")?,
        })
    })
    .transpose()
}

/// The dataset, or `not_found`.
fn require(conn: &Connection, tenant: &TenantId, id: &DatasetId) -> Result<Stored> {
    read_dataset(conn, tenant, id)?.ok_or_else(|| Error::not_found("dataset", id))
}

fn save_dataset(conn: &Connection, stored: &Stored) -> Result<()> {
    let dataset = &stored.dataset;
    conn.execute(
        "UPDATE krusta_datasets SET name = ?3, item_bytes = ?4, record = ?5 \
         WHERE tenant_id = ?1 AND id = ?2",
        params![
            dataset.tenant_id.as_str(),
            dataset.id.as_str(),
            dataset.name.as_str(),
            int(stored.bytes)?,
            to_json(dataset)?
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

fn name_owner(conn: &Connection, tenant: &TenantId, name: &DatasetName) -> Result<Option<String>> {
    conn.query_row(
        "SELECT id FROM krusta_datasets WHERE tenant_id = ?1 AND name = ?2",
        params![tenant.as_str(), name.as_str()],
        |row| row.get(0),
    )
    .optional()
    .map_err(Error::backend)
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
fn item_row(
    conn: &Connection,
    tenant: &TenantId,
    dataset: &DatasetId,
    item: &DatasetItemId,
) -> Result<Option<bool>> {
    conn.query_row(
        "SELECT hidden FROM krusta_dataset_items \
         WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3",
        params![tenant.as_str(), dataset.as_str(), item.as_str()],
        |row| row.get::<_, i64>(0),
    )
    .optional()
    .map_err(Error::backend)
    .map(|hidden| hidden.map(|hidden| hidden != 0))
}

/// The revision of a visible item in force at `at`: `(deleted, size, record)`.
fn revision_at(
    conn: &Connection,
    tenant: &TenantId,
    dataset: &DatasetId,
    item: &DatasetItemId,
    at: DatasetVersion,
) -> Result<Option<(bool, u64, String)>> {
    let row = conn
        .query_row(
            "SELECT r.deleted, r.size, r.record \
             FROM krusta_dataset_items i JOIN krusta_dataset_revisions r \
               ON r.tenant_id = i.tenant_id AND r.dataset_id = i.dataset_id \
              AND r.item_id = i.item_id \
             WHERE i.tenant_id = ?1 AND i.dataset_id = ?2 AND i.item_id = ?3 \
               AND i.hidden = 0 AND r.version <= ?4 \
             ORDER BY r.version DESC LIMIT 1",
            params![
                tenant.as_str(),
                dataset.as_str(),
                item.as_str(),
                int(at.get())?
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .optional()
        .map_err(Error::backend)?;
    row.map(|(deleted, size, record)| Ok((deleted != 0, count(size, "item size")?, record)))
        .transpose()
}

/// The size of a visible item present at the latest version of `stored`.
fn latest_size(conn: &Connection, stored: &Stored, item: &DatasetItemId) -> Result<Option<u64>> {
    let Some(latest) = stored.dataset.latest_version else {
        return Ok(None);
    };
    let dataset = &stored.dataset;
    Ok(
        revision_at(conn, &dataset.tenant_id, &dataset.id, item, latest)?
            .filter(|(deleted, _, _)| !deleted)
            .map(|(_, size, _)| size),
    )
}

/// The item a stored revision holds; a revision without one where one is expected is
/// corrupt data.
fn revision_item(record: &str) -> Result<DatasetItem> {
    from_json::<ItemRevision>(record, "item revision")?
        .item
        .ok_or_else(|| Error::new(ErrorCode::Backend, "corrupt item revision in SQLite"))
}

fn insert_revision(
    conn: &Connection,
    tenant: &TenantId,
    dataset: &DatasetId,
    item: &DatasetItemId,
    revision: &ItemRevision,
    size: u64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO krusta_dataset_revisions \
         (tenant_id, dataset_id, item_id, version, deleted, size, record) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            tenant.as_str(),
            dataset.as_str(),
            item.as_str(),
            int(revision.version.get())?,
            i64::from(revision.item.is_none()),
            int(size)?,
            to_json(revision)?
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// Keeps the code of `err` and names the item's index.
fn at_index(index: usize, err: Error) -> Error {
    Error::new(err.code(), format!("item {index}: {}", err.message())).with_source(err)
}

/// One write as `version`: creates (every item when `keep_ids`, else the items without an
/// id), updates, deletes, then the version row and the dataset row. Runs inside the
/// caller's transaction, so an error leaves nothing behind.
fn apply(
    conn: &Connection,
    mut stored: Stored,
    upsert: &[NewItem],
    keep_ids: bool,
    delete: &[DatasetItemId],
    version: DatasetVersion,
) -> Result<()> {
    let now = Timestamp::now();
    let tenant = stored.dataset.tenant_id.clone();
    let dataset = stored.dataset.id.clone();
    let mut items = stored.dataset.item_count;
    let mut bytes = stored.bytes;
    for (index, new) in upsert.iter().enumerate() {
        let update = new.id.is_some() && !keep_ids;
        let id = new.id.clone().unwrap_or_else(DatasetItemId::generate);
        if update {
            let old = latest_size(conn, &stored, &id)?
                .ok_or_else(|| Error::not_found("dataset item", &id))?;
            bytes = bytes.saturating_sub(old);
        } else {
            if item_row(conn, &tenant, &dataset, &id)?.is_some() {
                return Err(Error::conflict(format!(
                    "item `{id}` already exists in the dataset"
                )));
            }
            conn.execute(
                "INSERT INTO krusta_dataset_items (tenant_id, dataset_id, item_id) \
                 VALUES (?1, ?2, ?3)",
                params![tenant.as_str(), dataset.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            items += 1;
        }
        let item = DatasetItem::from_new(new.clone(), id.clone(), dataset.clone(), version, now)
            .map_err(|err| at_index(index, err))?;
        let size = size_of(&item).map_err(|err| at_index(index, err))?;
        bytes = bytes.saturating_add(size);
        let revision = if update {
            ItemRevision::updated(item)
        } else {
            ItemRevision::created(item)
        };
        insert_revision(conn, &tenant, &dataset, &id, &revision, size)?;
    }
    for id in delete {
        let old =
            latest_size(conn, &stored, id)?.ok_or_else(|| Error::not_found("dataset item", id))?;
        bytes = bytes.saturating_sub(old);
        items = items.saturating_sub(1);
        insert_revision(
            conn,
            &tenant,
            &dataset,
            id,
            &ItemRevision::deleted(version),
            0,
        )?;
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
    let changed = u64::try_from(upsert.len() + delete.len()).unwrap_or(u64::MAX);
    conn.execute(
        "INSERT INTO krusta_dataset_versions \
         (tenant_id, dataset_id, version, created_at, changed) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            tenant.as_str(),
            dataset.as_str(),
            int(version.get())?,
            now.as_millis(),
            int(changed)?
        ],
    )
    .map_err(Error::backend)?;
    stored.dataset.latest_version = Some(version);
    stored.dataset.item_count = items;
    stored.dataset.updated_at = now;
    stored.bytes = bytes;
    save_dataset(conn, &stored)
}

/// Takes the item out of the counts of `stored` when it is visible at the latest
/// version.
fn uncount(conn: &Connection, stored: &mut Stored, item: &DatasetItemId) -> Result<()> {
    if let Some(size) = latest_size(conn, stored, item)? {
        stored.dataset.item_count = stored.dataset.item_count.saturating_sub(1);
        stored.bytes = stored.bytes.saturating_sub(size);
        save_dataset(conn, stored)?;
    }
    Ok(())
}

/// The page of `rows` (fetched with one extra) and the cursor of the next one.
fn paged<T>(page: &PageRequest, rows: Vec<T>, cursor_of: impl FnOnce(&T) -> String) -> Page<T> {
    let (items, next_cursor) = page.split_overfetch(rows, cursor_of);
    Page { items, next_cursor }
}

#[async_trait]
impl DatasetStore for SqliteStore {
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset> {
        new.validate()?;
        let dataset = Dataset::create(
            tenant.clone(),
            DatasetId::generate(),
            new.clone(),
            Timestamp::now(),
        )?;
        let record = to_json(&dataset)?;
        let created = dataset.clone();
        self.write(move |tx| {
            if name_owner(tx, &dataset.tenant_id, &dataset.name)?.is_some() {
                return Err(Error::conflict(format!(
                    "a dataset named `{}` exists",
                    dataset.name
                )));
            }
            tx.execute(
                "INSERT INTO krusta_datasets (tenant_id, id, name, item_bytes, record) \
                 VALUES (?1, ?2, ?3, 0, ?4)",
                params![
                    dataset.tenant_id.as_str(),
                    dataset.id.as_str(),
                    dataset.name.as_str(),
                    record
                ],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await?;
        Ok(created)
    }

    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.call(move |conn| Ok(read_dataset(conn, &tenant, &id)?.map(|stored| stored.dataset)))
            .await
    }

    async fn get_dataset_by_name(
        &self,
        tenant: &TenantId,
        name: &DatasetName,
    ) -> Result<Option<Dataset>> {
        let (tenant, name) = (tenant.clone(), name.clone());
        self.call(move |conn| {
            let record: Option<String> = conn
                .query_row(
                    "SELECT record FROM krusta_datasets WHERE tenant_id = ?1 AND name = ?2",
                    params![tenant.as_str(), name.as_str()],
                    |row| row.get(0),
                )
                .optional()
                .map_err(Error::backend)?;
            record
                .map(|record| from_json(&record, "dataset"))
                .transpose()
        })
        .await
    }

    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>> {
        let after = page.cursor.as_deref().map(name_cursor).transpose()?;
        let tenant = tenant.clone();
        let fetch = page.limit_plus_one();
        let datasets = self
            .call(move |conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT record FROM krusta_datasets WHERE tenant_id = ?1 AND name > ?2 \
                         ORDER BY name LIMIT ?3",
                    )
                    .map_err(Error::backend)?;
                let after = after.as_ref().map_or("", DatasetName::as_str);
                let mut rows = stmt
                    .query(params![tenant.as_str(), after, fetch])
                    .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    from_json::<Dataset>(&get::<String>(row, 0)?, "dataset")
                })
            })
            .await?;
        Ok(paged(page, datasets, |dataset| dataset.name.to_string()))
    }

    async fn update_dataset(
        &self,
        tenant: &TenantId,
        id: &DatasetId,
        patch: &DatasetPatch,
    ) -> Result<Dataset> {
        let (tenant, id, patch) = (tenant.clone(), id.clone(), patch.clone());
        self.write(move |tx| {
            let mut stored = require(tx, &tenant, &id)?;
            patch.validate()?;
            if let Some(name) = &patch.name
                && name_owner(tx, &tenant, name)?.is_some_and(|owner| owner != id.as_str())
            {
                return Err(Error::conflict(format!("a dataset named `{name}` exists")));
            }
            stored.dataset.apply(patch, Timestamp::now())?;
            save_dataset(tx, &stored)?;
            Ok(stored.dataset)
        })
        .await
    }

    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()> {
        let (tenant, id) = (tenant.clone(), id.clone());
        self.write(move |tx| {
            for table in [
                "krusta_dataset_revisions",
                "krusta_dataset_items",
                "krusta_dataset_versions",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE tenant_id = ?1 AND dataset_id = ?2"),
                    params![tenant.as_str(), id.as_str()],
                )
                .map_err(Error::backend)?;
            }
            tx.execute(
                "DELETE FROM krusta_datasets WHERE tenant_id = ?1 AND id = ?2",
                params![tenant.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn write_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        write: &ItemWrite,
    ) -> Result<DatasetVersion> {
        let (tenant, dataset, write) = (tenant.clone(), dataset.clone(), write.clone());
        self.write(move |tx| {
            let stored = require(tx, &tenant, &dataset)?;
            write.validate()?;
            let latest = stored.dataset.latest_version;
            if let Some(expected) = write.expected_version {
                let current = latest.map_or(0, DatasetVersion::get);
                if expected != current {
                    return Err(Error::conflict(format!(
                        "dataset `{dataset}` is at version {current}, not {expected}"
                    )));
                }
            }
            let version = latest.map_or(Ok(DatasetVersion::FIRST), DatasetVersion::next)?;
            apply(tx, stored, &write.upsert, false, &write.delete, version)?;
            Ok(version)
        })
        .await
    }

    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion> {
        let (tenant, dataset, items) = (tenant.clone(), dataset.clone(), items.to_vec());
        self.write(move |tx| {
            let stored = require(tx, &tenant, &dataset)?;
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
            let mut seen = std::collections::HashSet::new();
            for (index, item) in items.iter().enumerate() {
                item.validate().map_err(|err| at_index(index, err))?;
                if let Some(id) = &item.id
                    && !seen.insert(id)
                {
                    return Err(Error::invalid_input(format!(
                        "item `{id}` appears twice in the import"
                    )));
                }
            }
            apply(tx, stored, &items, true, &[], DatasetVersion::FIRST)?;
            Ok(DatasetVersion::FIRST)
        })
        .await
    }

    async fn get_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>> {
        let (tenant, dataset, id) = (tenant.clone(), dataset.clone(), id.clone());
        self.call(move |conn| {
            let stored = require(conn, &tenant, &dataset)?;
            let Some(at) = resolve(&stored.dataset, version)? else {
                return Ok(None);
            };
            revision_at(conn, &tenant, &dataset, &id, at)?
                .filter(|(deleted, _, _)| !deleted)
                .map(|(_, _, record)| revision_item(&record))
                .transpose()
        })
        .await
    }

    async fn list_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>> {
        let (tenant, dataset, filter) = (tenant.clone(), dataset.clone(), filter.clone());
        let cursor = page.cursor.clone();
        let limit = page.effective_limit();
        let items = self
            .call(move |conn| {
                let stored = require(conn, &tenant, &dataset)?;
                let at = resolve(&stored.dataset, version)?;
                filter.validate()?;
                let after = cursor.as_deref().map(item_cursor).transpose()?;
                let Some(at) = at else {
                    return Ok(Vec::new());
                };
                // Items in id order with their revision in force at `at`; the filter runs
                // in Rust, so rows are read until a page and one more item match.
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT r.record \
                         FROM krusta_dataset_items i JOIN krusta_dataset_revisions r \
                           ON r.tenant_id = i.tenant_id AND r.dataset_id = i.dataset_id \
                          AND r.item_id = i.item_id \
                         WHERE i.tenant_id = ?1 AND i.dataset_id = ?2 AND i.hidden = 0 \
                           AND i.item_id > ?3 AND r.deleted = 0 \
                           AND r.version = (SELECT MAX(m.version) \
                               FROM krusta_dataset_revisions m \
                               WHERE m.tenant_id = i.tenant_id \
                                 AND m.dataset_id = i.dataset_id \
                                 AND m.item_id = i.item_id AND m.version <= ?4) \
                         ORDER BY i.item_id",
                    )
                    .map_err(Error::backend)?;
                let after = after.as_ref().map_or("", DatasetItemId::as_str);
                let mut rows = stmt
                    .query(params![
                        tenant.as_str(),
                        dataset.as_str(),
                        after,
                        int(at.get())?
                    ])
                    .map_err(Error::backend)?;
                let mut items = Vec::new();
                while items.len() <= limit
                    && let Some(row) = rows.next().map_err(Error::backend)?
                {
                    let item = revision_item(&get::<String>(row, 0)?)?;
                    if filter.matches(&item) {
                        items.push(item);
                    }
                }
                Ok(items)
            })
            .await?;
        Ok(paged(page, items, |item| item.id.to_string()))
    }

    async fn item_history(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>> {
        let (tenant, dataset, id) = (tenant.clone(), dataset.clone(), id.clone());
        let cursor = page.cursor.clone();
        let fetch = page.limit_plus_one();
        let revisions = self
            .call(move |conn| {
                require(conn, &tenant, &dataset)?;
                let after = cursor.as_deref().map(version_cursor).transpose()?;
                if item_row(conn, &tenant, &dataset, &id)? != Some(false) {
                    return Ok(Vec::new());
                }
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT record FROM krusta_dataset_revisions \
                         WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3 \
                           AND version > ?4 ORDER BY version LIMIT ?5",
                    )
                    .map_err(Error::backend)?;
                let after = after.map_or(Ok(0), |v| int(v.get()))?;
                let mut rows = stmt
                    .query(params![
                        tenant.as_str(),
                        dataset.as_str(),
                        id.as_str(),
                        after,
                        fetch
                    ])
                    .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    from_json::<ItemRevision>(&get::<String>(row, 0)?, "item revision")
                })
            })
            .await?;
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
        let (tenant, dataset) = (tenant.clone(), dataset.clone());
        let cursor = page.cursor.clone();
        let fetch = page.limit_plus_one();
        let versions = self
            .call(move |conn| {
                require(conn, &tenant, &dataset)?;
                let before = cursor.as_deref().map(version_cursor).transpose()?;
                let before = before.map_or(Ok(i64::MAX), |v| int(v.get()))?;
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT version, created_at, changed FROM krusta_dataset_versions \
                         WHERE tenant_id = ?1 AND dataset_id = ?2 AND version < ?3 \
                         ORDER BY version DESC LIMIT ?4",
                    )
                    .map_err(Error::backend)?;
                let mut rows = stmt
                    .query(params![tenant.as_str(), dataset.as_str(), before, fetch])
                    .map_err(Error::backend)?;
                collect_rows(&mut rows, |row| {
                    Ok(VersionInfo::new(
                        version(get(row, 0)?)?,
                        Timestamp(get(row, 1)?),
                        count(get(row, 2)?, "changed count")?,
                    ))
                })
            })
            .await?;
        Ok(paged(page, versions, |info| info.version.to_string()))
    }

    async fn hide_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<()> {
        let (tenant, dataset, id) = (tenant.clone(), dataset.clone(), id.clone());
        self.write(move |tx| {
            let Some(mut stored) = read_dataset(tx, &tenant, &dataset)? else {
                return Ok(());
            };
            if item_row(tx, &tenant, &dataset, &id)? != Some(false) {
                return Ok(());
            }
            uncount(tx, &mut stored, &id)?;
            tx.execute(
                "UPDATE krusta_dataset_items SET hidden = 1 \
                 WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3",
                params![tenant.as_str(), dataset.as_str(), id.as_str()],
            )
            .map_err(Error::backend)?;
            Ok(())
        })
        .await
    }

    async fn purge_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<PurgedSources> {
        let (tenant, dataset, id) = (tenant.clone(), dataset.clone(), id.clone());
        self.write(move |tx| {
            let Some(mut stored) = read_dataset(tx, &tenant, &dataset)? else {
                return Ok(PurgedSources::default());
            };
            if item_row(tx, &tenant, &dataset, &id)?.is_none() {
                return Ok(PurgedSources::default());
            }
            uncount(tx, &mut stored, &id)?;
            let mut stmt = tx
                .prepare_cached(
                    "SELECT record FROM krusta_dataset_revisions \
                     WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3 AND deleted = 0",
                )
                .map_err(Error::backend)?;
            let mut rows = stmt
                .query(params![tenant.as_str(), dataset.as_str(), id.as_str()])
                .map_err(Error::backend)?;
            let items = collect_rows(&mut rows, |row| revision_item(&get::<String>(row, 0)?))?;
            for table in ["krusta_dataset_revisions", "krusta_dataset_items"] {
                tx.execute(
                    &format!(
                        "DELETE FROM {table} \
                         WHERE tenant_id = ?1 AND dataset_id = ?2 AND item_id = ?3"
                    ),
                    params![tenant.as_str(), dataset.as_str(), id.as_str()],
                )
                .map_err(Error::backend)?;
            }
            Ok(PurgedSources::from_sources(
                items.iter().map(|item| &item.source),
            ))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use krusta_core::connector::DatasetStore;
    use krusta_core::dataset::{ItemFilter, ItemWrite, NewDataset, NewItem};
    use krusta_core::id::{DatasetName, TenantId};
    use krusta_core::page::PageRequest;
    use krusta_core::{Error, ErrorCode};

    use crate::SqliteStore;

    /// Rows that do not decode are corrupt stored data: `backend`, with the cause kept.
    #[tokio::test]
    async fn corrupt_stored_datasets_and_revisions_are_backend_errors() {
        let store = SqliteStore::in_memory().unwrap();
        let tenant = TenantId::local();
        let new = NewDataset::new(DatasetName::try_from("faq").unwrap());
        let dataset = store.create_dataset(&tenant, &new).await.unwrap();
        let write = ItemWrite::default().with_upsert(vec![NewItem::new(serde_json::json!("q"))]);
        store
            .write_items(&tenant, &dataset.id, &write)
            .await
            .unwrap();
        store
            .call(|conn| {
                conn.execute("UPDATE krusta_dataset_revisions SET record = '{'", [])
                    .map_err(Error::backend)
            })
            .await
            .unwrap();
        let err = store
            .list_items(
                &tenant,
                &dataset.id,
                None,
                &ItemFilter::default(),
                &PageRequest::first(10),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&err).is_some());

        store
            .call(|conn| {
                conn.execute("UPDATE krusta_datasets SET record = 'null'", [])
                    .map_err(Error::backend)
            })
            .await
            .unwrap();
        let err = store.get_dataset(&tenant, &dataset.id).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
    }
}
