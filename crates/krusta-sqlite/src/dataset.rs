//! [`DatasetStore`] for [`SqliteStore`] (RFC 0017): datasets in `krusta_datasets`, items in
//! `krusta_dataset_items`, their revisions in `krusta_dataset_revisions` and versions in
//! `krusta_dataset_versions`.
//!
//! Every write runs in one `BEGIN IMMEDIATE` transaction, so writes to a dataset are
//! serialized and each gets the next version; any error rolls the whole write back. Items
//! are validated, built and serialized on the blocking thread pool before the write takes
//! the connection lock, for the version the write expects; when another write took it
//! meanwhile, the write writes nothing and builds again. A write is never timed before
//! the dataset's `updated_at`, even if the clock goes back.
//!
//! Item search runs in Rust with [`ItemFilter::matches`], over the items in id order, so it
//! gives exactly the answer of every other backend: raw records are read in batches under
//! the lock and decoded and filtered off it. Each batch is its own read, so a dataset
//! deleted or an item hidden during a search can end it with a short last page.

use std::sync::Arc;

use async_trait::async_trait;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    BuiltRevision, Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemChange, ItemFilter,
    ItemRevision, ItemSearch, ItemWrite, NewDataset, NewItem, PurgedSources, VersionInfo,
    build_import, build_write, check_import, check_import_len, check_totals, item_cursor,
    name_cursor, version_cursor,
};
use krusta_core::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
use krusta_core::page::{MAX_PAGE_BYTES, Page, PageRequest};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use rusqlite::{Connection, OptionalExtension, params};

use crate::SqliteStore;
use crate::store::{collect_rows, collect_sized_rows, from_json, get, to_json};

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
    version: DatasetVersion,
    built: &BuiltRevision,
) -> Result<()> {
    conn.execute(
        "INSERT INTO krusta_dataset_revisions \
         (tenant_id, dataset_id, item_id, version, deleted, size, record) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            tenant.as_str(),
            dataset.as_str(),
            built.id.as_str(),
            int(version.get())?,
            i64::from(built.change == ItemChange::Deleted),
            int(built.size)?,
            built.record
        ],
    )
    .map_err(Error::backend)?;
    Ok(())
}

/// Rows of item search read per hold of the connection lock.
const SCAN_BATCH: i64 = 100;

/// Up to [`SCAN_BATCH`] items of the dataset after `after` (in id order) that are visible
/// at `at`: each id with its raw revision record, left undecoded so the lock is held only
/// for the read. A batch also ends once its records pass
/// [`MAX_PAGE_BYTES`](krusta_core::page::MAX_PAGE_BYTES). The flag says whether more rows
/// may follow (the batch stopped at its count or its bytes).
fn scan_batch(
    conn: &Connection,
    tenant: &TenantId,
    dataset: &DatasetId,
    after: &str,
    at: DatasetVersion,
) -> Result<(Vec<(String, String)>, bool)> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT i.item_id, r.record \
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
             ORDER BY i.item_id LIMIT ?5",
        )
        .map_err(Error::backend)?;
    let mut rows = stmt
        .query(params![
            tenant.as_str(),
            dataset.as_str(),
            after,
            int(at.get())?,
            SCAN_BATCH
        ])
        .map_err(Error::backend)?;
    let mut batch = Vec::new();
    let mut bytes = 0usize;
    while bytes <= MAX_PAGE_BYTES
        && let Some(row) = rows.next().map_err(Error::backend)?
    {
        let record = get::<String>(row, 1)?;
        bytes = bytes.saturating_add(record.len());
        batch.push((get::<String>(row, 0)?, record));
    }
    let more =
        i64::try_from(batch.len()).is_ok_and(|len| len == SCAN_BATCH) || bytes > MAX_PAGE_BYTES;
    Ok((batch, more))
}

/// Runs CPU work (validating and building items, decoding records) on the blocking pool
/// without the connection lock, so other calls on the store go on meanwhile (AGENTS.md
/// rule 13).
async fn off_lock<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| Error::internal("work on the blocking pool failed").with_source(err))?
}

/// One write as `version`, built before the lock: creates, updates, deletes, then the
/// version row and the dataset row. Runs inside the caller's transaction, so an error
/// leaves nothing behind.
fn apply(
    conn: &Connection,
    mut stored: Stored,
    built: &[BuiltRevision],
    delete: &[DatasetItemId],
    version: DatasetVersion,
    now: Timestamp,
) -> Result<()> {
    let tenant = stored.dataset.tenant_id.clone();
    let dataset = stored.dataset.id.clone();
    let mut items = stored.dataset.item_count;
    let mut bytes = stored.bytes;
    for entry in built {
        match entry.change {
            ItemChange::Updated => {
                let old = latest_size(conn, &stored, &entry.id)?
                    .ok_or_else(|| Error::not_found("dataset item", &entry.id))?;
                bytes = bytes.saturating_sub(old);
            }
            ItemChange::Created => {
                if item_row(conn, &tenant, &dataset, &entry.id)?.is_some() {
                    return Err(Error::conflict(format!(
                        "item `{}` already exists in the dataset",
                        entry.id
                    )));
                }
                conn.execute(
                    "INSERT INTO krusta_dataset_items (tenant_id, dataset_id, item_id) \
                     VALUES (?1, ?2, ?3)",
                    params![tenant.as_str(), dataset.as_str(), entry.id.as_str()],
                )
                .map_err(Error::backend)?;
                items += 1;
            }
            // `ItemChange` may grow (it is `non_exhaustive`); builders make no others.
            _ => {
                return Err(Error::internal("a write builds only creations and updates"));
            }
        }
        bytes = bytes.saturating_add(entry.size);
        insert_revision(conn, &tenant, &dataset, version, entry)?;
    }
    for id in delete {
        let old =
            latest_size(conn, &stored, id)?.ok_or_else(|| Error::not_found("dataset item", id))?;
        bytes = bytes.saturating_sub(old);
        items = items.saturating_sub(1);
        let deleted = BuiltRevision::deleted(id.clone(), version)?;
        insert_revision(conn, &tenant, &dataset, version, &deleted)?;
    }
    check_totals(items, bytes)?;
    let changed = u64::try_from(built.len() + delete.len()).unwrap_or(u64::MAX);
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
    // `now` was taken before the lock: an update that committed since keeps its later time.
    stored.dataset.updated_at = stored.dataset.updated_at.max(now);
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

/// The page of large `rows` (fetched with one extra), each with the length of its stored
/// record: at most the page's limit and [`MAX_PAGE_BYTES`](krusta_core::page::MAX_PAGE_BYTES).
fn sized_paged<T>(
    page: &PageRequest,
    rows: Vec<(T, usize)>,
    cursor_of: impl FnOnce(&T) -> String,
) -> Page<T> {
    let (items, next_cursor) = page.split_overfetch_sized(rows, cursor_of);
    Page { items, next_cursor }
}

/// The outcome of one attempt of a write.
enum Attempt {
    /// Written as this version.
    Done(DatasetVersion),
    /// Built for a version that a concurrent write took (nothing was written): the
    /// latest version and `updated_at` now.
    Stale(Option<DatasetVersion>, Timestamp),
}

/// The `conflict` of a write whose `expected_version` is not the dataset's `latest`.
fn check_expected(
    write: &ItemWrite,
    latest: Option<DatasetVersion>,
    dataset: &DatasetId,
) -> Result<()> {
    let Some(expected) = write.expected_version else {
        return Ok(());
    };
    let current = latest.map_or(0, DatasetVersion::get);
    if expected == current {
        Ok(())
    } else {
        Err(Error::conflict(format!(
            "dataset `{dataset}` is at version {current}, not {expected}"
        )))
    }
}

/// The `conflict` of an import into a dataset that already has a version.
fn already_imported(dataset: &DatasetId) -> Error {
    Error::conflict(format!("dataset `{dataset}` already has a version"))
}

impl SqliteStore {
    /// The latest version of the dataset (`None` before its first write) and its
    /// `updated_at`; `not_found` when the dataset is missing.
    async fn latest_version(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
    ) -> Result<(Option<DatasetVersion>, Timestamp)> {
        let (tenant, dataset) = (tenant.clone(), dataset.clone());
        self.call(move |conn| {
            let stored = require(conn, &tenant, &dataset)?;
            Ok((stored.dataset.latest_version, stored.dataset.updated_at))
        })
        .await
    }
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
        // The version the write expects to get, read without holding the lock while the
        // items are built for it.
        let (mut latest, mut updated_at) = self.latest_version(tenant, dataset).await?;
        let write = Arc::new(write.clone());
        {
            let write = Arc::clone(&write);
            off_lock(move || write.validate()).await?;
        }
        // Each stale attempt means another write committed, so the loop always ends. The
        // time never goes back past `updated_at`, even if the clock does, so versions are
        // timed in order.
        loop {
            check_expected(&write, latest, dataset)?;
            let guess = latest.map_or(Ok(DatasetVersion::FIRST), DatasetVersion::next)?;
            let now = Timestamp::now().max(updated_at);
            let built = {
                let (id, write) = (dataset.clone(), Arc::clone(&write));
                off_lock(move || build_write(&id, write.upsert.iter().cloned(), guess, now)).await?
            };
            let (tenant, dataset, write) = (tenant.clone(), dataset.clone(), Arc::clone(&write));
            let outcome = self
                .write(move |tx| {
                    let stored = require(tx, &tenant, &dataset)?;
                    let current = stored.dataset.latest_version;
                    check_expected(&write, current, &dataset)?;
                    let version =
                        current.map_or(Ok(DatasetVersion::FIRST), DatasetVersion::next)?;
                    // Built for the version this write would get; a write that committed
                    // meanwhile makes it stale, and nothing is written then.
                    if version != guess {
                        return Ok(Attempt::Stale(current, stored.dataset.updated_at));
                    }
                    apply(tx, stored, &built, &write.delete, version, now)?;
                    Ok(Attempt::Done(version))
                })
                .await?;
            match outcome {
                Attempt::Done(version) => return Ok(version),
                Attempt::Stale(current, at) => (latest, updated_at) = (current, at),
            }
        }
    }

    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion> {
        let version = DatasetVersion::FIRST;
        let (latest, updated_at) = self.latest_version(tenant, dataset).await?;
        if latest.is_some() {
            return Err(already_imported(dataset));
        }
        check_import_len(items.len())?;
        let items: Arc<[NewItem]> = Arc::from(items);
        {
            let items = Arc::clone(&items);
            off_lock(move || check_import(&items)).await?;
        }
        // Never timed before the dataset's last change, even if the clock went back.
        let now = Timestamp::now().max(updated_at);
        let built = {
            let (id, items) = (dataset.clone(), Arc::clone(&items));
            off_lock(move || build_import(&id, items.iter().cloned(), version, now)).await?
        };
        let (tenant, dataset) = (tenant.clone(), dataset.clone());
        self.write(move |tx| {
            let stored = require(tx, &tenant, &dataset)?;
            // Checked again under the lock: another import may have won meanwhile.
            if stored.dataset.latest_version.is_some() {
                return Err(already_imported(&dataset));
            }
            apply(tx, stored, &built, &[], version, now)?;
            Ok(version)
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
            let Some(at) = stored.dataset.resolve_version(version)? else {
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
        let at = {
            let (tenant, dataset) = (tenant.clone(), dataset.clone());
            self.call(move |conn| {
                require(conn, &tenant, &dataset)?
                    .dataset
                    .resolve_version(version)
            })
            .await?
        };
        filter.validate()?;
        let after = page.cursor.as_deref().map(item_cursor).transpose()?;
        let Some(at) = at else {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        };
        let mut last = after.map(|id| id.as_str().to_owned()).unwrap_or_default();
        let mut search = ItemSearch::new(filter, page);
        // Raw records are read in batches under the lock, and each batch is fed to the
        // search off it, until the search has the page.
        loop {
            let (batch, more) = {
                let (tenant, dataset, after) = (tenant.clone(), dataset.clone(), last.clone());
                self.call(move |conn| scan_batch(conn, &tenant, &dataset, &after, at))
                    .await?
            };
            if let Some((id, _)) = batch.last() {
                last.clone_from(id);
            }
            search = off_lock(move || {
                search.feed(batch.into_iter().map(|(_, record)| record), revision_item)?;
                Ok(search)
            })
            .await?;
            if search.is_done() || !more {
                return Ok(search.page(|item| item.id.to_string()));
            }
        }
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
                collect_sized_rows(&mut rows, |row| {
                    let record = get::<String>(row, 0)?;
                    let revision = from_json::<ItemRevision>(&record, "item revision")?;
                    Ok((revision, record.len()))
                })
            })
            .await?;
        Ok(sized_paged(page, revisions, |revision| {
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
