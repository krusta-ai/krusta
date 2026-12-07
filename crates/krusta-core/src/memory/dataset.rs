//! [`MemoryDatasetStore`]: a [`DatasetStore`] in process memory (RFC 0017).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::ops::Bound;
use std::sync::Mutex;

use async_trait::async_trait;

use super::lock;
use crate::connector::DatasetStore;
use crate::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    MAX_DATASET_ITEM_BYTES, MAX_ITEMS, NewDataset, NewItem, PurgedSources, VersionInfo,
    item_cursor, name_cursor, version_cursor,
};
use crate::error::{Error, Result};
use crate::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
use crate::page::{Page, PageRequest};
use crate::time::Timestamp;

/// One revision and the size of its item as a snapshot line (0 for a deletion).
struct StoredRevision {
    revision: ItemRevision,
    size: u64,
}

/// Every revision of one item, oldest first.
struct StoredItem {
    revisions: Vec<StoredRevision>,
    hidden: bool,
}

impl StoredItem {
    /// The revision in force at `version`, ignoring `hidden`.
    fn at(&self, version: DatasetVersion) -> Option<&StoredRevision> {
        self.revisions
            .iter()
            .rev()
            .find(|stored| stored.revision.version <= version)
    }

    /// The item at `version`, `None` when absent, deleted or hidden then.
    fn item_at(&self, version: DatasetVersion) -> Option<&DatasetItem> {
        if self.hidden {
            return None;
        }
        self.at(version)?.revision.item.as_ref()
    }

    /// The size the item counts at `version`; `None` unless present.
    fn size_at(&self, version: DatasetVersion) -> Option<u64> {
        self.item_at(version)?;
        self.at(version).map(|stored| stored.size)
    }
}

struct StoredDataset {
    dataset: Dataset,
    items: BTreeMap<DatasetItemId, StoredItem>,
    /// Oldest first.
    versions: Vec<VersionInfo>,
    /// Serialized bytes of the items present at the latest version.
    bytes: u64,
}

impl StoredDataset {
    /// The version a read of `version` resolves to; `Ok(None)` for the latest version of a
    /// dataset with none yet.
    fn resolve(&self, version: Option<DatasetVersion>) -> Result<Option<DatasetVersion>> {
        let latest = self.dataset.latest_version;
        match version {
            None => Ok(latest),
            Some(version) if latest.is_some_and(|latest| version <= latest) => Ok(Some(version)),
            Some(version) => Err(Error::invalid_input(format!(
                "dataset `{}` has no version {version}",
                self.dataset.id
            ))),
        }
    }

    /// The size of `id` at the latest version, `None` when it is not present there.
    fn latest_size(&self, id: &DatasetItemId) -> Option<u64> {
        let latest = self.dataset.latest_version?;
        self.items.get(id)?.size_at(latest)
    }
}

#[derive(Default)]
struct Inner {
    datasets: HashMap<(TenantId, DatasetId), StoredDataset>,
    names: HashMap<TenantId, BTreeMap<DatasetName, DatasetId>>,
}

impl Inner {
    fn dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<&StoredDataset> {
        self.datasets
            .get(&(tenant.clone(), id.clone()))
            .ok_or_else(|| Error::not_found("dataset", id))
    }

    fn dataset_mut(&mut self, tenant: &TenantId, id: &DatasetId) -> Result<&mut StoredDataset> {
        self.datasets
            .get_mut(&(tenant.clone(), id.clone()))
            .ok_or_else(|| Error::not_found("dataset", id))
    }

    fn name_taken(&self, tenant: &TenantId, name: &DatasetName, by_other_than: &DatasetId) -> bool {
        self.names
            .get(tenant)
            .and_then(|names| names.get(name))
            .is_some_and(|id| id != by_other_than)
    }
}

/// One item of a write, built outside the lock.
struct Built {
    item: DatasetItem,
    size: u64,
    /// Whether it updates an item the caller named, rather than creating one.
    update: bool,
}

/// A [`DatasetStore`] in process memory. Data is lost on exit. For `krusta dev`, tests and
/// the Studio; production uses `krusta-sqlite` or `krusta-postgres`.
///
/// `write_items` and `import_items` take an async writer gate, so they run one at a time
/// and each gets the next version; the other methods change no version and `apply`
/// recomputes counts and sizes under the lock, so they need no gate. A write builds and
/// sizes its items without holding the data lock, then applies them under it, so reads are
/// not blocked while a large write is built. Reads scan the items of one dataset under the
/// lock, which [`MAX_ITEMS`] bounds. `krusta-core` has no runtime, so that work runs on the
/// calling task: this store is for development and tests, and the SQL backends move it to
/// `spawn_blocking`.
///
/// ```
/// use krusta_core::connector::DatasetStore;
/// use krusta_core::dataset::{ItemWrite, NewDataset, NewItem};
/// use krusta_core::id::{DatasetName, TenantId};
/// use krusta_core::memory::MemoryDatasetStore;
/// use serde_json::json;
///
/// # let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// # runtime.block_on(async {
/// let store = MemoryDatasetStore::default();
/// let tenant = TenantId::local();
/// let dataset = store
///     .create_dataset(&tenant, &NewDataset::new(DatasetName::try_from("faq")?))
///     .await?;
/// let write = ItemWrite::default().with_upsert(vec![NewItem::new(json!("Refunds?"))]);
/// let version = store.write_items(&tenant, &dataset.id, &write).await?;
/// assert_eq!(version.get(), 1);
/// # Ok::<(), krusta_core::Error>(())
/// # })?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Default)]
pub struct MemoryDatasetStore {
    inner: Mutex<Inner>,
    /// Held across the build and the apply of a write, so two writes never race.
    writer: futures_util::lock::Mutex<()>,
}

impl fmt::Debug for MemoryDatasetStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MemoryDatasetStore").finish_non_exhaustive()
    }
}

impl MemoryDatasetStore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds the items of `upsert` at `version`, each with its size; the first failure
    /// is `invalid_input` naming the item's index.
    fn build(
        dataset: &DatasetId,
        upsert: &[NewItem],
        version: DatasetVersion,
        now: Timestamp,
        keep_ids: bool,
    ) -> Result<Vec<Built>> {
        upsert
            .iter()
            .enumerate()
            .map(|(index, new)| {
                let at = |err: Error| {
                    Error::new(err.code(), format!("item {index}: {}", err.message()))
                        .with_source(err)
                };
                let update = new.id.is_some() && !keep_ids;
                let id = new.id.clone().unwrap_or_else(DatasetItemId::generate);
                let item = DatasetItem::from_new(new.clone(), id, dataset.clone(), version, now)
                    .map_err(at)?;
                let size = item.serialized_len().map_err(at)?;
                Ok(Built {
                    item,
                    size: u64::try_from(size).unwrap_or(u64::MAX),
                    update,
                })
            })
            .collect()
    }

    /// Applies a built write to `stored` as `version`: checks every rule that needs the
    /// store, then changes it, so an error changes nothing.
    fn apply(
        stored: &mut StoredDataset,
        built: Vec<Built>,
        delete: &[DatasetItemId],
        version: DatasetVersion,
        now: Timestamp,
    ) -> Result<()> {
        let mut count = stored.dataset.item_count;
        let mut bytes = stored.bytes;
        for entry in &built {
            if entry.update {
                let old = stored
                    .latest_size(&entry.item.id)
                    .ok_or_else(|| Error::not_found("dataset item", &entry.item.id))?;
                bytes = bytes.saturating_sub(old);
            } else if stored.items.contains_key(&entry.item.id) {
                return Err(Error::conflict(format!(
                    "item `{}` already exists in the dataset",
                    entry.item.id
                )));
            } else {
                count += 1;
            }
            bytes = bytes.saturating_add(entry.size);
        }
        for id in delete {
            let old = stored
                .latest_size(id)
                .ok_or_else(|| Error::not_found("dataset item", id))?;
            bytes = bytes.saturating_sub(old);
            count = count.saturating_sub(1);
        }
        if count > MAX_ITEMS {
            return Err(Error::invalid_input(format!(
                "a dataset holds at most {MAX_ITEMS} items"
            )));
        }
        if bytes > MAX_DATASET_ITEM_BYTES {
            return Err(Error::invalid_input(format!(
                "a dataset holds at most {MAX_DATASET_ITEM_BYTES} bytes of items"
            )));
        }

        let changed = u64::try_from(built.len() + delete.len()).unwrap_or(u64::MAX);
        for entry in built {
            let id = entry.item.id.clone();
            let revision = if entry.update {
                ItemRevision::updated(entry.item)
            } else {
                ItemRevision::created(entry.item)
            };
            let stored_revision = StoredRevision {
                revision,
                size: entry.size,
            };
            stored
                .items
                .entry(id)
                .or_insert_with(|| StoredItem {
                    revisions: Vec::new(),
                    hidden: false,
                })
                .revisions
                .push(stored_revision);
        }
        for id in delete {
            if let Some(item) = stored.items.get_mut(id) {
                item.revisions.push(StoredRevision {
                    revision: ItemRevision::deleted(version),
                    size: 0,
                });
            }
        }
        stored
            .versions
            .push(VersionInfo::new(version, now, changed));
        stored.dataset.latest_version = Some(version);
        stored.dataset.item_count = count;
        stored.dataset.updated_at = now;
        stored.bytes = bytes;
        Ok(())
    }
}

/// The version after `latest`.
fn next_version(latest: Option<DatasetVersion>) -> Result<DatasetVersion> {
    latest.map_or(Ok(DatasetVersion::FIRST), DatasetVersion::next)
}

/// A page of `items` (already past the cursor, in order): at most the page's limit, and
/// the cursor of the last one when more follow.
fn page_of<T>(
    items: impl Iterator<Item = T>,
    page: &PageRequest,
    cursor_of: impl Fn(&T) -> String,
) -> Page<T> {
    let limit = page.effective_limit();
    let mut items: Vec<T> = items.take(limit + 1).collect();
    let next_cursor = if items.len() > limit {
        items.truncate(limit);
        items.last().map(cursor_of)
    } else {
        None
    };
    Page { items, next_cursor }
}

#[async_trait]
impl DatasetStore for MemoryDatasetStore {
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset> {
        new.validate()?;
        let dataset = Dataset::create(
            tenant.clone(),
            DatasetId::generate(),
            new.clone(),
            Timestamp::now(),
        )?;
        let mut inner = lock(&self.inner)?;
        if inner.name_taken(tenant, &dataset.name, &dataset.id) {
            return Err(Error::conflict(format!(
                "a dataset named `{}` exists",
                dataset.name
            )));
        }
        inner
            .names
            .entry(tenant.clone())
            .or_default()
            .insert(dataset.name.clone(), dataset.id.clone());
        inner.datasets.insert(
            (tenant.clone(), dataset.id.clone()),
            StoredDataset {
                dataset: dataset.clone(),
                items: BTreeMap::new(),
                versions: Vec::new(),
                bytes: 0,
            },
        );
        Ok(dataset)
    }

    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>> {
        let inner = lock(&self.inner)?;
        Ok(inner
            .datasets
            .get(&(tenant.clone(), id.clone()))
            .map(|stored| stored.dataset.clone()))
    }

    async fn get_dataset_by_name(
        &self,
        tenant: &TenantId,
        name: &DatasetName,
    ) -> Result<Option<Dataset>> {
        let inner = lock(&self.inner)?;
        let Some(id) = inner.names.get(tenant).and_then(|names| names.get(name)) else {
            return Ok(None);
        };
        Ok(inner
            .datasets
            .get(&(tenant.clone(), id.clone()))
            .map(|stored| stored.dataset.clone()))
    }

    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>> {
        let after = page.cursor.as_deref().map(name_cursor).transpose()?;
        let inner = lock(&self.inner)?;
        let Some(names) = inner.names.get(tenant) else {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        };
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let datasets = names
            .range((start, Bound::Unbounded))
            .filter_map(|(_, id)| inner.datasets.get(&(tenant.clone(), id.clone())))
            .map(|stored| stored.dataset.clone());
        Ok(page_of(datasets, page, |dataset| dataset.name.to_string()))
    }

    async fn update_dataset(
        &self,
        tenant: &TenantId,
        id: &DatasetId,
        patch: &DatasetPatch,
    ) -> Result<Dataset> {
        let mut inner = lock(&self.inner)?;
        let old_name = inner.dataset(tenant, id)?.dataset.name.clone();
        patch.validate()?;
        if let Some(name) = &patch.name
            && inner.name_taken(tenant, name, id)
        {
            return Err(Error::conflict(format!("a dataset named `{name}` exists")));
        }
        let stored = inner.dataset_mut(tenant, id)?;
        stored.dataset.apply(patch.clone(), Timestamp::now())?;
        let dataset = stored.dataset.clone();
        if dataset.name != old_name {
            let names = inner.names.entry(tenant.clone()).or_default();
            names.remove(&old_name);
            names.insert(dataset.name.clone(), id.clone());
        }
        Ok(dataset)
    }

    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()> {
        let mut inner = lock(&self.inner)?;
        if let Some(stored) = inner.datasets.remove(&(tenant.clone(), id.clone()))
            && let Some(names) = inner.names.get_mut(tenant)
        {
            names.remove(&stored.dataset.name);
        }
        Ok(())
    }

    async fn write_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        write: &ItemWrite,
    ) -> Result<DatasetVersion> {
        let _writer = self.writer.lock().await;
        let latest = lock(&self.inner)?
            .dataset(tenant, dataset)?
            .dataset
            .latest_version;
        write.validate()?;
        if let Some(expected) = write.expected_version {
            let current = latest.map_or(0, DatasetVersion::get);
            if expected != current {
                return Err(Error::conflict(format!(
                    "dataset `{dataset}` is at version {current}, not {expected}"
                )));
            }
        }
        let version = next_version(latest)?;
        let now = Timestamp::now();
        let built = Self::build(dataset, &write.upsert, version, now, false)?;
        let mut inner = lock(&self.inner)?;
        let stored = inner.dataset_mut(tenant, dataset)?;
        if stored.dataset.latest_version != latest {
            return Err(Error::internal(
                "dataset version changed while the writer gate was held",
            ));
        }
        Self::apply(stored, built, &write.delete, version, now)?;
        Ok(version)
    }

    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion> {
        let _writer = self.writer.lock().await;
        let already = |dataset: &DatasetId| {
            Error::conflict(format!("dataset `{dataset}` already has a version"))
        };
        if lock(&self.inner)?
            .dataset(tenant, dataset)?
            .dataset
            .latest_version
            .is_some()
        {
            return Err(already(dataset));
        }
        if u64::try_from(items.len()).unwrap_or(u64::MAX) > MAX_ITEMS {
            return Err(Error::invalid_input(format!(
                "an import holds at most {MAX_ITEMS} items"
            )));
        }
        let mut seen = HashSet::new();
        for (index, item) in items.iter().enumerate() {
            item.validate().map_err(|err| {
                Error::new(err.code(), format!("item {index}: {}", err.message())).with_source(err)
            })?;
            if let Some(id) = &item.id
                && !seen.insert(id)
            {
                return Err(Error::invalid_input(format!(
                    "item `{id}` appears twice in the import"
                )));
            }
        }
        let version = DatasetVersion::FIRST;
        let now = Timestamp::now();
        let built = Self::build(dataset, items, version, now, true)?;
        let mut inner = lock(&self.inner)?;
        let stored = inner.dataset_mut(tenant, dataset)?;
        if stored.dataset.latest_version.is_some() {
            return Err(already(dataset));
        }
        Self::apply(stored, built, &[], version, now)?;
        Ok(version)
    }

    async fn get_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>> {
        let inner = lock(&self.inner)?;
        let stored = inner.dataset(tenant, dataset)?;
        let Some(version) = stored.resolve(version)? else {
            return Ok(None);
        };
        Ok(stored
            .items
            .get(id)
            .and_then(|item| item.item_at(version))
            .cloned())
    }

    async fn list_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>> {
        let inner = lock(&self.inner)?;
        let stored = inner.dataset(tenant, dataset)?;
        let version = stored.resolve(version)?;
        filter.validate()?;
        let after = page.cursor.as_deref().map(item_cursor).transpose()?;
        let Some(version) = version else {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        };
        let start = after.map_or(Bound::Unbounded, Bound::Excluded);
        let items = stored
            .items
            .range((start, Bound::Unbounded))
            .filter_map(|(_, item)| item.item_at(version))
            .filter(|item| filter.matches(item))
            .cloned();
        Ok(page_of(items, page, |item| item.id.to_string()))
    }

    async fn item_history(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>> {
        let inner = lock(&self.inner)?;
        let stored = inner.dataset(tenant, dataset)?;
        let after = page.cursor.as_deref().map(version_cursor).transpose()?;
        let revisions = stored
            .items
            .get(id)
            .filter(|item| !item.hidden)
            .into_iter()
            .flat_map(|item| &item.revisions)
            .map(|stored| &stored.revision)
            .filter(|revision| after.is_none_or(|after| revision.version > after))
            .cloned();
        Ok(page_of(revisions, page, |revision| {
            revision.version.to_string()
        }))
    }

    async fn list_versions(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        page: &PageRequest,
    ) -> Result<Page<VersionInfo>> {
        let inner = lock(&self.inner)?;
        let stored = inner.dataset(tenant, dataset)?;
        let before = page.cursor.as_deref().map(version_cursor).transpose()?;
        let versions = stored
            .versions
            .iter()
            .rev()
            .filter(|info| before.is_none_or(|before| info.version < before))
            .cloned();
        Ok(page_of(versions, page, |info| info.version.to_string()))
    }

    async fn hide_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<()> {
        let mut inner = lock(&self.inner)?;
        let Ok(stored) = inner.dataset_mut(tenant, dataset) else {
            return Ok(());
        };
        if stored.items.get(id).is_none_or(|item| item.hidden) {
            return Ok(());
        }
        if let Some(size) = stored.latest_size(id) {
            stored.dataset.item_count = stored.dataset.item_count.saturating_sub(1);
            stored.bytes = stored.bytes.saturating_sub(size);
        }
        if let Some(item) = stored.items.get_mut(id) {
            item.hidden = true;
        }
        Ok(())
    }

    async fn purge_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<PurgedSources> {
        let mut inner = lock(&self.inner)?;
        let Ok(stored) = inner.dataset_mut(tenant, dataset) else {
            return Ok(PurgedSources::default());
        };
        let visible_size = stored.latest_size(id);
        let Some(item) = stored.items.remove(id) else {
            return Ok(PurgedSources::default());
        };
        if let Some(size) = visible_size {
            stored.dataset.item_count = stored.dataset.item_count.saturating_sub(1);
            stored.bytes = stored.bytes.saturating_sub(size);
        }
        Ok(PurgedSources::from_sources(
            item.revisions
                .iter()
                .filter_map(|stored| stored.revision.item.as_ref())
                .map(|item| &item.source),
        ))
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemoryDatasetStore>();
};
