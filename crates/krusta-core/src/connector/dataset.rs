use async_trait::async_trait;

use crate::dataset::{
    Dataset, DatasetItem, DatasetPatch, DatasetVersion, ItemFilter, ItemRevision, ItemWrite,
    NewDataset, NewItem, PurgedSources, VersionInfo,
};
use crate::error::Result;
use crate::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
use crate::page::{Page, PageRequest};

/// Keeps datasets, their versioned items and the history of every item (RFC 0017).
///
/// Contract, checked by `krusta_testkit::dataset_store`:
///
/// - Every method works in one tenant: a dataset of tenant A is never read, changed or
///   deleted through tenant B.
/// - Every method except `create_dataset`, `get_dataset`, `get_dataset_by_name`,
///   `list_datasets` and `delete_dataset` names a dataset. For one missing in the tenant
///   (the same id in another tenant included) it answers `not_found`, checked before any
///   other rule. The exceptions are `hide_item` and `purge_item`, which answer `Ok`, with
///   nothing purged, for a missing dataset or item: they are idempotent.
/// - A `version` above the dataset's `latest_version`, or any version of a dataset with no
///   version yet, is `invalid_input` in `get_item` and `list_items`
///   ([`Dataset::resolve_version`] is the reference).
/// - `write_items` applies one [`ItemWrite`] as one new version, atomically:
///   - the rules of [`ItemWrite::validate`] (an empty write, too many items, an id twice,
///     an invalid item) are `invalid_input`;
///   - an `expected_version` that differs from the dataset's (`0` for no version yet) is
///     `conflict`;
///   - a [`NewItem`] without `id` creates an item with a new id; with an `id`, it updates
///     that item, and an id the dataset never had, or one deleted or hidden at the latest
///     version, is `not_found` (only `import_items` chooses ids; a deleted item is not
///     revived);
///   - deleting an id that is absent, deleted or hidden at the latest version is
///     `not_found`;
///   - an item larger than [`MAX_ITEM_BYTES`](crate::dataset::MAX_ITEM_BYTES), or a
///     latest version above [`MAX_ITEMS`](crate::dataset::MAX_ITEMS) items or
///     [`MAX_DATASET_ITEM_BYTES`](crate::dataset::MAX_DATASET_ITEM_BYTES) of serialized
///     items, is `invalid_input`;
///   - any error writes nothing and creates no version;
///   - without `expected_version`, concurrent writes all succeed, as consecutive
///     versions.
/// - `list_datasets` lists by name; `list_items` by item id in byte order (the `Ord` of
///   [`DatasetItemId`]; SQL stores sort with a binary collation such as `COLLATE "C"`);
///   `item_history` oldest first; `list_versions` newest first. Cursors survive writes
///   between two pages and are parsed with [`name_cursor`](crate::dataset::name_cursor),
///   [`item_cursor`](crate::dataset::item_cursor) and
///   [`version_cursor`](crate::dataset::version_cursor); a malformed one is
///   `invalid_input`.
/// - A hidden item is gone from every read (`get_item`, `list_items`, `item_history`) at
///   every version, and from `item_count`, until `purge_item` removes its revisions.
///
/// Dataset schemas are not supported yet: [`NewDataset::validate`] and
/// [`DatasetPatch::validate`] refuse them, so stores never check items against one.
#[async_trait]
pub trait DatasetStore: Send + Sync {
    /// Creates a dataset from `new` (after [`NewDataset::validate`]) in `tenant` and
    /// returns it, with its id, timestamps, `latest_version: None` and `item_count: 0` set
    /// by the store ([`Dataset::create`]). `conflict` when the name exists in the tenant.
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset>;

    /// The dataset `id` of `tenant`.
    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>>;

    /// The dataset of `tenant` named `name`.
    async fn get_dataset_by_name(
        &self,
        tenant: &TenantId,
        name: &DatasetName,
    ) -> Result<Option<Dataset>>;

    /// The datasets of `tenant`, by name.
    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>>;

    /// Applies the fields set in `patch` (after [`DatasetPatch::validate`], through
    /// [`Dataset::apply`]) and returns the dataset. Never touches versions or counts, so it
    /// cannot race with `write_items`, and does not create a version. `conflict` for a
    /// name another dataset of the tenant has.
    async fn update_dataset(
        &self,
        tenant: &TenantId,
        id: &DatasetId,
        patch: &DatasetPatch,
    ) -> Result<Dataset>;

    /// Deletes the dataset, its items, their history and its versions. Idempotent.
    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()>;

    /// Applies one write as one new version, atomically, and returns the version. Backends
    /// check the dataset's new totals with
    /// [`check_totals`](crate::dataset::check_totals) before they commit.
    async fn write_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        write: &ItemWrite,
    ) -> Result<DatasetVersion>;

    /// Writes `items` into a dataset that has no version yet, as version 1, and returns
    /// it. Items keep their `id`; one without gets a new id. `conflict` when the dataset
    /// already has a version; an invalid item, an id twice, more than
    /// [`MAX_ITEMS`](crate::dataset::MAX_ITEMS) items or the size limits of `write_items`
    /// are `invalid_input`. Atomic: any error writes nothing. Backends run
    /// [`check_import`](crate::dataset::check_import) for the rules that need no store and
    /// [`check_totals`](crate::dataset::check_totals) on the totals, as `write_items` does.
    async fn import_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        items: &[NewItem],
    ) -> Result<DatasetVersion>;

    /// The item as of `version` (latest when `None`); `None` when it is absent, deleted or
    /// hidden then.
    async fn get_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        version: Option<DatasetVersion>,
    ) -> Result<Option<DatasetItem>>;

    /// The items as of `version` (latest when `None`) that match `filter` (after
    /// [`ItemFilter::validate`]; [`ItemFilter::matches`] is the reference, and
    /// [`ItemFilter::matcher`] runs it over many items), by item id in byte order.
    ///
    /// A page also ends before its records pass [`MAX_PAGE_BYTES`](crate::page::MAX_PAGE_BYTES)
    /// in stored size, keeping at least one, and then carries a next cursor.
    async fn list_items(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        version: Option<DatasetVersion>,
        filter: &ItemFilter,
        page: &PageRequest,
    ) -> Result<Page<DatasetItem>>;

    /// Every revision of an item, oldest first; empty for an item the dataset never had,
    /// a purged one or a hidden one.
    ///
    /// A page also ends before its records pass [`MAX_PAGE_BYTES`](crate::page::MAX_PAGE_BYTES)
    /// in stored size, keeping at least one, and then carries a next cursor.
    async fn item_history(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
        page: &PageRequest,
    ) -> Result<Page<ItemRevision>>;

    /// The versions of a dataset, newest first.
    async fn list_versions(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        page: &PageRequest,
    ) -> Result<Page<VersionInfo>>;

    /// Hides the item from every version and every read, and from `item_count`, keeping
    /// its revisions until `purge_item`. An update or delete of it is then `not_found`.
    /// Idempotent.
    async fn hide_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<()>;

    /// Removes every revision of the item, hidden or not. Idempotent. Does not create a
    /// version, and the versions it was written in stay listed with `changed` unchanged.
    /// Returns the trace ids of [`ItemSource::Trace`](crate::dataset::ItemSource::Trace)
    /// in the removed revisions ([`PurgedSources::from_sources`]); empty when there was
    /// nothing to remove.
    async fn purge_item(
        &self,
        tenant: &TenantId,
        dataset: &DatasetId,
        id: &DatasetItemId,
    ) -> Result<PurgedSources>;
}
