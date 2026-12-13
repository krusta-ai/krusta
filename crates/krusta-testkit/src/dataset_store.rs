//! Conformance suite for [`DatasetStore`] (RFC 0017).
//!
//! Every check works in its own tenants (see [`unique_name`](crate::unique_name)), so the
//! suite passes on a shared, non-empty store. The limit checks import [`MAX_ITEMS`]
//! small items into one dataset, and [`MAX_DATASET_ITEM_BYTES`] of large items into
//! another.

#![expect(
    clippy::cognitive_complexity,
    reason = "each check is a flat list of assertions; splitting them hides the scenario"
)]

use krusta_core::ErrorCode;
use krusta_core::Result;
use krusta_core::connector::DatasetStore;
use krusta_core::dataset::{
    Dataset, DatasetPatch, DatasetVersion, ItemChange, ItemFilter, ItemSource, ItemSourceKind,
    ItemWrite, MAX_DATASET_ITEM_BYTES, MAX_ITEM_BYTES, MAX_ITEMS, NewDataset, NewItem,
};
use krusta_core::id::{DatasetId, DatasetItemId, DatasetName, TenantId};
use krusta_core::page::{MAX_PAGE_BYTES, PageRequest};
use krusta_core::trace::TraceId;
use serde_json::json;

/// Runs every check against stores from `make`.
pub async fn run_all<S, F>(make: F)
where
    S: DatasetStore,
    F: Fn() -> S,
{
    dataset_checks(&make).await;
    write_checks(&make).await;
    read_checks(&make).await;
    purge_checks(&make).await;
}

async fn dataset_checks<S: DatasetStore, F: Fn() -> S>(make: &F) {
    datasets_round_trip(make()).await;
    tenants_never_cross(make()).await;
    list_datasets_pages_by_name(make()).await;
    update_changes_fields_only(make()).await;
    delete_dataset_removes_everything(make()).await;
    missing_dataset_is_not_found(make()).await;
}

async fn write_checks<S: DatasetStore, F: Fn() -> S>(make: &F) {
    writes_create_versions(make()).await;
    broken_writes_change_nothing(make()).await;
    expected_version_guards_writes(make()).await;
    concurrent_writes_get_consecutive_versions(make()).await;
    import_keeps_ids(make()).await;
    item_limit_is_invalid_input(make()).await;
    byte_limit_is_invalid_input(make()).await;
}

async fn read_checks<S: DatasetStore, F: Fn() -> S>(make: &F) {
    reads_as_of_a_version(make()).await;
    versions_out_of_range_are_invalid_input(make()).await;
    list_items_pages_in_byte_order(make()).await;
    list_items_filters(make()).await;
    sparse_matches_page(make()).await;
    history_and_versions_page(make()).await;
    large_records_page_by_bytes(make()).await;
    large_history_pages_by_bytes(make()).await;
    cursors_survive_writes(make()).await;
    broken_cursors_are_invalid_input(make()).await;
}

async fn purge_checks<S: DatasetStore, F: Fn() -> S>(make: &F) {
    hide_item_hides_everywhere(make()).await;
    purge_item_returns_sources(make()).await;
    purging_a_deleted_item_keeps_the_count(make()).await;
}

fn tenant(check: &str) -> TenantId {
    TenantId::try_from(crate::unique_name(check)).expect("valid tenant id")
}

fn name(name: &str) -> DatasetName {
    DatasetName::try_from(name).expect("valid dataset name")
}

fn item_id(id: &str) -> DatasetItemId {
    DatasetItemId::try_from(id).expect("valid item id")
}

fn trace(n: u128) -> TraceId {
    TraceId::from_u128(n)
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> ErrorCode {
    result.expect_err("expected an error").code()
}

fn upsert(items: Vec<NewItem>) -> ItemWrite {
    ItemWrite::default().with_upsert(items)
}

fn first(limit: u32) -> PageRequest {
    PageRequest::first(limit)
}

fn after(limit: u32, cursor: Option<String>) -> PageRequest {
    PageRequest {
        limit,
        cursor: Some(cursor.expect("a next page")),
    }
}

async fn create(store: &impl DatasetStore, tenant: &TenantId, dataset: &str) -> Dataset {
    store
        .create_dataset(tenant, &NewDataset::new(name(dataset)))
        .await
        .expect("create dataset")
}

/// Ids of the items `list_items` returns as of `version`, every page.
async fn listed(
    store: &impl DatasetStore,
    tenant: &TenantId,
    dataset: &DatasetId,
    version: Option<DatasetVersion>,
) -> Vec<String> {
    let page = store
        .list_items(
            tenant,
            dataset,
            version,
            &ItemFilter::default(),
            &first(1000),
        )
        .await
        .expect("list items");
    assert!(page.next_cursor.is_none(), "one page holds them");
    page.items
        .into_iter()
        .map(|item| item.id.to_string())
        .collect()
}

/// The id of the first item `list_items` returns at the latest version.
async fn listed_page(
    store: &impl DatasetStore,
    tenant: &TenantId,
    dataset: &DatasetId,
) -> DatasetItemId {
    store
        .list_items(tenant, dataset, None, &ItemFilter::default(), &first(1))
        .await
        .expect("list items")
        .items
        .remove(0)
        .id
}

async fn datasets_round_trip(store: impl DatasetStore) {
    let t = tenant("ds-round-trip");
    let new = NewDataset::new(name("faq")).with_description("Support questions");
    let dataset = store.create_dataset(&t, &new).await.unwrap();
    assert_eq!(dataset.tenant_id, t);
    assert_eq!(dataset.name, name("faq"));
    assert_eq!(dataset.description.as_deref(), Some("Support questions"));
    assert_eq!(dataset.latest_version, None);
    assert_eq!(dataset.item_count, 0);

    let read = store.get_dataset(&t, &dataset.id).await.unwrap();
    assert_eq!(read.as_ref(), Some(&dataset));
    let by_name = store.get_dataset_by_name(&t, &name("faq")).await.unwrap();
    assert_eq!(by_name.as_ref(), Some(&dataset));
    assert_eq!(
        store.get_dataset_by_name(&t, &name("other")).await.unwrap(),
        None
    );
    assert_eq!(
        store.get_dataset(&t, &DatasetId::generate()).await.unwrap(),
        None
    );
    assert_eq!(
        code(
            store
                .create_dataset(&t, &NewDataset::new(name("faq")))
                .await
        ),
        ErrorCode::Conflict,
        "a name is unique in a tenant"
    );
}

async fn tenants_never_cross(store: impl DatasetStore) {
    let a = tenant("ds-tenant-a");
    let b = tenant("ds-tenant-b");
    let dataset = create(&store, &a, "faq").await;
    store
        .write_items(&a, &dataset.id, &upsert(vec![NewItem::new(json!("q"))]))
        .await
        .unwrap();

    let other = create(&store, &b, "faq").await;
    assert_ne!(other.id, dataset.id, "the same name in another tenant");
    assert_eq!(store.get_dataset(&b, &dataset.id).await.unwrap(), None);
    assert_eq!(
        store.get_dataset_by_name(&b, &name("faq")).await.unwrap(),
        Some(other.clone())
    );
    let datasets = store.list_datasets(&b, &first(10)).await.unwrap();
    assert_eq!(datasets.items, vec![other]);

    let id = item_id(&listed(&store, &a, &dataset.id, None).await[0]);
    store.delete_dataset(&b, &dataset.id).await.unwrap();
    store.hide_item(&b, &dataset.id, &id).await.unwrap();
    let purged = store.purge_item(&b, &dataset.id, &id).await.unwrap();
    assert_eq!(purged.trace_ids, []);
    let still = store.get_dataset(&a, &dataset.id).await.unwrap().unwrap();
    assert_eq!(
        still.item_count, 1,
        "tenant b cannot delete, hide or purge in a"
    );
    assert!(
        store
            .get_item(&a, &dataset.id, &id, None)
            .await
            .unwrap()
            .is_some()
    );
}

async fn list_datasets_pages_by_name(store: impl DatasetStore) {
    let t = tenant("ds-list");
    for dataset in ["c", "a", "b"] {
        create(&store, &t, dataset).await;
    }
    let one = store.list_datasets(&t, &first(2)).await.unwrap();
    let names: Vec<_> = one.items.iter().map(|d| d.name.to_string()).collect();
    assert_eq!(names, ["a", "b"]);
    let two = store
        .list_datasets(&t, &after(2, one.next_cursor))
        .await
        .unwrap();
    let names: Vec<_> = two.items.iter().map(|d| d.name.to_string()).collect();
    assert_eq!(names, ["c"]);
    assert_eq!(two.next_cursor, None);
}

async fn update_changes_fields_only(store: impl DatasetStore) {
    let t = tenant("ds-update");
    let dataset = create(&store, &t, "faq").await;
    create(&store, &t, "taken").await;
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("q"))]))
        .await
        .unwrap();

    let mut patch = DatasetPatch::default();
    patch.name = Some(name("faq-v2"));
    patch.description = Some(Some("new".into()));
    let updated = store.update_dataset(&t, &dataset.id, &patch).await.unwrap();
    assert_eq!(updated.name, name("faq-v2"));
    assert_eq!(updated.description.as_deref(), Some("new"));
    assert_eq!(updated.latest_version, Some(DatasetVersion::FIRST));
    assert_eq!(updated.item_count, 1);
    assert_eq!(
        store.get_dataset_by_name(&t, &name("faq")).await.unwrap(),
        None
    );
    assert_eq!(
        store
            .get_dataset_by_name(&t, &name("faq-v2"))
            .await
            .unwrap(),
        Some(updated.clone())
    );
    let versions = store
        .list_versions(&t, &dataset.id, &first(10))
        .await
        .unwrap();
    assert_eq!(versions.items.len(), 1, "an update creates no version");

    let mut clear = DatasetPatch::default();
    clear.description = Some(None);
    let cleared = store.update_dataset(&t, &dataset.id, &clear).await.unwrap();
    assert_eq!(cleared.description, None);
    assert_eq!(cleared.name, name("faq-v2"), "absent fields stay");

    let mut steal = DatasetPatch::default();
    steal.name = Some(name("taken"));
    assert_eq!(
        code(store.update_dataset(&t, &dataset.id, &steal).await),
        ErrorCode::Conflict
    );
    let mut same = DatasetPatch::default();
    same.name = Some(name("faq-v2"));
    store
        .update_dataset(&t, &dataset.id, &same)
        .await
        .expect("keeping its own name is no conflict");
}

async fn delete_dataset_removes_everything(store: impl DatasetStore) {
    let t = tenant("ds-delete");
    let dataset = create(&store, &t, "faq").await;
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("q"))]))
        .await
        .unwrap();
    store.delete_dataset(&t, &dataset.id).await.unwrap();
    store
        .delete_dataset(&t, &dataset.id)
        .await
        .expect("delete is idempotent");
    assert_eq!(store.get_dataset(&t, &dataset.id).await.unwrap(), None);
    assert_eq!(
        code(store.list_versions(&t, &dataset.id, &first(10)).await),
        ErrorCode::NotFound
    );
    let again = create(&store, &t, "faq").await;
    assert_eq!(again.item_count, 0, "the name is free again, with no items");
    assert_eq!(
        listed(&store, &t, &again.id, None).await,
        Vec::<String>::new()
    );
}

async fn missing_dataset_is_not_found(store: impl DatasetStore) {
    let t = tenant("ds-missing");
    let other = tenant("ds-missing-other");
    let elsewhere = create(&store, &other, "faq").await;
    let item = item_id("dsi_1");
    let filter = ItemFilter::default();
    for missing in [DatasetId::generate(), elsewhere.id] {
        let checks = [
            code(
                store
                    .update_dataset(&t, &missing, &DatasetPatch::default())
                    .await,
            ),
            code(store.write_items(&t, &missing, &ItemWrite::default()).await),
            code(store.import_items(&t, &missing, &[]).await),
            code(store.get_item(&t, &missing, &item, None).await),
            code(
                store
                    .list_items(&t, &missing, None, &filter, &first(1))
                    .await,
            ),
            code(store.item_history(&t, &missing, &item, &first(1)).await),
            code(store.list_versions(&t, &missing, &first(1)).await),
        ];
        assert!(
            checks.iter().all(|code| *code == ErrorCode::NotFound),
            "not_found before any other rule: {checks:?}"
        );
        store.hide_item(&t, &missing, &item).await.unwrap();
        let purged = store.purge_item(&t, &missing, &item).await.unwrap();
        assert!(purged.trace_ids.is_empty() && !purged.truncated);
    }
}

async fn writes_create_versions(store: impl DatasetStore) {
    let t = tenant("ds-versions");
    let dataset = create(&store, &t, "faq").await;
    let v1 = store
        .write_items(
            &t,
            &dataset.id,
            &upsert(vec![NewItem::new(json!("a")), NewItem::new(json!("b"))]),
        )
        .await
        .unwrap();
    assert_eq!(v1, DatasetVersion::FIRST);
    let ids = listed(&store, &t, &dataset.id, None).await;
    assert_eq!(ids.len(), 2);
    let (keep, drop) = (item_id(&ids[0]), item_id(&ids[1]));
    let kept = store
        .get_item(&t, &dataset.id, &keep, None)
        .await
        .unwrap()
        .unwrap();

    let write = upsert(vec![
        NewItem::new(json!("a2")).with_id(keep.clone()),
        NewItem::new(json!("c")),
    ])
    .with_delete(vec![drop.clone()]);
    let v2 = store.write_items(&t, &dataset.id, &write).await.unwrap();
    assert_eq!(v2.get(), 2);

    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.latest_version, Some(v2));
    assert_eq!(read.item_count, 2);
    let at_v2 = store
        .get_item(&t, &dataset.id, &keep, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(at_v2.input, json!("a2"));
    assert_eq!(at_v2.version, v2);
    assert_eq!(
        store
            .get_item(&t, &dataset.id, &keep, Some(v1))
            .await
            .unwrap(),
        Some(kept),
        "version 1 still reads the first revision"
    );
    assert_eq!(
        store.get_item(&t, &dataset.id, &drop, None).await.unwrap(),
        None
    );
    assert!(
        store
            .get_item(&t, &dataset.id, &drop, Some(v1))
            .await
            .unwrap()
            .is_some(),
        "a delete keeps earlier versions"
    );

    history_matches_the_writes(&store, &t, &dataset.id, &keep, &drop).await;
}

/// The history and versions that `writes_create_versions` leaves.
async fn history_matches_the_writes(
    store: &impl DatasetStore,
    t: &TenantId,
    dataset: &DatasetId,
    keep: &DatasetItemId,
    drop: &DatasetItemId,
) {
    let history = store
        .item_history(t, dataset, drop, &first(10))
        .await
        .unwrap();
    let changes: Vec<_> = history
        .items
        .iter()
        .map(|r| (r.version.get(), r.change, r.item.is_some()))
        .collect();
    assert_eq!(
        changes,
        [
            (1, ItemChange::Created, true),
            (2, ItemChange::Deleted, false)
        ]
    );
    let history = store
        .item_history(t, dataset, keep, &first(10))
        .await
        .unwrap();
    let changes: Vec<_> = history.items.iter().map(|r| r.change).collect();
    assert_eq!(changes, [ItemChange::Created, ItemChange::Updated]);

    let versions = store.list_versions(t, dataset, &first(10)).await.unwrap();
    let versions: Vec<_> = versions
        .items
        .iter()
        .map(|v| (v.version.get(), v.changed))
        .collect();
    assert_eq!(
        versions,
        [(2, 3), (1, 2)],
        "newest first, with changed items"
    );
}

async fn broken_writes_change_nothing(store: impl DatasetStore) {
    let t = tenant("ds-broken");
    let dataset = create(&store, &t, "faq").await;
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("a"))]))
        .await
        .unwrap();
    let id = item_id(&listed(&store, &t, &dataset.id, None).await[0]);
    store
        .write_items(
            &t,
            &dataset.id,
            &ItemWrite::default().with_delete(vec![id.clone()]),
        )
        .await
        .unwrap();
    let before = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();

    let new = || NewItem::new(json!("fresh"));
    let unknown = item_id("dsi_never");
    let huge = NewItem::new(json!("x".repeat(MAX_ITEM_BYTES)));
    let cases = [
        (ItemWrite::default(), ErrorCode::InvalidInput),
        (
            upsert(vec![new().with_id(unknown.clone())]).with_delete(vec![unknown.clone()]),
            ErrorCode::InvalidInput,
        ),
        (upsert(vec![new(), huge]), ErrorCode::InvalidInput),
        (
            upsert(vec![new(), new().with_id(unknown.clone())]),
            ErrorCode::NotFound,
        ),
        (
            upsert(vec![new(), new().with_id(id.clone())]),
            ErrorCode::NotFound,
        ),
        (
            upsert(vec![new()]).with_delete(vec![id.clone()]),
            ErrorCode::NotFound,
        ),
        (
            upsert(vec![new()]).with_delete(vec![unknown]),
            ErrorCode::NotFound,
        ),
    ];
    for (index, (write, expected)) in cases.into_iter().enumerate() {
        assert_eq!(
            code(store.write_items(&t, &dataset.id, &write).await),
            expected,
            "case {index}"
        );
        let after = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
        assert_eq!(
            (after.latest_version, after.item_count),
            (before.latest_version, before.item_count),
            "case {index} wrote nothing"
        );
    }
    let versions = store
        .list_versions(&t, &dataset.id, &first(10))
        .await
        .unwrap();
    assert_eq!(versions.items.len(), 2, "no version from a failed write");
}

async fn expected_version_guards_writes(store: impl DatasetStore) {
    let t = tenant("ds-expected");
    let dataset = create(&store, &t, "faq").await;
    let write = |expected| upsert(vec![NewItem::new(json!("q"))]).expecting(expected);
    assert_eq!(
        code(store.write_items(&t, &dataset.id, &write(1)).await),
        ErrorCode::Conflict
    );
    let v1 = store.write_items(&t, &dataset.id, &write(0)).await.unwrap();
    assert_eq!(v1, DatasetVersion::FIRST);
    assert_eq!(
        code(store.write_items(&t, &dataset.id, &write(0)).await),
        ErrorCode::Conflict
    );
    let v2 = store.write_items(&t, &dataset.id, &write(1)).await.unwrap();
    assert_eq!(v2.get(), 2);
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 2, "only the matching writes landed");
}

async fn concurrent_writes_get_consecutive_versions(store: impl DatasetStore) {
    let t = tenant("ds-concurrent");
    let dataset = create(&store, &t, "faq").await;
    let writes: Vec<_> = (0..8)
        .map(|n| upsert(vec![NewItem::new(json!(n))]))
        .collect();
    let results = futures_util::future::join_all(
        writes
            .iter()
            .map(|write| store.write_items(&t, &dataset.id, write)),
    )
    .await;
    let mut versions: Vec<u64> = results
        .into_iter()
        .map(|result| result.expect("concurrent writes all succeed").get())
        .collect();
    versions.sort_unstable();
    assert_eq!(versions, (1..=8).collect::<Vec<_>>());
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 8);
    let listed = store
        .list_versions(&t, &dataset.id, &first(100))
        .await
        .unwrap();
    assert_eq!(listed.items.len(), 8);
    // Each item was written as the version its write got, at that version's time, and
    // versions are written in time order.
    let items = store
        .list_items(&t, &dataset.id, None, &ItemFilter::default(), &first(100))
        .await
        .unwrap();
    for item in &items.items {
        let info = listed
            .items
            .iter()
            .find(|info| info.version == item.version)
            .expect("the item's version exists");
        assert_eq!(
            item.created_at, info.created_at,
            "item of version {}",
            item.version
        );
        assert!(read.updated_at >= info.created_at);
    }
    let mut by_version: Vec<_> = listed.items.iter().collect();
    by_version.sort_unstable_by_key(|info| info.version);
    assert!(
        by_version
            .windows(2)
            .all(|pair| pair[0].created_at <= pair[1].created_at),
        "later versions are not written earlier"
    );
}

async fn import_keeps_ids(store: impl DatasetStore) {
    let t = tenant("ds-import");
    let dataset = create(&store, &t, "faq").await;
    let twice = [
        NewItem::new(json!("a")).with_id(item_id("dsi_1")),
        NewItem::new(json!("b")).with_id(item_id("dsi_1")),
    ];
    assert_eq!(
        code(store.import_items(&t, &dataset.id, &twice).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(listed(&store, &t, &dataset.id, None).await.len(), 0);

    let items = [
        NewItem::new(json!("a")).with_id(item_id("dsi_2")),
        NewItem::new(json!("b")).with_id(item_id("dsi_1")),
        NewItem::new(json!("c")),
    ];
    let version = store.import_items(&t, &dataset.id, &items).await.unwrap();
    assert_eq!(version, DatasetVersion::FIRST);
    let ids = listed(&store, &t, &dataset.id, None).await;
    assert_eq!(ids.len(), 3);
    assert!(ids.contains(&"dsi_1".to_owned()) && ids.contains(&"dsi_2".to_owned()));
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!((read.latest_version, read.item_count), (Some(version), 3));
    let history = store
        .item_history(&t, &dataset.id, &item_id("dsi_1"), &first(10))
        .await
        .unwrap();
    assert_eq!(history.items.len(), 1);
    assert_eq!(history.items[0].change, ItemChange::Created);

    assert_eq!(
        code(store.import_items(&t, &dataset.id, &items).await),
        ErrorCode::Conflict,
        "a dataset with a version takes no import"
    );
    store
        .write_items(
            &t,
            &dataset.id,
            &upsert(vec![NewItem::new(json!("b2")).with_id(item_id("dsi_1"))]),
        )
        .await
        .expect("imported ids can be updated");
}

async fn item_limit_is_invalid_input(store: impl DatasetStore) {
    let t = tenant("ds-limit");
    let dataset = create(&store, &t, "faq").await;
    let count = usize::try_from(MAX_ITEMS).expect("fits");
    let items: Vec<_> = (0..count).map(|n| NewItem::new(json!(n))).collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    assert_eq!(
        code(
            store
                .write_items(
                    &t,
                    &dataset.id,
                    &upsert(vec![NewItem::new(json!("one more"))])
                )
                .await
        ),
        ErrorCode::InvalidInput
    );
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, MAX_ITEMS);

    let first_id = listed_page(&store, &t, &dataset.id).await;
    store
        .write_items(
            &t,
            &dataset.id,
            &ItemWrite::default().with_delete(vec![first_id]),
        )
        .await
        .unwrap();
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("fits"))]))
        .await
        .expect("a delete frees a slot");

    let other = create(&store, &t, "too-many").await;
    let items: Vec<_> = (0..=count).map(|n| NewItem::new(json!(n))).collect();
    assert_eq!(
        code(store.import_items(&t, &other.id, &items).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        code(store.import_items(&t, &dataset.id, &items).await),
        ErrorCode::Conflict,
        "a dataset with a version answers conflict before the item limit"
    );
    assert_eq!(
        code(store.import_items(&t, &DatasetId::generate(), &items).await),
        ErrorCode::NotFound,
        "a missing dataset answers not_found before the item limit"
    );
}

async fn byte_limit_is_invalid_input(store: impl DatasetStore) {
    let t = tenant("ds-bytes");
    let dataset = create(&store, &t, "large").await;
    // 256 items just under 1 MiB fill the dataset to 256 KiB under its byte limit.
    let big = MAX_ITEM_BYTES - 1024;
    let count = usize::try_from(MAX_DATASET_ITEM_BYTES).expect("fits") / MAX_ITEM_BYTES;
    let items: Vec<_> = (0..count)
        .map(|n| NewItem::new(json!(format!("{n:04}{}", "x".repeat(big - 16)))))
        .collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let mut too_much = items;
    too_much.push(NewItem::new(json!("y".repeat(MAX_ITEM_BYTES / 2))));
    let other = create(&store, &t, "too-large").await;
    assert_eq!(
        code(store.import_items(&t, &other.id, &too_much).await),
        ErrorCode::InvalidInput,
        "an import past the byte limit"
    );
    drop(too_much);
    let read = store.get_dataset(&t, &other.id).await.unwrap().unwrap();
    assert_eq!(read.latest_version, None, "a failed import writes nothing");
    let half = || NewItem::new(json!("y".repeat(MAX_ITEM_BYTES / 2)));
    assert_eq!(
        code(
            store
                .write_items(&t, &dataset.id, &upsert(vec![half()]))
                .await
        ),
        ErrorCode::InvalidInput,
        "past the byte limit"
    );
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(
        read.latest_version,
        Some(DatasetVersion::FIRST),
        "nothing written"
    );

    let large = listed_page(&store, &t, &dataset.id).await;
    let shrink = upsert(vec![NewItem::new(json!("small")).with_id(large.clone())]);
    store
        .write_items(&t, &dataset.id, &shrink)
        .await
        .expect("an update frees the bytes of the old revision");
    store
        .write_items(&t, &dataset.id, &upsert(vec![half()]))
        .await
        .expect("the freed bytes take a new item");
    let mut full = false;
    for _ in 0..2 {
        match store
            .write_items(&t, &dataset.id, &upsert(vec![half()]))
            .await
        {
            Ok(_) => {}
            Err(err) => {
                assert_eq!(err.code(), ErrorCode::InvalidInput);
                full = true;
                break;
            }
        }
    }
    assert!(full, "the dataset fills up again");
    let page = store
        .list_items(&t, &dataset.id, None, &ItemFilter::default(), &first(2))
        .await
        .unwrap();
    let hidden = page
        .items
        .into_iter()
        .map(|item| item.id)
        .find(|id| *id != large)
        .expect("a large item");
    store.hide_item(&t, &dataset.id, &hidden).await.unwrap();
    store
        .write_items(&t, &dataset.id, &upsert(vec![half()]))
        .await
        .expect("a hidden item frees its bytes");
}

async fn reads_as_of_a_version(store: impl DatasetStore) {
    let t = tenant("ds-as-of");
    let dataset = create(&store, &t, "faq").await;
    assert_eq!(
        store
            .get_item(&t, &dataset.id, &item_id("dsi_1"), None)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        listed(&store, &t, &dataset.id, None).await,
        Vec::<String>::new()
    );

    let items = [
        NewItem::new(json!("a")).with_id(item_id("dsi_1")),
        NewItem::new(json!("b")).with_id(item_id("dsi_2")),
    ];
    let v1 = store.import_items(&t, &dataset.id, &items).await.unwrap();
    let v2 = store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("c"))]))
        .await
        .unwrap();
    let v3 = store
        .write_items(
            &t,
            &dataset.id,
            &ItemWrite::default().with_delete(vec![item_id("dsi_1")]),
        )
        .await
        .unwrap();
    assert_eq!(
        listed(&store, &t, &dataset.id, Some(v1)).await,
        ["dsi_1", "dsi_2"]
    );
    assert_eq!(listed(&store, &t, &dataset.id, Some(v2)).await.len(), 3);
    let latest = listed(&store, &t, &dataset.id, None).await;
    assert_eq!(latest, listed(&store, &t, &dataset.id, Some(v3)).await);
    assert_eq!(latest.len(), 2);
    assert!(!latest.contains(&"dsi_1".to_owned()));
}

async fn versions_out_of_range_are_invalid_input(store: impl DatasetStore) {
    let t = tenant("ds-range");
    let dataset = create(&store, &t, "faq").await;
    let id = item_id("dsi_1");
    let filter = ItemFilter::default();
    let v1 = Some(DatasetVersion::FIRST);
    assert_eq!(
        code(store.get_item(&t, &dataset.id, &id, v1).await),
        ErrorCode::InvalidInput,
        "no version yet"
    );
    assert_eq!(
        code(
            store
                .list_items(&t, &dataset.id, v1, &filter, &first(1))
                .await
        ),
        ErrorCode::InvalidInput
    );
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("q"))]))
        .await
        .unwrap();
    let v2 = Some(DatasetVersion::FIRST.next().unwrap());
    assert_eq!(
        code(store.get_item(&t, &dataset.id, &id, v2).await),
        ErrorCode::InvalidInput
    );
    assert_eq!(
        code(
            store
                .list_items(&t, &dataset.id, v2, &filter, &first(1))
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn list_items_pages_in_byte_order(store: impl DatasetStore) {
    let t = tenant("ds-order");
    let dataset = create(&store, &t, "faq").await;
    let items: Vec<_> = ["dsi_b", "dsi_B", "dsi_a", "dsi_A", "dsi_1"]
        .into_iter()
        .map(|id| NewItem::new(json!(id)).with_id(item_id(id)))
        .collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let filter = ItemFilter::default();
    let mut ids = Vec::new();
    let mut page = first(2);
    loop {
        let got = store
            .list_items(&t, &dataset.id, None, &filter, &page)
            .await
            .unwrap();
        assert!(got.items.len() <= 2);
        ids.extend(got.items.into_iter().map(|item| item.id.to_string()));
        match got.next_cursor {
            Some(cursor) => page = after(2, Some(cursor)),
            None => break,
        }
    }
    assert_eq!(
        ids,
        ["dsi_1", "dsi_A", "dsi_B", "dsi_a", "dsi_b"],
        "byte order"
    );
}

/// A page of large items ends at [`MAX_PAGE_BYTES`] of records, well before
/// the limit, and the cursor still reaches every one.
async fn large_records_page_by_bytes(store: impl DatasetStore) {
    let t = tenant("ds-page-bytes");
    let dataset = create(&store, &t, "large").await;
    let big = MAX_ITEM_BYTES - 1024;
    let count = MAX_PAGE_BYTES / big + 4;
    // The budget is used, not just respected: records carry some overhead per backend.
    let full_page = MAX_PAGE_BYTES / (big + 4096);
    let items: Vec<_> = (0..count)
        .map(|n| NewItem::new(json!("x".repeat(big))).with_id(item_id(&format!("dsi_{n:02}"))))
        .collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let filter = ItemFilter::default();
    let mut ids = Vec::new();
    let mut page = first(100);
    let mut pages = 0;
    loop {
        let got = store
            .list_items(&t, &dataset.id, None, &filter, &page)
            .await
            .unwrap();
        if pages == 0 {
            assert!(
                got.items.len() >= full_page,
                "a first page of {}",
                got.items.len()
            );
        }
        assert!(!got.items.is_empty(), "every page keeps at least one item");
        assert!(
            got.items.len() * big <= MAX_PAGE_BYTES,
            "page of {} items",
            got.items.len()
        );
        pages += 1;
        ids.extend(got.items.into_iter().map(|item| item.id.to_string()));
        match got.next_cursor {
            Some(cursor) => page = after(100, Some(cursor)),
            None => break,
        }
    }
    assert!(pages > 1, "the byte budget cuts the first page");
    let expected: Vec<_> = (0..count).map(|n| format!("dsi_{n:02}")).collect();
    assert_eq!(ids, expected);
}

/// The history of one item rewritten with large values pages by bytes like its items.
async fn large_history_pages_by_bytes(store: impl DatasetStore) {
    let t = tenant("ds-history-bytes");
    let dataset = create(&store, &t, "large").await;
    let big = MAX_ITEM_BYTES - 1024;
    let count = MAX_PAGE_BYTES / big + 4;
    let full_page = MAX_PAGE_BYTES / (big + 4096);
    let id = item_id("dsi_00");
    let first_value = NewItem::new(json!("x".repeat(big))).with_id(id.clone());
    store
        .import_items(&t, &dataset.id, &[first_value])
        .await
        .unwrap();
    for n in 0..count {
        let value = json!(format!("{n}{}", "y".repeat(big)));
        let write = upsert(vec![NewItem::new(value).with_id(id.clone())]);
        store.write_items(&t, &dataset.id, &write).await.unwrap();
    }
    let mut versions = 0;
    let mut pages = 0;
    let mut page = first(100);
    loop {
        let got = store
            .item_history(&t, &dataset.id, &id, &page)
            .await
            .unwrap();
        if pages == 0 {
            assert!(
                got.items.len() >= full_page,
                "a first page of {}",
                got.items.len()
            );
        }
        assert!(
            !got.items.is_empty(),
            "every page keeps at least one revision"
        );
        assert!(
            got.items.len() * big <= MAX_PAGE_BYTES,
            "page of {} revisions",
            got.items.len()
        );
        pages += 1;
        versions += got.items.len();
        match got.next_cursor {
            Some(cursor) => page = after(100, Some(cursor)),
            None => break,
        }
    }
    assert!(pages > 1, "the byte budget cuts the first history page");
    assert_eq!(versions, count + 1, "the import and every rewrite");
}

/// A search whose matches lie hundreds of items apart still pages through them all:
/// stores that read in batches carry on past batches with no match.
async fn sparse_matches_page(store: impl DatasetStore) {
    let t = tenant("ds-sparse");
    let dataset = create(&store, &t, "sparse").await;
    let hits = [5, 180, 240];
    let items: Vec<_> = (0..250)
        .map(|n| {
            let input = if hits.contains(&n) { "needle" } else { "hay" };
            NewItem::new(json!(input)).with_id(item_id(&format!("dsi_{n:03}")))
        })
        .collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let filter = ItemFilter::text("needle");
    let got = store
        .list_items(&t, &dataset.id, None, &filter, &first(2))
        .await
        .unwrap();
    let ids: Vec<_> = got.items.iter().map(|item| item.id.to_string()).collect();
    assert_eq!(ids, ["dsi_005", "dsi_180"]);
    let rest = store
        .list_items(&t, &dataset.id, None, &filter, &after(2, got.next_cursor))
        .await
        .unwrap();
    let ids: Vec<_> = rest.items.iter().map(|item| item.id.to_string()).collect();
    assert_eq!(ids, ["dsi_240"]);
    assert_eq!(rest.next_cursor, None);
}

async fn list_items_filters(store: impl DatasetStore) {
    let t = tenant("ds-filter");
    let dataset = create(&store, &t, "faq").await;
    let mut metadata = serde_json::Map::new();
    metadata.insert("topic".into(), json!("Billing"));
    let items = [
        NewItem::new(json!({"question": "How do REFUNDS work?"})).with_id(item_id("dsi_1")),
        NewItem::new(json!("hello"))
            .with_id(item_id("dsi_2"))
            .with_metadata(metadata),
        NewItem::new(json!("refunds?"))
            .with_id(item_id("dsi_3"))
            .with_source(ItemSource::Trace {
                trace_id: trace(1),
                span_id: None,
            }),
        NewItem::new(json!({"refunds": 3})).with_id(item_id("dsi_4")),
    ];
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let ids = |filter: ItemFilter| {
        let store = &store;
        let t = &t;
        let id = &dataset.id;
        async move {
            let page = store
                .list_items(t, id, None, &filter, &first(10))
                .await
                .unwrap();
            page.items
                .into_iter()
                .map(|item| item.id.to_string())
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        ids(ItemFilter::text("refunds")).await,
        ["dsi_1", "dsi_3"],
        "string values only, case-insensitive"
    );
    assert_eq!(ids(ItemFilter::text("billing")).await, ["dsi_2"]);
    assert_eq!(
        ids(ItemFilter::default().with_source(ItemSourceKind::Trace)).await,
        ["dsi_3"]
    );
    assert_eq!(
        ids(ItemFilter::text("refunds").with_source(ItemSourceKind::Manual)).await,
        ["dsi_1"]
    );
    assert_eq!(
        code(
            store
                .list_items(&t, &dataset.id, None, &ItemFilter::text(""), &first(10))
                .await
        ),
        ErrorCode::InvalidInput
    );
}

async fn history_and_versions_page(store: impl DatasetStore) {
    let t = tenant("ds-paging");
    let dataset = create(&store, &t, "faq").await;
    let id = item_id("dsi_1");
    store
        .import_items(
            &t,
            &dataset.id,
            &[NewItem::new(json!(0)).with_id(id.clone())],
        )
        .await
        .unwrap();
    for n in 1..3 {
        store
            .write_items(
                &t,
                &dataset.id,
                &upsert(vec![NewItem::new(json!(n)).with_id(id.clone())]),
            )
            .await
            .unwrap();
    }
    let one = store
        .item_history(&t, &dataset.id, &id, &first(2))
        .await
        .unwrap();
    let two = store
        .item_history(&t, &dataset.id, &id, &after(2, one.next_cursor))
        .await
        .unwrap();
    let versions: Vec<_> = one
        .items
        .iter()
        .chain(&two.items)
        .map(|r| r.version.get())
        .collect();
    assert_eq!(versions, [1, 2, 3]);
    assert_eq!(two.next_cursor, None);

    let one = store
        .list_versions(&t, &dataset.id, &first(2))
        .await
        .unwrap();
    let two = store
        .list_versions(&t, &dataset.id, &after(2, one.next_cursor))
        .await
        .unwrap();
    let versions: Vec<_> = one
        .items
        .iter()
        .chain(&two.items)
        .map(|v| v.version.get())
        .collect();
    assert_eq!(versions, [3, 2, 1]);
    assert_eq!(two.next_cursor, None);
}

async fn cursors_survive_writes(store: impl DatasetStore) {
    let t = tenant("ds-cursor-writes");
    let dataset = create(&store, &t, "faq").await;
    let items: Vec<_> = ["dsi_b", "dsi_d", "dsi_f", "dsi_h"]
        .into_iter()
        .map(|id| NewItem::new(json!(id)).with_id(item_id(id)))
        .collect();
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    let filter = ItemFilter::default();
    let one = store
        .list_items(&t, &dataset.id, None, &filter, &first(2))
        .await
        .unwrap();
    store
        .write_items(
            &t,
            &dataset.id,
            &upsert(vec![NewItem::new(json!("d2")).with_id(item_id("dsi_d"))])
                .with_delete(vec![item_id("dsi_h")]),
        )
        .await
        .unwrap();
    let two = store
        .list_items(&t, &dataset.id, None, &filter, &after(10, one.next_cursor))
        .await
        .unwrap();
    let ids: Vec<_> = one
        .items
        .iter()
        .chain(&two.items)
        .map(|item| item.id.to_string())
        .filter(|id| id.starts_with("dsi_") && id.len() == 5)
        .collect();
    assert_eq!(
        ids,
        ["dsi_b", "dsi_d", "dsi_f"],
        "nothing skipped or repeated"
    );

    let one = store
        .list_versions(&t, &dataset.id, &first(1))
        .await
        .unwrap();
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("new"))]))
        .await
        .unwrap();
    let two = store
        .list_versions(&t, &dataset.id, &after(10, one.next_cursor))
        .await
        .unwrap();
    let versions: Vec<_> = one
        .items
        .iter()
        .chain(&two.items)
        .map(|v| v.version.get())
        .collect();
    assert_eq!(versions, [2, 1], "a newer version does not shift the pages");
}

async fn broken_cursors_are_invalid_input(store: impl DatasetStore) {
    let t = tenant("ds-cursor");
    let dataset = create(&store, &t, "faq").await;
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("q"))]))
        .await
        .unwrap();
    let broken = |cursor: &str| PageRequest {
        limit: 10,
        cursor: Some(cursor.to_owned()),
    };
    let id = item_id("dsi_1");
    let filter = ItemFilter::default();
    let checks = [
        code(store.list_datasets(&t, &broken("")).await),
        code(
            store
                .list_items(&t, &dataset.id, None, &filter, &broken("not an id"))
                .await,
        ),
        code(store.item_history(&t, &dataset.id, &id, &broken("x")).await),
        code(store.list_versions(&t, &dataset.id, &broken("0")).await),
    ];
    assert!(
        checks.iter().all(|code| *code == ErrorCode::InvalidInput),
        "{checks:?}"
    );
}

async fn hide_item_hides_everywhere(store: impl DatasetStore) {
    let t = tenant("ds-hide");
    let dataset = create(&store, &t, "faq").await;
    let id = item_id("dsi_1");
    let items = [
        NewItem::new(json!("secret")).with_id(id.clone()),
        NewItem::new(json!("other")).with_id(item_id("dsi_2")),
    ];
    let v1 = store.import_items(&t, &dataset.id, &items).await.unwrap();
    store.hide_item(&t, &dataset.id, &id).await.unwrap();
    store
        .hide_item(&t, &dataset.id, &id)
        .await
        .expect("hide is idempotent");
    store
        .hide_item(&t, &dataset.id, &item_id("dsi_never"))
        .await
        .expect("hiding a missing item is fine");

    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 1, "counted once");
    assert_eq!(read.latest_version, Some(v1), "no new version");
    assert_eq!(
        store
            .get_item(&t, &dataset.id, &id, Some(v1))
            .await
            .unwrap(),
        None
    );
    assert_eq!(listed(&store, &t, &dataset.id, Some(v1)).await, ["dsi_2"]);
    let history = store
        .item_history(&t, &dataset.id, &id, &first(10))
        .await
        .unwrap();
    assert_eq!(history.items, []);
    let update = upsert(vec![NewItem::new(json!("again")).with_id(id.clone())]);
    assert_eq!(
        code(store.write_items(&t, &dataset.id, &update).await),
        ErrorCode::NotFound
    );
    let delete = ItemWrite::default().with_delete(vec![id]);
    assert_eq!(
        code(store.write_items(&t, &dataset.id, &delete).await),
        ErrorCode::NotFound
    );
}

async fn purge_item_returns_sources(store: impl DatasetStore) {
    let t = tenant("ds-purge");
    let dataset = create(&store, &t, "faq").await;
    let id = item_id("dsi_1");
    let from = |n| ItemSource::Trace {
        trace_id: trace(n),
        span_id: None,
    };
    let items = [
        NewItem::new(json!("a"))
            .with_id(id.clone())
            .with_source(from(2)),
        NewItem::new(json!("b"))
            .with_id(item_id("dsi_2"))
            .with_source(from(9)),
    ];
    store.import_items(&t, &dataset.id, &items).await.unwrap();
    for source in [from(1), from(2)] {
        store
            .write_items(
                &t,
                &dataset.id,
                &upsert(vec![
                    NewItem::new(json!("a"))
                        .with_id(id.clone())
                        .with_source(source),
                ]),
            )
            .await
            .unwrap();
    }

    let purged = store.purge_item(&t, &dataset.id, &id).await.unwrap();
    assert_eq!(
        purged.trace_ids,
        [trace(1), trace(2)],
        "deduplicated, sorted"
    );
    assert!(!purged.truncated);
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 1);
    assert_eq!(read.latest_version.map(DatasetVersion::get), Some(3));
    let versions = store
        .list_versions(&t, &dataset.id, &first(10))
        .await
        .unwrap();
    let changed: Vec<_> = versions.items.iter().map(|v| v.changed).collect();
    assert_eq!(changed, [1, 1, 2], "versions stay, with changed unchanged");
    for version in 1..=3 {
        let version = DatasetVersion::try_from(version).unwrap();
        assert_eq!(
            listed(&store, &t, &dataset.id, Some(version)).await,
            ["dsi_2"]
        );
    }
    let again = store.purge_item(&t, &dataset.id, &id).await.unwrap();
    assert!(again.trace_ids.is_empty(), "a second purge finds nothing");

    let hidden = item_id("dsi_2");
    store.hide_item(&t, &dataset.id, &hidden).await.unwrap();
    let purged = store.purge_item(&t, &dataset.id, &hidden).await.unwrap();
    assert_eq!(purged.trace_ids, [trace(9)], "a hidden item purges too");
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 0, "hiding already counted it out");
}

async fn purging_a_deleted_item_keeps_the_count(store: impl DatasetStore) {
    let t = tenant("ds-purge-deleted");
    let dataset = create(&store, &t, "faq").await;
    store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("stays"))]))
        .await
        .unwrap();
    let gone = store
        .write_items(&t, &dataset.id, &upsert(vec![NewItem::new(json!("gone"))]))
        .await
        .unwrap();
    let gone_id = store
        .list_items(
            &t,
            &dataset.id,
            Some(gone),
            &ItemFilter::text("gone"),
            &first(1),
        )
        .await
        .unwrap()
        .items[0]
        .id
        .clone();
    store
        .write_items(
            &t,
            &dataset.id,
            &ItemWrite::default().with_delete(vec![gone_id.clone()]),
        )
        .await
        .unwrap();
    store.purge_item(&t, &dataset.id, &gone_id).await.unwrap();
    let read = store.get_dataset(&t, &dataset.id).await.unwrap().unwrap();
    assert_eq!(read.item_count, 1, "a deleted item was already counted out");
}
