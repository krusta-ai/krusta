//! The dataset calls of the client against a real `krusta_server::Server` (RFC 0017).
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;

use krusta_client::Client;
use krusta_core::ErrorCode;
use krusta_core::dataset::{
    DatasetPatch, DatasetVersion, ItemFilter, ItemSourceKind, ItemWrite, NewDataset, NewItem,
};
use krusta_core::id::{DatasetId, DatasetItemId, DatasetName};
use krusta_core::memory::MemoryDatasetStore;
use krusta_core::page::PageRequest;
use krusta_server::{Server, SimpleAuth, axum};
use serde_json::json;

/// A server keeping datasets in memory, with or without authentication, and its client.
/// Without it every caller may use datasets; `SimpleAuth` callers have no role.
async fn start(auth: bool) -> Client {
    let mut builder = Server::builder().datasets(Arc::new(MemoryDatasetStore::default()));
    if auth {
        builder = builder.auth(Arc::new(SimpleAuth::new().token("t", "ana").unwrap()));
    }
    let server = builder.build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    let client = Client::new(&format!("http://{addr}")).unwrap();
    if auth {
        client.with_token("t").unwrap()
    } else {
        client
    }
}

fn page() -> PageRequest {
    PageRequest {
        limit: 50,
        cursor: None,
    }
}

#[tokio::test]
async fn datasets_are_created_updated_and_deleted() {
    let client = start(false).await;
    let name = DatasetName::try_from("faq").unwrap();
    let dataset = client
        .create_dataset(&NewDataset::new(name.clone()).with_description("Answers."))
        .await
        .unwrap();
    assert_eq!(dataset.name, name);
    let err = client
        .create_dataset(&NewDataset::new(name))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);

    let listed = client.list_datasets(&page()).await.unwrap();
    assert_eq!(listed.items.len(), 1);
    let patch: DatasetPatch = serde_json::from_value(json!({"description": null})).unwrap();
    let updated = client.update_dataset(&dataset.id, &patch).await.unwrap();
    assert_eq!(updated.description, None);

    client.delete_dataset(&dataset.id).await.unwrap();
    assert!(client.get_dataset(&dataset.id).await.unwrap().is_none());
    client.delete_dataset(&dataset.id).await.unwrap();
}

#[tokio::test]
async fn items_round_trip_through_the_client() {
    let client = start(false).await;
    let name = DatasetName::try_from("faq").unwrap();
    let dataset = client.create_dataset(&NewDataset::new(name)).await.unwrap();
    let write = ItemWrite::default()
        .with_upsert(vec![
            NewItem::new(json!("What is the refund window?")),
            NewItem::new(json!("Do you ship abroad?")),
        ])
        .expecting(0);
    let v1 = client
        .write_dataset_items(&dataset.id, write)
        .await
        .unwrap();
    assert_eq!(v1, DatasetVersion::FIRST);

    let filter = ItemFilter::text("REFUND").with_source(ItemSourceKind::Manual);
    let found = client
        .list_dataset_items(&dataset.id, None, &filter, &page())
        .await
        .unwrap();
    assert_eq!(found.items.len(), 1);
    let item = found.items[0].id.clone();

    let change = ItemWrite::default()
        .with_upsert(vec![
            NewItem::new(json!("What is the refund window now?")).with_id(item.clone()),
        ])
        .expecting(1);
    let v2 = client
        .write_dataset_items(&dataset.id, change.clone())
        .await
        .unwrap();
    assert_eq!(v2.get(), 2);
    let stale = client
        .write_dataset_items(&dataset.id, change.clone())
        .await
        .unwrap_err();
    assert_eq!(stale.code(), ErrorCode::Conflict);

    let old = client
        .get_dataset_item(&dataset.id, &item, Some(v1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old.input, json!("What is the refund window?"));
    let latest = client
        .get_dataset_item(&dataset.id, &item, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(latest.version, v2);
    let at_v1 = client
        .list_dataset_items(&dataset.id, Some(v1), &ItemFilter::default(), &page())
        .await
        .unwrap();
    assert_eq!(at_v1.items.len(), 2);

    let history = client
        .dataset_item_history(&dataset.id, &item, &page())
        .await
        .unwrap();
    let versions: Vec<u64> = history.items.iter().map(|r| r.version.get()).collect();
    assert_eq!(versions, [1, 2]);
    let listed = client
        .list_dataset_versions(&dataset.id, &page())
        .await
        .unwrap();
    let versions: Vec<u64> = listed.items.iter().map(|v| v.version.get()).collect();
    assert_eq!(versions, [2, 1]);

    let missing = DatasetItemId::generate();
    assert!(
        client
            .get_dataset_item(&dataset.id, &missing, None)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn server_errors_keep_their_codes() {
    // `SimpleAuth` callers have no role, so the routes answer `policy_denied`.
    let client = start(true).await;
    let err = client.list_datasets(&page()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);
    let id = DatasetId::generate();
    let err = client.get_dataset(&id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PolicyDenied);

    let client = start(false).await;
    // A missing dataset is `not_found`, checked before the write itself.
    let write = ItemWrite::default().with_upsert(vec![NewItem::new(json!("hi"))]);
    let err = client.write_dataset_items(&id, write).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
    let name = DatasetName::try_from("faq").unwrap();
    let dataset = client.create_dataset(&NewDataset::new(name)).await.unwrap();
    let err = client
        .write_dataset_items(&dataset.id, ItemWrite::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    // A version of a dataset with no version yet is `invalid_input`.
    let err = client
        .list_dataset_items(
            &dataset.id,
            Some(DatasetVersion::FIRST),
            &ItemFilter::default(),
            &page(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    // An item of a missing dataset is absent.
    let item = DatasetItemId::generate();
    assert!(
        client
            .get_dataset_item(&id, &item, None)
            .await
            .unwrap()
            .is_none()
    );
}

/// Exports every item of `snapshot`, failing on the first error.
async fn collect_items(
    snapshot: krusta_client::SnapshotStream,
) -> krusta_core::Result<Vec<krusta_core::dataset::DatasetItem>> {
    use futures_util::TryStreamExt;
    snapshot.try_collect().await
}

#[tokio::test]
async fn a_snapshot_exports_and_imports_again() {
    let client = start(false).await;
    let source = client
        .create_dataset(&NewDataset::new(DatasetName::try_from("faq").unwrap()))
        .await
        .unwrap();
    let write = ItemWrite::default().with_upsert(
        (0..1000)
            .map(|n| NewItem::new(json!(format!("question {n}"))))
            .collect(),
    );
    client.write_dataset_items(&source.id, write).await.unwrap();
    let late = ItemWrite::default().with_upsert(vec![NewItem::new(json!("late"))]);
    let v2 = client.write_dataset_items(&source.id, late).await.unwrap();

    // An older version exports only its items.
    let old = client
        .export_dataset_snapshot(&source.id, Some(DatasetVersion::FIRST))
        .await
        .unwrap();
    assert_eq!(old.header().version, DatasetVersion::FIRST);
    assert_eq!(old.header().item_count, 1000);
    assert_eq!(collect_items(old).await.unwrap().len(), 1000);

    let snapshot = client
        .export_dataset_snapshot(&source.id, None)
        .await
        .unwrap();
    assert_eq!(snapshot.header().version, v2);
    let header = snapshot.header().clone();
    let items = collect_items(snapshot).await.unwrap();
    // 1001 items: more than one page of the store.
    assert_eq!(items.len(), 1001);
    assert!(
        items.windows(2).all(|pair| pair[0].id < pair[1].id),
        "in id order"
    );

    // Written back with the core writer, it imports into an empty dataset.
    let mut body = Vec::new();
    krusta_core::dataset::Snapshot::write(&header, items.clone(), &mut body).unwrap();
    let copy = client
        .create_dataset(&NewDataset::new(DatasetName::try_from("copy").unwrap()))
        .await
        .unwrap();
    let version = client
        .import_dataset_snapshot(&copy.id, body.clone())
        .await
        .unwrap();
    assert_eq!(version, DatasetVersion::FIRST);
    let copied = collect_items(
        client
            .export_dataset_snapshot(&copy.id, None)
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let ids = |items: &[krusta_core::dataset::DatasetItem]| -> Vec<DatasetItemId> {
        items.iter().map(|item| item.id.clone()).collect()
    };
    assert_eq!(ids(&copied), ids(&items));

    // A dataset with a version already refuses an import.
    let err = client
        .import_dataset_snapshot(&copy.id, body)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    // So does an oversized one, before it is sent.
    let huge = vec![b' '; krusta_core::dataset::MAX_SNAPSHOT_BYTES + 1];
    let err = client
        .import_dataset_snapshot(&copy.id, huge)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    // A missing dataset is `not_found` before any byte of the export.
    let err = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

/// A server whose snapshot export answers `body`, as JSON Lines.
async fn snapshot_server(body: Vec<u8>) -> Client {
    use krusta_server::axum::routing::get;
    let handler = move || {
        let body = body.clone();
        async move { ([("content-type", "application/x-ndjson")], body) }
    };
    let router = axum::Router::new().route("/v1/datasets/{id}/snapshot", get(handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Client::new(&format!("http://{addr}")).unwrap()
}

/// The header line of a snapshot of one empty dataset that announces `count` items.
fn header_line(count: u64) -> Vec<u8> {
    use krusta_core::dataset::{Dataset, SnapshotHeader};
    use krusta_core::id::TenantId;
    use krusta_core::time::Timestamp;
    let dataset = Dataset::create(
        TenantId::local(),
        DatasetId::generate(),
        NewDataset::new(DatasetName::try_from("faq").unwrap()),
        Timestamp(0),
    )
    .unwrap();
    let mut line =
        serde_json::to_vec(&SnapshotHeader::new(dataset, DatasetVersion::FIRST, count)).unwrap();
    line.push(b'\n');
    line
}

#[tokio::test]
async fn a_snapshot_line_over_the_cap_ends_the_export() {
    let mut body = header_line(1);
    body.extend(vec![b'x'; krusta_core::dataset::MAX_ITEM_BYTES + 1]);
    body.push(b'\n');
    let client = snapshot_server(body).await;
    let snapshot = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap();
    let err = collect_items(snapshot).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("longer than"), "{err}");
}

#[tokio::test]
async fn a_cut_or_broken_snapshot_ends_with_an_error() {
    // The header announces two items, the body ends after none.
    let client = snapshot_server(header_line(2)).await;
    let snapshot = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap();
    let err = collect_items(snapshot).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("after 0 of its 2"), "{err}");

    // A line that is not an item.
    let mut body = header_line(1);
    body.extend_from_slice(b"{\"not\": \"an item\"}\n");
    let client = snapshot_server(body).await;
    let snapshot = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap();
    assert_eq!(
        collect_items(snapshot).await.unwrap_err().code(),
        ErrorCode::Backend
    );

    // No header at all.
    let client = snapshot_server(Vec::new()).await;
    let err = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}

/// One item line of the snapshot `header_line` describes, ending with `end`.
fn item_line(id: &str, end: &[u8]) -> Vec<u8> {
    use krusta_core::dataset::DatasetItem;
    use krusta_core::time::Timestamp;
    let item = DatasetItem::from_new(
        NewItem::new(json!(id)),
        DatasetItemId::try_from(id).unwrap(),
        DatasetId::generate(),
        DatasetVersion::FIRST,
        Timestamp(0),
    )
    .unwrap();
    let mut line = serde_json::to_vec(&item).unwrap();
    line.extend_from_slice(end);
    line
}

/// The items of an export of `body`, or its error code.
async fn export(body: Vec<u8>) -> Result<Vec<String>, ErrorCode> {
    let client = snapshot_server(body).await;
    let snapshot = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .map_err(|err| err.code())?;
    let items = collect_items(snapshot).await.map_err(|err| err.code())?;
    Ok(items.iter().map(|item| item.id.to_string()).collect())
}

#[tokio::test]
async fn a_snapshot_is_read_by_the_rules_of_the_format() {
    // CRLF line breaks, trailing blank lines and a last line without a break all read.
    let mut body = header_line(2);
    body.extend(item_line("dsi_1", b"\r\n"));
    body.extend(item_line("dsi_2", b"\n\n\r\n"));
    assert_eq!(export(body).await.unwrap(), ["dsi_1", "dsi_2"]);
    let mut body = header_line(1);
    body.extend(item_line("dsi_1", b""));
    assert_eq!(export(body).await.unwrap(), ["dsi_1"]);

    // A blank line between items, or more items than announced, is the server's fault.
    let mut body = header_line(2);
    body.extend(item_line("dsi_1", b"\n\n"));
    body.extend(item_line("dsi_2", b"\n"));
    assert_eq!(export(body).await.unwrap_err(), ErrorCode::Backend);
    let mut body = header_line(1);
    body.extend(item_line("dsi_1", b"\n"));
    body.extend(item_line("dsi_2", b"\n"));
    assert_eq!(export(body).await.unwrap_err(), ErrorCode::Backend);

    // Endless blank lines at the end are cut off.
    let mut body = header_line(0);
    body.extend(vec![b'\n'; krusta_core::dataset::MAX_ITEM_BYTES + 2]);
    assert_eq!(export(body).await.unwrap_err(), ErrorCode::Backend);

    // A format this client does not read is refused at the header.
    let mut header: serde_json::Value = serde_json::from_slice(&header_line(0)).unwrap();
    header["format_version"] = json!(2);
    let mut body = serde_json::to_vec(&header).unwrap();
    body.push(b'\n');
    assert_eq!(export(body).await.unwrap_err(), ErrorCode::Backend);
    let mut header: serde_json::Value = serde_json::from_slice(&header_line(0)).unwrap();
    header["item_count"] = json!(krusta_core::dataset::MAX_ITEMS + 1);
    let mut body = serde_json::to_vec(&header).unwrap();
    body.push(b'\n');
    assert_eq!(export(body).await.unwrap_err(), ErrorCode::Backend);
}

#[tokio::test]
async fn a_snapshot_export_that_stalls_times_out() {
    use krusta_server::axum::body::Body;
    use krusta_server::axum::routing::get;
    let header = header_line(1);
    let handler = move || {
        let header = header.clone();
        async move {
            // The header, then nothing.
            let first =
                futures_util::stream::once(
                    async move { Ok::<_, std::convert::Infallible>(header) },
                );
            Body::from_stream(futures_util::StreamExt::chain(
                first,
                futures_util::stream::pending(),
            ))
        }
    };
    let router = axum::Router::new().route("/v1/datasets/{id}/snapshot", get(handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = Client::new(&format!("http://{addr}"))
        .unwrap()
        .with_stream_idle_timeout(std::time::Duration::from_millis(200))
        .unwrap();
    let snapshot = client
        .export_dataset_snapshot(&DatasetId::generate(), None)
        .await
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), collect_items(snapshot))
        .await
        .expect("the client's idle limit ends the export")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout);
}
