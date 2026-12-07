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
