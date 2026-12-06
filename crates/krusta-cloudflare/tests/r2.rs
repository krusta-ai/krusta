//! `R2BlobStore` conformance against an S3-compatible service.
//!
//! Skipped unless `KRUSTA_TEST_S3_ENDPOINT` is set. Also reads
//! `KRUSTA_TEST_S3_ACCESS_KEY_ID`, `KRUSTA_TEST_S3_SECRET_ACCESS_KEY`, and optionally
//! `KRUSTA_TEST_S3_BUCKET` (default `krusta-test`, created if missing) and
//! `KRUSTA_TEST_S3_REGION` (default `auto`, as for R2). For example, with `MinIO`:
//!
//! ```sh
//! docker run -d --name kminio -p 9100:9000 \
//!   -e MINIO_ROOT_USER=krusta -e MINIO_ROOT_PASSWORD=krusta-secret minio/minio server /data
//! KRUSTA_TEST_S3_ENDPOINT=http://127.0.0.1:9100 KRUSTA_TEST_S3_ACCESS_KEY_ID=krusta \
//!   KRUSTA_TEST_S3_SECRET_ACCESS_KEY=krusta-secret cargo test -p krusta-cloudflare --test r2
//! ```

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use krusta_cloudflare::{R2BlobStore, R2Credentials};
use krusta_core::ErrorCode;
use krusta_core::connector::BlobStore;

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The store under test, or `None` (with a note) when no endpoint is configured.
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
async fn store() -> Option<R2BlobStore> {
    let Some(endpoint) = var("KRUSTA_TEST_S3_ENDPOINT") else {
        eprintln!("skipped: set KRUSTA_TEST_S3_ENDPOINT to run the R2 blob tests");
        return None;
    };
    let credentials = R2Credentials::new(
        var("KRUSTA_TEST_S3_ACCESS_KEY_ID").unwrap_or_default(),
        var("KRUSTA_TEST_S3_SECRET_ACCESS_KEY").unwrap_or_default(),
    )
    .unwrap();
    let bucket = var("KRUSTA_TEST_S3_BUCKET").unwrap_or_else(|| "krusta-test".into());
    let region = var("KRUSTA_TEST_S3_REGION").unwrap_or_else(|| "auto".into());
    let store = R2BlobStore::with_endpoint(&endpoint, credentials, bucket, region).unwrap();
    store.ensure_bucket().await.unwrap();
    store.ensure_bucket().await.unwrap(); // idempotent
    Some(store)
}

#[tokio::test]
async fn r2_blob_store_conforms() {
    let Some(store) = store().await else { return };
    krusta_testkit::blob::run_all(|| store.clone()).await;
}

#[tokio::test]
async fn keys_with_special_characters_round_trip() {
    let Some(store) = store().await else { return };
    let root = krusta_testkit::blob::folder("special");
    let key = format!("{root}a b/ü+%&=?#~.txt");
    store
        .put(&key, b"x".to_vec(), Some("text/plain"))
        .await
        .unwrap();
    let blob = store.get(&key).await.unwrap().unwrap();
    assert_eq!(blob.meta.key, key);
    let page = store
        .list(&root, &krusta_core::page::PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, key);
    assert_eq!(page.items[0].size, 1);
    store.delete(&key).await.unwrap();
}

#[tokio::test]
async fn wrong_credentials_are_unauthorized() {
    let Some(endpoint) = var("KRUSTA_TEST_S3_ENDPOINT") else {
        return;
    };
    let store = R2BlobStore::with_endpoint(
        &endpoint,
        R2Credentials::new("wrong", "wrong-secret").unwrap(),
        "krusta-test",
        "auto",
    )
    .unwrap();
    let err = store.get("anything").await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized);
}

/// Runs without an S3 service: a listener that accepts connections and never answers.
#[tokio::test]
async fn stalled_requests_fail_with_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let credentials = R2Credentials::new("key-id", "secret").unwrap();
    let store = R2BlobStore::with_endpoint(&format!("http://{addr}"), credentials, "b", "auto")
        .unwrap()
        .with_request_timeout(std::time::Duration::from_millis(200))
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), store.get("k"))
        .await
        .expect("the store's own timeout fires first")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout);

    let zero = store.with_request_timeout(std::time::Duration::ZERO);
    assert_eq!(zero.unwrap_err().code(), ErrorCode::InvalidInput);
}
