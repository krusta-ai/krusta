//! `R2BlobStore` conformance against an S3-compatible service.
//!
//! Skipped unless `KRUSTA_TEST_S3_ENDPOINT` is set. Also reads
//! `KRUSTA_TEST_S3_ACCESS_KEY_ID`, `KRUSTA_TEST_S3_SECRET_ACCESS_KEY`, and optionally
//! `KRUSTA_TEST_S3_BUCKET` and `KRUSTA_TEST_S3_REGION` (default `auto`, as for R2). A
//! bucket named in `KRUSTA_TEST_S3_BUCKET` must exist already, so the credentials only need
//! object rights on it (an R2 token scoped to one bucket cannot create buckets); without
//! it the tests use `krusta-test` and create it if missing. For example, with `MinIO`:
//!
//! ```sh
//! docker run -d --name kminio -p 9100:9000 \
//!   -e MINIO_ROOT_USER=krusta -e MINIO_ROOT_PASSWORD=krusta-secret minio/minio server /data
//! KRUSTA_TEST_S3_ENDPOINT=http://127.0.0.1:9100 KRUSTA_TEST_S3_ACCESS_KEY_ID=krusta \
//!   KRUSTA_TEST_S3_SECRET_ACCESS_KEY=krusta-secret cargo test -p krusta-cloudflare --test r2
//! ```

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use krusta_cloudflare::{MAX_RESPONSE_BYTES, R2BlobStore, R2Credentials};
use krusta_core::ErrorCode;
use krusta_core::connector::BlobStore;
use krusta_core::id::TenantId;
use krusta_core::message::BlobKey;
use std::num::NonZeroUsize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
    let named = var("KRUSTA_TEST_S3_BUCKET");
    let create = named.is_none();
    let bucket = named.unwrap_or_else(|| "krusta-test".into());
    let region = var("KRUSTA_TEST_S3_REGION").unwrap_or_else(|| "auto".into());
    let store = R2BlobStore::with_endpoint(&endpoint, credentials, bucket, region).unwrap();
    if create {
        store.ensure_bucket().await.unwrap();
        store.ensure_bucket().await.unwrap(); // idempotent
    }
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
    let key = BlobKey::try_from(format!("{root}a b/ü+%&=?#~.txt")).unwrap();
    store
        .put(&TenantId::local(), &key, b"x".to_vec(), Some("text/plain"))
        .await
        .unwrap();
    let blob = store.get(&TenantId::local(), &key).await.unwrap().unwrap();
    assert_eq!(blob.meta.key, key);
    let page = store
        .list(
            &TenantId::local(),
            &root,
            &krusta_core::page::PageRequest::first(10),
        )
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, key);
    assert_eq!(page.items[0].size, 1);
    store.delete(&TenantId::local(), &key).await.unwrap();
}

/// A wrong secret (signature mismatch) and an unknown key id are both `unauthorized`.
#[tokio::test]
async fn wrong_credentials_are_unauthorized() {
    let Some(endpoint) = var("KRUSTA_TEST_S3_ENDPOINT") else {
        return;
    };
    let bucket = var("KRUSTA_TEST_S3_BUCKET").unwrap_or_else(|| "krusta-test".into());
    let region = var("KRUSTA_TEST_S3_REGION").unwrap_or_else(|| "auto".into());
    // Shaped like real R2 keys (32 and 64 hex digits): R2 answers a malformed key id with
    // `400 InvalidArgument` before it checks the signature.
    let unknown_id = "0".repeat(32);
    let wrong_secret = "0".repeat(64);
    // Without a configured key id the first case repeats the second; the other live tests
    // fail in that setup anyway.
    let real_id = var("KRUSTA_TEST_S3_ACCESS_KEY_ID").unwrap_or_else(|| unknown_id.clone());
    for (case, id) in [("wrong secret", real_id), ("unknown key id", unknown_id)] {
        let store = R2BlobStore::with_endpoint(
            &endpoint,
            R2Credentials::new(id, wrong_secret.clone()).unwrap(),
            bucket.clone(),
            region.clone(),
        )
        .unwrap();
        let err = store
            .get(&TenantId::local(), &BlobKey::try_from("anything").unwrap())
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthorized, "{case}: {err}");
    }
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
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.get(&TenantId::local(), &BlobKey::try_from("k").unwrap()),
    )
    .await
    .expect("the store's own timeout fires first")
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout);

    let zero = store.with_request_timeout(std::time::Duration::ZERO);
    assert_eq!(zero.unwrap_err().code(), ErrorCode::InvalidInput);
}

/// A local server that answers every request with `head` and then `body_chunks` chunks of
/// 1 MiB, in chunked encoding when `head` asks for it.
async fn answering_server(head: String, body_chunks: usize) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let head = head.clone();
            tokio::spawn(async move {
                let mut request = [0_u8; 8192];
                let _ = socket.read(&mut request).await;
                if socket.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                let chunk = vec![b'x'; 1024 * 1024];
                for _ in 0..body_chunks {
                    let frame = format!("{:x}\r\n", chunk.len());
                    if socket.write_all(frame.as_bytes()).await.is_err()
                        || socket.write_all(&chunk).await.is_err()
                        || socket.write_all(b"\r\n").await.is_err()
                    {
                        return;
                    }
                }
                let _ = socket.write_all(b"0\r\n\r\n").await;
            });
        }
    });
    format!("http://{addr}")
}

fn offline_store(endpoint: &str) -> R2BlobStore {
    let credentials = R2Credentials::new("key-id", "secret").unwrap();
    R2BlobStore::with_endpoint(endpoint, credentials, "b", "auto").unwrap()
}

/// Runs without an S3 service: a listing larger than `MAX_RESPONSE_BYTES` fails instead of
/// being buffered, whether or not the server announces its size.
#[tokio::test]
async fn oversized_listings_fail_with_backend() {
    let page = krusta_core::page::PageRequest::first(10);

    let announced = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n",
        MAX_RESPONSE_BYTES + 1
    );
    let store = offline_store(&answering_server(announced, 0).await);
    let err = store.list(&TenantId::local(), "", &page).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.to_string().contains("larger than"), "{err}");

    let chunked = String::from(
        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\n\r\n",
    );
    let chunks = MAX_RESPONSE_BYTES / (1024 * 1024) + 1;
    let store = offline_store(&answering_server(chunked, chunks).await);
    let err = store.list(&TenantId::local(), "", &page).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.to_string().contains("larger than"), "{err}");
}

/// Runs without an S3 service: an object that another client wrote under a key that is
/// not a valid `BlobKey` fails the listing with `backend`, keeping the key error as its
/// source, instead of reaching callers as a key Krusta would never build.
#[tokio::test]
async fn a_listed_key_that_is_not_a_blob_key_fails_with_backend() {
    let xml = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents>\
        <Key>../x</Key><Size>1</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
        </Contents></ListBucketResult>";
    // One chunk holding the whole listing; the helper sends the closing chunk.
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{xml}\r\n",
        xml.len()
    );
    let store = offline_store(&answering_server(head, 0).await);
    let page = krusta_core::page::PageRequest::first(10);
    let err = store.list(&TenantId::local(), "", &page).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(std::error::Error::source(&err).is_some(), "{err}");
}

/// Runs without an S3 service: `get` refuses an object one byte over the configured limit,
/// whether or not the server announces its size, and reads one at the limit.
#[tokio::test]
async fn objects_over_the_limit_fail_with_backend() {
    const MIB: usize = 1024 * 1024;
    let tenant = TenantId::local();
    let one_byte_under = NonZeroUsize::new(MIB - 1).unwrap();

    let announced = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {MIB}\r\n\r\n"
    );
    let store =
        offline_store(&answering_server(announced, 0).await).with_max_object_bytes(one_byte_under);
    let err = store
        .get(&tenant, &BlobKey::try_from("k").unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.to_string().contains("larger than"), "{err}");

    let chunked = String::from(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
    );
    let endpoint = answering_server(chunked, 1).await;
    let store = offline_store(&endpoint).with_max_object_bytes(one_byte_under);
    let err = store
        .get(&tenant, &BlobKey::try_from("k").unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    assert!(err.to_string().contains("larger than"), "{err}");

    let store = offline_store(&endpoint).with_max_object_bytes(NonZeroUsize::new(MIB).unwrap());
    let blob = store
        .get(&tenant, &BlobKey::try_from("k").unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(blob.bytes.len(), MIB);
}

/// Runs without an S3 service: a huge error body still gives the HTTP status's error. (Only
/// its first 64 KiB are read; this test checks the mapping, not the memory bound.)
#[tokio::test]
async fn huge_error_bodies_keep_the_status_error() {
    let head = String::from("HTTP/1.1 403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n");
    let store = offline_store(&answering_server(head, 40).await);
    let err = store
        .get(&TenantId::local(), &BlobKey::try_from("k").unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized, "{err}");
}

/// Runs without an S3 service: R2 keeps the `default` tenant only for now, so another
/// tenant is refused or reads as empty before any request (port 1 refuses connections).
#[tokio::test]
async fn another_tenant_fails_closed_without_a_request() {
    let credentials = R2Credentials::new("key-id", "secret").unwrap();
    let store = R2BlobStore::with_endpoint("http://127.0.0.1:1", credentials, "b", "auto").unwrap();
    let acme = TenantId::try_from("acme").unwrap();
    let put = store
        .put(&acme, &BlobKey::try_from("k").unwrap(), b"x".to_vec(), None)
        .await
        .unwrap_err();
    assert_eq!(put.code(), ErrorCode::Unsupported);
    let deleted = store
        .delete(&acme, &BlobKey::try_from("k").unwrap())
        .await
        .unwrap_err();
    assert_eq!(deleted.code(), ErrorCode::Unsupported);
    assert_eq!(
        store
            .get(&acme, &BlobKey::try_from("k").unwrap())
            .await
            .unwrap(),
        None
    );
    let page = store
        .list(&acme, "", &krusta_core::page::PageRequest::first(10))
        .await
        .unwrap();
    assert!(page.items.is_empty(), "list in acme: {page:?}");
}
