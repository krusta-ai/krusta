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

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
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

/// An in-memory S3 bucket service, enough for `R2BlobStore`: path-style object `PUT`,
/// `GET` and `DELETE`, and `ListObjectsV2` with `prefix`, `max-keys` and `start-after`.
/// Signatures are not checked. Lets the conformance suite, isolation included, run offline.
#[derive(Clone, Default)]
struct FakeS3 {
    objects: Arc<Mutex<Objects>>,
}

/// Object key to bytes and content type.
type Objects = BTreeMap<String, (Vec<u8>, Option<String>)>;

impl FakeS3 {
    fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    fn insert(&self, key: &str, bytes: &[u8]) {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), (bytes.to_vec(), None));
    }
}

fn s3_error(status: StatusCode, code: &str) -> Response {
    let body = format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>");
    (status, body).into_response()
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

async fn bucket(State(fake): State<FakeS3>, method: Method, uri: Uri) -> Response {
    if method == Method::PUT {
        return StatusCode::OK.into_response();
    }
    let url = reqwest::Url::parse(&format!("http://fake{uri}")).unwrap();
    let param = |name: &str| {
        url.query_pairs()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.into_owned())
    };
    let prefix = param("prefix").unwrap_or_default();
    let max_keys: usize = param("max-keys").map_or(1000, |v| v.parse().unwrap());
    let start_after = param("start-after").unwrap_or_default();
    let objects = fake.objects.lock().unwrap();
    let matching: Vec<_> = objects
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix) && key.as_str() > start_after.as_str())
        .collect();
    let truncated = matching.len() > max_keys;
    let mut contents = String::new();
    for (key, (bytes, _)) in matching.iter().take(max_keys) {
        let _ = write!(
            contents,
            "<Contents><Key>{}</Key><LastModified>2024-01-02T03:04:05.000Z</LastModified>\
             <Size>{}</Size></Contents>",
            xml_escape(key),
            bytes.len()
        );
    }
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>\
         <IsTruncated>{truncated}</IsTruncated>{contents}</ListBucketResult>"
    );
    (StatusCode::OK, body).into_response()
}

async fn object(
    State(fake): State<FakeS3>,
    Path((_bucket, key)): Path<(String, String)>,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut objects = fake.objects.lock().unwrap();
    match method {
        Method::PUT => {
            let content_type = headers
                .get("content-type")
                .map(|v| v.to_str().unwrap().to_owned());
            objects.insert(key, (body.to_vec(), content_type));
            StatusCode::OK.into_response()
        }
        Method::GET => match objects.get(&key) {
            Some((bytes, content_type)) => {
                let mut response = bytes.clone().into_response();
                if let Some(content_type) = content_type {
                    response
                        .headers_mut()
                        .insert("content-type", content_type.parse().unwrap());
                }
                response
            }
            None => s3_error(StatusCode::NOT_FOUND, "NoSuchKey"),
        },
        Method::DELETE => {
            objects.remove(&key);
            StatusCode::NO_CONTENT.into_response()
        }
        _ => StatusCode::METHOD_NOT_ALLOWED.into_response(),
    }
}

/// Starts the fake on a free local port; returns it and a store on bucket `b`.
async fn start_fake_s3() -> (FakeS3, R2BlobStore) {
    let fake = FakeS3::default();
    let app = Router::new()
        .route("/{bucket}", any(bucket))
        .route("/{bucket}/{*key}", any(object))
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (fake, offline_store(&format!("http://{addr}")))
}

/// The whole conformance suite, isolation between tenants included, against the fake.
#[tokio::test]
async fn conforms_against_a_fake_s3() {
    let (_fake, store) = start_fake_s3().await;
    krusta_testkit::blob::run_all(|| store.clone()).await;
}

fn acme() -> TenantId {
    TenantId::try_from("acme").unwrap()
}

fn key(key: &str) -> BlobKey {
    BlobKey::try_from(key).unwrap()
}

/// `default` keeps the bucket root (where files written before tenants existed are, so
/// they stay in `default`); another tenant writes under `_krusta/tenants/<tenant>/`.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    let (fake, store) = start_fake_s3().await;
    // Written before tenants existed.
    fake.insert("reports/old.txt", b"old");

    store
        .put(
            &acme(),
            &key("reports/1.txt"),
            b"acme".to_vec(),
            Some("text/plain"),
        )
        .await
        .unwrap();
    store
        .put(
            &TenantId::local(),
            &key("reports/1.txt"),
            b"default".to_vec(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        fake.keys(),
        [
            "_krusta/tenants/acme/reports/1.txt",
            "reports/1.txt",
            "reports/old.txt"
        ]
    );

    let old = store.get(&TenantId::local(), &key("reports/old.txt")).await;
    assert_eq!(old.unwrap().unwrap().bytes, b"old");
    assert_eq!(
        store.get(&acme(), &key("reports/old.txt")).await.unwrap(),
        None
    );
    let blob = store
        .get(&acme(), &key("reports/1.txt"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (blob.meta.key.as_str(), blob.bytes),
        ("reports/1.txt", b"acme".to_vec())
    );

    let keys = |page: krusta_core::page::Page<krusta_core::connector::BlobMeta>| {
        page.items
            .into_iter()
            .map(|m| String::from(m.key))
            .collect::<Vec<_>>()
    };
    let first = krusta_core::page::PageRequest::first(10);
    let listed = store.list(&TenantId::local(), "", &first).await.unwrap();
    assert_eq!(keys(listed), ["reports/1.txt", "reports/old.txt"]);
    let listed = store.list(&acme(), "", &first).await.unwrap();
    assert_eq!(keys(listed), ["reports/1.txt"]);

    store
        .delete(&acme(), &key("reports/old.txt"))
        .await
        .unwrap();
    assert!(
        store
            .get(&TenantId::local(), &key("reports/old.txt"))
            .await
            .unwrap()
            .is_some()
    );
}

/// `default` cannot name another tenant's files: keys under `_krusta/tenants/` are
/// refused before any request, and listing there finds nothing.
#[tokio::test]
async fn default_cannot_reach_other_tenants_files() {
    let (fake, store) = start_fake_s3().await;
    store
        .put(&acme(), &key("k"), b"acme".to_vec(), None)
        .await
        .unwrap();
    let local = TenantId::local();
    let theirs = "_krusta/tenants/acme/k";
    let their_key = key(theirs);
    let put = store.put(&local, &their_key, b"x".to_vec(), None).await;
    assert_eq!(put.unwrap_err().code(), ErrorCode::InvalidInput);
    let got = store.get(&local, &their_key).await;
    assert_eq!(got.unwrap_err().code(), ErrorCode::InvalidInput);
    let deleted = store.delete(&local, &their_key).await;
    assert_eq!(deleted.unwrap_err().code(), ErrorCode::InvalidInput);
    let first = krusta_core::page::PageRequest::first(10);
    for prefix in ["_krusta/tenants/", "_krusta/tenants/acme/"] {
        let page = store.list(&local, prefix, &first).await.unwrap();
        assert!(page.items.is_empty(), "{prefix}: {page:?}");
    }
    assert_eq!(fake.keys(), [theirs]);
}

/// A `default` listing pages over other tenants' files without returning them, and
/// without stopping early: files that sort before, among and after them are all listed.
#[tokio::test]
async fn default_listings_skip_other_tenants_files() {
    let (fake, store) = start_fake_s3().await;
    for i in 0..7 {
        store
            .put(&acme(), &key(&format!("f{i}")), b"x".to_vec(), None)
            .await
            .unwrap();
    }
    for key in ["A", "_a", "_krusta/x", "_krusta/tenants", "_l", "z"] {
        fake.insert(key, b"d");
    }
    // Limit 1 meets pages that hold only acme's files; limit 2 a page that ends in them.
    for limit in [1, 2, 3] {
        let mut seen = Vec::new();
        let mut page = krusta_core::page::PageRequest::first(limit);
        loop {
            let listed = store.list(&TenantId::local(), "", &page).await.unwrap();
            assert!(!listed.items.is_empty() || listed.next_cursor.is_none());
            seen.extend(listed.items.into_iter().map(|m| String::from(m.key)));
            match listed.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
        let want = ["A", "_a", "_krusta/tenants", "_krusta/x", "_l", "z"];
        assert_eq!(seen, want, "limit {limit}");
    }
}

/// Keys of another tenant count the tenant prefix toward the 1024-byte limit.
#[tokio::test]
async fn the_tenant_prefix_counts_toward_the_key_limit() {
    let store = offline_store("http://127.0.0.1:1");
    // The longest `BlobKey`: valid alone, too long once the tenant prefix is added.
    let longest = key(&"k".repeat(krusta_core::message::MAX_BLOB_KEY_LEN));
    let err = store
        .put(&acme(), &longest, Vec::new(), None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
}
