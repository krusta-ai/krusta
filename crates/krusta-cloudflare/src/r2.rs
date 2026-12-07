//! [`R2BlobStore`]: files in a Cloudflare R2 bucket, over R2's S3-compatible API.

use std::fmt;
use std::num::NonZeroUsize;
use std::time::Duration;

use async_trait::async_trait;
use krusta_core::connector::{Blob, BlobMeta, BlobStore, ensure_local_tenant};
use krusta_core::id::TenantId;
use krusta_core::page::{Page, PageRequest};
use krusta_core::time::Timestamp;
use krusta_core::{Error, ErrorCode, Result};
use reqwest::header::{CONTENT_TYPE, HeaderMap, LAST_MODIFIED};
use reqwest::{Method, Response, StatusCode, Url};
use serde::Deserialize;

use crate::client::{
    CloudflareClient, DEFAULT_REQUEST_TIMEOUT, ENV_ACCOUNT_ID, check_account_id, env_var,
    http_client, network_error, read_body, read_body_capped, read_error_body, status_error,
    truncate,
};
use crate::sigv4::{
    EMPTY_SHA256, SignRequest, SigningKey, canonical_query, encode_path, sha256_hex, sign,
    uri_encode,
};

/// Environment variable holding the R2 access key id.
pub const ENV_R2_ACCESS_KEY_ID: &str = "CLOUDFLARE_R2_ACCESS_KEY_ID";
/// Environment variable holding the R2 secret access key.
pub const ENV_R2_SECRET_ACCESS_KEY: &str = "CLOUDFLARE_R2_SECRET_ACCESS_KEY";

/// Largest object body [`R2BlobStore::get`](BlobStore::get) reads by default: 64 MiB. A
/// larger object fails with `backend` without being buffered past this size. Change it with
/// [`R2BlobStore::with_max_object_bytes`].
pub const DEFAULT_MAX_OBJECT_BYTES: NonZeroUsize = match NonZeroUsize::new(64 * 1024 * 1024) {
    Some(bytes) => bytes,
    None => NonZeroUsize::MIN,
};

/// Longest object key S3 and R2 accept, in bytes.
const MAX_KEY_BYTES: usize = 1024;

/// An R2 API token's S3 credentials (access key id and secret). `Debug` hides the secret.
#[derive(Clone)]
pub struct R2Credentials {
    access_key_id: String,
    secret_access_key: String,
}

impl fmt::Debug for R2Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("R2Credentials")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

impl R2Credentials {
    /// Credentials from an access key id and its secret. Fails with `invalid_input` when
    /// either is empty.
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
    ) -> Result<Self> {
        let access_key_id = access_key_id.into();
        let secret_access_key = secret_access_key.into();
        if access_key_id.trim().is_empty() || secret_access_key.trim().is_empty() {
            return Err(Error::invalid_input(
                "R2 access key id and secret are required",
            ));
        }
        Ok(Self {
            access_key_id,
            secret_access_key,
        })
    }

    /// Credentials from `CLOUDFLARE_R2_ACCESS_KEY_ID` and `CLOUDFLARE_R2_SECRET_ACCESS_KEY`.
    pub fn from_env() -> Result<Self> {
        Self::new(
            env_var(ENV_R2_ACCESS_KEY_ID)?,
            env_var(ENV_R2_SECRET_ACCESS_KEY)?,
        )
    }
}

/// A [`BlobStore`] in an R2 bucket, through the S3-compatible API at
/// `https://{account_id}.r2.cloudflarestorage.com` (path-style, `SigV4`, region `auto`).
///
/// Works with any S3-compatible service through [`with_endpoint`](Self::with_endpoint).
///
/// Behaviour worth knowing:
///
/// - `list` uses `ListObjectsV2`; cursors are S3 continuation tokens. `ListObjectsV2` does
///   not return content types, so listed [`BlobMeta`]s have `content_type: None` (use
///   `get` for it).
/// - `put` without a content type lets the service pick its default (S3 uses
///   `binary/octet-stream`), and `get` returns what the service reports, so it may be
///   `Some` even though none was given.
/// - Keys must be 1 to 1024 bytes and cannot contain `.` or `..` path segments (URLs
///   would normalize them away); such keys fail with `invalid_input`.
///
/// ```no_run
/// use krusta_cloudflare::R2BlobStore;
/// use krusta_core::connector::BlobStore;
/// use krusta_core::id::TenantId;
///
/// # async fn demo() -> krusta_core::Result<()> {
/// // CLOUDFLARE_ACCOUNT_ID, CLOUDFLARE_R2_ACCESS_KEY_ID, CLOUDFLARE_R2_SECRET_ACCESS_KEY.
/// let blobs = R2BlobStore::from_env("my-bucket")?;
/// // Files are kept per tenant; this store keeps `default` only for now.
/// let tenant = TenantId::local();
/// blobs.put(&tenant, "reports/1.txt", b"hello".to_vec(), Some("text/plain")).await?;
/// let blob = blobs.get(&tenant, "reports/1.txt").await?;
/// assert_eq!(blob.map(|b| b.bytes), Some(b"hello".to_vec()));
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct R2BlobStore {
    http: reqwest::Client,
    /// `scheme://host[:port]`, without a path.
    origin: String,
    /// `host[:port]` as sent in the `Host` header.
    host: String,
    bucket: String,
    key: SigningKey,
    /// Largest object body `get` reads.
    max_object_bytes: NonZeroUsize,
}

impl fmt::Debug for R2BlobStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("R2BlobStore")
            .field("origin", &self.origin)
            .field("bucket", &self.bucket)
            .field("access_key_id", &self.key.access_key_id)
            .finish_non_exhaustive()
    }
}

/// `ListObjectsV2` response body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListBucketResult {
    #[serde(default)]
    contents: Vec<ListedObject>,
    #[serde(default)]
    is_truncated: bool,
    #[serde(default)]
    next_continuation_token: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ListedObject {
    key: String,
    size: u64,
    last_modified: String,
}

/// S3 error body.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct S3Error {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

impl R2BlobStore {
    /// A store for `bucket` in the client's account, with R2 S3 credentials. Shares the
    /// client's connection pool and request timeout.
    pub fn new(
        client: CloudflareClient,
        credentials: R2Credentials,
        bucket: impl Into<String>,
    ) -> Result<Self> {
        let endpoint = format!("https://{}.r2.cloudflarestorage.com", client.account_id());
        Self::build(client.into_http(), &endpoint, credentials, bucket, "auto")
    }

    /// A store for `bucket`, reading `CLOUDFLARE_ACCOUNT_ID`,
    /// `CLOUDFLARE_R2_ACCESS_KEY_ID` and `CLOUDFLARE_R2_SECRET_ACCESS_KEY`. No API token is
    /// needed. The store gets its own connection pool (shared by its clones); use
    /// [`new`](Self::new) to share a [`CloudflareClient`]'s.
    pub fn from_env(bucket: impl Into<String>) -> Result<Self> {
        let account_id = env_var(ENV_ACCOUNT_ID)?;
        check_account_id(&account_id)?;
        let endpoint = format!("https://{account_id}.r2.cloudflarestorage.com");
        Self::build(
            http_client(DEFAULT_REQUEST_TIMEOUT)?,
            &endpoint,
            R2Credentials::from_env()?,
            bucket,
            "auto",
        )
    }

    /// A store for `bucket` on any S3-compatible `endpoint` (for example
    /// `http://localhost:9000` for `MinIO`), signing for `region` (`auto` for R2). The store
    /// gets its own connection pool, shared by its clones.
    pub fn with_endpoint(
        endpoint: &str,
        credentials: R2Credentials,
        bucket: impl Into<String>,
        region: impl Into<String>,
    ) -> Result<Self> {
        Self::build(
            http_client(DEFAULT_REQUEST_TIMEOUT)?,
            endpoint,
            credentials,
            bucket,
            region,
        )
    }

    /// Replaces the limit for a whole request, body transfer included (default
    /// [`DEFAULT_REQUEST_TIMEOUT`]). Raise it for large objects on slow links. A request
    /// past it fails with `timeout`. Clones made before the call keep the old limit.
    ///
    /// Fails with `invalid_input` when `timeout` is zero.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self> {
        self.http = http_client(timeout)?;
        Ok(self)
    }

    /// Replaces the largest object body `get` reads (default [`DEFAULT_MAX_OBJECT_BYTES`]).
    /// A larger object fails with `backend`, checked against `Content-Length` before
    /// reading and while reading, so no more than `max` bytes are buffered.
    #[must_use]
    pub fn with_max_object_bytes(mut self, max: NonZeroUsize) -> Self {
        self.max_object_bytes = max;
        self
    }

    fn build(
        http: reqwest::Client,
        endpoint: &str,
        credentials: R2Credentials,
        bucket: impl Into<String>,
        region: impl Into<String>,
    ) -> Result<Self> {
        let bucket = bucket.into();
        if bucket.is_empty() {
            return Err(Error::invalid_input("bucket name is empty"));
        }
        let url = Url::parse(endpoint).map_err(|err| {
            Error::invalid_input(format!("invalid endpoint `{endpoint}`: {err}")).with_source(err)
        })?;
        let host_name = url
            .host_str()
            .ok_or_else(|| Error::invalid_input(format!("endpoint `{endpoint}` has no host")))?;
        if url.path() != "/" || url.query().is_some() {
            return Err(Error::invalid_input(format!(
                "endpoint `{endpoint}` must not have a path or query"
            )));
        }
        let host = match url.port() {
            Some(port) => format!("{host_name}:{port}"),
            None => host_name.to_owned(),
        };
        Ok(Self {
            http,
            origin: format!("{}://{host}", url.scheme()),
            host,
            bucket,
            key: SigningKey {
                access_key_id: credentials.access_key_id,
                secret_access_key: credentials.secret_access_key,
                region: region.into(),
            },
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
        })
    }

    /// The bucket name.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Creates the bucket if it does not exist yet. Mostly for tests and local S3
    /// services: R2 buckets are usually created in the dashboard or with Wrangler.
    pub async fn ensure_bucket(&self) -> Result<()> {
        let response = self.send(Method::PUT, None, &[], Vec::new(), None).await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let error = read_error(response).await;
        match error.code.as_str() {
            "BucketAlreadyOwnedByYou" | "BucketAlreadyExists" => Ok(()),
            _ => Err(s3_error(status, &error)),
        }
    }

    /// Signs and sends one request. `key: None` addresses the bucket itself.
    async fn send(
        &self,
        method: Method,
        key: Option<&str>,
        query: &[(&str, String)],
        body: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<Response> {
        let path = match key {
            Some(key) => encode_path(&self.bucket, key),
            None => format!("/{}", uri_encode(&self.bucket, false)),
        };
        let payload_sha256 = if body.is_empty() {
            EMPTY_SHA256.to_owned()
        } else {
            sha256_hex(&body)
        };
        let signed = sign(
            &self.key,
            &SignRequest {
                method: method.as_str(),
                host: &self.host,
                path: &path,
                query,
                payload_sha256: &payload_sha256,
                unix_seconds: Timestamp::now().as_millis().div_euclid(1000),
            },
        )?;
        let query = canonical_query(query);
        let url = if query.is_empty() {
            format!("{}{path}", self.origin)
        } else {
            format!("{}{path}?{query}", self.origin)
        };
        let mut request = self
            .http
            .request(method, url)
            .header("x-amz-date", signed.amz_date)
            .header("x-amz-content-sha256", payload_sha256)
            .header("authorization", signed.authorization)
            .body(body);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        request.send().await.map_err(network_error)
    }
}

/// Rejects keys that cannot be sent unchanged in a URL path.
fn check_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY_BYTES {
        return Err(Error::invalid_input(format!(
            "blob keys must have 1 to {MAX_KEY_BYTES} bytes"
        )));
    }
    if key
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err(Error::invalid_input(format!(
            "blob key `{key}` has a `.` or `..` segment"
        )));
    }
    Ok(())
}

/// Reads an S3 XML error body; unknown bodies keep their text as the message.
async fn read_error(response: Response) -> S3Error {
    let body = read_error_body(response).await;
    let text = String::from_utf8_lossy(&body);
    quick_xml::de::from_str(&text).unwrap_or_else(|_| S3Error {
        code: String::new(),
        message: truncate(&text),
    })
}

fn s3_error(status: StatusCode, error: &S3Error) -> Error {
    status_error(status, &format!("S3 {}: {}", error.code, error.message))
}

/// `Last-Modified` header as a timestamp; `now` when the service sends none.
fn last_modified(headers: &HeaderMap) -> Result<Timestamp> {
    let Some(value) = headers.get(LAST_MODIFIED) else {
        return Ok(Timestamp::now());
    };
    value
        .to_str()
        .ok()
        .and_then(crate::sigv4::parse_http_date_millis)
        .map(Timestamp)
        .ok_or_else(|| {
            Error::new(
                ErrorCode::Backend,
                format!("invalid Last-Modified header {value:?}"),
            )
        })
}

/// A `ListObjectsV2` body that is not UTF-8 or not the expected XML.
fn invalid_listing(err: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::new(
        ErrorCode::Backend,
        format!("invalid ListObjectsV2 response: {err}"),
    )
    .with_source(err)
}

#[async_trait]
impl BlobStore for R2BlobStore {
    async fn put(
        &self,
        tenant: &TenantId,
        key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<BlobMeta> {
        ensure_local_tenant(tenant, "R2BlobStore")?;
        check_key(key)?;
        let size = bytes.len() as u64;
        let response = self
            .send(Method::PUT, Some(key), &[], bytes, content_type)
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(s3_error(status, &read_error(response).await));
        }
        Ok(BlobMeta {
            key: key.to_owned(),
            size,
            content_type: content_type.map(str::to_owned),
            updated_at: Timestamp::now(),
        })
    }

    async fn get(&self, tenant: &TenantId, key: &str) -> Result<Option<Blob>> {
        if !tenant.is_local() {
            return Ok(None);
        }
        check_key(key)?;
        let response = self
            .send(Method::GET, Some(key), &[], Vec::new(), None)
            .await?;
        let status = response.status();
        if !status.is_success() {
            let error = read_error(response).await;
            // A missing key is absence; a missing bucket is an error.
            if status == StatusCode::NOT_FOUND && error.code != "NoSuchBucket" {
                return Ok(None);
            }
            return Err(s3_error(status, &error));
        }
        let content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let updated_at = last_modified(response.headers())?;
        let bytes = read_body_capped(response, self.max_object_bytes.get()).await?;
        Ok(Some(Blob {
            meta: BlobMeta {
                key: key.to_owned(),
                size: bytes.len() as u64,
                content_type,
                updated_at,
            },
            bytes,
        }))
    }

    async fn delete(&self, tenant: &TenantId, key: &str) -> Result<()> {
        ensure_local_tenant(tenant, "R2BlobStore")?;
        check_key(key)?;
        let response = self
            .send(Method::DELETE, Some(key), &[], Vec::new(), None)
            .await?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let error = read_error(response).await;
        if status == StatusCode::NOT_FOUND && error.code == "NoSuchKey" {
            return Ok(());
        }
        Err(s3_error(status, &error))
    }

    async fn list(
        &self,
        tenant: &TenantId,
        prefix: &str,
        page: &PageRequest,
    ) -> Result<Page<BlobMeta>> {
        if !tenant.is_local() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let mut query = vec![
            ("list-type", "2".to_owned()),
            ("max-keys", page.effective_limit().to_string()),
            ("prefix", prefix.to_owned()),
        ];
        if let Some(cursor) = &page.cursor {
            query.push(("continuation-token", cursor.clone()));
        }
        let response = self
            .send(Method::GET, None, &query, Vec::new(), None)
            .await?;
        let status = response.status();
        if !status.is_success() {
            return Err(s3_error(status, &read_error(response).await));
        }
        let body = read_body(response).await?;
        let text = String::from_utf8(body).map_err(invalid_listing)?;
        let listing: ListBucketResult = quick_xml::de::from_str(&text).map_err(invalid_listing)?;
        let items = listing
            .contents
            .into_iter()
            .map(|object| {
                let updated_at = crate::sigv4::parse_iso8601_millis(&object.last_modified)
                    .map(Timestamp)
                    .ok_or_else(|| {
                        Error::new(
                            ErrorCode::Backend,
                            format!("invalid LastModified `{}`", object.last_modified),
                        )
                    })?;
                Ok(BlobMeta {
                    key: object.key,
                    size: object.size,
                    content_type: None,
                    updated_at,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let next_cursor = if listing.is_truncated {
            listing.next_continuation_token
        } else {
            None
        };
        Ok(Page { items, next_cursor })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_listings_keep_the_parse_error_as_source() {
        let err = quick_xml::de::from_str::<ListBucketResult>("<nope")
            .map_err(invalid_listing)
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Backend);
        let source = std::error::Error::source(&err).expect("the parse error is kept");
        assert!(
            source.downcast_ref::<quick_xml::DeError>().is_some(),
            "{source:?}"
        );
    }

    #[test]
    fn parses_list_objects_v2() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>bucket</Name><Prefix>a/</Prefix><KeyCount>2</KeyCount><MaxKeys>2</MaxKeys>
  <IsTruncated>true</IsTruncated>
  <Contents><Key>a/1</Key><LastModified>2009-10-12T17:50:30.000Z</LastModified>
    <ETag>"x"</ETag><Size>5</Size><StorageClass>STANDARD</StorageClass></Contents>
  <Contents><Key>a/2</Key><LastModified>2009-10-12T17:50:31.000Z</LastModified>
    <Size>6</Size></Contents>
  <NextContinuationToken>1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=</NextContinuationToken>
</ListBucketResult>"#;
        let listing: ListBucketResult = quick_xml::de::from_str(xml).unwrap();
        assert_eq!(listing.contents.len(), 2);
        assert_eq!(listing.contents[1].key, "a/2");
        assert_eq!(listing.contents[1].size, 6);
        assert!(listing.is_truncated);
        assert!(listing.next_continuation_token.is_some());

        let empty: ListBucketResult = quick_xml::de::from_str(
            "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
        )
        .unwrap();
        assert!(empty.contents.is_empty());
    }

    #[test]
    fn parses_errors() {
        let error: S3Error = quick_xml::de::from_str(
            "<Error><Code>NoSuchKey</Code><Message>The key does not exist.</Message></Error>",
        )
        .unwrap();
        assert_eq!(error.code, "NoSuchKey");
    }

    #[test]
    fn rejects_keys_urls_would_change() {
        for key in ["", "a/../b", "./a", "a/."] {
            assert!(check_key(key).is_err(), "{key:?}");
        }
        assert!(check_key("a/.b/c..d").is_ok());
    }

    #[test]
    fn endpoint_must_be_an_origin() {
        let creds = || R2Credentials::new("k", "s").unwrap();
        assert!(R2BlobStore::with_endpoint("http://localhost:9000", creds(), "b", "auto").is_ok());
        assert!(R2BlobStore::with_endpoint("http://localhost/x", creds(), "b", "auto").is_err());
        assert!(R2BlobStore::with_endpoint("nope", creds(), "b", "auto").is_err());
        let store = R2BlobStore::with_endpoint("https://acc.r2.dev", creds(), "b", "auto").unwrap();
        assert_eq!(store.host, "acc.r2.dev");
    }
}
