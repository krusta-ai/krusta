use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::id::TenantId;
use crate::page::{Page, PageRequest};
use crate::time::Timestamp;

/// Information about a stored file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BlobMeta {
    /// Key, a `/`-separated path.
    pub key: String,
    /// Size in bytes.
    pub size: u64,
    /// MIME type, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    /// Last write.
    pub updated_at: Timestamp,
}

/// A stored file with its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob {
    /// Metadata.
    pub meta: BlobMeta,
    /// Content.
    pub bytes: Vec<u8>,
}

/// Files, attachments and artifacts (local disk, R2, S3, Azure Blob, ...).
///
/// # Contract (checked by `krusta_testkit::blob`)
///
/// - Every method works in its `tenant` (RFC 0011): a key is unique per tenant, so the
///   same key in two tenants names two files, and `list` never returns another tenant's
///   files. `BlobMeta::key` is the key as given, without the tenant. A backend that cannot
///   keep the tenant yet answers writes in any tenant but `default` with `unsupported`
///   and reads there as empty
///   ([`ensure_local_tenant`](crate::connector::ensure_local_tenant)).
/// - `put` replaces any previous file and returns its metadata (`size` is the byte count).
/// - `get` returns `Ok(None)` for missing keys; `delete` of a missing key succeeds.
/// - `list` returns only keys starting with `prefix`, in byte-wise key order, and its
///   cursors walk every key exactly once.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Writes a file, replacing any previous one.
    async fn put(
        &self,
        tenant: &TenantId,
        key: &str,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<BlobMeta>;
    /// Reads a file. Missing keys return `Ok(None)`.
    async fn get(&self, tenant: &TenantId, key: &str) -> Result<Option<Blob>>;
    /// Deletes a file. Deleting a missing key succeeds.
    async fn delete(&self, tenant: &TenantId, key: &str) -> Result<()>;
    /// Lists files whose key starts with `prefix`, in key order.
    async fn list(
        &self,
        tenant: &TenantId,
        prefix: &str,
        page: &PageRequest,
    ) -> Result<Page<BlobMeta>>;
}
