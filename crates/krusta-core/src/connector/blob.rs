use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::Result;
use crate::id::TenantId;
use crate::message::BlobKey;
use crate::page::{Page, PageRequest};
use crate::time::Timestamp;

/// Information about a stored file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BlobMeta {
    /// Key, a `/`-separated path, relative to the tenant.
    pub key: BlobKey,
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
/// - Keys are [`BlobKey`]s, validated once when they are built (1 to 1,024 bytes, no
///   control character, no `\`, no leading `/`, no `.` or `..` segment), so every backend
///   stores the same set of keys. A key a backend reads back that fails that rule is a
///   `backend` error.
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
        key: &BlobKey,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<BlobMeta>;
    /// Reads a file. Missing keys return `Ok(None)`.
    async fn get(&self, tenant: &TenantId, key: &BlobKey) -> Result<Option<Blob>>;
    /// Deletes a file. Deleting a missing key succeeds.
    async fn delete(&self, tenant: &TenantId, key: &BlobKey) -> Result<()>;
    /// Lists files whose key starts with `prefix`, in key order. The prefix is plain text:
    /// it need not be a valid key (`""` lists everything, `"runs/"` ends with `/`).
    async fn list(
        &self,
        tenant: &TenantId,
        prefix: &str,
        page: &PageRequest,
    ) -> Result<Page<BlobMeta>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stored `BlobMeta` whose key breaks the key rule never reads back as a valid one.
    #[test]
    fn metadata_with_an_invalid_key_fails_to_deserialize() {
        for bad in ["", "../x", "/etc/passwd", "a\\b", "a\u{1}b"] {
            let json = serde_json::json!({"key": bad, "size": 1, "updated_at": 0});
            assert!(serde_json::from_value::<BlobMeta>(json).is_err(), "{bad:?}");
        }
        let json = serde_json::json!({"key": "runs/r_1/a.txt", "size": 1, "updated_at": 0});
        let meta: BlobMeta = serde_json::from_value(json).unwrap();
        assert_eq!(meta.key.as_str(), "runs/r_1/a.txt");
    }
}
