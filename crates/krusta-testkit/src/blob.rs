//! Conformance suite for [`BlobStore`].
//!
//! Keys are prefixed with a unique `krusta-test/<name>/` folder per check, so the suite can
//! run against a shared bucket.

use krusta_core::ErrorCode;
use krusta_core::connector::BlobStore;
use krusta_core::id::TenantId;
use krusta_core::message::BlobKey;
use krusta_core::page::PageRequest;

/// Runs every check against stores from `make` (fresh or shared).
pub async fn run_all<B: BlobStore, F: Fn() -> B>(make: F) {
    put_get_delete(make()).await;
    put_replaces(make()).await;
    list_by_prefix_in_key_order(make()).await;
    list_pages_walk_every_key_once(make()).await;
    same_key_in_two_tenants_never_crosses(make()).await;
    single_tenant_stores_fail_closed(make()).await;
}

/// `text` as a key. The suite builds only valid keys.
fn key(text: String) -> BlobKey {
    BlobKey::try_from(text).expect("BlobKey::try_from")
}

/// A unique folder, so checks never collide on a shared bucket.
pub fn folder(check: &str) -> String {
    format!("krusta-test/{}/", crate::unique_name(check))
}

/// Write, read with metadata, delete twice.
pub async fn put_get_delete(store: impl BlobStore) {
    let key = key(format!("{}hello.txt", folder("basic")));
    assert_eq!(store.get(&local(), &key).await.expect("get"), None);
    let meta = store
        .put(&local(), &key, b"hello".to_vec(), Some("text/plain"))
        .await
        .expect("put");
    assert_eq!(meta.key, key);
    assert_eq!(meta.size, 5);
    let blob = store
        .get(&local(), &key)
        .await
        .expect("get")
        .expect("blob missing after put");
    assert_eq!(blob.bytes, b"hello");
    assert_eq!(blob.meta.size, 5);
    assert_eq!(blob.meta.content_type.as_deref(), Some("text/plain"));
    store.delete(&local(), &key).await.expect("delete");
    store.delete(&local(), &key).await.expect("second delete");
    assert_eq!(store.get(&local(), &key).await.expect("get"), None);
}

/// A second `put` replaces bytes and metadata.
pub async fn put_replaces(store: impl BlobStore) {
    let key = key(format!("{}f.bin", folder("replace")));
    store
        .put(&local(), &key, vec![1, 2, 3], Some("text/plain"))
        .await
        .expect("put");
    store
        .put(&local(), &key, vec![9], Some("application/octet-stream"))
        .await
        .expect("second put");
    let blob = store
        .get(&local(), &key)
        .await
        .expect("get")
        .expect("blob missing after put");
    assert_eq!(blob.bytes, [9]);
    assert_eq!(blob.meta.size, 1);
    assert_eq!(
        blob.meta.content_type.as_deref(),
        Some("application/octet-stream"),
        "content type not replaced"
    );
}

/// Only keys under the prefix, sorted.
pub async fn list_by_prefix_in_key_order(store: impl BlobStore) {
    let root = folder("list");
    for name in ["b/2", "a/1", "b/1", "c"] {
        store
            .put(&local(), &key(format!("{root}{name}")), b"x".to_vec(), None)
            .await
            .expect("put");
    }
    let page = store
        .list(&local(), &format!("{root}b/"), &PageRequest::first(10))
        .await
        .expect("list");
    let keys: Vec<_> = page.items.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(keys, [format!("{root}b/1"), format!("{root}b/2")]);
    assert_eq!(page.next_cursor, None);
}

/// Cursors return every key exactly once, in order.
pub async fn list_pages_walk_every_key_once(store: impl BlobStore) {
    let root = folder("pages");
    let expected: Vec<BlobKey> = (0..5).map(|i| key(format!("{root}k{i}"))).collect();
    for key in &expected {
        store
            .put(&local(), key, b"x".to_vec(), None)
            .await
            .expect("put");
    }
    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store.list(&local(), &root, &page).await.expect("list");
        assert!(result.items.len() <= 2, "page larger than limit");
        seen.extend(result.items.into_iter().map(|m| m.key));
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, expected);
}

/// The `default` tenant, where the checks above keep their records.
fn local() -> TenantId {
    TenantId::local()
}

/// A tenant other than `default` for the isolation checks.
fn acme() -> TenantId {
    TenantId::try_from("acme").expect("TenantId::try_from")
}

/// Whether `result` is the `unsupported` answer of a store that keeps the `default`
/// tenant only.
fn unsupported<T: std::fmt::Debug>(result: &krusta_core::Result<T>) -> bool {
    matches!(result, Err(err) if err.code() == ErrorCode::Unsupported)
}

/// One key in `default` and in `acme` names two files (RFC 0011): each tenant reads and
/// lists only its own, and deleting one keeps the other. Skipped (passes) when the store
/// answers `unsupported` for `acme`.
pub async fn same_key_in_two_tenants_never_crosses(store: impl BlobStore) {
    let root = folder("tenants");
    let key = key(format!("{root}f.txt"));
    let put = store.put(&acme(), &key, b"acme".to_vec(), None).await;
    if unsupported(&put) {
        return;
    }
    let meta = put.expect("put (acme)");
    assert_eq!(meta.key, key, "the key is returned without the tenant");
    store
        .put(&local(), &key, b"default".to_vec(), None)
        .await
        .expect("put (default, same key)");

    for (tenant, bytes) in [
        (acme(), b"acme".as_slice()),
        (local(), b"default".as_slice()),
    ] {
        let blob = store
            .get(&tenant, &key)
            .await
            .expect("get")
            .expect("blob missing after put");
        assert_eq!(blob.bytes, bytes, "get crossed tenants in `{tenant}`");
        let page = store
            .list(&tenant, &root, &PageRequest::first(10))
            .await
            .expect("list");
        let keys: Vec<_> = page.items.iter().map(|m| m.key.as_str()).collect();
        assert_eq!(keys, [key.as_str()], "list crossed tenants in `{tenant}`");
    }

    store
        .delete(&local(), &key)
        .await
        .expect("delete (default)");
    let theirs = store.get(&acme(), &key).await.expect("get (acme)");
    assert!(
        theirs.is_some(),
        "deleting in default removed the acme file"
    );
}

/// A store that keeps the `default` tenant only answers every write in `acme` with
/// `unsupported`, reads nothing of `default` there, and leaves `default` unchanged.
/// Skipped (passes) for a store that keeps every tenant.
pub async fn single_tenant_stores_fail_closed(store: impl BlobStore) {
    let root = folder("one-tenant");
    let key = key(format!("{root}f.txt"));
    if !unsupported(&store.put(&acme(), &key, b"acme".to_vec(), None).await) {
        return;
    }
    store
        .put(&local(), &key, b"default".to_vec(), None)
        .await
        .expect("put (default)");
    assert_eq!(store.get(&acme(), &key).await.expect("get (acme)"), None);
    let page = store
        .list(&acme(), &root, &PageRequest::first(10))
        .await
        .expect("list (acme)");
    assert!(page.items.is_empty(), "list in acme: {page:?}");
    let deleted = store.delete(&acme(), &key).await;
    assert!(unsupported(&deleted), "delete in acme: {deleted:?}");
    let blob = store
        .get(&local(), &key)
        .await
        .expect("get (default)")
        .expect("a write in acme removed the default file");
    assert_eq!(blob.bytes, b"default");
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::Result;
    use krusta_core::async_trait;
    use krusta_core::connector::{Blob, BlobMeta};
    use krusta_core::memory::MemoryBlobStore;
    use krusta_core::page::Page;

    /// Like [`MemoryBlobStore`], but a `put` over an existing file keeps its content type.
    struct KeepsContentType(MemoryBlobStore);

    #[async_trait]
    impl BlobStore for KeepsContentType {
        async fn put(
            &self,
            tenant: &TenantId,
            key: &BlobKey,
            bytes: Vec<u8>,
            content_type: Option<&str>,
        ) -> Result<BlobMeta> {
            let previous = self.0.get(tenant, key).await?;
            let kept = previous
                .as_ref()
                .and_then(|blob| blob.meta.content_type.as_deref());
            self.0.put(tenant, key, bytes, kept.or(content_type)).await
        }

        async fn get(&self, tenant: &TenantId, key: &BlobKey) -> Result<Option<Blob>> {
            self.0.get(tenant, key).await
        }

        async fn delete(&self, tenant: &TenantId, key: &BlobKey) -> Result<()> {
            self.0.delete(tenant, key).await
        }

        async fn list(
            &self,
            tenant: &TenantId,
            prefix: &str,
            page: &PageRequest,
        ) -> Result<Page<BlobMeta>> {
            self.0.list(tenant, prefix, page).await
        }
    }

    #[tokio::test]
    async fn the_memory_store_replaces_the_content_type() {
        put_replaces(MemoryBlobStore::new()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "content type not replaced")]
    async fn a_kept_content_type_fails_the_check() {
        put_replaces(KeepsContentType(MemoryBlobStore::new())).await;
    }
}
