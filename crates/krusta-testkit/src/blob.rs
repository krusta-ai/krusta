//! Conformance suite for [`BlobStore`].
//!
//! Keys are prefixed with a unique `krusta-test/<name>/` folder per check, so the suite can
//! run against a shared bucket.

use krusta_core::connector::BlobStore;
use krusta_core::page::PageRequest;

/// Runs every check against stores from `make` (fresh or shared).
pub async fn run_all<B: BlobStore, F: Fn() -> B>(make: F) {
    put_get_delete(make()).await;
    put_replaces(make()).await;
    list_by_prefix_in_key_order(make()).await;
    list_pages_walk_every_key_once(make()).await;
}

/// A unique folder, so checks never collide on a shared bucket.
pub fn folder(check: &str) -> String {
    format!("krusta-test/{}/", crate::unique_name(check))
}

/// Write, read with metadata, delete twice.
pub async fn put_get_delete(store: impl BlobStore) {
    let key = format!("{}hello.txt", folder("basic"));
    assert_eq!(store.get(&key).await.expect("get"), None);
    let meta = store
        .put(&key, b"hello".to_vec(), Some("text/plain"))
        .await
        .expect("put");
    assert_eq!(meta.key, key);
    assert_eq!(meta.size, 5);
    let blob = store
        .get(&key)
        .await
        .expect("get")
        .expect("blob missing after put");
    assert_eq!(blob.bytes, b"hello");
    assert_eq!(blob.meta.size, 5);
    assert_eq!(blob.meta.content_type.as_deref(), Some("text/plain"));
    store.delete(&key).await.expect("delete");
    store.delete(&key).await.expect("second delete");
    assert_eq!(store.get(&key).await.expect("get"), None);
}

/// A second `put` replaces bytes and metadata.
pub async fn put_replaces(store: impl BlobStore) {
    let key = format!("{}f.bin", folder("replace"));
    store.put(&key, vec![1, 2, 3], None).await.expect("put");
    store
        .put(&key, vec![9], Some("application/octet-stream"))
        .await
        .expect("second put");
    let blob = store
        .get(&key)
        .await
        .expect("get")
        .expect("blob missing after put");
    assert_eq!(blob.bytes, [9]);
    assert_eq!(blob.meta.size, 1);
}

/// Only keys under the prefix, sorted.
pub async fn list_by_prefix_in_key_order(store: impl BlobStore) {
    let root = folder("list");
    for name in ["b/2", "a/1", "b/1", "c"] {
        store
            .put(&format!("{root}{name}"), b"x".to_vec(), None)
            .await
            .expect("put");
    }
    let page = store
        .list(&format!("{root}b/"), &PageRequest::first(10))
        .await
        .expect("list");
    let keys: Vec<_> = page.items.iter().map(|m| m.key.clone()).collect();
    assert_eq!(keys, [format!("{root}b/1"), format!("{root}b/2")]);
    assert_eq!(page.next_cursor, None);
}

/// Cursors return every key exactly once, in order.
pub async fn list_pages_walk_every_key_once(store: impl BlobStore) {
    let root = folder("pages");
    let expected: Vec<String> = (0..5).map(|i| format!("{root}k{i}")).collect();
    for key in &expected {
        store.put(key, b"x".to_vec(), None).await.expect("put");
    }
    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store.list(&root, &page).await.expect("list");
        assert!(result.items.len() <= 2, "page larger than limit");
        seen.extend(result.items.into_iter().map(|m| m.key));
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, expected);
}
