//! The in-memory backends are the reference: they must pass every suite.

use krusta_core::memory::{
    MemoryBlobStore, MemoryCache, MemoryQueue, MemoryStore, MemoryVectorStore,
};

#[tokio::test]
async fn memory_store_conforms() {
    krusta_testkit::store::run_all(MemoryStore::new).await;
}

#[tokio::test]
async fn memory_cache_conforms() {
    krusta_testkit::cache::run_all(MemoryCache::new, tokio::time::sleep).await;
}

#[tokio::test]
async fn memory_vector_store_conforms() {
    krusta_testkit::vector::run_all(MemoryVectorStore::new).await;
}

#[tokio::test]
async fn memory_blob_store_conforms() {
    krusta_testkit::blob::run_all(MemoryBlobStore::new).await;
}

#[tokio::test]
async fn memory_queue_conforms() {
    krusta_testkit::queue::run_all(MemoryQueue::new, tokio::time::sleep).await;
}
