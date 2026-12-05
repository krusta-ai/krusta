//! The in-memory backends are the reference: they must pass every suite.

use krusta_core::memory::{MemoryCache, MemoryStore};

#[tokio::test]
async fn memory_store_conforms() {
    krusta_testkit::store::run_all(MemoryStore::new).await;
}

#[tokio::test]
async fn memory_cache_conforms() {
    krusta_testkit::cache::run_all(MemoryCache::new, tokio::time::sleep).await;
}
