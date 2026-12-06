//! `D1Store` conformance against a real D1 database.
//!
//! Skipped unless `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN` (with D1 edit rights) and
//! `KRUSTA_TEST_D1_DATABASE_ID` are set. Every check generates its own ids, so the database
//! may be shared and reused between runs; the rows each run writes are left behind. The
//! store's SQL is also run offline, on `SQLite`, in `d1.rs`.

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use krusta_cloudflare::{CloudflareClient, D1Store};

/// A migrated store over the test database, or `None` (with a note) when it is not set.
#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
async fn store() -> Option<D1Store> {
    let var = |name| std::env::var(name).ok().filter(|v: &String| !v.is_empty());
    let (Some(_), Some(_), Some(database_id)) = (
        var("CLOUDFLARE_ACCOUNT_ID"),
        var("CLOUDFLARE_API_TOKEN"),
        var("KRUSTA_TEST_D1_DATABASE_ID"),
    ) else {
        eprintln!(
            "skipped: set CLOUDFLARE_ACCOUNT_ID, CLOUDFLARE_API_TOKEN and \
             KRUSTA_TEST_D1_DATABASE_ID to run the live D1 tests"
        );
        return None;
    };
    let store = D1Store::new(CloudflareClient::from_env().unwrap(), database_id).unwrap();
    store.migrate().await.unwrap();
    store.migrate().await.unwrap(); // idempotent
    Some(store)
}

#[tokio::test]
async fn d1_store_conforms_live() {
    let Some(store) = store().await else { return };
    krusta_testkit::store::run_all(|| store.clone()).await;
}
