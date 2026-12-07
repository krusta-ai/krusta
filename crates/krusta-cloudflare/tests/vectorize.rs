//! `VectorizeStore` against the real Vectorize API.
//!
//! Skipped unless `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` are set (the token
//! needs Vectorize edit rights). Creates indexes named `kt-*` and does not delete them;
//! the `Live Cloudflare` workflow deletes every `kt-*` index of its account afterwards.
//! Request and response mapping is unit-tested offline in `src/vectorize.rs`.

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::time::Duration;

use krusta_cloudflare::{CloudflareClient, VectorizeStore};
use krusta_core::ErrorCode;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorStore};
use krusta_core::id::TenantId;
use krusta_testkit::vector;
use serde_json::{Value, json};

#[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
fn store() -> Option<VectorizeStore> {
    let has = |name| std::env::var(name).is_ok_and(|v| !v.is_empty());
    if !(has("CLOUDFLARE_ACCOUNT_ID") && has("CLOUDFLARE_API_TOKEN")) {
        eprintln!(
            "skipped: set CLOUDFLARE_ACCOUNT_ID and CLOUDFLARE_API_TOKEN to run Vectorize tests"
        );
        return None;
    }
    let client = CloudflareClient::from_env().unwrap();
    // Vectorize has taken over two minutes to apply a mutation on a new index.
    Some(
        VectorizeStore::new(client)
            .with_mutation_wait(Duration::from_secs(300))
            .unwrap(),
    )
}

/// The whole conformance suite. Its filter check accepts `unsupported` for `Or` and `Not`,
/// which Vectorize cannot express; `or_and_not_filters_are_unsupported` checks that
/// Vectorize says so.
#[tokio::test]
async fn vectorize_store_conforms() {
    let Some(store) = store() else { return };
    // Vectorize queries can lag a write that `info` already reports as processed:
    // re-read for up to 5 minutes.
    let reads = vector::Eventually::retry(60, || tokio::time::sleep(Duration::from_secs(5)));
    vector::run_all_eventually(|| store.clone(), &reads).await;
}

/// `run_all` covers `Eq`, `In` and `And`; Vectorize cannot express `Or` or `Not`.
#[tokio::test]
async fn or_and_not_filters_are_unsupported() {
    let Some(store) = store() else { return };
    let index = vector::index_name("filter");
    store
        .create_index(
            &TenantId::local(),
            &index,
            vector::DIMENSIONS,
            DistanceMetric::Cosine,
        )
        .await
        .unwrap();
    let eq = |field: &str, value: Value| Filter::Eq {
        field: field.into(),
        value,
    };
    let run = |filter: Filter| {
        let store = store.clone();
        let index = index.clone();
        async move {
            let query = VectorQuery {
                vector: vector::padded(&[1.0]),
                top_k: 10,
                filter: Some(filter),
            };
            store
                .query(&TenantId::local(), &index, &query)
                .await
                .map(|m| m.len())
        }
    };
    let either = Filter::Or {
        filters: vec![eq("lang", json!("pt")), eq("tier", json!(2))],
    };
    assert_eq!(
        run(either).await.unwrap_err().code(),
        ErrorCode::Unsupported
    );
    let not = Filter::Not {
        filter: Box::new(eq("lang", json!("pt"))),
    };
    assert_eq!(run(not).await.unwrap_err().code(), ErrorCode::Unsupported);
}

/// Runs offline: Vectorize keeps the `default` tenant only for now, so another tenant is
/// refused (writes) or has no index (`not_found`) before any request (port 1 refuses
/// connections).
#[tokio::test]
async fn another_tenant_fails_closed_without_a_request() {
    let client = CloudflareClient::new("0123456789abcdef0123456789abcdef", "token")
        .unwrap()
        .with_api_base("http://127.0.0.1:1");
    let store = VectorizeStore::new(client);
    let acme = TenantId::try_from("acme").unwrap();
    let created = store
        .create_index(&acme, "docs", vector::DIMENSIONS, DistanceMetric::Cosine)
        .await
        .unwrap_err();
    assert_eq!(created.code(), ErrorCode::Unsupported);
    let upserted = store.upsert(&acme, "docs", &[]).await.unwrap_err();
    assert_eq!(upserted.code(), ErrorCode::Unsupported);
    let deleted = store.delete(&acme, "docs", &[]).await.unwrap_err();
    assert_eq!(deleted.code(), ErrorCode::Unsupported);
    let query = VectorQuery {
        vector: vector::padded(&[1.0]),
        top_k: 1,
        filter: None,
    };
    let err = store.query(&acme, "docs", &query).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}
