//! `VectorizeStore` against the real Vectorize API.
//!
//! Skipped unless `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` are set (the token
//! needs Vectorize edit rights). Creates indexes named `kt-*` and does not delete them.
//! Request and response mapping is unit-tested offline in `src/vectorize.rs`.

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::time::Duration;

use krusta_cloudflare::{CloudflareClient, VectorizeStore};
use krusta_core::ErrorCode;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorRecord, VectorStore};
use krusta_testkit::vector;
use serde_json::{Map, Value, json};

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
    Some(VectorizeStore::new(client).with_mutation_wait(Duration::from_secs(120)))
}

/// Every conformance check except `filters_select_by_metadata`, whose `Or` and `Not` cases
/// Vectorize cannot express (they fail with `unsupported`, checked below).
#[tokio::test]
async fn vectorize_store_conforms() {
    let Some(store) = store() else { return };
    vector::create_index_is_idempotent(store.clone()).await;
    vector::unknown_index_is_not_found(store.clone()).await;
    vector::wrong_dimensions_are_rejected(store.clone()).await;
    vector::query_orders_by_similarity(store.clone()).await;
    vector::upsert_replaces_by_id(store.clone()).await;
    vector::delete_ignores_missing_ids(store.clone()).await;
    vector::every_metric_ranks_the_same_vector_first(store).await;
}

fn record(id: &str, vector: [f32; 3], metadata: Value) -> VectorRecord {
    VectorRecord {
        id: id.into(),
        vector: vector.to_vec(),
        metadata: match metadata {
            Value::Object(map) => map,
            _ => Map::new(),
        },
    }
}

#[tokio::test]
async fn supported_filters_select_and_others_are_unsupported() {
    let Some(store) = store() else { return };
    let index = vector::index_name("filter");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(
            &index,
            &[
                record("a", [1.0, 0.0, 0.0], json!({ "lang": "pt", "tier": 1 })),
                record("b", [1.0, 0.1, 0.0], json!({ "lang": "en", "tier": 1 })),
                record("c", [1.0, 0.2, 0.0], json!({ "lang": "es", "tier": 2 })),
            ],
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
                vector: vec![1.0, 0.0, 0.0],
                top_k: 10,
                filter: Some(filter),
            };
            store
                .query(&index, &query)
                .await
                .map(|m| m.into_iter().map(|m| m.id).collect::<Vec<_>>())
        }
    };
    assert_eq!(run(eq("lang", json!("pt"))).await.unwrap(), ["a"]);
    let within = Filter::In {
        field: "lang".into(),
        values: vec![json!("en"), json!("es")],
    };
    assert_eq!(run(within).await.unwrap(), ["b", "c"]);
    let both = Filter::And {
        filters: vec![eq("tier", json!(1)), eq("lang", json!("en"))],
    };
    assert_eq!(run(both).await.unwrap(), ["b"]);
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
