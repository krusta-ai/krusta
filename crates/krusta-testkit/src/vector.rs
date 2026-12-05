//! Conformance suite for [`VectorStore`].
//!
//! Index names are unique per check (`kt-<check>-<time>-<n>`: lowercase, digits and dashes,
//! under 32 characters) so a suite can run against a shared remote service.

use krusta_core::ErrorCode;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorRecord, VectorStore};
use serde_json::{Map, Value, json};

/// Runs every check against fresh stores from `make`.
pub async fn run_all<V: VectorStore, F: Fn() -> V>(make: F) {
    create_index_is_idempotent(make()).await;
    unknown_index_is_not_found(make()).await;
    wrong_dimensions_are_rejected(make()).await;
    query_orders_by_similarity(make()).await;
    upsert_replaces_by_id(make()).await;
    filters_select_by_metadata(make()).await;
    delete_ignores_missing_ids(make()).await;
    every_metric_ranks_the_same_vector_first(make()).await;
}

/// A unique index name, so checks never collide on a shared backend.
pub fn index_name(check: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let millis = krusta_core::time::Timestamp::now().as_millis() % 100_000_000;
    format!("kt-{check}-{millis}-{}", N.fetch_add(1, Ordering::Relaxed))
}

fn record(id: &str, vector: [f32; 3], metadata: Value) -> VectorRecord {
    let metadata: Map<String, Value> = match metadata {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    VectorRecord {
        id: id.to_owned(),
        vector: vector.to_vec(),
        metadata,
    }
}

fn query(vector: [f32; 3], top_k: u32, filter: Option<Filter>) -> VectorQuery {
    VectorQuery {
        vector: vector.to_vec(),
        top_k,
        filter,
    }
}

async fn ids(store: &impl VectorStore, index: &str, q: &VectorQuery) -> Vec<String> {
    store
        .query(index, q)
        .await
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect()
}

/// Same settings twice succeed; other settings are a `conflict`.
pub async fn create_index_is_idempotent(store: impl VectorStore) {
    let index = index_name("idem");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    let err = store
        .create_index(&index, 4, DistanceMetric::Cosine)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "other dimensions");
    let err = store
        .create_index(&index, 3, DistanceMetric::Euclidean)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "other metric");
}

/// Operations on an index that was never created fail with `not_found`.
pub async fn unknown_index_is_not_found(store: impl VectorStore) {
    let index = index_name("missing");
    let err = store
        .upsert(&index, &[record("a", [1.0, 0.0, 0.0], json!({}))])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound, "upsert");
    let err = store
        .query(&index, &query([1.0, 0.0, 0.0], 1, None))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound, "query");
}

/// Vectors with the wrong length are `invalid_input`, and nothing is written.
pub async fn wrong_dimensions_are_rejected(store: impl VectorStore) {
    let index = index_name("dims");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    let bad = VectorRecord {
        id: "bad".into(),
        vector: vec![1.0, 0.0],
        metadata: Map::new(),
    };
    let err = store
        .upsert(&index, &[record("good", [1.0, 0.0, 0.0], json!({})), bad])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "upsert");
    assert!(
        ids(&store, &index, &query([1.0, 0.0, 0.0], 10, None))
            .await
            .is_empty(),
        "a rejected upsert wrote records"
    );
    let err = store
        .query(
            &index,
            &VectorQuery {
                vector: vec![1.0],
                top_k: 1,
                filter: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput, "query");
}

/// Matches come best first, limited to `top_k`, with their metadata.
pub async fn query_orders_by_similarity(store: impl VectorStore) {
    let index = index_name("order");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(
            &index,
            &[
                record("x", [1.0, 0.0, 0.0], json!({ "axis": "x" })),
                record("xy", [1.0, 1.0, 0.0], json!({})),
                record("z", [0.0, 0.0, 1.0], json!({})),
            ],
        )
        .await
        .unwrap();
    let matches = store
        .query(&index, &query([1.0, 0.1, 0.0], 2, None))
        .await
        .unwrap();
    let got: Vec<_> = matches.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(got, ["x", "xy"], "best first, top_k respected");
    assert!(matches[0].score >= matches[1].score, "scores descending");
    assert_eq!(matches[0].metadata.get("axis"), Some(&json!("x")));
}

/// Upserting an existing id replaces its vector and metadata.
pub async fn upsert_replaces_by_id(store: impl VectorStore) {
    let index = index_name("replace");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(&index, &[record("a", [1.0, 0.0, 0.0], json!({ "v": 1 }))])
        .await
        .unwrap();
    store
        .upsert(&index, &[record("a", [0.0, 1.0, 0.0], json!({ "v": 2 }))])
        .await
        .unwrap();
    let matches = store
        .query(&index, &query([0.0, 1.0, 0.0], 10, None))
        .await
        .unwrap();
    assert_eq!(matches.len(), 1, "upsert duplicated a record");
    assert_eq!(matches[0].metadata.get("v"), Some(&json!(2)));
    assert!(
        (matches[0].score - 1.0).abs() < 1e-3,
        "cosine of identical vectors is 1"
    );
}

/// Every portable [`Filter`] operator.
pub async fn filters_select_by_metadata(store: impl VectorStore) {
    let index = index_name("filter");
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
    let cases = [
        (eq("lang", json!("pt")), vec!["a"]),
        (
            Filter::In {
                field: "lang".into(),
                values: vec![json!("en"), json!("es")],
            },
            vec!["b", "c"],
        ),
        (
            Filter::And {
                filters: vec![eq("tier", json!(1)), eq("lang", json!("en"))],
            },
            vec!["b"],
        ),
        (
            Filter::Or {
                filters: vec![eq("lang", json!("pt")), eq("tier", json!(2))],
            },
            vec!["a", "c"],
        ),
        (
            Filter::Not {
                filter: Box::new(eq("lang", json!("pt"))),
            },
            vec!["b", "c"],
        ),
    ];
    for (filter, expected) in cases {
        let got = ids(
            &store,
            &index,
            &query([1.0, 0.0, 0.0], 10, Some(filter.clone())),
        )
        .await;
        assert_eq!(got, expected, "filter {filter:?}");
    }
}

/// `delete` removes records and ignores ids that do not exist.
pub async fn delete_ignores_missing_ids(store: impl VectorStore) {
    let index = index_name("delete");
    store
        .create_index(&index, 3, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(
            &index,
            &[
                record("a", [1.0, 0.0, 0.0], json!({})),
                record("b", [0.0, 1.0, 0.0], json!({})),
            ],
        )
        .await
        .unwrap();
    store
        .delete(&index, &["a".into(), "missing".into()])
        .await
        .unwrap();
    assert_eq!(
        ids(&store, &index, &query([1.0, 0.0, 0.0], 10, None)).await,
        ["b"]
    );
}

/// Higher score is more similar for every metric.
pub async fn every_metric_ranks_the_same_vector_first(store: impl VectorStore) {
    for metric in [
        DistanceMetric::Cosine,
        DistanceMetric::Euclidean,
        DistanceMetric::DotProduct,
    ] {
        let index = index_name("metric");
        store.create_index(&index, 3, metric).await.unwrap();
        store
            .upsert(
                &index,
                &[
                    record("near", [2.0, 2.0, 0.0], json!({})),
                    record("far", [-2.0, 0.0, 1.0], json!({})),
                ],
            )
            .await
            .unwrap();
        let got = ids(&store, &index, &query([2.0, 2.0, 0.0], 2, None)).await;
        assert_eq!(got, ["near", "far"], "{metric:?}");
    }
}
