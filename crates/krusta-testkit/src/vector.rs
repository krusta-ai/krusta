//! Conformance suite for [`VectorStore`].
//!
//! Index names are unique per check (`kt-<check>-<time>-<n>`: lowercase, digits and dashes,
//! under 32 characters) so a suite can run against a shared remote service.

use krusta_core::ErrorCode;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorRecord, VectorStore};
use krusta_core::id::TenantId;
use serde_json::{Map, Value, json};

/// Runs every check against stores from `make` (fresh or shared).
pub async fn run_all<V: VectorStore, F: Fn() -> V>(make: F) {
    create_index_is_idempotent(make()).await;
    unknown_index_is_not_found(make()).await;
    wrong_dimensions_are_rejected(make()).await;
    query_orders_by_similarity(make()).await;
    upsert_replaces_by_id(make()).await;
    filters_select_by_metadata(make()).await;
    delete_ignores_missing_ids(make()).await;
    every_metric_ranks_the_same_vector_first(make()).await;
    same_index_in_two_tenants_never_crosses(make()).await;
    single_tenant_stores_fail_closed(make()).await;
}

/// Dimensions of every index the suite creates: the smallest count every backend accepts
/// (Cloudflare Vectorize takes 32 to 1536).
pub const DIMENSIONS: usize = 32;

/// `head` padded with zeros to [`DIMENSIONS`] components (a longer `head` is returned
/// unchanged). Trailing zeros change no cosine, Euclidean or dot-product score, so checks
/// can reason in three dimensions.
///
/// ```
/// let v = krusta_testkit::vector::padded(&[1.0, 2.0]);
/// assert_eq!(v.len(), krusta_testkit::vector::DIMENSIONS);
/// assert_eq!(&v[..3], &[1.0, 2.0, 0.0]);
/// ```
pub fn padded(head: &[f32]) -> Vec<f32> {
    let mut vector = head.to_vec();
    vector.resize(DIMENSIONS.max(head.len()), 0.0);
    vector
}

/// A unique index name, so checks never collide on a shared backend.
pub fn index_name(check: &str) -> String {
    crate::unique_name(check)
}

fn record(id: &str, vector: [f32; 3], metadata: Value) -> VectorRecord {
    let metadata: Map<String, Value> = match metadata {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    VectorRecord {
        id: id.to_owned(),
        vector: padded(&vector),
        metadata,
    }
}

fn query(vector: [f32; 3], top_k: u32, filter: Option<Filter>) -> VectorQuery {
    VectorQuery {
        vector: padded(&vector),
        top_k,
        filter,
    }
}

async fn ids(store: &impl VectorStore, index: &str, q: &VectorQuery) -> Vec<String> {
    store
        .query(&local(), index, q)
        .await
        .expect("query")
        .into_iter()
        .map(|m| m.id)
        .collect()
}

/// Same settings twice succeed; other settings are a `conflict`.
pub async fn create_index_is_idempotent(store: impl VectorStore) {
    let index = index_name("idem");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    let err = store
        .create_index(&local(), &index, DIMENSIONS + 1, DistanceMetric::Cosine)
        .await
        .expect_err("create_index with other dimensions succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "other dimensions");
    let err = store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Euclidean)
        .await
        .expect_err("create_index with another metric succeeded");
    assert_eq!(err.code(), ErrorCode::Conflict, "other metric");
}

/// Operations on an index that was never created fail with `not_found`.
pub async fn unknown_index_is_not_found(store: impl VectorStore) {
    let index = index_name("missing");
    let err = store
        .upsert(&local(), &index, &[record("a", [1.0, 0.0, 0.0], json!({}))])
        .await
        .expect_err("upsert to a missing index succeeded");
    assert_eq!(err.code(), ErrorCode::NotFound, "upsert");
    let err = store
        .query(&local(), &index, &query([1.0, 0.0, 0.0], 1, None))
        .await
        .expect_err("query on a missing index succeeded");
    assert_eq!(err.code(), ErrorCode::NotFound, "query");
    let err = store
        .delete(&local(), &index, &["a".into()])
        .await
        .expect_err("delete on a missing index succeeded");
    assert_eq!(err.code(), ErrorCode::NotFound, "delete");
}

/// Vectors with the wrong length are `invalid_input`, and nothing is written.
pub async fn wrong_dimensions_are_rejected(store: impl VectorStore) {
    let index = index_name("dims");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    let bad = VectorRecord {
        id: "bad".into(),
        vector: vec![1.0, 0.0],
        metadata: Map::new(),
    };
    let err = store
        .upsert(
            &local(),
            &index,
            &[record("good", [1.0, 0.0, 0.0], json!({})), bad],
        )
        .await
        .expect_err("upsert with wrong dimensions succeeded");
    assert_eq!(err.code(), ErrorCode::InvalidInput, "upsert");
    assert!(
        ids(&store, &index, &query([1.0, 0.0, 0.0], 10, None))
            .await
            .is_empty(),
        "a rejected upsert wrote records"
    );
    let err = store
        .query(
            &local(),
            &index,
            &VectorQuery {
                vector: vec![1.0],
                top_k: 1,
                filter: None,
            },
        )
        .await
        .expect_err("query with wrong dimensions succeeded");
    assert_eq!(err.code(), ErrorCode::InvalidInput, "query");
}

/// Matches come best first, limited to `top_k`, with their metadata.
pub async fn query_orders_by_similarity(store: impl VectorStore) {
    let index = index_name("order");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    store
        .upsert(
            &local(),
            &index,
            &[
                record("x", [1.0, 0.0, 0.0], json!({ "axis": "x" })),
                record("xy", [1.0, 1.0, 0.0], json!({})),
                record("z", [0.0, 0.0, 1.0], json!({})),
            ],
        )
        .await
        .expect("upsert");
    let matches = store
        .query(&local(), &index, &query([1.0, 0.1, 0.0], 2, None))
        .await
        .expect("query");
    let got: Vec<_> = matches.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(got, ["x", "xy"], "best first, top_k respected");
    assert!(matches[0].score >= matches[1].score, "scores descending");
    assert_eq!(matches[0].metadata.get("axis"), Some(&json!("x")));
}

/// Upserting an existing id replaces its vector and metadata.
pub async fn upsert_replaces_by_id(store: impl VectorStore) {
    let index = index_name("replace");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    store
        .upsert(
            &local(),
            &index,
            &[record("a", [1.0, 0.0, 0.0], json!({ "v": 1 }))],
        )
        .await
        .expect("upsert");
    store
        .upsert(
            &local(),
            &index,
            &[record("a", [0.0, 1.0, 0.0], json!({ "v": 2 }))],
        )
        .await
        .expect("upsert");
    let matches = store
        .query(&local(), &index, &query([0.0, 1.0, 0.0], 10, None))
        .await
        .expect("query");
    assert_eq!(matches.len(), 1, "upsert duplicated a record");
    assert_eq!(matches[0].metadata.get("v"), Some(&json!(2)));
    assert!(
        (matches[0].score - 1.0).abs() < 1e-3,
        "cosine of identical vectors is 1"
    );
}

/// Every portable [`Filter`] operator. `Or` and `Not` may fail with `unsupported` instead
/// (RFC 0003: a backend that cannot follow a rule says so rather than differ).
pub async fn filters_select_by_metadata(store: impl VectorStore) {
    let index = index_name("filter");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    store
        .upsert(
            &local(),
            &index,
            &[
                record("a", [1.0, 0.0, 0.0], json!({ "lang": "pt", "tier": 1 })),
                record("b", [1.0, 0.1, 0.0], json!({ "lang": "en", "tier": 1 })),
                record("c", [1.0, 0.2, 0.0], json!({ "lang": "es", "tier": 2 })),
            ],
        )
        .await
        .expect("upsert");
    let eq = |field: &str, value: Value| Filter::Eq {
        field: field.into(),
        value,
    };
    // Every backend must support these.
    let required = [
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
    ];
    // A backend that cannot express these fails with `unsupported` instead.
    let optional = [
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
    for (filter, expected) in required {
        let got = ids(
            &store,
            &index,
            &query([1.0, 0.0, 0.0], 10, Some(filter.clone())),
        )
        .await;
        assert_eq!(got, expected, "filter {filter:?}");
    }
    for (filter, expected) in optional {
        let q = query([1.0, 0.0, 0.0], 10, Some(filter.clone()));
        match store.query(&local(), &index, &q).await {
            Ok(matches) => {
                let got: Vec<_> = matches.into_iter().map(|m| m.id).collect();
                assert_eq!(got, expected, "filter {filter:?}");
            }
            Err(err) => assert_eq!(
                err.code(),
                ErrorCode::Unsupported,
                "filter {filter:?} failed with {err}"
            ),
        }
    }
}

/// `delete` removes records and ignores ids that do not exist.
pub async fn delete_ignores_missing_ids(store: impl VectorStore) {
    let index = index_name("delete");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index");
    store
        .upsert(
            &local(),
            &index,
            &[
                record("a", [1.0, 0.0, 0.0], json!({})),
                record("b", [0.0, 1.0, 0.0], json!({})),
            ],
        )
        .await
        .expect("upsert");
    store
        .delete(&local(), &index, &["a".into(), "missing".into()])
        .await
        .expect("delete");
    assert_eq!(
        ids(&store, &index, &query([1.0, 0.0, 0.0], 10, None)).await,
        ["b"]
    );
}

/// Higher score is more similar for every metric, and the score is the metric's own
/// value: the cosine similarity, the negated Euclidean distance or the dot product.
pub async fn every_metric_ranks_the_same_vector_first(store: impl VectorStore) {
    // Scores of `near` ([2, 2, 0]) and `far` ([-2, 0, 1]) for the query [2, 2, 0].
    for (metric, expected) in [
        (DistanceMetric::Cosine, [1.0, -4.0 / 40.0_f32.sqrt()]),
        (DistanceMetric::Euclidean, [-0.0, -(21.0_f32.sqrt())]),
        (DistanceMetric::DotProduct, [8.0, -4.0]),
    ] {
        let index = index_name("metric");
        store
            .create_index(&local(), &index, DIMENSIONS, metric)
            .await
            .expect("create_index");
        store
            .upsert(
                &local(),
                &index,
                &[
                    record("near", [2.0, 2.0, 0.0], json!({})),
                    record("far", [-2.0, 0.0, 1.0], json!({})),
                ],
            )
            .await
            .expect("upsert");
        let matches = store
            .query(&local(), &index, &query([2.0, 2.0, 0.0], 2, None))
            .await
            .expect("query");
        let got: Vec<&str> = matches.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(got, ["near", "far"], "{metric:?}");
        for (found, want) in matches.iter().zip(expected) {
            assert!(
                (found.score - want).abs() < 1e-4,
                "{metric:?} score of `{}`: {} instead of {want}",
                found.id,
                found.score
            );
        }
    }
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

/// One index name in `default` and in `acme` names two indexes (RFC 0011), even with
/// other settings: each tenant queries only its own records, and deleting in one keeps
/// the other's. Skipped (passes) when the store answers `unsupported` for `acme`.
pub async fn same_index_in_two_tenants_never_crosses(store: impl VectorStore) {
    let index = index_name("tenants");
    let created = store
        .create_index(&acme(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await;
    if unsupported(&created) {
        return;
    }
    created.expect("create_index (acme)");
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::DotProduct)
        .await
        .expect("create_index (default, same name, other metric)");
    let tagged = |tenant: &str| record("a", [1.0, 0.0, 0.0], json!({ "tenant": tenant }));
    store
        .upsert(&acme(), &index, &[tagged("acme")])
        .await
        .expect("upsert (acme)");
    store
        .upsert(&local(), &index, &[tagged("default")])
        .await
        .expect("upsert (default, same id)");

    for (tenant, name) in [(acme(), "acme"), (local(), "default")] {
        let matches = store
            .query(&tenant, &index, &query([1.0, 0.0, 0.0], 10, None))
            .await
            .expect("query");
        let tags: Vec<_> = matches
            .iter()
            .map(|m| m.metadata["tenant"].clone())
            .collect();
        assert_eq!(tags, [json!(name)], "query crossed tenants in `{tenant}`");
    }

    store
        .delete(&local(), &index, &["a".to_owned()])
        .await
        .expect("delete (default)");
    let theirs = store
        .query(&acme(), &index, &query([1.0, 0.0, 0.0], 10, None))
        .await
        .expect("query (acme)");
    assert_eq!(
        theirs.len(),
        1,
        "deleting in default removed the acme record"
    );
}

/// A store that keeps the `default` tenant only answers every write in `acme` with
/// `unsupported`, finds no index of `default` there (`not_found`), and leaves `default`
/// unchanged. Skipped (passes) for a store that keeps every tenant.
pub async fn single_tenant_stores_fail_closed(store: impl VectorStore) {
    let index = index_name("one-tenant");
    let created = store
        .create_index(&acme(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await;
    if !unsupported(&created) {
        return;
    }
    store
        .create_index(&local(), &index, DIMENSIONS, DistanceMetric::Cosine)
        .await
        .expect("create_index (default)");
    let kept = record("a", [1.0, 0.0, 0.0], json!({}));
    store
        .upsert(&local(), &index, std::slice::from_ref(&kept))
        .await
        .expect("upsert (default)");

    let err = store
        .query(&acme(), &index, &query([1.0, 0.0, 0.0], 10, None))
        .await
        .expect_err("query in acme found the default index");
    assert_eq!(err.code(), ErrorCode::NotFound, "query in acme: {err}");
    let upserted = store.upsert(&acme(), &index, &[kept]).await;
    assert!(unsupported(&upserted), "upsert in acme: {upserted:?}");
    let deleted = store.delete(&acme(), &index, &["a".to_owned()]).await;
    assert!(unsupported(&deleted), "delete in acme: {deleted:?}");

    let matches = store
        .query(&local(), &index, &query([1.0, 0.0, 0.0], 10, None))
        .await
        .expect("query (default)");
    assert_eq!(
        matches.len(),
        1,
        "a write in acme changed the default index"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::Result;
    use krusta_core::async_trait;
    use krusta_core::connector::VectorMatch;
    use krusta_core::memory::MemoryVectorStore;

    /// How [`Broken`] differs from [`MemoryVectorStore`].
    #[derive(Clone, Copy)]
    enum Flaw {
        /// `delete` on an unknown index succeeds.
        DeleteIgnoresUnknownIndex,
        /// Scores are squared (keeping the sign), which keeps their order.
        SquaredScores,
    }

    struct Broken {
        inner: MemoryVectorStore,
        flaw: Flaw,
    }

    #[async_trait]
    impl VectorStore for Broken {
        async fn create_index(
            &self,
            tenant: &TenantId,
            index: &str,
            dimensions: usize,
            metric: DistanceMetric,
        ) -> Result<()> {
            self.inner
                .create_index(tenant, index, dimensions, metric)
                .await
        }

        async fn upsert(
            &self,
            tenant: &TenantId,
            index: &str,
            records: &[VectorRecord],
        ) -> Result<()> {
            self.inner.upsert(tenant, index, records).await
        }

        async fn query(
            &self,
            tenant: &TenantId,
            index: &str,
            query: &VectorQuery,
        ) -> Result<Vec<VectorMatch>> {
            let mut matches = self.inner.query(tenant, index, query).await?;
            if matches!(self.flaw, Flaw::SquaredScores) {
                for found in &mut matches {
                    found.score *= found.score.abs();
                }
            }
            Ok(matches)
        }

        async fn delete(&self, tenant: &TenantId, index: &str, ids: &[String]) -> Result<()> {
            match self.inner.delete(tenant, index, ids).await {
                Err(err)
                    if err.code() == ErrorCode::NotFound
                        && matches!(self.flaw, Flaw::DeleteIgnoresUnknownIndex) =>
                {
                    Ok(())
                }
                other => other,
            }
        }
    }

    fn broken(flaw: Flaw) -> Broken {
        Broken {
            inner: MemoryVectorStore::new(),
            flaw,
        }
    }

    #[tokio::test]
    async fn the_memory_store_passes_the_new_checks() {
        unknown_index_is_not_found(MemoryVectorStore::new()).await;
        every_metric_ranks_the_same_vector_first(MemoryVectorStore::new()).await;
    }

    #[tokio::test]
    #[should_panic(expected = "delete on a missing index succeeded")]
    async fn delete_on_an_unknown_index_must_fail() {
        unknown_index_is_not_found(broken(Flaw::DeleteIgnoresUnknownIndex)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "score of `far`")]
    async fn scores_must_be_the_metric_value() {
        every_metric_ranks_the_same_vector_first(broken(Flaw::SquaredScores)).await;
    }
}
