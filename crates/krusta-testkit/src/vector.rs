//! Conformance suite for [`VectorStore`].
//!
//! Index names are unique per check (`kt-<check>-<time>-<n>`: lowercase, digits and dashes,
//! under 32 characters) so a suite can run against a shared remote service.
//!
//! A write may take time to show in `query` on some backends (see the `VectorStore`
//! contract). [`run_all_eventually`] re-reads after writes until the expected result shows
//! or its [`Eventually`] runs out of attempts; [`run_all`] reads once. Checks that something
//! did *not* change (a rejected upsert, the other tenant's records) read once, so on an
//! eventually consistent backend they cannot rule out a change that shows later.

use std::fmt;
use std::future::Future;

use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use krusta_core::ErrorCode;
use krusta_core::connector::{
    DistanceMetric, Filter, VectorMatch, VectorQuery, VectorRecord, VectorStore,
};
use krusta_core::id::TenantId;
use serde_json::{Map, Value, json};

/// How the checks read back a write: once, or again after a pause until the expected
/// result shows. A read that is still wrong after the last attempt fails the check.
///
/// ```
/// use std::time::Duration;
/// use krusta_testkit::vector::Eventually;
///
/// // Up to 60 reads, 5 seconds apart (the pause comes from the caller's runtime).
/// let reads = Eventually::retry(60, || tokio::time::sleep(Duration::from_secs(5)));
/// assert_eq!(reads.attempts(), 60);
/// assert_eq!(Eventually::immediate().attempts(), 1);
/// ```
pub struct Eventually {
    attempts: u32,
    pause: Box<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>,
}

impl Eventually {
    /// One read, for backends where a finished write is visible at once.
    pub fn immediate() -> Self {
        Self::retry(1, || async {})
    }

    /// Up to `attempts` reads (at least one), awaiting `pause` between two of them.
    pub fn retry<P, Fut>(attempts: u32, pause: P) -> Self
    where
        P: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        Self {
            attempts: attempts.max(1),
            pause: Box::new(move || pause().boxed()),
        }
    }

    /// How many reads a check makes at most.
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Calls `read` until `done` holds on its result or the attempts run out, and returns
    /// the last result.
    async fn read<T, Fut>(&self, mut read: impl FnMut() -> Fut, done: impl Fn(&T) -> bool) -> T
    where
        Fut: Future<Output = T>,
    {
        let mut attempt = 1;
        loop {
            let value = read().await;
            if done(&value) || attempt >= self.attempts {
                return value;
            }
            attempt += 1;
            (self.pause)().await;
        }
    }
}

impl fmt::Debug for Eventually {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Eventually")
            .field("attempts", &self.attempts)
            .finish_non_exhaustive()
    }
}

/// Runs every check against stores from `make` (fresh or shared), reading each write
/// back once.
pub async fn run_all<V: VectorStore, F: Fn() -> V>(make: F) {
    run_all_eventually(make, &Eventually::immediate()).await;
}

/// Runs every check against stores from `make`, re-reading writes as `reads` says, for
/// backends whose queries may lag their writes.
pub async fn run_all_eventually<V: VectorStore, F: Fn() -> V>(make: F, reads: &Eventually) {
    create_index_is_idempotent(make()).await;
    unknown_index_is_not_found(make()).await;
    wrong_dimensions_are_rejected(make()).await;
    query_orders_by_similarity(make(), reads).await;
    upsert_replaces_by_id(make(), reads).await;
    filters_select_by_metadata(make(), reads).await;
    delete_ignores_missing_ids(make(), reads).await;
    every_metric_ranks_the_same_vector_first(make(), reads).await;
    same_index_in_two_tenants_never_crosses(make(), reads).await;
    single_tenant_stores_fail_closed(make(), reads).await;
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
    ids_of(&query_in(store, &local(), index, q).await)
}

fn ids_of(matches: &[VectorMatch]) -> Vec<String> {
    matches.iter().map(|m| m.id.clone()).collect()
}

async fn query_in(
    store: &impl VectorStore,
    tenant: &TenantId,
    index: &str,
    q: &VectorQuery,
) -> Vec<VectorMatch> {
    store.query(tenant, index, q).await.expect("query")
}

/// Queries `index` in `tenant` until `done` holds on the matches or `reads` runs out.
async fn settled(
    reads: &Eventually,
    store: &impl VectorStore,
    tenant: &TenantId,
    index: &str,
    q: &VectorQuery,
    done: impl Fn(&Vec<VectorMatch>) -> bool,
) -> Vec<VectorMatch> {
    reads.read(|| query_in(store, tenant, index, q), done).await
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
pub async fn query_orders_by_similarity(store: impl VectorStore, reads: &Eventually) {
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
    let q = query([1.0, 0.1, 0.0], 2, None);
    let matches = settled(reads, &store, &local(), &index, &q, |m| {
        ids_of(m) == ["x", "xy"]
    })
    .await;
    let got: Vec<_> = matches.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(got, ["x", "xy"], "best first, top_k respected");
    assert!(matches[0].score >= matches[1].score, "scores descending");
    assert_eq!(matches[0].metadata.get("axis"), Some(&json!("x")));
}

/// Upserting an existing id replaces its vector and metadata.
pub async fn upsert_replaces_by_id(store: impl VectorStore, reads: &Eventually) {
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
    let q = query([0.0, 1.0, 0.0], 10, None);
    let matches = settled(reads, &store, &local(), &index, &q, |m| {
        m.len() == 1 && m[0].metadata.get("v") == Some(&json!(2))
    })
    .await;
    assert_eq!(matches.len(), 1, "upsert duplicated a record");
    assert_eq!(matches[0].metadata.get("v"), Some(&json!(2)));
    assert!(
        (matches[0].score - 1.0).abs() < 1e-3,
        "cosine of identical vectors is 1"
    );
}

/// Every portable [`Filter`] operator. `Or` and `Not` may fail with `unsupported` instead
/// (RFC 0003: a backend that cannot follow a rule says so rather than differ).
pub async fn filters_select_by_metadata(store: impl VectorStore, reads: &Eventually) {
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
        let q = query([1.0, 0.0, 0.0], 10, Some(filter.clone()));
        let matches = settled(reads, &store, &local(), &index, &q, |m| {
            ids_of(m) == expected
        })
        .await;
        assert_eq!(ids_of(&matches), expected, "filter {filter:?}");
    }
    for (filter, expected) in optional {
        check_optional_filter(&store, &index, reads, filter, &expected).await;
    }
}

/// `filter` returns `expected` (re-read as `reads` says) or fails with `unsupported`.
async fn check_optional_filter(
    store: &impl VectorStore,
    index: &str,
    reads: &Eventually,
    filter: Filter,
    expected: &[&str],
) {
    let tenant = local();
    let q = query([1.0, 0.0, 0.0], 10, Some(filter.clone()));
    let answer = reads
        .read(
            || store.query(&tenant, index, &q),
            |result| !matches!(result, Ok(m) if ids_of(m) != expected),
        )
        .await;
    match answer {
        Ok(matches) => assert_eq!(ids_of(&matches), expected, "filter {filter:?}"),
        Err(err) => assert_eq!(
            err.code(),
            ErrorCode::Unsupported,
            "filter {filter:?} failed with {err}"
        ),
    }
}

/// `delete` removes records and ignores ids that do not exist.
pub async fn delete_ignores_missing_ids(store: impl VectorStore, reads: &Eventually) {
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
    let q = query([1.0, 0.0, 0.0], 10, None);
    let before = settled(reads, &store, &local(), &index, &q, |m| m.len() == 2).await;
    assert_eq!(ids_of(&before), ["a", "b"], "both records written");
    store
        .delete(&local(), &index, &["a".into(), "missing".into()])
        .await
        .expect("delete");
    let matches = settled(reads, &store, &local(), &index, &q, |m| ids_of(m) == ["b"]).await;
    assert_eq!(ids_of(&matches), ["b"]);
}

/// Higher score is more similar for every metric, and the score is the metric's own
/// value: the cosine similarity, the negated Euclidean distance or the dot product.
pub async fn every_metric_ranks_the_same_vector_first(store: impl VectorStore, reads: &Eventually) {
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
        let q = query([2.0, 2.0, 0.0], 2, None);
        let matches = settled(reads, &store, &local(), &index, &q, |m| m.len() == 2).await;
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
pub async fn same_index_in_two_tenants_never_crosses(store: impl VectorStore, reads: &Eventually) {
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

    let q = query([1.0, 0.0, 0.0], 10, None);
    for (tenant, name) in [(acme(), "acme"), (local(), "default")] {
        let matches = settled(reads, &store, &tenant, &index, &q, |m| {
            m.iter()
                .any(|found| found.metadata["tenant"] == json!(name))
        })
        .await;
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
    let ours = settled(reads, &store, &local(), &index, &q, Vec::is_empty).await;
    assert!(ours.is_empty(), "delete in default kept the record");
    let theirs = query_in(&store, &acme(), &index, &q).await;
    assert_eq!(
        theirs.len(),
        1,
        "deleting in default removed the acme record"
    );
}

/// A store that keeps the `default` tenant only answers every write in `acme` with
/// `unsupported`, finds no index of `default` there (`not_found`), and leaves `default`
/// unchanged. Skipped (passes) for a store that keeps every tenant.
pub async fn single_tenant_stores_fail_closed(store: impl VectorStore, reads: &Eventually) {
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
    let q = query([1.0, 0.0, 0.0], 10, None);
    let written = settled(reads, &store, &local(), &index, &q, |m| m.len() == 1).await;
    assert_eq!(written.len(), 1, "upsert (default) never showed");

    let err = store
        .query(&acme(), &index, &query([1.0, 0.0, 0.0], 10, None))
        .await
        .expect_err("query in acme found the default index");
    assert_eq!(err.code(), ErrorCode::NotFound, "query in acme: {err}");
    let upserted = store.upsert(&acme(), &index, &[kept]).await;
    assert!(unsupported(&upserted), "upsert in acme: {upserted:?}");
    let deleted = store.delete(&acme(), &index, &["a".to_owned()]).await;
    assert!(unsupported(&deleted), "delete in acme: {deleted:?}");

    let matches = query_in(&store, &local(), &index, &q).await;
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
        /// The two queries after each write see no matches yet (an eventually consistent
        /// backend).
        LaggingReads,
    }

    struct Broken {
        inner: MemoryVectorStore,
        flaw: Flaw,
        /// Queries left that still miss the last write ([`Flaw::LaggingReads`]).
        stale: std::sync::atomic::AtomicU32,
    }

    impl Broken {
        fn wrote(&self) {
            if matches!(self.flaw, Flaw::LaggingReads) {
                self.stale.store(2, std::sync::atomic::Ordering::SeqCst);
            }
        }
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
            self.inner.upsert(tenant, index, records).await?;
            self.wrote();
            Ok(())
        }

        async fn query(
            &self,
            tenant: &TenantId,
            index: &str,
            query: &VectorQuery,
        ) -> Result<Vec<VectorMatch>> {
            let mut matches = self.inner.query(tenant, index, query).await?;
            // The checks query one at a time, so a load and a store are enough here.
            let left = self.stale.load(std::sync::atomic::Ordering::SeqCst);
            let stale = left > 0;
            if stale {
                self.stale
                    .store(left - 1, std::sync::atomic::Ordering::SeqCst);
            }
            if stale {
                matches.clear();
            }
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
            stale: std::sync::atomic::AtomicU32::new(0),
        }
    }

    #[tokio::test]
    async fn the_memory_store_passes_the_new_checks() {
        unknown_index_is_not_found(MemoryVectorStore::new()).await;
        every_metric_ranks_the_same_vector_first(
            MemoryVectorStore::new(),
            &Eventually::immediate(),
        )
        .await;
    }

    #[tokio::test]
    #[should_panic(expected = "delete on a missing index succeeded")]
    async fn delete_on_an_unknown_index_must_fail() {
        unknown_index_is_not_found(broken(Flaw::DeleteIgnoresUnknownIndex)).await;
    }

    #[tokio::test]
    #[should_panic(expected = "score of `far`")]
    async fn scores_must_be_the_metric_value() {
        every_metric_ranks_the_same_vector_first(
            broken(Flaw::SquaredScores),
            &Eventually::immediate(),
        )
        .await;
    }

    #[tokio::test]
    async fn lagging_reads_pass_when_read_again() {
        let reads = Eventually::retry(3, || async {});
        query_orders_by_similarity(broken(Flaw::LaggingReads), &reads).await;
        every_metric_ranks_the_same_vector_first(broken(Flaw::LaggingReads), &reads).await;
    }

    #[tokio::test]
    async fn the_whole_suite_passes_with_lagging_reads_when_read_again() {
        let reads = Eventually::retry(3, || async {});
        run_all_eventually(|| broken(Flaw::LaggingReads), &reads).await;
    }

    #[tokio::test]
    #[should_panic(expected = "best first, top_k respected")]
    async fn lagging_reads_fail_when_read_once() {
        query_orders_by_similarity(broken(Flaw::LaggingReads), &Eventually::immediate()).await;
    }
}
