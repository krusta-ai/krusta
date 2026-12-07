//! `VectorizeStore` against the real Vectorize API.
//!
//! Skipped unless `CLOUDFLARE_ACCOUNT_ID` and `CLOUDFLARE_API_TOKEN` are set (the token
//! needs Vectorize edit rights). Creates indexes named `kt-*` and does not delete them;
//! the `Live Cloudflare` workflow deletes every `kt-*` index of its account afterwards.
//! Request and response mapping is unit-tested offline in `src/vectorize.rs`, and the
//! `*fake*` tests below run the conformance suite offline against an in-memory Vectorize.

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use krusta_cloudflare::{CloudflareClient, MetadataIndexType, VectorizeStore};
use krusta_core::ErrorCode;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorRecord, VectorStore};
use krusta_core::id::TenantId;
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

/// One index of [`FakeVectorize`].
#[derive(Default)]
struct FakeIndex {
    dimensions: usize,
    metric: String,
    metadata_indexes: Vec<(String, String)>,
    /// Id to values and metadata.
    vectors: BTreeMap<String, (Vec<f32>, Map<String, Value>)>,
    mutations: u64,
}

/// An in-memory Vectorize v2 REST API, enough for `VectorizeStore`: indexes, metadata
/// indexes, NDJSON upserts, brute-force queries with `$eq` and `$in` filters, and
/// deletes. Mutations apply at once. Lets the conformance suite, isolation included, run
/// offline.
#[derive(Clone, Default)]
struct FakeVectorize {
    indexes: Arc<Mutex<BTreeMap<String, FakeIndex>>>,
}

impl FakeVectorize {
    fn names(&self) -> Vec<String> {
        self.indexes.lock().unwrap().keys().cloned().collect()
    }
}

fn ok(result: &Value) -> Response {
    Json(json!({ "success": true, "errors": [], "messages": [], "result": result })).into_response()
}

fn failure(status: StatusCode, message: &str) -> Response {
    let body = json!({
        "success": false,
        "errors": [{ "code": 1000, "message": message }],
        "messages": [],
        "result": null,
    });
    (status, Json(body)).into_response()
}

fn not_found(name: &str) -> Response {
    failure(
        StatusCode::NOT_FOUND,
        &format!("vectorize.index.not_found: index {name}"),
    )
}

/// Vectorize index names: a lowercase letter, then lowercase letters, digits, `_` or `-`,
/// ending in a letter or digit; at most 64 bytes.
fn valid_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let inner = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-');
    name.len() >= 2
        && name.len() <= 64
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(inner)
        && bytes[bytes.len() - 1].is_ascii_alphanumeric()
}

async fn create_index(State(fake): State<FakeVectorize>, Json(body): Json<Value>) -> Response {
    let name = body["name"].as_str().unwrap().to_owned();
    if !valid_name(&name) {
        return failure(StatusCode::BAD_REQUEST, "vectorize.index.invalid_name");
    }
    let mut indexes = fake.indexes.lock().unwrap();
    if indexes.contains_key(&name) {
        return failure(StatusCode::CONFLICT, "vectorize.index.duplicate_name");
    }
    let index = FakeIndex {
        dimensions: usize::try_from(body["config"]["dimensions"].as_u64().unwrap()).unwrap(),
        metric: body["config"]["metric"].as_str().unwrap().to_owned(),
        ..FakeIndex::default()
    };
    indexes.insert(name.clone(), index);
    ok(&json!({ "name": name }))
}

async fn get_index(
    State(fake): State<FakeVectorize>,
    Path((_, name)): Path<(String, String)>,
) -> Response {
    let indexes = fake.indexes.lock().unwrap();
    match indexes.get(&name) {
        Some(index) => ok(&json!({
            "name": name,
            "config": { "dimensions": index.dimensions, "metric": index.metric },
        })),
        None => not_found(&name),
    }
}

fn mutation(index: &mut FakeIndex) -> Response {
    index.mutations += 1;
    ok(&json!({ "mutationId": index.mutations.to_string() }))
}

fn matches_filter(metadata: &Map<String, Value>, filter: &Map<String, Value>) -> bool {
    filter.iter().all(|(field, condition)| {
        let value = metadata.get(field);
        if let Some(eq) = condition.get("$eq") {
            value == Some(eq)
        } else if let Some(within) = condition.get("$in").and_then(Value::as_array) {
            value.is_some_and(|v| within.contains(v))
        } else {
            unreachable!("unexpected filter {condition}")
        }
    })
}

/// The raw Vectorize score: cosine similarity, L2 distance or dot product (as the real API
/// sends them).
fn raw_score(metric: &str, a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    match metric {
        "cosine" => {
            let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
            dot / (norm(a) * norm(b))
        }
        "euclidean" => a
            .iter()
            .zip(b)
            .map(|(x, y)| (x - y).powi(2))
            .sum::<f32>()
            .sqrt(),
        "dot-product" => dot,
        other => unreachable!("unknown metric {other}"),
    }
}

async fn index_action(
    State(fake): State<FakeVectorize>,
    Path((_, name, action)): Path<(String, String, String)>,
    body: String,
) -> Response {
    let mut indexes = fake.indexes.lock().unwrap();
    let Some(index) = indexes.get_mut(&name) else {
        return not_found(&name);
    };
    let json = || serde_json::from_str::<Value>(&body).unwrap();
    match action.as_str() {
        "info" => ok(&json!({ "processedUpToMutation": index.mutations.to_string() })),
        "metadata_index/list" => {
            let listed: Vec<_> = index
                .metadata_indexes
                .iter()
                .map(|(property, kind)| json!({ "propertyName": property, "indexType": kind }))
                .collect();
            ok(&json!({ "metadataIndexes": listed }))
        }
        "metadata_index/create" => {
            let body = json();
            let property = body["propertyName"].as_str().unwrap().to_owned();
            let kind = body["indexType"].as_str().unwrap().to_owned();
            index.metadata_indexes.push((property, kind));
            mutation(index)
        }
        "upsert" => {
            for line in body.lines().filter(|line| !line.is_empty()) {
                let vector: Value = serde_json::from_str(line).unwrap();
                let values: Vec<f32> = serde_json::from_value(vector["values"].clone()).unwrap();
                assert_eq!(values.len(), index.dimensions);
                let metadata = vector["metadata"].as_object().cloned().unwrap_or_default();
                let id = vector["id"].as_str().unwrap().to_owned();
                index.vectors.insert(id, (values, metadata));
            }
            mutation(index)
        }
        "delete_by_ids" => {
            for id in json()["ids"].as_array().unwrap() {
                index.vectors.remove(id.as_str().unwrap());
            }
            mutation(index)
        }
        "query" => {
            let body = json();
            let query: Vec<f32> = serde_json::from_value(body["vector"].clone()).unwrap();
            let filter = body["filter"].as_object().cloned().unwrap_or_default();
            let top_k = usize::try_from(body["topK"].as_u64().unwrap()).unwrap();
            let mut found: Vec<_> = index
                .vectors
                .iter()
                .filter(|(_, (_, metadata))| matches_filter(metadata, &filter))
                .map(|(id, (values, metadata))| {
                    (raw_score(&index.metric, &query, values), id, metadata)
                })
                .collect();
            // Closest first: lowest distance, highest cosine or dot product.
            found.sort_by(|a, b| {
                if index.metric == "euclidean" {
                    a.0.total_cmp(&b.0)
                } else {
                    b.0.total_cmp(&a.0)
                }
            });
            let matches: Vec<_> = found
                .into_iter()
                .take(top_k)
                .map(|(score, id, metadata)| json!({ "id": id, "score": score, "metadata": metadata }))
                .collect();
            ok(&json!({ "count": matches.len(), "matches": matches }))
        }
        other => failure(StatusCode::NOT_FOUND, &format!("unknown action {other}")),
    }
}

/// Starts the fake on a free local port; returns it and a store that waits for mutations.
async fn start_fake_vectorize() -> (FakeVectorize, VectorizeStore) {
    let fake = FakeVectorize::default();
    let base = "/client/v4/accounts/{account}/vectorize/v2/indexes";
    let app = Router::new()
        .route(base, post(create_index))
        .route(&format!("{base}/{{name}}"), get(get_index))
        .route(&format!("{base}/{{name}}/{{*action}}"), any(index_action))
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let client = CloudflareClient::new("0123456789abcdef0123456789abcdef", "token")
        .unwrap()
        .with_api_base(format!("http://{addr}/client/v4"));
    let store = VectorizeStore::new(client)
        .with_mutation_wait(Duration::from_secs(5))
        .unwrap();
    (fake, store)
}

/// The whole conformance suite, isolation between tenants included, against the fake.
#[tokio::test]
async fn conforms_against_a_fake_vectorize() {
    let (_fake, store) = start_fake_vectorize().await;
    vector::run_all(|| store.clone()).await;
}

fn acme() -> TenantId {
    TenantId::try_from("acme").unwrap()
}

fn record(id: &str, tenant: &str) -> VectorRecord {
    let metadata = json!({ "tenant": tenant }).as_object().cloned().unwrap();
    VectorRecord {
        id: id.into(),
        vector: vector::padded(&[1.0]),
        metadata,
    }
}

/// `default` keeps the index name as given (indexes created before tenants existed stay
/// in `default`); another tenant gets its own Vectorize index, `<name>__t<hash>`.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    let (fake, store) = start_fake_vectorize().await;
    let local = TenantId::local();
    store
        .create_index(&local, "docs", vector::DIMENSIONS, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(&local, "docs", &[record("a", "default")])
        .await
        .unwrap();

    let query = VectorQuery {
        vector: vector::padded(&[1.0]),
        top_k: 10,
        filter: None,
    };
    let err = store.query(&acme(), "docs", &query).await.unwrap_err();
    assert_eq!(
        err.code(),
        ErrorCode::NotFound,
        "acme has no `docs` yet: {err}"
    );
    let err = store
        .upsert(&acme(), "docs", &[record("a", "acme")])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound, "{err}");

    store
        .create_index(
            &acme(),
            "docs",
            vector::DIMENSIONS,
            DistanceMetric::Euclidean,
        )
        .await
        .unwrap();
    store
        .upsert(&acme(), "docs", &[record("a", "acme")])
        .await
        .unwrap();
    // SHA-256 of `acme`, first 24 hex digits.
    assert_eq!(fake.names(), ["docs", "docs__t822b33ad87c148a0a20a5ba7"]);

    for (tenant, tag) in [(acme(), "acme"), (local.clone(), "default")] {
        let matches = store.query(&tenant, "docs", &query).await.unwrap();
        let tags: Vec<_> = matches
            .iter()
            .map(|m| m.metadata["tenant"].clone())
            .collect();
        assert_eq!(tags, [json!(tag)]);
    }
    store
        .create_metadata_index(&acme(), "docs", "lang", MetadataIndexType::String)
        .await
        .unwrap();
}

/// No tenant can name another tenant's Vectorize index directly.
#[tokio::test]
async fn tenant_index_names_are_reserved() {
    let (fake, store) = start_fake_vectorize().await;
    store
        .create_index(&acme(), "docs", vector::DIMENSIONS, DistanceMetric::Cosine)
        .await
        .unwrap();
    let theirs = "docs__t822b33ad87c148a0a20a5ba7";
    for tenant in [TenantId::local(), acme()] {
        let err = store
            .create_index(&tenant, theirs, vector::DIMENSIONS, DistanceMetric::Cosine)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
        let err = store.upsert(&tenant, theirs, &[]).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
        let err = store.delete(&tenant, theirs, &[]).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::InvalidInput, "{err}");
    }
    assert_eq!(fake.names(), [theirs]);
    // Longer than 37 bytes: the Vectorize name would pass 64 in `acme`, not in `default`.
    let long = format!("a{}", "b".repeat(37));
    let err = store
        .create_index(&acme(), &long, vector::DIMENSIONS, DistanceMetric::Cosine)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported, "{err}");
    store
        .create_index(
            &TenantId::local(),
            &long,
            vector::DIMENSIONS,
            DistanceMetric::Cosine,
        )
        .await
        .unwrap();
}
