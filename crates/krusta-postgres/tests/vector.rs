//! `PostgresVectorStore` against a real database with pgvector (skipped without
//! `KRUSTA_TEST_POSTGRES_URL`).

// Test setup helpers outside `#[test]` functions may unwrap too.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod common;

use common::TestDb;
use krusta_core::connector::{DistanceMetric, Filter, VectorQuery, VectorRecord, VectorStore};
use krusta_core::id::TenantId;
use krusta_postgres::PostgresVectorStore;
use krusta_postgres::tokio_postgres::Config;
use serde_json::{Map, json};

async fn store(db: &TestDb) -> PostgresVectorStore {
    let store = PostgresVectorStore::from_pool(db.pool.clone());
    store.migrate().await.unwrap();
    store
}

fn record(id: &str, vector: Vec<f32>) -> VectorRecord {
    VectorRecord {
        id: id.into(),
        vector,
        metadata: Map::new(),
    }
}

#[tokio::test]
async fn vector_store_conforms() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    krusta_testkit::vector::run_all(|| store.clone()).await;
    db.drop().await;
}

#[tokio::test]
async fn index_names_are_data_not_sql() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let index = "x\"; DROP TABLE krusta_vectors; -- 'é";
    store
        .create_index(&TenantId::local(), index, 2, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(&TenantId::local(), index, &[record("a", vec![1.0, 0.0])])
        .await
        .unwrap();
    let matches = store
        .query(
            &TenantId::local(),
            index,
            &VectorQuery {
                vector: vec![1.0, 0.0],
                top_k: 5,
                filter: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(matches.len(), 1);
    db.drop().await;
}

#[tokio::test]
async fn scores_follow_the_contract() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let cases = [
        (DistanceMetric::Cosine, 0.6_f32),
        (DistanceMetric::DotProduct, 3.0),
        (DistanceMetric::Euclidean, -2.0_f32.sqrt()),
    ];
    for (metric, expected) in cases {
        let index = format!("scores-{metric:?}");
        store
            .create_index(&TenantId::local(), &index, 2, metric)
            .await
            .unwrap();
        store
            .upsert(&TenantId::local(), &index, &[record("a", vec![3.0, 4.0])])
            .await
            .unwrap();
        // Against [3, 4]: [1, 0] has cosine 3/5 and dot product 3; [4, 3] is at
        // distance sqrt(2).
        let query = match metric {
            DistanceMetric::Euclidean => vec![4.0, 3.0],
            _ => vec![1.0, 0.0],
        };
        let matches = store
            .query(
                &TenantId::local(),
                &index,
                &VectorQuery {
                    vector: query,
                    top_k: 1,
                    filter: None,
                },
            )
            .await
            .unwrap();
        assert!(
            (matches[0].score - expected).abs() < 1e-4,
            "{metric:?}: got {}, expected {expected}",
            matches[0].score
        );
    }
    db.drop().await;
}

#[tokio::test]
async fn filters_treat_missing_fields_like_memory() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    store
        .create_index(&TenantId::local(), "missing", 2, DistanceMetric::Cosine)
        .await
        .unwrap();
    let mut tagged = record("tagged", vec![1.0, 0.0]);
    tagged.metadata.insert("lang".into(), json!("pt"));
    store
        .upsert(
            &TenantId::local(),
            "missing",
            &[tagged, record("untagged", vec![1.0, 0.1])],
        )
        .await
        .unwrap();
    let filter = Filter::Not {
        filter: Box::new(Filter::Eq {
            field: "lang".into(),
            value: json!("pt"),
        }),
    };
    let matches = store
        .query(
            &TenantId::local(),
            "missing",
            &VectorQuery {
                vector: vec![1.0, 0.0],
                top_k: 10,
                filter: Some(filter),
            },
        )
        .await
        .unwrap();
    let ids: Vec<_> = matches.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(ids, ["untagged"]);
    db.drop().await;
}

/// The conformance checks for tenants skip a store answering `unsupported`; this proves
/// `PostgresVectorStore` keeps an index per tenant, so the checks of
/// `vector_store_conforms` really run.
#[tokio::test]
async fn indexes_in_another_tenant_are_supported() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    let acme = TenantId::try_from("acme").unwrap();
    let query = VectorQuery {
        vector: vec![1.0, 0.0],
        top_k: 10,
        filter: None,
    };
    store
        .create_index(&acme, "docs", 2, DistanceMetric::Cosine)
        .await
        .unwrap();
    store
        .upsert(&acme, "docs", &[record("a", vec![1.0, 0.0])])
        .await
        .unwrap();
    let matches = store.query(&acme, "docs", &query).await.unwrap();
    assert_eq!(matches.len(), 1);
    let err = store
        .query(&TenantId::local(), "docs", &query)
        .await
        .unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::NotFound);
    db.drop().await;
}

/// Indexes and records written before tenants stay in `default` after the migration.
#[tokio::test]
async fn the_tenant_migration_keeps_existing_indexes_in_default() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let client = db.pool.get().await.unwrap();
    client
        .batch_execute(krusta_postgres::schema::VECTOR)
        .await
        .unwrap();
    client
        .batch_execute(
            "INSERT INTO krusta_vector_indexes (name, dimensions, metric) \
             VALUES ('docs', 2, 'cosine'); \
             INSERT INTO krusta_vectors (index_name, id, embedding) \
             VALUES ('docs', 'a', '[1,0]');",
        )
        .await
        .unwrap();
    drop(client);
    let store = store(&db).await;
    let query = VectorQuery {
        vector: vec![1.0, 0.0],
        top_k: 10,
        filter: None,
    };
    let matches = store
        .query(&TenantId::local(), "docs", &query)
        .await
        .unwrap();
    assert_eq!(matches.len(), 1);
    // The same name in another tenant is another index, without the records of `default`.
    let acme = TenantId::try_from("acme").unwrap();
    store
        .create_index(&acme, "docs", 2, DistanceMetric::Euclidean)
        .await
        .unwrap();
    assert_eq!(
        store.query(&acme, "docs", &query).await.unwrap(),
        Vec::new()
    );
    let err = store
        .create_index(&TenantId::local(), "docs", 2, DistanceMetric::Euclidean)
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        krusta_core::ErrorCode::Conflict,
        "default keeps its settings"
    );
    db.drop().await;
}

#[tokio::test]
async fn a_query_cancelled_by_the_statement_timeout_fails_with_timeout() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let store = store(&db).await;
    store
        .create_index(&TenantId::local(), "docs", 2, DistanceMetric::Cosine)
        .await
        .unwrap();

    // A second store whose statements time out after 200 ms.
    let mut config: Config = std::env::var(common::ENV).unwrap().parse().unwrap();
    config.options(format!(
        "-c search_path={},public -c statement_timeout=200",
        db.schema
    ));
    let bounded = PostgresVectorStore::from_pool(common::pool(config, 1));

    // Holding an exclusive lock on the records makes the query wait until it is cancelled.
    let mut client = db.pool.get().await.unwrap();
    let tx = client.transaction().await.unwrap();
    tx.batch_execute("LOCK TABLE krusta_vectors IN ACCESS EXCLUSIVE MODE")
        .await
        .unwrap();
    let err = bounded
        .query(
            &TenantId::local(),
            "docs",
            &VectorQuery {
                vector: vec![1.0, 0.0],
                top_k: 5,
                filter: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), krusta_core::ErrorCode::Timeout, "{err}");
    tx.rollback().await.unwrap();
    drop(client);
    db.drop().await;
}
