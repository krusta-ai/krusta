//! `D1Store` conformance against a real D1 database.
//!
//! Skipped unless `CLOUDFLARE_ACCOUNT_ID`, `CLOUDFLARE_API_TOKEN` (with D1 edit rights) and
//! `KRUSTA_TEST_D1_DATABASE_ID` are set. Every check generates its own ids, so the database
//! may be shared and reused between runs; the rows each run writes are left behind. The
//! rollback check creates tables with a name of its own and drops them again. The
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

/// Sends `statements` as one `batch` request to the D1 REST `/query` endpoint, the way
/// `D1Store` does, and returns the HTTP status and the JSON envelope.
async fn raw_batch(statements: &[&str]) -> (reqwest::StatusCode, serde_json::Value) {
    let var = |name| std::env::var(name).unwrap();
    let url = format!(
        "https://api.cloudflare.com/client/v4/accounts/{}/d1/database/{}/query",
        var("CLOUDFLARE_ACCOUNT_ID"),
        var("KRUSTA_TEST_D1_DATABASE_ID"),
    );
    let batch: Vec<_> = statements
        .iter()
        .map(|sql| serde_json::json!({ "sql": sql, "params": [] }))
        .collect();
    let http = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(60))
        .build()
        .unwrap();
    let response = http
        .post(url)
        .bearer_auth(var("CLOUDFLARE_API_TOKEN"))
        .json(&serde_json::json!({ "batch": batch }))
        .send()
        .await
        .unwrap();
    let status = response.status();
    (status, response.json().await.unwrap())
}

fn as_strs(sqls: &[String]) -> Vec<&str> {
    sqls.iter().map(String::as_str).collect()
}

/// The rows of the last statement of a batch that succeeded.
async fn rows(statements: &[&str]) -> Vec<serde_json::Value> {
    let (status, body) = raw_batch(statements).await;
    assert!(status.is_success(), "{status}: {body}");
    let results = body["result"].as_array().unwrap();
    results.last().unwrap()["results"]
        .as_array()
        .unwrap()
        .clone()
}

/// What a rollback probe table looks like: whether it was rebuilt with `tenant_id`, the
/// probe's schema objects, and its rows.
async fn probe_state(table: &str) -> serde_json::Value {
    // `sqlite_master` is the one schema source D1 documents.
    let keyed = rows(&[&format!(
        "SELECT instr(sql, 'tenant_id') > 0 AS keyed FROM sqlite_master \
         WHERE type = 'table' AND name = '{table}'"
    )])
    .await;
    let objects = rows(&[&format!(
        "SELECT name FROM sqlite_master WHERE name IN \
         ('{table}', '{table}_v2', '{table}_by_tenant') ORDER BY name"
    )])
    .await;
    let rows = rows(&[&format!("SELECT id, body FROM {table}")]).await;
    serde_json::json!({ "keyed": keyed, "objects": objects, "rows": rows })
}

/// The live counterpart of `a_failed_tenant_migration_changes_nothing` in `d1.rs`.
///
/// `D1Store::migrate` relies on D1 running a REST `batch` request as one SQL transaction,
/// which Cloudflare documents only for the Workers binding's `db.batch()`. The shared test
/// database is already migrated, so this runs the same kinds of statements as the tenant
/// migration (create a `_v2` table, copy the rows, drop the old table, rename, index, then
/// a `CHECK` violation like the migration's tenant guard) on tables of its own, and checks
/// that the failure leaves them as they were. The same batch without the failing statement
/// then applies, so the failure came from the last statement, not from preparing the batch.
#[tokio::test]
async fn a_failed_batch_changes_nothing_live() {
    use serde_json::json;

    if store().await.is_none() {
        return;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let table = format!("krusta_test_rollback_{}_{nanos}", std::process::id());
    let guard = format!("{table}_guard");
    let body = r#"{"owner": null}"#;
    rows(&as_strs(&[
        format!("CREATE TABLE {table} (id TEXT PRIMARY KEY, body TEXT NOT NULL)"),
        format!("INSERT INTO {table} (id, body) VALUES ('a', '{body}')"),
        format!("CREATE TABLE {guard} (id INTEGER PRIMARY KEY CHECK (id = 0))"),
    ]))
    .await;
    let before = probe_state(&table).await;
    let migration = [
        format!(
            "CREATE TABLE {table}_v2 (tenant_id TEXT NOT NULL, id TEXT NOT NULL, \
             body TEXT NOT NULL, PRIMARY KEY (tenant_id, id))"
        ),
        format!(
            "INSERT INTO {table}_v2 (tenant_id, id, body) \
             SELECT 'default', id, json_set(body, '$.tenant_id', 'default') FROM {table}"
        ),
        format!("DROP TABLE {table}"),
        format!("ALTER TABLE {table}_v2 RENAME TO {table}"),
        format!("CREATE INDEX {table}_by_tenant ON {table} (tenant_id, id)"),
    ];
    let fail = format!("INSERT INTO {guard} (id) SELECT 1");
    let mut failing = as_strs(&migration);
    failing.push(&fail);
    let (status, error) = raw_batch(&failing).await;
    let after_failure = probe_state(&table).await;
    rows(&as_strs(&migration)).await;
    let after_success = probe_state(&table).await;
    // Leaves nothing behind (unless a statement above already failed the test).
    rows(&as_strs(&[
        format!("DROP TABLE IF EXISTS {table}"),
        format!("DROP TABLE IF EXISTS {table}_v2"),
        format!("DROP TABLE IF EXISTS {guard}"),
    ]))
    .await;

    assert_eq!(
        before,
        json!({
            "keyed": [{ "keyed": 0 }],
            "objects": [{ "name": table }],
            "rows": [{ "id": "a", "body": body }],
        })
    );
    assert!(!status.is_success(), "the batch failed: {error}");
    assert!(
        error.to_string().contains("CHECK constraint failed"),
        "it failed on its last statement: {error}"
    );
    assert_eq!(after_failure, before, "the failed batch changed nothing");
    assert_eq!(
        after_success["keyed"],
        json!([{ "keyed": 1 }]),
        "without the failing statement the same batch applies: {after_success}"
    );
}
