//! `D1Store` against a fake D1 REST API that runs the posted SQL on in-memory `SQLite`, so
//! the store's real SQL (casts, conditional inserts, `json_each`, cascades) is executed.

// Test helpers outside `#[test]` functions panic on failure on purpose.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use krusta_cloudflare::{CloudflareClient, D1Store};
use krusta_core::ErrorCode;
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use rusqlite::types::ValueRef;
use serde_json::{Map, Value, json};

const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const TOKEN: &str = "test-token";

/// Databases by id. Each is its own in-memory `SQLite` connection with foreign keys on,
/// as D1 enforces them by default.
#[derive(Clone, Default)]
struct FakeD1 {
    databases: Arc<Mutex<HashMap<String, rusqlite::Connection>>>,
}

impl FakeD1 {
    fn create_database(&self, id: &str) {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA foreign_keys = ON").unwrap();
        self.databases.lock().unwrap().insert(id.to_owned(), conn);
    }
}

fn envelope_error(status: StatusCode, code: i64, message: &str) -> Response {
    let body = json!({
        "success": false,
        "errors": [{ "code": code, "message": message }],
        "messages": [],
        "result": null,
    });
    (status, Json(body)).into_response()
}

/// Binds D1 params: strings as TEXT (as the REST docs describe them), other JSON as is.
fn bind(stmt: &mut rusqlite::Statement<'_>, params: &[Value]) -> rusqlite::Result<()> {
    for (i, param) in params.iter().enumerate() {
        let index = i + 1;
        match param {
            Value::String(s) => stmt.raw_bind_parameter(index, s.as_str())?,
            Value::Number(n) if n.is_i64() => stmt.raw_bind_parameter(index, n.as_i64())?,
            Value::Number(n) => stmt.raw_bind_parameter(index, n.as_f64())?,
            Value::Bool(b) => stmt.raw_bind_parameter(index, *b)?,
            Value::Null => stmt.raw_bind_parameter(index, rusqlite::types::Null)?,
            other => stmt.raw_bind_parameter(index, other.to_string())?,
        }
    }
    Ok(())
}

fn to_json(value: ValueRef<'_>) -> Value {
    match value {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => json!(i),
        ValueRef::Real(f) => json!(f),
        ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
        ValueRef::Blob(b) => json!(b),
    }
}

/// Runs one statement and answers with D1's documented `QueryResult` shape.
fn execute(conn: &rusqlite::Connection, sql: &str, params: &[Value]) -> rusqlite::Result<Value> {
    let mut stmt = conn.prepare(sql)?;
    bind(&mut stmt, params)?;
    let names: Vec<String> = stmt.column_names().map(str::to_owned).collect();
    let mut results = Vec::new();
    let mut rows = stmt.raw_query();
    while let Some(row) = rows.next()? {
        let object: Map<String, Value> = names
            .iter()
            .enumerate()
            .map(|(i, name)| Ok((name.clone(), to_json(row.get_ref(i)?))))
            .collect::<rusqlite::Result<_>>()?;
        results.push(Value::Object(object));
    }
    drop(rows);
    let changes = if names.is_empty() { conn.changes() } else { 0 };
    Ok(json!({
        "results": results,
        "success": true,
        "meta": {
            "changed_db": changes > 0,
            "changes": changes,
            "duration": 0.1,
            "last_row_id": conn.last_insert_rowid(),
            "rows_read": 0,
            "rows_written": changes,
            "served_by_primary": true,
            "size_after": 0,
        },
    }))
}

fn sqlite_error_message(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqliteFailure(e, Some(msg))
            if e.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            format!("{msg}: SQLITE_CONSTRAINT")
        }
        other => format!("{other}: SQLITE_ERROR"),
    }
}

async fn query(
    State(fake): State<FakeD1>,
    Path((account, database)): Path<(String, String)>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let authorized = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == format!("Bearer {TOKEN}"));
    if !authorized || account != ACCOUNT {
        return envelope_error(StatusCode::UNAUTHORIZED, 10000, "Authentication error");
    }
    let statements: Vec<(String, Vec<Value>)> = match body.get("batch") {
        Some(Value::Array(batch)) => batch
            .iter()
            .map(|s| {
                (
                    s["sql"].as_str().unwrap_or_default().to_owned(),
                    params_of(s),
                )
            })
            .collect(),
        _ => vec![(
            body["sql"].as_str().unwrap_or_default().to_owned(),
            params_of(&body),
        )],
    };
    let databases = fake.databases.lock().unwrap();
    let Some(conn) = databases.get(&database) else {
        return envelope_error(StatusCode::NOT_FOUND, 7404, "Database not found");
    };
    let mut results = Vec::new();
    for (sql, params) in statements {
        match execute(conn, &sql, &params) {
            Ok(result) => results.push(result),
            Err(err) => {
                return envelope_error(StatusCode::BAD_REQUEST, 7500, &sqlite_error_message(&err));
            }
        }
    }
    Json(json!({ "success": true, "errors": [], "messages": [], "result": results }))
        .into_response()
}

fn params_of(statement: &Value) -> Vec<Value> {
    statement["params"].as_array().cloned().unwrap_or_default()
}

/// Starts the fake on a free local port.
async fn start_fake() -> (FakeD1, SocketAddr) {
    let fake = FakeD1::default();
    let app = Router::new()
        .route(
            "/client/v4/accounts/{account}/d1/database/{database}/query",
            post(query),
        )
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (fake, addr)
}

fn client(addr: SocketAddr, token: &str) -> CloudflareClient {
    CloudflareClient::new(ACCOUNT, token)
        .unwrap()
        .with_api_base(format!("http://{addr}/client/v4"))
}

/// A migrated store over a fresh database.
async fn fresh_store(fake: &FakeD1, addr: SocketAddr, id: &str) -> D1Store {
    fake.create_database(id);
    let store = D1Store::new(client(addr, TOKEN), id).unwrap();
    store.migrate().await.unwrap();
    store.migrate().await.unwrap(); // idempotent
    store
}

#[tokio::test]
async fn d1_store_conforms() {
    let (fake, addr) = start_fake().await;
    // The suite's factory is synchronous: prepare one migrated database per check, with
    // room for checks the suite adds later (it calls the factory once per check).
    let mut stores = Vec::new();
    for i in 0..32 {
        stores.push(fresh_store(&fake, addr, &format!("db-{i}")).await);
    }
    let stores = Mutex::new(stores);
    krusta_testkit::store::run_all(|| stores.lock().unwrap().pop().unwrap()).await;
}

#[tokio::test]
async fn racing_checkpoint_writers_get_one_conflict() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "race").await;
    let run_id = RunId::generate();
    let checkpoint = |seq| Checkpoint {
        run_id: run_id.clone(),
        seq,
        state: json!({ "seq": seq }),
        created_at: Timestamp::now(),
    };
    store
        .put_checkpoint(&TenantId::local(), &checkpoint(0))
        .await
        .unwrap();
    let (first, second) = (checkpoint(1), checkpoint(1));
    let local = TenantId::local();
    let (a, b) = tokio::join!(
        store.put_checkpoint(&local, &first),
        store.put_checkpoint(&local, &second)
    );
    let codes: Vec<_> = [a, b]
        .iter()
        .map(|r| r.as_ref().err().map(krusta_core::Error::code))
        .collect();
    assert!(codes.contains(&None), "one writer wins: {codes:?}");
    assert!(
        codes.contains(&Some(ErrorCode::Conflict)),
        "one loses: {codes:?}"
    );
    let err = store
        .put_checkpoint(&TenantId::local(), &checkpoint(5))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "gaps are conflicts");
}

/// The conformance checks of the optional `RunStore` methods pass silently on
/// `unsupported`; this proves they run against D1.
#[tokio::test]
async fn queued_runs_and_conditional_writes_are_supported() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "queued").await;
    assert_eq!(
        store
            .get_queued_run(&TenantId::local(), &RunId::generate())
            .await
            .unwrap(),
        None
    );
    store
        .delete_queued_run(&TenantId::local(), &RunId::generate())
        .await
        .unwrap();

    let pending = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&pending).await.unwrap();
    let mut running = pending.clone();
    running.transition(RunStatus::Running).unwrap();
    let mut cancelled = pending.clone();
    cancelled.transition(RunStatus::Cancelled).unwrap();
    // Two writers race from `pending`: exactly one wins.
    let local = TenantId::local();
    let (a, b) = tokio::join!(
        store.transition_run(&local, &pending.id, RunStatus::Pending, &running),
        store.transition_run(&local, &pending.id, RunStatus::Pending, &cancelled),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(a != b, "exactly one transition wins: {a} {b}");
    let winner = if a { running } else { cancelled };
    assert_eq!(
        store
            .get_run(&TenantId::local(), &pending.id)
            .await
            .unwrap(),
        Some(winner)
    );
}

#[tokio::test]
async fn corrupt_queued_runs_are_backend_errors() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "corrupt").await;
    let id = RunId::generate();
    fake.databases.lock().unwrap()["corrupt"]
        .execute(
            "INSERT INTO krusta_queued_runs (run_id, body) VALUES (?1, 'not json')",
            [id.to_string()],
        )
        .unwrap();
    let err = store
        .get_queued_run(&TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(std::error::Error::source(&err).is_some(), "{err:?}");
}

#[tokio::test]
async fn appends_keep_order_and_survive_many_messages() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "append").await;
    let thread = Thread::new(ResourceId::try_from("r").unwrap());
    store.create_thread(&thread).await.unwrap();
    // More messages than D1's 100 bound parameters per statement: one JSON param.
    let sent: Vec<Message> = (0..250).map(|i| Message::user(format!("m{i}"))).collect();
    store
        .append_messages(&TenantId::local(), &thread.id, &sent)
        .await
        .unwrap();
    store
        .append_messages(&TenantId::local(), &thread.id, &[])
        .await
        .unwrap();
    let page = store
        .list_messages(&TenantId::local(), &thread.id, &PageRequest::first(1000))
        .await
        .unwrap();
    assert_eq!(page.items, sent);
    let missing = krusta_core::id::ThreadId::try_from("missing").unwrap();
    let err = store
        .append_messages(&TenantId::local(), &missing, &[])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn thread_pages_with_equal_timestamps_walk_every_thread_once() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "pages").await;
    let resource = ResourceId::try_from("r").unwrap();
    let mut expected = Vec::new();
    for millis in [5, 5, 5, 3, 3, 1] {
        let mut thread = Thread::new(resource.clone());
        thread.created_at = Timestamp(millis);
        store.create_thread(&thread).await.unwrap();
        expected.push(thread);
    }
    expected.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| a.id.cmp(&b.id))
    });
    let mut seen = Vec::new();
    let mut page = PageRequest::first(2);
    loop {
        let result = store
            .list_threads(&TenantId::local(), &resource, &page)
            .await
            .unwrap();
        seen.extend(result.items);
        match result.next_cursor {
            Some(cursor) => page.cursor = Some(cursor),
            None => break,
        }
    }
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn http_errors_map_to_error_codes() {
    let (fake, addr) = start_fake().await;
    fake.create_database("db");
    let bad_token = D1Store::new(client(addr, "wrong"), "db").unwrap();
    let err = bad_token.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized);

    let missing_db = D1Store::new(client(addr, TOKEN), "nope").unwrap();
    let err = missing_db.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // Not migrated: SQL errors are backend errors, not invalid input.
    let unmigrated = D1Store::new(client(addr, TOKEN), "db").unwrap();
    let err = unmigrated
        .get_run(&TenantId::local(), &RunId::generate())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    // Nothing listens on port 9 of localhost: network errors are backend errors.
    let down = D1Store::new(
        CloudflareClient::new(ACCOUNT, TOKEN)
            .unwrap()
            .with_api_base("http://127.0.0.1:9/client/v4"),
        "db",
    )
    .unwrap();
    let err = down.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}

#[tokio::test]
async fn stalled_requests_fail_with_timeout() {
    // Accepts connections and reads requests, but answers only after 30 s.
    let app = Router::new().route(
        "/client/v4/accounts/{account}/d1/database/{database}/query",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            StatusCode::OK
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let stalled = D1Store::new(
        client(addr, TOKEN)
            .with_request_timeout(Duration::from_millis(200))
            .unwrap(),
        "db",
    )
    .unwrap();
    let err = tokio::time::timeout(Duration::from_secs(5), stalled.migrate())
        .await
        .expect("the client's own timeout fires first")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout);

    let zero = client(addr, TOKEN).with_request_timeout(Duration::ZERO);
    assert_eq!(zero.unwrap_err().code(), ErrorCode::InvalidInput);
}
