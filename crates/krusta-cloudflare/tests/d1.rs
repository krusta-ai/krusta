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
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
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
    /// Requests answered so far, over every database.
    requests: Arc<Mutex<usize>>,
    /// Changes to make to a database just before the request with the given number
    /// (from 1) runs, as another process could between two requests of the store.
    before_request: Arc<Mutex<Vec<(usize, BeforeRequest)>>>,
}

type BeforeRequest = Box<dyn FnOnce(&rusqlite::Connection) + Send>;

impl FakeD1 {
    /// Runs `change` on the database just before request number `request` (from 1).
    fn before_request(
        &self,
        request: usize,
        change: impl FnOnce(&rusqlite::Connection) + Send + 'static,
    ) {
        self.before_request
            .lock()
            .unwrap()
            .push((request, Box::new(change)));
    }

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
    let request = {
        let mut requests = fake.requests.lock().unwrap();
        *requests += 1;
        *requests
    };
    let changes: Vec<_> = {
        let mut hooks = fake.before_request.lock().unwrap();
        let (now, later) = std::mem::take(&mut *hooks)
            .into_iter()
            .partition(|(at, _)| *at == request);
        *hooks = later;
        now
    };
    for (_, change) in changes {
        change(conn);
    }
    // A batch runs as one SQL transaction here: if a statement fails, none is kept. This
    // is an assumption about the REST `/query` endpoint, whose docs do not promise it
    // (Cloudflare documents it for the Workers binding's `db.batch()`). The tenant
    // migration depends on it, and only the live test `a_failed_batch_changes_nothing_live`
    // in `d1_live.rs` checks it against real D1; these offline tests cannot.
    let batch = body.get("batch").is_some();
    if batch {
        conn.execute_batch("BEGIN").unwrap();
    }
    let mut results = Vec::new();
    for (sql, params) in statements {
        match execute(conn, &sql, &params) {
            Ok(result) => results.push(result),
            Err(err) => {
                if batch {
                    conn.execute_batch("ROLLBACK").unwrap();
                }
                return envelope_error(StatusCode::BAD_REQUEST, 7500, &sqlite_error_message(&err));
            }
        }
    }
    if batch {
        conn.execute_batch("COMMIT").unwrap();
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
            "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
             VALUES ('default', ?1, 'not json')",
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
            .list_threads(
                &TenantId::local(),
                &krusta_core::connector::ThreadFilter::resource(resource.clone()),
                &page,
            )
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

/// The conformance checks for tenants and resources skip a store answering
/// `unsupported`; this proves `D1Store` writes in any tenant and keeps resources, so the
/// checks really run.
#[tokio::test]
async fn tenants_and_resources_are_supported() {
    use krusta_core::connector::Resource;
    use krusta_core::principal::Principal;

    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "tenants").await;
    let acme = TenantId::try_from("acme").unwrap();

    let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
    thread.tenant_id = acme.clone();
    store.create_thread(&thread).await.unwrap();
    assert_eq!(
        store.get_thread(&acme, &thread.id).await.unwrap(),
        Some(thread.clone())
    );
    assert_eq!(
        store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        None
    );

    let mut run = Run::for_agent(AgentId::try_from("agent").unwrap());
    run.tenant_id = acme.clone();
    store.put_run(&run).await.unwrap();
    assert_eq!(
        store.get_run(&acme, &run.id).await.unwrap(),
        Some(run.clone())
    );

    let mut queued = queued_run("ana");
    queued.context.caller.scope.tenant_id = acme.clone();
    store.put_queued_run(&acme, &run.id, &queued).await.unwrap();
    assert_eq!(
        store.get_queued_run(&acme, &run.id).await.unwrap(),
        Some(queued)
    );

    let ana = Principal::User {
        user_id: "ana".try_into().unwrap(),
    };
    let resource = Resource::new(
        acme.clone(),
        ResourceId::try_from("notes").unwrap(),
        Some(&ana),
    );
    store.put_resource(&resource).await.unwrap();
    assert_eq!(
        store
            .get_resource(&acme, ana.key().as_ref(), &resource.id)
            .await
            .unwrap(),
        Some(resource)
    );
}

fn queued_run(user: &str) -> krusta_core::connector::QueuedRun {
    use krusta_core::api::{CreateRunRequest, InputMessage};
    use krusta_core::runner::RequestContext;

    krusta_core::connector::QueuedRun::new(
        CreateRunRequest {
            messages: vec![InputMessage::user("Oi")],
            thread_id: None,
            resource_id: None,
        },
        RequestContext::for_user(user.try_into().unwrap()),
    )
}

/// The message stored in the database of an earlier release.
fn oi() -> Message {
    static OI: std::sync::OnceLock<Message> = std::sync::OnceLock::new();
    OI.get_or_init(|| Message::user("Oi")).clone()
}

/// The tables of earlier releases (schema version 1, no `krusta_schema`).
const SCHEMA_V1: &str = "
    CREATE TABLE krusta_threads (
        id TEXT PRIMARY KEY, resource_id TEXT NOT NULL, created_at INTEGER NOT NULL,
        body TEXT NOT NULL);
    CREATE INDEX krusta_threads_by_resource
        ON krusta_threads (resource_id, created_at DESC, id);
    CREATE TABLE krusta_messages (
        thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
        pos INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY (thread_id, pos));
    CREATE TABLE krusta_runs (id TEXT PRIMARY KEY, body TEXT NOT NULL);
    CREATE TABLE krusta_checkpoints (
        run_id TEXT NOT NULL, seq INTEGER NOT NULL, body TEXT NOT NULL,
        PRIMARY KEY (run_id, seq));
    CREATE TABLE krusta_queued_runs (run_id TEXT PRIMARY KEY, body TEXT NOT NULL);
";

/// A database with the tables of schema version 1 and records of earlier releases:
/// owners `{user_id?, tenant_id?}` without `type`, bodies without `tenant_id`, and queued
/// runs whose context has `user_id` and `tenant_id` instead of `caller`.
fn database_before_tenants(fake: &FakeD1, id: &str) {
    fake.create_database(id);
    let databases = fake.databases.lock().unwrap();
    let conn = &databases[id];
    conn.execute_batch(SCHEMA_V1).unwrap();
    threads_before_tenants(conn);
    runs_before_tenants(conn);
    queued_runs_before_tenants(conn);
}

fn threads_before_tenants(conn: &rusqlite::Connection) {
    let thread = |id: &str, owner: Option<Value>| {
        let mut body =
            serde_json::to_value(Thread::new(ResourceId::try_from("r").unwrap())).unwrap();
        body["id"] = json!(id);
        body.as_object_mut().unwrap().remove("tenant_id");
        if let Some(owner) = owner {
            body["owner"] = owner;
        }
        conn.execute(
            "INSERT INTO krusta_threads (id, resource_id, created_at, body) \
             VALUES (?1, 'r', 1, ?2)",
            [id, &body.to_string()],
        )
        .unwrap();
    };
    thread(
        "t_acme",
        Some(json!({ "user_id": "ana", "tenant_id": "acme" })),
    );
    thread("t_user", Some(json!({ "user_id": "bia" })));
    thread("t_tenant", Some(json!({ "tenant_id": "globex" })));
    thread("t_new", Some(json!({ "type": "user", "user_id": "caio" })));
    thread("t_none", None);
    conn.execute_batch(
        "INSERT INTO krusta_threads (id, resource_id, created_at, body) \
             VALUES ('t_corrupt', 'r', 1, 'not json');
         PRAGMA foreign_keys = OFF;
         INSERT INTO krusta_messages (thread_id, pos, body) VALUES ('t_gone', 0, '{}');
         PRAGMA foreign_keys = ON;",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO krusta_messages (thread_id, pos, body) VALUES ('t_acme', 0, ?1)",
        [serde_json::to_string(&oi()).unwrap()],
    )
    .unwrap();
}

fn runs_before_tenants(conn: &rusqlite::Connection) {
    let run = |id: &str, owner: Value| {
        let mut body =
            serde_json::to_value(Run::for_agent(AgentId::try_from("agent").unwrap())).unwrap();
        body["id"] = json!(id);
        body["owner"] = owner;
        body.as_object_mut().unwrap().remove("tenant_id");
        conn.execute(
            "INSERT INTO krusta_runs (id, body) VALUES (?1, ?2)",
            [id, &body.to_string()],
        )
        .unwrap();
    };
    run("run_acme", json!({ "user_id": "ana", "tenant_id": "acme" }));
    run("run_user", json!({ "user_id": "bia" }));
    run("run_tenant", json!({ "tenant_id": "globex" }));
    for run_id in ["run_acme", "run_gone"] {
        let checkpoint = Checkpoint {
            run_id: RunId::try_from(run_id).unwrap(),
            seq: 0,
            state: json!({}),
            created_at: Timestamp(1),
        };
        conn.execute(
            "INSERT INTO krusta_checkpoints (run_id, seq, body) VALUES (?1, 0, ?2)",
            [run_id, &serde_json::to_string(&checkpoint).unwrap()],
        )
        .unwrap();
    }
}

fn queued_runs_before_tenants(conn: &rusqlite::Connection) {
    let queued = |id: &str, context: Value| {
        let mut body = serde_json::to_value(queued_run("x")).unwrap();
        body["context"] = context;
        conn.execute(
            "INSERT INTO krusta_queued_runs (run_id, body) VALUES (?1, ?2)",
            [id, &body.to_string()],
        )
        .unwrap();
    };
    queued(
        "q_acme",
        json!({ "user_id": "ana", "tenant_id": "acme", "values": {} }),
    );
    queued("q_user", json!({ "user_id": "bia", "values": {} }));
    queued("q_tenant", json!({ "tenant_id": "globex", "values": {} }));
}

/// A store over a database of an earlier release ([`database_before_tenants`]), migrated
/// twice (the second run finds nothing to do).
async fn migrated_before_tenants(fake: &FakeD1, addr: SocketAddr) -> D1Store {
    database_before_tenants(fake, "v1");
    let store = D1Store::new(client(addr, TOKEN), "v1").unwrap();
    store.migrate().await.unwrap();
    store.migrate().await.unwrap(); // idempotent
    store
}

/// The tenant migration moves every thread of an earlier release, with its messages, to
/// the tenant its owner names, or `default`, and rewrites earlier owners so they read
/// back. A corrupt thread still fails only where it is read.
#[tokio::test]
async fn the_tenant_migration_moves_threads_to_their_owners_tenant() {
    use krusta_core::principal::Principal;

    let (fake, addr) = start_fake().await;
    let store = migrated_before_tenants(&fake, addr).await;
    let tenant = |id: &str| TenantId::try_from(id).unwrap();
    let user = |id: &str| Principal::User {
        user_id: id.try_into().unwrap(),
    };
    let local = TenantId::local();
    let thread = |id: &str| ThreadId::try_from(id).unwrap();

    let read = store
        .get_thread(&tenant("acme"), &thread("t_acme"))
        .await
        .unwrap();
    let read = read.expect("moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    assert_eq!(
        store.get_thread(&local, &thread("t_acme")).await.unwrap(),
        None
    );
    let messages = store
        .list_messages(&tenant("acme"), &thread("t_acme"), &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(messages.items, vec![oi()]);
    let read = store
        .get_thread(&tenant("globex"), &thread("t_tenant"))
        .await
        .unwrap();
    let read = read.expect("moved to globex");
    assert_eq!((read.tenant_id, read.owner), (tenant("globex"), None));
    for (id, owner) in [
        ("t_user", Some(user("bia"))),
        ("t_new", Some(user("caio"))),
        ("t_none", None),
    ] {
        let read = store.get_thread(&local, &thread(id)).await.unwrap();
        assert_eq!(read.expect(id).owner, owner, "{id}");
    }
    // The corrupt thread has no owner key, so it is in no listing; reading it fails.
    let unowned =
        krusta_core::connector::ThreadFilter::resource(ResourceId::try_from("r").unwrap());
    let listed = store
        .list_threads(&local, &unowned, &PageRequest::first(10))
        .await;
    let ids: Vec<String> = listed
        .unwrap()
        .items
        .iter()
        .map(|t| t.id.to_string())
        .collect();
    assert_eq!(ids, ["t_none"]);
    let err = store
        .get_thread(&local, &thread("t_corrupt"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);

    // The migrated database keeps working, in any tenant.
    store
        .append_messages(&tenant("acme"), &thread("t_acme"), &[Message::user("2")])
        .await
        .unwrap();
    let mut thread_in_acme = Thread::new(ResourceId::try_from("r").unwrap());
    thread_in_acme.id = thread("t_user");
    thread_in_acme.tenant_id = tenant("acme");
    store.create_thread(&thread_in_acme).await.unwrap();
}

/// The tenant migration moves every run of an earlier release to the tenant its owner
/// names, or `default`; checkpoints follow their run.
#[tokio::test]
async fn the_tenant_migration_moves_runs_to_their_owners_tenant() {
    use krusta_core::principal::Principal;

    let (fake, addr) = start_fake().await;
    let store = migrated_before_tenants(&fake, addr).await;
    let tenant = |id: &str| TenantId::try_from(id).unwrap();
    let user = |id: &str| Principal::User {
        user_id: id.try_into().unwrap(),
    };
    let local = TenantId::local();
    let run_id = |id: &str| RunId::try_from(id).unwrap();

    let read = store
        .get_run(&tenant("acme"), &run_id("run_acme"))
        .await
        .unwrap();
    let read = read.expect("run moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana")))
    );
    assert_eq!(
        store.get_run(&local, &run_id("run_acme")).await.unwrap(),
        None
    );
    let read = store.get_run(&local, &run_id("run_user")).await.unwrap();
    assert_eq!(read.expect("run_user").owner, Some(user("bia")));
    let read = store
        .get_run(&tenant("globex"), &run_id("run_tenant"))
        .await
        .unwrap();
    let read = read.expect("run moved to globex");
    assert_eq!((read.tenant_id, read.owner), (tenant("globex"), None));
    for (tenant, run, seq) in [
        (tenant("acme"), "run_acme", Some(0)),
        (local.clone(), "run_acme", None),
        (local.clone(), "run_gone", Some(0)),
    ] {
        let checkpoint = store
            .latest_checkpoint(&tenant, &run_id(run))
            .await
            .unwrap();
        assert_eq!(checkpoint.map(|c| c.seq), seq, "{run} in {tenant}");
    }
}

/// The tenant migration moves a queued run of an earlier release to the tenant its
/// context names, and gives it a `caller` that reads back.
#[tokio::test]
async fn the_tenant_migration_moves_queued_runs_to_their_contexts_tenant() {
    use krusta_core::principal::Principal;

    let (fake, addr) = start_fake().await;
    let store = migrated_before_tenants(&fake, addr).await;
    let tenant = |id: &str| TenantId::try_from(id).unwrap();
    let user = |id: &str| Principal::User {
        user_id: id.try_into().unwrap(),
    };
    let local = TenantId::local();
    let run_id = |id: &str| RunId::try_from(id).unwrap();

    let queued = store
        .get_queued_run(&tenant("acme"), &run_id("q_acme"))
        .await
        .unwrap();
    let queued = queued.expect("queued run moved to acme");
    assert_eq!(queued.context.caller.scope.tenant_id, tenant("acme"));
    assert_eq!(queued.context.caller.principal, Some(user("ana")));
    let queued = store
        .get_queued_run(&local, &run_id("q_user"))
        .await
        .unwrap();
    assert_eq!(
        queued.expect("q_user").context.caller.principal,
        Some(user("bia"))
    );
    let queued = store
        .get_queued_run(&tenant("globex"), &run_id("q_tenant"))
        .await
        .unwrap();
    assert_eq!(queued.expect("q_tenant").context.caller.principal, None);
}

/// Whether the `krusta_threads` table has a `tenant_id` column.
fn keyed_by_tenant(fake: &FakeD1, id: &str) -> bool {
    fake.databases.lock().unwrap()[id]
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('krusta_threads') WHERE name = 'tenant_id'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
        == 1
}

/// An earlier owner whose tenant `TenantId` rejects fails the migration before it
/// changes anything: the database stays before tenants, nothing moved out of reach.
#[tokio::test]
async fn an_earlier_tenant_that_is_not_valid_fails_the_migration() {
    let (fake, addr) = start_fake().await;
    database_before_tenants(&fake, "bad");
    fake.databases.lock().unwrap()["bad"]
        .execute(
            "UPDATE krusta_threads SET body = json_set(body, '$.owner', \
             json('{\"user_id\": \"bia\", \"tenant_id\": \"a@b.com\"}')) WHERE id = 't_user'",
            [],
        )
        .unwrap();
    let store = D1Store::new(client(addr, TOKEN), "bad").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("a@b.com"), "{}", err.message());
    assert!(std::error::Error::source(&err).is_some());
    assert!(!keyed_by_tenant(&fake, "bad"), "nothing changed");
}

/// A failing statement in the migration batch leaves the database as it was: D1 runs the
/// batch as one transaction. The fake assumes that (see `query`); the live test
/// `a_failed_batch_changes_nothing_live` checks it on real D1.
#[tokio::test]
async fn a_failed_tenant_migration_changes_nothing() {
    let (fake, addr) = start_fake().await;
    database_before_tenants(&fake, "fails");
    // Makes `CREATE TABLE krusta_resources`, late in the batch, fail.
    fake.databases.lock().unwrap()["fails"]
        .execute_batch("CREATE VIEW krusta_resources AS SELECT 1")
        .unwrap();
    let store = D1Store::new(client(addr, TOKEN), "fails").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(!keyed_by_tenant(&fake, "fails"), "the batch rolled back");
    let tables: i64 = fake.databases.lock().unwrap()["fails"]
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE name LIKE '%\\_v2' ESCAPE '\\' \
             OR name = 'krusta_schema'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0);
}

/// The schema a migrated database has (tables and indexes), as SQL statements in an
/// order that recreates it.
async fn migrated_schema() -> Vec<String> {
    let (fake, addr) = start_fake().await;
    fresh_store(&fake, addr, "reference").await;
    let databases = fake.databases.lock().unwrap();
    let mut stmt = databases["reference"]
        .prepare(
            "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL \
             ORDER BY type = 'index', rowid",
        )
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Names of the indexes on `krusta_threads`.
fn thread_indexes(fake: &FakeD1, id: &str) -> Vec<String> {
    let databases = fake.databases.lock().unwrap();
    let mut stmt = databases[id]
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'index' \
             AND tbl_name = 'krusta_threads' AND sql IS NOT NULL ORDER BY name",
        )
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// A database at schema version 2 (before owner keys) gets each thread's owner key on
/// migrate, so `list_threads` finds every owner's threads: none for an owner it cannot
/// read, which no listing returns.
#[tokio::test]
async fn a_version_2_database_gets_thread_owner_keys() {
    use krusta_core::connector::ThreadFilter;
    use krusta_core::principal::Principal;

    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "v2").await;
    let owners = [
        ("t_ana", json!({"type": "user", "user_id": "ana"})),
        (
            "t_bot",
            json!({"type": "service_account", "service_account_id": "bot"}),
        ),
        ("t_none", Value::Null),
        ("t_unknown", json!({"type": "something_new"})),
    ];
    {
        let databases = fake.databases.lock().unwrap();
        let conn = &databases["v2"];
        // Back to schema version 2: no owner key, the index without it.
        conn.execute_batch(
            "DROP INDEX krusta_threads_by_tenant_owner_resource;
             ALTER TABLE krusta_threads DROP COLUMN owner_key;
             CREATE INDEX krusta_threads_by_tenant_resource
                 ON krusta_threads (tenant_id, resource_id, created_at DESC, id);
             UPDATE krusta_schema SET version = 2;",
        )
        .unwrap();
        for (i, (id, owner)) in owners.iter().enumerate() {
            let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
            thread.id = ThreadId::try_from(*id).unwrap();
            thread.created_at = Timestamp(i64::try_from(i).unwrap());
            let mut body = serde_json::to_value(&thread).unwrap();
            if !owner.is_null() {
                body["owner"] = owner.clone();
            }
            conn.execute(
                "INSERT INTO krusta_threads (tenant_id, id, resource_id, created_at, body) \
                 VALUES ('default', ?1, 'r', ?2, ?3)",
                rusqlite::params![id, thread.created_at.0, body.to_string()],
            )
            .unwrap();
        }
    }
    store.migrate().await.unwrap();
    assert_eq!(
        thread_indexes(&fake, "v2"),
        ["krusta_threads_by_tenant_owner_resource"]
    );
    let listed = async |owner: Option<Principal>| {
        let filter = ThreadFilter::resource(ResourceId::try_from("r").unwrap())
            .owned_by(owner.as_ref().and_then(Principal::key));
        let page = store
            .list_threads(&TenantId::local(), &filter, &PageRequest::first(10))
            .await
            .unwrap();
        page.items
            .iter()
            .map(|t| t.id.to_string())
            .collect::<Vec<_>>()
    };
    let user = Principal::User {
        user_id: "ana".try_into().unwrap(),
    };
    assert_eq!(listed(Some(user)).await, ["t_ana"]);
    assert_eq!(listed(None).await, ["t_none"]);
    let unknown: Option<String> = fake.databases.lock().unwrap()["v2"]
        .query_row(
            "SELECT owner_key FROM krusta_threads WHERE id = 't_unknown'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(unknown, None);
}

/// Another process migrates between the version read and the checks: the checks only
/// read, so the index of schema version 1 never lands on the new tables, and the
/// migration finds the other one's version and succeeds.
#[tokio::test]
async fn a_migration_racing_the_tenant_checks_leaves_the_new_schema_alone() {
    let schema = migrated_schema().await;
    let (fake, addr) = start_fake().await;
    fake.create_database("raced");
    fake.databases.lock().unwrap()["raced"]
        .execute_batch(
            "CREATE TABLE krusta_threads (id TEXT PRIMARY KEY, resource_id TEXT NOT NULL, \
             created_at INTEGER NOT NULL, body TEXT NOT NULL)",
        )
        .unwrap();
    // Request 1 reads the version (1: an earlier release); request 2 is the first check.
    fake.before_request(2, move |conn| {
        conn.execute_batch("DROP TABLE krusta_threads").unwrap();
        for sql in &schema {
            conn.execute_batch(sql).unwrap();
        }
        conn.execute_batch("INSERT INTO krusta_schema (id, version) VALUES (0, 3)")
            .unwrap();
    });
    let store = D1Store::new(client(addr, TOKEN), "raced").unwrap();
    store.migrate().await.unwrap();
    assert!(keyed_by_tenant(&fake, "raced"));
    assert_eq!(
        thread_indexes(&fake, "raced"),
        ["krusta_threads_by_tenant_owner_resource"],
        "no index of schema version 1 on the new table"
    );
}

/// The checks of a failed tenant migration create nothing: a database of an earlier
/// release that had only some of the tables keeps only those.
#[tokio::test]
async fn failed_tenant_checks_create_no_tables() {
    let (fake, addr) = start_fake().await;
    fake.create_database("partial");
    fake.databases.lock().unwrap()["partial"]
        .execute_batch(
            "CREATE TABLE krusta_threads (id TEXT PRIMARY KEY, resource_id TEXT NOT NULL, \
             created_at INTEGER NOT NULL, body TEXT NOT NULL);
             INSERT INTO krusta_threads VALUES ('t', 'r', 1, \
             '{\"owner\": {\"tenant_id\": \"a@b.com\"}}');",
        )
        .unwrap();
    let store = D1Store::new(client(addr, TOKEN), "partial").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("a@b.com"), "{}", err.message());
    let tables: i64 = fake.databases.lock().unwrap()["partial"]
        .query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))
        .unwrap();
    assert_eq!(tables, 2, "krusta_threads and its primary key index only");
}

/// A process of an earlier release that writes a row with a tenant the checks did not see,
/// between the checks and the migration, fails the migration, which changes nothing.
#[tokio::test]
async fn a_tenant_written_after_the_checks_fails_the_migration() {
    let (fake, addr) = start_fake().await;
    database_before_tenants(&fake, "late");
    // Requests: 1 reads the version, 2 and 3 check, 4 migrates.
    fake.before_request(4, |conn| {
        conn.execute_batch(
            "INSERT INTO krusta_runs (id, body) \
             VALUES ('run_late', '{\"owner\": {\"tenant_id\": \"a@b.com\"}}')",
        )
        .unwrap();
    });
    let store = D1Store::new(client(addr, TOKEN), "late").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("rolled back"), "{}", err.message());
    assert!(!keyed_by_tenant(&fake, "late"), "the batch rolled back");
    let err = store.migrate().await.unwrap_err();
    assert!(err.message().contains("a@b.com"), "the checks now see it");
}

/// A foreign key into the store created between the checks and the migration rolls the
/// migration back, and the error does not blame a late tenant.
#[tokio::test]
async fn a_foreign_key_created_after_the_checks_rolls_the_migration_back() {
    let (fake, addr) = start_fake().await;
    database_before_tenants(&fake, "late-fk");
    // Requests: 1 reads the version, 2 and 3 check, 4 migrates.
    fake.before_request(4, |conn| {
        conn.execute_batch(
            "CREATE TABLE app_notes (thread_id TEXT REFERENCES krusta_threads (id)); \
             INSERT INTO app_notes VALUES ('t_user');",
        )
        .unwrap();
    });
    let store = D1Store::new(client(addr, TOKEN), "late-fk").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("rolled back"), "{}", err.message());
    assert!(
        !err.message().contains("tenant they did not see"),
        "{}",
        err.message()
    );
    assert!(!keyed_by_tenant(&fake, "late-fk"), "the batch rolled back");
}

/// A foreign key from an application table into the store stops the tenant migration
/// before it changes anything, so no application row is deleted.
#[tokio::test]
async fn a_foreign_key_into_store_tables_stops_the_tenant_migration() {
    let (fake, addr) = start_fake().await;
    database_before_tenants(&fake, "fk");
    fake.databases.lock().unwrap()["fk"]
        .execute_batch(
            "CREATE TABLE app_notes (thread_id TEXT REFERENCES krusta_threads (id) \
             ON DELETE CASCADE); INSERT INTO app_notes VALUES ('t_user');",
        )
        .unwrap();
    let store = D1Store::new(client(addr, TOKEN), "fk").unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("app_notes"), "{}", err.message());
    assert!(!keyed_by_tenant(&fake, "fk"));
    let notes: i64 = fake.databases.lock().unwrap()["fk"]
        .query_row("SELECT COUNT(*) FROM app_notes", [], |row| row.get(0))
        .unwrap();
    assert_eq!(notes, 1);
}

#[tokio::test]
async fn migrate_rejects_a_newer_schema_version() {
    let (fake, addr) = start_fake().await;
    let store = fresh_store(&fake, addr, "newer").await;
    fake.databases.lock().unwrap()["newer"]
        .execute("UPDATE krusta_schema SET version = 99", [])
        .unwrap();
    let err = store.migrate().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(err.message().contains("99"), "{}", err.message());
}

#[tokio::test]
async fn concurrent_migrations_both_succeed() {
    let (fake, addr) = start_fake().await;
    for id in ["fresh", "earlier"] {
        if id == "fresh" {
            fake.create_database(id);
        } else {
            database_before_tenants(&fake, id);
        }
        let store = D1Store::new(client(addr, TOKEN), id).unwrap();
        let (a, b) = tokio::join!(store.migrate(), store.migrate());
        a.unwrap();
        b.unwrap();
        assert!(keyed_by_tenant(&fake, id), "{id}");
    }
    let store = D1Store::new(client(addr, TOKEN), "earlier").unwrap();
    assert!(
        store
            .get_thread(
                &TenantId::try_from("acme").unwrap(),
                &ThreadId::try_from("t_acme").unwrap()
            )
            .await
            .unwrap()
            .is_some()
    );
}
