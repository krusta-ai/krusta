//! Tenants (RFC 0011): tenant-bound reads and writes, resources, and the migration that
//! keys tables of earlier releases by tenant, on every database the run can reach.

use krusta_core::ErrorCode;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{QueuedRun, Resource, RunStore, Thread, ThreadStore};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::principal::Principal;
use krusta_core::run::Run;
use krusta_core::runner::RequestContext;
use laravel::db::{self, AnyConnection, Driver, Value};
use serde_json::json;

use super::{Tables, TestDb, databases, databases_with, postgres_with, schema, sqlite_with};

fn tenant(id: &str) -> TenantId {
    TenantId::try_from(id).unwrap()
}

fn user(id: &str) -> Principal {
    Principal::User {
        user_id: id.try_into().unwrap(),
    }
}

fn run_id(id: &str) -> RunId {
    RunId::try_from(id).unwrap()
}

fn thread_id(id: &str) -> ThreadId {
    ThreadId::try_from(id).unwrap()
}

/// The conformance checks for tenants and resources skip a store answering
/// `unsupported`; this proves `LaravelStore` writes in any tenant and keeps resources, so
/// the checks of `store_conforms` really run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenants_and_resources_are_supported() {
    for db in databases().await {
        let store = &db.store;
        let acme = tenant("acme");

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

        let mut run = Run::for_agent(AgentId::try_from("support").unwrap());
        run.tenant_id = acme.clone();
        store.put_run(&run).await.unwrap();
        assert_eq!(
            store.get_run(&acme, &run.id).await.unwrap(),
            Some(run.clone())
        );

        let mut queued = QueuedRun::new(
            CreateRunRequest {
                messages: vec![InputMessage::user("Oi")],
                thread_id: None,
                resource_id: None,
            },
            RequestContext::for_user("ana".try_into().unwrap()),
        );
        queued.context.caller.scope.tenant_id = acme.clone();
        store.put_queued_run(&acme, &run.id, &queued).await.unwrap();
        assert_eq!(
            store.get_queued_run(&acme, &run.id).await.unwrap(),
            Some(queued)
        );

        // The longest owner key: `user:` and a user id of 256 four-byte characters.
        for owner in [user("ana"), user(&"🦀".repeat(256))] {
            let resource = Resource::new(
                acme.clone(),
                ResourceId::try_from("notes").unwrap(),
                Some(&owner),
            );
            store.put_resource(&resource).await.unwrap();
            assert_eq!(
                store
                    .get_resource(&acme, owner.key().as_ref(), &resource.id)
                    .await
                    .unwrap(),
                Some(resource)
            );
        }
        db.drop().await;
    }
}

/// Inserts records of earlier releases, as `LaravelStore` would have left them before
/// tenants.
async fn insert_earlier_records(conn: &AnyConnection) {
    for (id, created_at, owner) in [
        (
            "t_acme",
            1,
            Some(json!({"user_id": "ana", "tenant_id": "acme"})),
        ),
        ("t_tenant", 2, Some(json!({"tenant_id": "globex"}))),
        (
            "t_user",
            3,
            Some(json!({"user_id": "bia", "tenant_id": null})),
        ),
        ("t_new", 4, Some(json!({"type": "user", "user_id": "caio"}))),
        ("t_none", 5, None),
    ] {
        let metadata = Value::json(json!({}));
        let owner = owner.as_ref().map_or(Value::Json(None), Value::json);
        // `t_acme` gets one message below.
        let next_message = i64::from(id == "t_acme");
        db::query!(
            conn,
            "INSERT INTO krusta_threads \
             (id, resource_id, metadata, created_at, next_message, owner) \
             VALUES ({id}, 'r', {metadata}, {created_at}, {next_message}, {owner})"
        )
        .statement()
        .await
        .unwrap();
    }
    let message = Value::json(Message::user("oi"));
    db::query!(
        conn,
        "INSERT INTO krusta_messages (thread_id, position, body) VALUES ('t_acme', 0, {message})"
    )
    .statement()
    .await
    .unwrap();
    insert_earlier_runs(conn).await;
}

/// Inserts runs, checkpoints and queued runs of earlier releases.
async fn insert_earlier_runs(conn: &AnyConnection) {
    for (id, owner) in [
        ("run_acme", json!({"user_id": "ana", "tenant_id": "acme"})),
        ("run_user", json!({"user_id": "bia"})),
        ("run_tenant", json!({"tenant_id": "globex"})),
    ] {
        let mut body =
            serde_json::to_value(Run::for_agent(AgentId::try_from("a").unwrap())).unwrap();
        body["id"] = id.into();
        body.as_object_mut().unwrap().remove("tenant_id");
        body["owner"] = owner;
        let body = Value::json(&body);
        db::query!(
            conn,
            "INSERT INTO krusta_runs (id, body) VALUES ({id}, {body})"
        )
        .statement()
        .await
        .unwrap();
    }
    let state = Value::json(json!({}));
    for run in ["run_acme", "run_gone"] {
        db::query!(
            conn,
            "INSERT INTO krusta_checkpoints (run_id, seq, state, created_at) \
             VALUES ({run}, 0, {state}, 1)"
        )
        .statement()
        .await
        .unwrap();
    }
    for (id, context) in [
        ("q_acme", json!({"user_id": "ana", "tenant_id": "acme"})),
        ("q_user", json!({"user_id": "bia"})),
        ("q_tenant", json!({"tenant_id": "globex"})),
    ] {
        let body = Value::json(json!({"request": {"messages": []}, "context": context}));
        db::query!(
            conn,
            "INSERT INTO krusta_queued_runs (run_id, body) VALUES ({id}, {body})"
        )
        .statement()
        .await
        .unwrap();
    }
}

/// Whether `krusta_threads` has a `tenant_id` column.
async fn has_tenant_column(conn: &AnyConnection) -> bool {
    let sql = match conn.driver() {
        Driver::Sqlite => {
            "SELECT 1 FROM pragma_table_info('krusta_threads') WHERE name = 'tenant_id'"
        }
        Driver::Postgres => {
            "SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() \
             AND table_name = 'krusta_threads' AND column_name = 'tenant_id'"
        }
        Driver::MySql | Driver::MariaDb => {
            "SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() \
             AND table_name = 'krusta_threads' AND column_name = 'tenant_id'"
        }
    };
    conn.query(sql).select_one().await.unwrap().is_some()
}

/// The tenant migration moves every record of an earlier release to the tenant its owner
/// or context names, or `default`, and rewrites earlier owners and contexts so they read
/// back. Running it again changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_migration_moves_records_to_their_owners_tenant() {
    for db in databases_with(Tables::BeforeTenants).await {
        let conn = &db.store.connection;
        insert_earlier_records(conn).await;
        schema::add_tenants(conn).await.unwrap();
        schema::add_thread_owner_keys(conn).await.unwrap();
        for _ in 0..2 {
            check_moved_threads(&db).await;
            check_moved_messages(&db).await;
            check_moved_runs(&db).await;
            check_moved_queued_runs(&db).await;
            schema::add_tenants(conn).await.unwrap();
            schema::add_thread_owner_keys(conn).await.unwrap();
        }
        db.drop().await;
    }
}

async fn check_moved_threads(db: &TestDb) {
    let store = &db.store;
    let driver = store.connection.driver();
    let local = TenantId::local();
    let read = store
        .get_thread(&tenant("acme"), &thread_id("t_acme"))
        .await
        .unwrap()
        .expect("moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana"))),
        "{driver:?}"
    );
    assert_eq!(
        store
            .get_thread(&local, &thread_id("t_acme"))
            .await
            .unwrap(),
        None
    );
    let messages = store
        .list_messages(
            &tenant("acme"),
            &thread_id("t_acme"),
            &PageRequest::first(10),
        )
        .await
        .unwrap();
    assert_eq!(messages.items.len(), 1, "{driver:?}");
    let read = store
        .get_thread(&tenant("globex"), &thread_id("t_tenant"))
        .await
        .unwrap();
    assert_eq!(read.expect("moved to globex").owner, None);
    for (id, owner) in [
        ("t_user", Some(user("bia"))),
        ("t_new", Some(user("caio"))),
        ("t_none", None),
    ] {
        let read = store.get_thread(&local, &thread_id(id)).await.unwrap();
        assert_eq!(read.expect(id).owner, owner, "{id} on {driver:?}");
    }
}

/// Threads keep their next message position: an append follows the moved message. Leaves
/// `t_acme` as the migration left it, for a second run of the checks.
async fn check_moved_messages(db: &TestDb) {
    let store = &db.store;
    let driver = store.connection.driver();
    store
        .append_messages(&tenant("acme"), &thread_id("t_acme"), &[Message::user("2")])
        .await
        .unwrap();
    let messages = store
        .list_messages(
            &tenant("acme"),
            &thread_id("t_acme"),
            &PageRequest::first(10),
        )
        .await
        .unwrap();
    assert_eq!(messages.items.len(), 2, "{driver:?}");
    store
        .delete_thread(&tenant("acme"), &thread_id("t_acme"))
        .await
        .unwrap();
    let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
    thread.id = thread_id("t_acme");
    thread.tenant_id = tenant("acme");
    thread.owner = Some(user("ana"));
    store.create_thread(&thread).await.unwrap();
    store
        .append_messages(&tenant("acme"), &thread.id, &[Message::user("oi")])
        .await
        .unwrap();
}

async fn check_moved_runs(db: &TestDb) {
    let store = &db.store;
    let driver = store.connection.driver();
    let local = TenantId::local();
    let read = store
        .get_run(&tenant("acme"), &run_id("run_acme"))
        .await
        .unwrap()
        .expect("run moved to acme");
    assert_eq!(
        (read.tenant_id, read.owner),
        (tenant("acme"), Some(user("ana"))),
        "{driver:?}"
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
        .unwrap()
        .expect("run moved to globex");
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
        assert_eq!(
            checkpoint.map(|c| c.seq),
            seq,
            "{run} in {tenant} on {driver:?}"
        );
    }
}

async fn check_moved_queued_runs(db: &TestDb) {
    let store = &db.store;
    let local = TenantId::local();
    let queued = store
        .get_queued_run(&tenant("acme"), &run_id("q_acme"))
        .await
        .unwrap()
        .expect("queued run moved to acme");
    assert_eq!(queued.context.caller.scope.tenant_id, tenant("acme"));
    assert_eq!(queued.context.caller.principal, Some(user("ana")));
    let queued = store
        .get_queued_run(&local, &run_id("q_user"))
        .await
        .unwrap();
    let queued = queued.expect("q_user");
    assert_eq!(queued.context.caller.principal, Some(user("bia")));
    assert_eq!(queued.context.caller.scope.tenant_id, local);
    let queued = store
        .get_queued_run(&tenant("globex"), &run_id("q_tenant"))
        .await
        .unwrap();
    assert_eq!(queued.expect("q_tenant").context.caller.principal, None);
}

/// An earlier owner or context whose tenant `TenantId` rejects fails the migration before
/// it changes anything, on every database: no record moves out of reach.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_earlier_tenant_that_is_not_valid_fails_the_migration() {
    for corrupt in [
        Corrupt::ThreadOwner,
        Corrupt::RunOwner,
        Corrupt::QueuedContext,
    ] {
        for db in databases_with(Tables::BeforeTenants).await {
            let conn = &db.store.connection;
            insert_earlier_records(conn).await;
            corrupt.apply(conn).await;
            let error = schema::add_tenants(conn).await.unwrap_err();
            let message = format!("{error:#}");
            assert!(message.contains("a@b.com"), "{message}");
            assert!(
                !has_tenant_column(conn).await,
                "{corrupt:?} on {:?}",
                conn.driver()
            );
            db.drop().await;
        }
    }
}

/// Where [`an_earlier_tenant_that_is_not_valid_fails_the_migration`] stores a tenant that
/// is not valid.
#[derive(Debug, Clone, Copy)]
enum Corrupt {
    ThreadOwner,
    RunOwner,
    QueuedContext,
}

impl Corrupt {
    async fn apply(self, conn: &AnyConnection) {
        match self {
            Self::ThreadOwner => {
                let owner = Value::json(json!({"user_id": "bia", "tenant_id": "a@b.com"}));
                db::query!(
                    conn,
                    "UPDATE krusta_threads SET owner = {owner} WHERE id = 't_user'"
                )
            }
            Self::RunOwner => {
                let mut body =
                    serde_json::to_value(Run::for_agent(AgentId::try_from("a").unwrap())).unwrap();
                body["id"] = "run_bad".into();
                body["owner"] = json!({"user_id": "bia", "tenant_id": "a@b.com"});
                let body = Value::json(body);
                db::query!(
                    conn,
                    "INSERT INTO krusta_runs (id, body) VALUES ('run_bad', {body})"
                )
            }
            Self::QueuedContext => {
                let body = Value::json(json!({
                    "request": {"messages": []},
                    "context": {"user_id": "bia", "tenant_id": "a@b.com"},
                }));
                db::query!(
                    conn,
                    "INSERT INTO krusta_queued_runs (run_id, body) VALUES ('q_bad', {body})"
                )
            }
        }
        .statement()
        .await
        .unwrap();
    }
}

/// MySQL and MariaDB commit each DDL statement, so a migration that failed half way runs
/// again from where it stopped: after the columns of some tables, or after the moves, the
/// dropped messages key and the new threads key. In the second case it does not move rows
/// again, even when a thread id now exists in two tenants.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mysql_migration_that_stopped_half_way_runs_again() {
    let threads_key = schema::MYSQL_NEW_KEYS[0].1;
    let partial: [&[&str]; 2] = [
        &[
            schema::MYSQL_ADD_COLUMNS[0].1,
            schema::MYSQL_ADD_COLUMNS[2].1,
        ],
        &[
            schema::MYSQL_ADD_COLUMNS[0].1,
            schema::MYSQL_ADD_COLUMNS[1].1,
            schema::MYSQL_ADD_COLUMNS[2].1,
            schema::MYSQL_ADD_COLUMNS[3].1,
            schema::MYSQL_ADD_COLUMNS[4].1,
            schema::MYSQL_MOVE_ROWS[0],
            schema::MYSQL_MOVE_ROWS[1],
            schema::MYSQL_MOVE_ROWS[2],
            schema::MYSQL_MOVE_ROWS[3],
            schema::MYSQL_MOVE_ROWS[4],
            "ALTER TABLE krusta_messages DROP FOREIGN KEY krusta_messages_thread_fk",
            threads_key,
            // Once threads are keyed by tenant, an id can name a thread in another tenant:
            // moving rows again would follow it there.
            "INSERT INTO krusta_threads \
             (tenant_id, id, resource_id, metadata, created_at, next_message) \
             VALUES ('globex', 't_acme', 'r', '{}', 9, 0)",
        ],
    ];
    for steps in partial {
        for db in databases_with(Tables::BeforeTenants).await {
            if matches!(
                db.store.connection.driver(),
                Driver::MySql | Driver::MariaDb
            ) {
                let conn = &db.store.connection;
                insert_earlier_records(conn).await;
                for sql in steps {
                    conn.query(*sql).statement().await.unwrap();
                }
                schema::add_tenants(conn).await.unwrap();
                schema::add_thread_owner_keys(conn).await.unwrap();
                check_moved_threads(&db).await;
                check_moved_messages(&db).await;
                check_moved_runs(&db).await;
                check_moved_queued_runs(&db).await;
            }
            db.drop().await;
        }
    }
}

/// A foreign key from an application table into the store stops the SQLite migration,
/// which rebuilds the tables, so no application row is deleted.
#[tokio::test]
async fn a_foreign_key_into_store_tables_stops_the_sqlite_migration() {
    let db = sqlite_with(Tables::BeforeTenants).await;
    let conn = &db.store.connection;
    insert_earlier_records(conn).await;
    conn.query(
        "CREATE TABLE app_notes (thread_id TEXT REFERENCES krusta_threads (id) \
         ON DELETE CASCADE)",
    )
    .statement()
    .await
    .unwrap();
    conn.query("INSERT INTO app_notes VALUES ('t_user')")
        .statement()
        .await
        .unwrap();
    let error = schema::add_tenants(conn).await.unwrap_err();
    assert!(format!("{error:#}").contains("app_notes"), "{error:#}");
    assert!(!has_tenant_column(conn).await);
    let notes: Option<i64> = conn
        .query("SELECT COUNT(*) FROM app_notes")
        .scalar()
        .await
        .unwrap();
    assert_eq!(notes, Some(1));
    db.drop().await;
}

/// A stored tenant id that is not valid fails only its own read, with `backend`.
#[tokio::test]
async fn a_corrupt_stored_tenant_is_a_backend_error() {
    let db = sqlite_with(Tables::Current).await;
    let conn = &db.store.connection;
    conn.query(
        "INSERT INTO krusta_threads (tenant_id, id, resource_id, metadata, created_at) \
         VALUES ('a@b', 't1', 'r', '{}', 1)",
    )
    .statement()
    .await
    .unwrap();
    // No valid tenant argument names the row, so it is decoded directly.
    let row = conn
        .query(
            "SELECT id, resource_id, title, metadata, created_at, owner, tenant_id \
             FROM krusta_threads",
        )
        .select_one()
        .await
        .unwrap()
        .unwrap();
    let error = super::super::thread_from_row(&row).unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backend);
    db.drop().await;
}

/// On PostgreSQL the migrated tables match `krusta-postgres` store schema 4, which the
/// migration records over the version `krusta-postgres` recorded before tenants, so that it
/// does not migrate them again.
#[tokio::test]
async fn the_postgres_migration_records_the_krusta_postgres_schema() {
    let Some(db) = postgres_with(Tables::BeforeTenants).await else {
        return;
    };
    let conn = &db.store.connection;
    conn.query(
        "CREATE TABLE krusta_schema_versions (component TEXT PRIMARY KEY, \
         version BIGINT NOT NULL CHECK (version >= 0))",
    )
    .statement()
    .await
    .unwrap();
    conn.query("INSERT INTO krusta_schema_versions VALUES ('store', 3), ('vector', 1)")
        .statement()
        .await
        .unwrap();
    schema::add_tenants(conn).await.unwrap();
    let versions: Vec<(String, i64)> = conn
        .query("SELECT component, version FROM krusta_schema_versions ORDER BY component")
        .select()
        .await
        .unwrap()
        .iter()
        .map(|row| (row.try_get(0).unwrap(), row.try_get(1).unwrap()))
        .collect();
    assert_eq!(
        versions,
        [("store".to_owned(), 4), ("vector".to_owned(), 1)]
    );
    db.drop().await;
}

/// Store migrations of `krusta-postgres`, read from its sources (no dependency between
/// the backends, rule 23), so this test sees the tables `PostgresStore::migrate` creates.
/// A new store migration there is added here too (`Component::migrations` points here).
const KRUSTA_POSTGRES_STORE: [&str; 6] = [
    include_str!("../../../../krusta-postgres/src/sql/store.sql"),
    include_str!("../../../../krusta-postgres/src/sql/store_0002_thread_owner.sql"),
    include_str!("../../../../krusta-postgres/src/sql/store_0003_queued_runs.sql"),
    include_str!("../../../../krusta-postgres/src/sql/store_0004_tenant.sql"),
    include_str!("../../../../krusta-postgres/src/sql/store_0005_run_claims.sql"),
    include_str!("../../../../krusta-postgres/src/sql/store_0006_thread_owner_key.sql"),
];

/// `LaravelStore` works on tables that `krusta-postgres` created and keyed by tenant: the
/// package migrations leave them as they are, and the conformance suite passes on them.
#[tokio::test]
async fn the_store_works_on_tables_migrated_by_krusta_postgres() {
    let Some(db) = postgres_with(Tables::None).await else {
        return;
    };
    let conn = &db.store.connection;
    for sql in KRUSTA_POSTGRES_STORE {
        conn.query(sql).unprepared().await.unwrap();
    }
    // What `PostgresStore::migrate` records next to the tables.
    conn.query(
        "CREATE TABLE krusta_schema_versions (component TEXT PRIMARY KEY, \
         version BIGINT NOT NULL CHECK (version >= 0)); \
         INSERT INTO krusta_schema_versions VALUES ('store', 6)",
    )
    .unprepared()
    .await
    .unwrap();
    schema::create_tables(conn).await.unwrap();
    schema::create_queued_runs_table(conn).await.unwrap();
    schema::add_tenants(conn).await.unwrap();
    schema::add_thread_owner_keys(conn).await.unwrap();
    let version: Option<i64> = conn
        .query("SELECT version FROM krusta_schema_versions WHERE component = 'store'")
        .scalar()
        .await
        .unwrap();
    assert_eq!(version, Some(6));
    let store = db.store.clone();
    krusta_testkit::store::run_all(|| store.clone()).await;
    db.drop().await;
}

/// The owner key migration gives each thread the key of its stored owner, so
/// `list_threads` finds every owner's threads: none for an owner it cannot read, which no
/// listing returns. Running it again changes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_owner_key_migration_lists_threads_per_owner() {
    use krusta_core::connector::ThreadFilter;

    for db in databases_with(Tables::BeforeTenants).await {
        let conn = &db.store.connection;
        schema::add_tenants(conn).await.unwrap();
        let rows = [
            ("t_ana", 1, Some(r#"{"type": "user", "user_id": "ana"}"#)),
            (
                "t_bot",
                2,
                Some(r#"{"type": "service_account", "service_account_id": "bot"}"#),
            ),
            ("t_none", 3, None),
            ("t_unknown", 4, Some(r#"{"type": "something_new"}"#)),
        ];
        for (id, created_at, owner) in rows {
            let owner = owner.map_or(Value::Json(None), |owner| {
                Value::json(serde_json::from_str::<serde_json::Value>(owner).unwrap())
            });
            db::query!(
                conn,
                "INSERT INTO krusta_threads (tenant_id, id, resource_id, metadata, created_at, owner) \
                 VALUES ('default', {id}, 'r', '{{}}', {created_at}, {owner})"
            )
            .statement()
            .await
            .unwrap();
        }
        for _ in 0..2 {
            schema::add_thread_owner_keys(conn).await.unwrap();
            let listed = async |owner: Option<Principal>| {
                let filter = ThreadFilter::resource(ResourceId::try_from("r").unwrap())
                    .owned_by(owner.as_ref().and_then(Principal::key));
                let page = db
                    .store
                    .list_threads(&TenantId::local(), &filter, &PageRequest::first(10))
                    .await
                    .unwrap();
                page.items
                    .iter()
                    .map(|t| t.id.to_string())
                    .collect::<Vec<_>>()
            };
            let driver = conn.driver();
            assert_eq!(listed(Some(user("ana"))).await, ["t_ana"], "{driver:?}");
            assert_eq!(listed(None).await, ["t_none"], "{driver:?}");
        }
        db.drop().await;
    }
}

/// On MySQL and MariaDB, `list_threads` reads the owner key index in order: no sort of the
/// rows, on the first page and on the following ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_mysql_thread_listing_reads_its_index_in_order() {
    for db in databases().await {
        let conn = &db.store.connection;
        if !matches!(conn.driver(), Driver::MySql | Driver::MariaDb) {
            db.drop().await;
            continue;
        }
        conn.query(
            "INSERT INTO krusta_threads (tenant_id, id, resource_id, metadata, created_at, owner_key) \
             SELECT 'default', CONCAT('t', a.n * 50 + b.n), CONCAT('r', b.n % 10), '{}', a.n * 50 + b.n, \
                    CONCAT('user:u', a.n % 7) \
             FROM (SELECT 0 AS n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 \
                   UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) AS a, \
                  (SELECT 0 AS n UNION SELECT 1 UNION SELECT 2 UNION SELECT 3 UNION SELECT 4 \
                   UNION SELECT 5 UNION SELECT 6 UNION SELECT 7 UNION SELECT 8 UNION SELECT 9) AS b",
        )
        .statement()
        .await
        .unwrap();
        conn.query("ANALYZE TABLE krusta_threads")
            .select()
            .await
            .unwrap();
        for sql in [
            "EXPLAIN SELECT id FROM krusta_threads \
             WHERE list_key = UNHEX(SHA2(CONCAT_WS('/', 'default', 'user:u3', 'r3'), 256)) \
             AND tenant_id = 'default' AND owner_key = 'user:u3' AND resource_id = 'r3' \
             ORDER BY created_at DESC, id ASC LIMIT 11",
            "EXPLAIN SELECT id FROM krusta_threads \
             WHERE list_key = UNHEX(SHA2(CONCAT_WS('/', 'default', 'user:u3', 'r3'), 256)) \
             AND tenant_id = 'default' AND owner_key = 'user:u3' AND resource_id = 'r3' \
             AND (created_at < 50 OR (created_at = 50 AND id > 't50')) \
             ORDER BY created_at DESC, id ASC LIMIT 11",
        ] {
            let rows = conn.query(sql).select().await.unwrap();
            for row in &rows {
                let key: Option<String> = row.try_get("key").unwrap();
                let extra: Option<String> = row.try_get("Extra").unwrap();
                assert_eq!(key.as_deref(), Some("krusta_threads_resource_idx"), "{sql}");
                assert!(!extra.unwrap_or_default().contains("filesort"), "{sql}");
            }
        }
        db.drop().await;
    }
}

/// Tables the package migrated alone (store version 4 in `krusta_schema_versions`, owner
/// keys added) stay at version 4, so `krusta-postgres` still adds its run claims (version 5)
/// and then runs its owner key migration (version 6) again, which changes nothing.
#[tokio::test]
async fn krusta_postgres_migrates_after_the_package_owner_keys() {
    use krusta_core::connector::ThreadFilter;

    let Some(db) = postgres_with(Tables::Current).await else {
        return;
    };
    let conn = &db.store.connection;
    let mut thread = Thread::new(ResourceId::try_from("r").unwrap());
    thread.owner = Some(user("ana"));
    db.store.create_thread(&thread).await.unwrap();
    let version = || async {
        conn.query("SELECT version FROM krusta_schema_versions WHERE component = 'store'")
            .scalar::<i64>()
            .await
            .unwrap()
    };
    assert_eq!(version().await, Some(4));
    for sql in &KRUSTA_POSTGRES_STORE[4..] {
        conn.query(*sql).unprepared().await.unwrap();
    }
    let filter = ThreadFilter::resource(thread.resource_id.clone()).owned_by(user("ana").key());
    let listed = db
        .store
        .list_threads(&TenantId::local(), &filter, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(listed.items, [thread]);
    db.drop().await;
}
