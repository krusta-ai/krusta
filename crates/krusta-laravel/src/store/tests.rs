//! `LaravelStore` on real databases, without a Laravel app: connections come from a
//! `DatabaseManager` made for the test.
//!
//! SQLite always runs (a temporary file per test). PostgreSQL runs when
//! `KRUSTA_TEST_POSTGRES_URL` is set (a schema per test), MySQL when `KRUSTA_TEST_MYSQL_URL`
//! is set and MariaDB when `KRUSTA_TEST_MARIADB_URL` is set (a database per test, so the
//! user needs `CREATE`; a `mariadb://` URL selects the MariaDB dialect).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use krusta_core::ErrorCode;
use krusta_core::claim::{ClaimOutcome, ClaimTtl};
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, WorkerId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::run::{Run, RunStatus};
use krusta_core::time::Timestamp;
use laravel::config::database::{ConnectionConfig, Database};
use laravel::db::{AnyConnection, DatabaseManager};

use super::{LaravelStore, MESSAGE_CHUNK, schema};

mod journal;
mod tenants;
mod timeouts;

const POSTGRES_ENV: &str = "KRUSTA_TEST_POSTGRES_URL";
const MYSQL_ENV: &str = "KRUSTA_TEST_MYSQL_URL";
const MARIADB_ENV: &str = "KRUSTA_TEST_MARIADB_URL";

/// Makes database names unique within the process.
static N: AtomicU64 = AtomicU64::new(0);

fn unique_name() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "krusta_laravel_test_{}_{nanos}_{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    )
}

/// One database that lives for one test, with the package tables created.
struct TestDb {
    store: LaravelStore,
    /// Drops what the test created.
    cleanup: Cleanup,
}

enum Cleanup {
    File(PathBuf),
    Sql {
        admin: AnyConnection,
        statement: String,
    },
}

impl TestDb {
    async fn drop(self) {
        self.store.connection.close().await;
        match self.cleanup {
            Cleanup::File(path) => {
                for suffix in ["", "-wal", "-shm"] {
                    let mut file = path.clone().into_os_string();
                    file.push(suffix);
                    let _ = std::fs::remove_file(file);
                }
            }
            Cleanup::Sql { admin, statement } => {
                admin
                    .query(laravel::db::sqlx::AssertSqlSafe(statement))
                    .statement()
                    .await
                    .unwrap();
                admin.close().await;
            }
        }
    }
}

fn manager() -> DatabaseManager {
    DatabaseManager::new(&Database::default(), std::env::temp_dir())
}

/// The tables a test database starts with.
#[derive(Clone, Copy)]
enum Tables {
    /// Every package migration.
    Current,
    /// The migrations before tenants (RFC 0011).
    BeforeTenants,
    /// No tables.
    None,
}

async fn store_on(connection: AnyConnection, tables: Tables) -> LaravelStore {
    match tables {
        Tables::Current => {
            schema::create_tables(&connection).await.unwrap();
            schema::create_queued_runs_table(&connection).await.unwrap();
            schema::add_tenants(&connection).await.unwrap();
            schema::create_run_claims_tables(&connection).await.unwrap();
            schema::add_checkpoint_journal_fields(&connection)
                .await
                .unwrap();
            schema::create_run_journal_table(&connection).await.unwrap();
        }
        Tables::BeforeTenants => {
            schema::create_tables(&connection).await.unwrap();
            schema::create_queued_runs_table(&connection).await.unwrap();
        }
        Tables::None => {}
    }
    LaravelStore::new(connection)
}

async fn sqlite() -> TestDb {
    sqlite_with(Tables::Current).await
}

async fn sqlite_with(tables: Tables) -> TestDb {
    sqlite_configured(tables, |config| config).await
}

/// A SQLite test database whose connection settings `configure` changes.
async fn sqlite_configured(
    tables: Tables,
    configure: impl FnOnce(ConnectionConfig) -> ConnectionConfig,
) -> TestDb {
    let path = std::env::temp_dir().join(format!("{}.sqlite", unique_name()));
    let url = format!("sqlite://{}?mode=rwc", path.display());
    let connection = manager()
        .connect(configure(ConnectionConfig::new(url)))
        .unwrap();
    TestDb {
        store: store_on(connection, tables).await,
        cleanup: Cleanup::File(path),
    }
}

async fn postgres() -> Option<TestDb> {
    postgres_with(Tables::Current).await
}

async fn postgres_with(tables: Tables) -> Option<TestDb> {
    postgres_initialized(tables, None).await
}

/// A PostgreSQL test database whose store's connections first run `initialize` (a session
/// setting), when given. The tables are created on a connection without it, so a setting
/// such as `statement_timeout` applies only to the store's own queries.
#[expect(clippy::print_stderr, reason = "tells why a database is skipped")]
async fn postgres_initialized(tables: Tables, initialize: Option<&'static str>) -> Option<TestDb> {
    let Ok(url) = std::env::var(POSTGRES_ENV) else {
        eprintln!("skipped PostgreSQL: set {POSTGRES_ENV} to run it");
        return None;
    };
    let manager = manager();
    let admin = manager.connect(ConnectionConfig::new(url.clone())).unwrap();
    let schema = unique_name();
    admin
        .query(laravel::db::sqlx::AssertSqlSafe(format!(
            "CREATE SCHEMA {schema}"
        )))
        .statement()
        .await
        .unwrap();
    let separator = if url.contains('?') { '&' } else { '?' };
    let url = format!("{url}{separator}options=-c%20search_path%3D{schema}");
    let connection = manager.connect(ConnectionConfig::new(url.clone())).unwrap();
    let mut store = store_on(connection, tables).await;
    if let Some(sql) = initialize {
        store.connection.close().await;
        let config = ConnectionConfig::new(url).initialize(laravel::db::sqlx::AssertSqlSafe(sql));
        store = LaravelStore::new(manager.connect(config).unwrap());
    }
    Some(TestDb {
        store,
        cleanup: Cleanup::Sql {
            admin,
            statement: format!("DROP SCHEMA {schema} CASCADE"),
        },
    })
}

/// A test database on the MySQL or MariaDB server of `env`.
async fn mysql(env: &str, tables: Tables) -> Option<TestDb> {
    mysql_with(env, tables, None).await
}

/// A test database on the MySQL or MariaDB server of `env`, whose connections first run
/// `initialize` (a session setting), when given.
#[expect(clippy::print_stderr, reason = "tells why a database is skipped")]
async fn mysql_with(env: &str, tables: Tables, initialize: Option<&'static str>) -> Option<TestDb> {
    let Ok(url) = std::env::var(env) else {
        eprintln!("skipped: set {env} to run it");
        return None;
    };
    let manager = manager();
    let admin = manager.connect(ConnectionConfig::new(url.clone())).unwrap();
    let database = unique_name();
    admin
        .query(laravel::db::sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {database}"
        )))
        .statement()
        .await
        .unwrap();
    // The URL names the admin database last: replace it with the test database.
    let (base, query) = url
        .split_once('?')
        .map_or((url.as_str(), ""), |(b, q)| (b, q));
    let base = base.rsplit_once('/').map_or(base, |(base, _)| base);
    let url = if query.is_empty() {
        format!("{base}/{database}")
    } else {
        format!("{base}/{database}?{query}")
    };
    let config = ConnectionConfig::new(url);
    let config = match initialize {
        Some(sql) => config.initialize(laravel::db::sqlx::AssertSqlSafe(sql)),
        None => config,
    };
    let connection = manager.connect(config).unwrap();
    Some(TestDb {
        store: store_on(connection, tables).await,
        cleanup: Cleanup::Sql {
            admin,
            statement: format!("DROP DATABASE {database}"),
        },
    })
}

/// Every database this run can reach: SQLite, then the configured servers.
async fn databases() -> Vec<TestDb> {
    databases_with(Tables::Current).await
}

/// Every database this run can reach, starting with `tables`.
async fn databases_with(tables: Tables) -> Vec<TestDb> {
    let mut databases = vec![sqlite_with(tables).await];
    databases.extend(postgres_with(tables).await);
    databases.extend(mysql(MYSQL_ENV, tables).await);
    databases.extend(mysql(MARIADB_ENV, tables).await);
    databases
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_conforms() {
    for db in databases().await {
        let store = db.store.clone();
        krusta_testkit::store::run_all(|| store.clone()).await;
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_keeps_run_claims() {
    for db in databases().await {
        let store = db.store.clone();
        krusta_testkit::store::claims::run_all(|| store.clone(), tokio::time::sleep).await;
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_claims_of_many_runs_all_win() {
    for db in databases().await {
        let tenant = TenantId::local();
        let mut runs = Vec::new();
        for _ in 0..32 {
            let run = Run::for_agent(AgentId::try_from("agent").unwrap());
            db.store.put_run(&run).await.unwrap();
            runs.push(run.id);
        }
        let claims = runs.into_iter().enumerate().map(|(index, id)| {
            let store = db.store.clone();
            let tenant = tenant.clone();
            tokio::spawn(async move {
                let owner = WorkerId::try_from(format!("worker-{index}")).unwrap();
                store
                    .claim_run(&tenant, &id, &owner, ClaimTtl::DEFAULT)
                    .await
            })
        });
        for claim in futures_util::future::join_all(claims).await {
            assert!(matches!(claim.unwrap(), Ok(ClaimOutcome::Claimed(_))));
        }
        db.drop().await;
    }
}

#[tokio::test]
async fn mariadb_leases_do_not_depend_on_assignment_order() {
    // MariaDB's `SIMULTANEOUS_ASSIGNMENT` evaluates every assignment of an upsert on the
    // old row; a taken-over lease must still store the new holder's expiry.
    let Some(db) = mysql_with(
        MARIADB_ENV,
        Tables::Current,
        Some("SET SESSION sql_mode = CONCAT(@@sql_mode, ',SIMULTANEOUS_ASSIGNMENT')"),
    )
    .await
    else {
        return;
    };
    let wait = tokio::time::sleep;
    krusta_testkit::store::claims::an_expired_lease_is_free(db.store.clone(), &wait).await;
    db.drop().await;
}

#[test]
fn postgres_tables_match_krusta_postgres() {
    // Statements without comments or blank lines, so only the SQL is compared.
    fn statements(sql: &str) -> String {
        sql.lines()
            .filter(|line| !line.trim_start().starts_with("--") && !line.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    }
    for (ours, theirs) in [
        (
            include_str!("sql/postgres_run_claims.sql"),
            include_str!("../../../krusta-postgres/src/sql/store_0005_run_claims.sql"),
        ),
        (
            include_str!("sql/postgres_run_journal.sql"),
            include_str!("../../../krusta-postgres/src/sql/store_0007_run_journal.sql"),
        ),
    ] {
        let (ours, theirs) = (statements(ours), statements(theirs));
        assert!(ours.starts_with(&theirs), "{ours}\n---\n{theirs}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creating_the_claims_tables_again_keeps_the_claims() {
    for db in databases().await {
        let tenant = TenantId::local();
        let run = Run::for_agent(AgentId::try_from("agent").unwrap());
        db.store.put_run(&run).await.unwrap();
        let owner = WorkerId::try_from("worker-a").unwrap();
        let ClaimOutcome::Claimed(claim) = db
            .store
            .claim_run(&tenant, &run.id, &owner, ClaimTtl::DEFAULT)
            .await
            .unwrap()
        else {
            panic!("a run never claimed is free");
        };
        schema::create_run_claims_tables(&db.store.connection)
            .await
            .unwrap();
        let renewed = db
            .store
            .renew_claim(&tenant, &claim.fence(), ClaimTtl::DEFAULT)
            .await
            .unwrap();
        assert_eq!(renewed.generation, claim.generation);
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn creating_the_tables_again_changes_nothing() {
    for db in databases().await {
        let thread = Thread::new(ResourceId::try_from("r1").unwrap());
        db.store.create_thread(&thread).await.unwrap();
        schema::create_tables(&db.store.connection).await.unwrap();
        assert_eq!(
            db.store
                .get_thread(&TenantId::local(), &thread.id)
                .await
                .unwrap(),
            Some(thread)
        );
        db.drop().await;
    }
}

#[tokio::test]
async fn postgres_tables_without_owner_are_adopted() {
    let Some(db) = postgres().await else {
        return;
    };
    let conn = &db.store.connection;
    // `krusta_threads` as a `krusta-postgres` release before owners created it.
    conn.query(
        "DROP TABLE krusta_steps, krusta_run_claims, krusta_leases, krusta_messages, \
         krusta_threads, krusta_runs, krusta_checkpoints, krusta_queued_runs, krusta_resources, \
         krusta_schema_versions",
    )
    .statement()
    .await
    .unwrap();
    conn.query(
        "CREATE TABLE krusta_threads (id TEXT PRIMARY KEY, resource_id TEXT NOT NULL, \
         title TEXT, metadata JSONB NOT NULL DEFAULT '{}'::jsonb, created_at BIGINT NOT NULL, \
         next_message BIGINT NOT NULL DEFAULT 0)",
    )
    .statement()
    .await
    .unwrap();
    schema::create_tables(conn).await.unwrap();
    schema::create_queued_runs_table(conn).await.unwrap();
    schema::add_tenants(conn).await.unwrap();
    let mut thread = Thread::new(ResourceId::try_from("r1").unwrap());
    thread.owner = Some(krusta_core::principal::Principal::User {
        user_id: "user:5".try_into().expect("a valid id"),
    });
    db.store.create_thread(&thread).await.unwrap();
    assert_eq!(
        db.store
            .get_thread(&TenantId::local(), &thread.id)
            .await
            .unwrap(),
        Some(thread)
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_checkpoints_with_the_same_seq_let_exactly_one_win() {
    for db in databases().await {
        let store = &db.store;
        for _ in 0..10 {
            let run_id = RunId::generate();
            for seq in 0..3 {
                let checkpoint = Checkpoint {
                    run_id: run_id.clone(),
                    seq,
                    state: serde_json::json!({ "seq": seq }),
                    created_at: Timestamp::now(),
                    journal_seq: None,
                    state_version: 0,
                };
                let local = TenantId::local();
                let (a, b) = tokio::join!(
                    store.put_checkpoint(&local, &checkpoint),
                    store.put_checkpoint(&local, &checkpoint)
                );
                let results = [a, b];
                let ok = results.iter().filter(|r| r.is_ok()).count();
                let conflicts = results
                    .iter()
                    .filter(|r| r.as_ref().is_err_and(|e| e.code() == ErrorCode::Conflict))
                    .count();
                assert_eq!((ok, conflicts), (1, 1), "seq {seq}: {results:?}");
            }
            let latest = store
                .latest_checkpoint(&TenantId::local(), &run_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(latest.seq, 2);
        }
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_keep_each_batch_together() {
    for db in databases().await {
        let store = &db.store;
        let thread = Thread::new(ResourceId::try_from("r1").unwrap());
        store.create_thread(&thread).await.unwrap();
        let batch = |tag: &str| -> Vec<Message> {
            (0..10)
                .map(|i| Message::user(format!("{tag}{i}")))
                .collect()
        };
        let (a, b) = (batch("a"), batch("b"));
        let local = TenantId::local();
        let (ra, rb) = tokio::join!(
            store.append_messages(&local, &thread.id, &a),
            store.append_messages(&local, &thread.id, &b)
        );
        ra.unwrap();
        rb.unwrap();
        let page = store
            .list_messages(&TenantId::local(), &thread.id, &PageRequest::first(100))
            .await
            .unwrap();
        let expected_ab: Vec<Message> = a.iter().chain(&b).cloned().collect();
        let expected_ba: Vec<Message> = b.iter().chain(&a).cloned().collect();
        assert!(
            page.items == expected_ab || page.items == expected_ba,
            "batches interleaved"
        );
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_larger_than_one_insert_keep_their_order() {
    for db in databases().await {
        let store = &db.store;
        let thread = Thread::new(ResourceId::try_from("r1").unwrap());
        store.create_thread(&thread).await.unwrap();
        let first = vec![Message::user("first")];
        store
            .append_messages(&TenantId::local(), &thread.id, &first)
            .await
            .unwrap();
        let many: Vec<Message> = (0..MESSAGE_CHUNK * 2 + 7)
            .map(|i| Message::user(format!("m{i}")))
            .collect();
        store
            .append_messages(&TenantId::local(), &thread.id, &many)
            .await
            .unwrap();

        let mut listed = Vec::new();
        let mut page = PageRequest::first(100);
        loop {
            let result = store
                .list_messages(&TenantId::local(), &thread.id, &page)
                .await
                .unwrap();
            listed.extend(result.items);
            match result.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
        let expected: Vec<Message> = first.into_iter().chain(many).collect();
        assert_eq!(listed, expected);
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thread_cursors_walk_ties_exactly_once() {
    for db in databases().await {
        let store = &db.store;
        let resource = ResourceId::try_from("pages").unwrap();
        let mut created = Vec::new();
        // Several threads share a `created_at`, so the cursor must break ties by id. Where
        // ids sort by bytes (SQLite, MySQL), ids that differ only in case check that a
        // case-insensitive collation does not mix them up; PostgreSQL sorts ties with the
        // database's collation, so it gets ids whose order no collation changes.
        let bytes = store.dialect() != super::Dialect::Postgres;
        let ids = if bytes {
            ["a", "B", "b", "c", "C"]
        } else {
            ["a", "b1", "b2", "b3", "c"]
        };
        for (millis, id) in [1, 2, 2, 2, 3].into_iter().zip(ids) {
            let mut thread = Thread::new(resource.clone());
            thread.id = id.try_into().unwrap();
            thread.created_at = Timestamp(millis);
            store.create_thread(&thread).await.unwrap();
            created.push(thread);
        }
        let mut seen = Vec::new();
        let mut page = PageRequest::first(2);
        loop {
            let result = store
                .list_threads(&TenantId::local(), &resource, &page)
                .await
                .unwrap();
            seen.extend(result.items.into_iter().map(|t| t.id.to_string()));
            match result.next_cursor {
                Some(cursor) => page.cursor = Some(cursor),
                None => break,
            }
        }
        let expected = if bytes {
            ["C", "B", "b", "c", "a"]
        } else {
            ["c", "b1", "b2", "b3", "a"]
        };
        assert_eq!(seen, expected);
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_thread_leaves_the_enclosing_transaction_usable() {
    for db in databases().await {
        let store = &db.store;
        let (first, second) = (
            Thread::new(ResourceId::try_from("r1").unwrap()),
            Thread::new(ResourceId::try_from("r1").unwrap()),
        );
        // Store queries join the transaction this task has open on the connection.
        store
            .connection
            .transaction(async |_| {
                store.create_thread(&first).await.unwrap();
                let error = store.create_thread(&first).await.unwrap_err();
                assert_eq!(error.code(), ErrorCode::Conflict);
                store.create_thread(&second).await.unwrap();
                Ok(())
            })
            .await
            .unwrap();
        assert_eq!(
            store
                .get_thread(&TenantId::local(), &first.id)
                .await
                .unwrap(),
            Some(first)
        );
        assert_eq!(
            store
                .get_thread(&TenantId::local(), &second.id)
                .await
                .unwrap(),
            Some(second)
        );
        db.drop().await;
    }
}

#[tokio::test]
async fn values_are_data_not_sql() {
    let db = sqlite().await;
    let resource = ResourceId::try_from("r1").unwrap();
    let mut thread = Thread::new(resource.clone());
    thread.title = Some("x'); DROP TABLE krusta_threads; -- {resource} $1 ?".into());
    db.store.create_thread(&thread).await.unwrap();
    let page = db
        .store
        .list_threads(&TenantId::local(), &resource, &PageRequest::first(10))
        .await
        .unwrap();
    assert_eq!(page.items, vec![thread]);
    db.drop().await;
}

#[tokio::test]
async fn corrupt_rows_are_backend_errors() {
    let db = sqlite().await;
    db.store
        .connection
        .query(
            "INSERT INTO krusta_runs (tenant_id, id, body) \
             VALUES ('default', 'broken', '{\"not\": \"a run\"}')",
        )
        .statement()
        .await
        .unwrap();
    let error = db
        .store
        .get_run(&TenantId::local(), &RunId::try_from("broken").unwrap())
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backend);
    db.drop().await;
}

/// The conformance checks of the optional `RunStore` methods pass without checking anything
/// on a store that answers `unsupported`: this proves they ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_runs_and_transitions_are_supported() {
    for db in databases().await {
        let store = &db.store;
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
        assert!(
            store
                .transition_run(
                    &TenantId::local(),
                    &pending.id,
                    RunStatus::Pending,
                    &running
                )
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .get_run(&TenantId::local(), &pending.id)
                .await
                .unwrap(),
            Some(running)
        );
        db.drop().await;
    }
}

/// MySQL reports changed rows unless the client asks for matched ones: a transition that
/// writes the stored run again must still answer `true`, on every database.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transition_that_changes_nothing_still_succeeds() {
    for db in databases().await {
        let store = &db.store;
        let run = Run::for_agent(AgentId::try_from("support").unwrap());
        store.put_run(&run).await.unwrap();
        assert!(
            store
                .transition_run(&TenantId::local(), &run.id, RunStatus::Pending, &run)
                .await
                .unwrap(),
            "{:?}",
            store.connection.driver()
        );
        assert_eq!(
            store.get_run(&TenantId::local(), &run.id).await.unwrap(),
            Some(run)
        );
        db.drop().await;
    }
}

/// Of many processes moving the same run out of `pending` at once, exactly one wins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_transitions_let_exactly_one_win() {
    for db in databases().await {
        let store = &db.store;
        for _ in 0..10 {
            let pending = Run::for_agent(AgentId::try_from("support").unwrap());
            store.put_run(&pending).await.unwrap();
            let mut running = pending.clone();
            running.transition(RunStatus::Running).unwrap();
            let mut cancelled = pending.clone();
            cancelled.transition(RunStatus::Cancelled).unwrap();
            let local = TenantId::local();
            let (a, b, c) = tokio::join!(
                store.transition_run(&local, &pending.id, RunStatus::Pending, &running),
                store.transition_run(&local, &pending.id, RunStatus::Pending, &cancelled),
                store.transition_run(&local, &pending.id, RunStatus::Pending, &running),
            );
            let won = [a.unwrap(), b.unwrap(), c.unwrap()];
            assert_eq!(won.iter().filter(|won| **won).count(), 1, "{won:?}");
            let stored = store
                .get_run(&TenantId::local(), &pending.id)
                .await
                .unwrap()
                .unwrap();
            let expected = if won[1] { &cancelled } else { &running };
            assert_eq!(&stored, expected);
        }
        db.drop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn corrupt_queued_runs_are_backend_errors() {
    for db in databases().await {
        db.store
            .connection
            .query(
                "INSERT INTO krusta_queued_runs (tenant_id, run_id, body) \
                 VALUES ('default', 'broken', '{\"not\": 1}')",
            )
            .statement()
            .await
            .unwrap();
        let error = db
            .store
            .get_queued_run(&TenantId::local(), &RunId::try_from("broken").unwrap())
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Backend);
        assert!(std::error::Error::source(&error).is_some(), "{error:?}");
        db.drop().await;
    }
}

#[tokio::test]
async fn debug_shows_the_driver_and_name_only() {
    let db = sqlite().await;
    let debug = format!("{:?}", db.store);
    assert!(
        debug.contains("Sqlite") && debug.contains("on-demand"),
        "{debug}"
    );
    assert!(
        !debug.contains("krusta_laravel_test"),
        "leaks the URL: {debug}"
    );
    db.drop().await;
}

#[test]
fn constructors_fail_outside_an_app() {
    for result in [
        LaravelStore::default_connection(),
        LaravelStore::connection("sqlite"),
    ] {
        assert_eq!(result.unwrap_err().code(), ErrorCode::InvalidInput);
    }
}

#[test]
fn the_package_ships_its_migrations_in_order() {
    let migrations = super::migrations();
    migrations.validate().unwrap();
    assert_eq!(
        migrations.by_name().into_keys().collect::<Vec<_>>(),
        [
            "2026_12_06_000000_create_krusta_tables",
            "2026_12_06_000100_create_krusta_queued_runs_table",
            "2026_12_07_000000_add_tenant_to_krusta_tables",
            "2026_12_07_000100_create_krusta_run_claims_tables",
            "2026_12_07_000200_add_journal_fields_to_krusta_checkpoints",
            "2026_12_07_000300_create_krusta_steps_table",
        ]
    );
}

#[test]
fn the_store_is_send_and_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<LaravelStore>();
}
