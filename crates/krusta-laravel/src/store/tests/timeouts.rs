//! Database timeouts are `timeout` errors, not `backend` ones (AGENTS.md rule 31).

use krusta_core::ErrorCode;
use krusta_core::connector::RunStore;
use krusta_core::id::{AgentId, TenantId};
use krusta_core::run::{Run, RunStatus};
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, sqlx};
use laravel::time::ToSpan;
use tokio::sync::oneshot;

use super::{
    Cleanup, MARIADB_ENV, MYSQL_ENV, Tables, TestDb, manager, mysql_with, postgres_initialized,
    sqlite_configured,
};
use crate::store::{Dialect, LaravelStore, backend};

#[test]
fn only_the_databases_timeouts_are_timeout_errors() {
    let error = backend(laravel::Error::from(sqlx::Error::PoolTimedOut));
    assert_eq!(error.code(), ErrorCode::Timeout, "{error}");
    assert!(
        std::error::Error::source(&error).is_some(),
        "the cause is kept"
    );
    let error = backend(laravel::Error::from(sqlx::Error::RowNotFound));
    assert_eq!(error.code(), ErrorCode::Backend, "{error}");
}

/// Runs `blocked` while another task holds a transaction on the store's connection that has
/// locked `run`'s row (on SQLite, the connection itself, as a transaction can't lock a row),
/// and returns what `blocked` returned.
async fn while_locked<T>(store: &LaravelStore, run: &Run, blocked: impl Future<Output = T>) -> T {
    let (locked, is_locked) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let holder = {
        let store = store.clone();
        let (tenant, id) = (run.tenant_id.to_string(), run.id.to_string());
        tokio::spawn(async move {
            store
                .connection
                .transaction(async |tx| {
                    let (tenant, id) = (tenant.as_str(), id.as_str());
                    match store.dialect() {
                        Dialect::Postgres | Dialect::MySql => db::query!(
                            tx,
                            "SELECT id FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id} \
                             FOR UPDATE"
                        ),
                        Dialect::Sqlite => db::query!(
                            tx,
                            "SELECT id FROM krusta_runs WHERE tenant_id = {tenant} AND id = {id}"
                        ),
                    }
                    .select_one()
                    .await?;
                    let _ = locked.send(());
                    let _ = released.await;
                    Ok(())
                })
                .await
        })
    };
    is_locked.await.expect("the holder locked the run");
    let outcome = blocked.await;
    let _ = release.send(());
    holder
        .await
        .expect("the holder ran")
        .expect("the holder's transaction");
    outcome
}

/// A write that waits on a row lock past the database's own lock or statement timeout
/// fails with `timeout`.
async fn a_lock_wait_past_its_timeout_is_a_timeout(db: TestDb) {
    let store = &db.store;
    let pending = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&pending).await.unwrap();
    let mut running = pending.clone();
    running.transition(RunStatus::Running).unwrap();
    let error = while_locked(
        store,
        &pending,
        store.transition_run(
            &TenantId::local(),
            &pending.id,
            RunStatus::Pending,
            &running,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Timeout, "{error}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_postgres_cancels_is_a_timeout() {
    if let Some(db) =
        postgres_initialized(Tables::Current, Some("SET statement_timeout = 300")).await
    {
        a_lock_wait_past_its_timeout_is_a_timeout(db).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mysql_lock_wait_timeout_is_a_timeout() {
    for env in [MYSQL_ENV, MARIADB_ENV] {
        let initialize = Some("SET SESSION innodb_lock_wait_timeout = 1");
        if let Some(db) = mysql_with(env, Tables::Current, initialize).await {
            a_lock_wait_past_its_timeout_is_a_timeout(db).await;
        }
    }
}

/// With its only connection held by another task, the store fails with `timeout` once
/// `acquire_timeout` passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_past_the_acquire_timeout_is_a_timeout() {
    let db = sqlite_configured(Tables::Current, |config| {
        config
            .max_connections(1)
            .acquire_timeout(300.milliseconds())
    })
    .await;
    let store = &db.store;
    let run = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&run).await.unwrap();
    let error = while_locked(store, &run, store.get_run(&TenantId::local(), &run.id))
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Timeout, "{error}");
    db.drop().await;
}

/// A write that finds the SQLite database still locked by another connection after the
/// busy timeout fails with `timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_still_busy_after_its_busy_timeout_is_a_timeout() {
    let db = sqlite_configured(Tables::Current, |config| {
        config.initialize(sqlx::AssertSqlSafe("PRAGMA busy_timeout = 200"))
    })
    .await;
    let Cleanup::File(path) = &db.cleanup else {
        panic!("a SQLite test database is a file");
    };
    let other = manager()
        .connect(ConnectionConfig::new(format!(
            "sqlite://{}",
            path.display()
        )))
        .unwrap();
    let store = &db.store;
    let pending = Run::for_agent(AgentId::try_from("support").unwrap());
    store.put_run(&pending).await.unwrap();
    let mut running = pending.clone();
    running.transition(RunStatus::Running).unwrap();
    let (locked, is_locked) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let holder = tokio::spawn({
        let other = other.clone();
        async move {
            other
                .transaction(async |tx| {
                    // A write takes the database's write lock until the transaction ends.
                    db::query!(tx, "UPDATE krusta_runs SET body = body")
                        .statement()
                        .await?;
                    let _ = locked.send(());
                    let _ = released.await;
                    Ok(())
                })
                .await
        }
    });
    is_locked.await.expect("the holder locked the database");
    let error = store
        .transition_run(
            &TenantId::local(),
            &pending.id,
            RunStatus::Pending,
            &running,
        )
        .await
        .unwrap_err();
    let _ = release.send(());
    holder
        .await
        .expect("the holder ran")
        .expect("the holder's transaction");
    other.close().await;
    assert_eq!(error.code(), ErrorCode::Timeout, "{error}");
    db.drop().await;
}
