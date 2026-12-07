//! Tables of `LaravelStore`: threads, messages, runs, checkpoints, queued-run records,
//! resources, run claims, named leases and the run journal.
//!
//! The package migrations in `database/migrations` call [`create_tables`],
//! [`create_queued_runs_table`], [`add_tenants`], [`create_run_claims_tables`],
//! [`add_checkpoint_journal_fields`] and [`create_run_journal_table`]; tests call them
//! directly on a connection made without an app. A released migration never changes, so a
//! table added later gets its own statements and its own migration.
//!
//! [`create_tables`], [`create_queued_runs_table`], [`create_run_claims_tables`] and
//! [`create_run_journal_table`] use `IF NOT EXISTS` and [`add_tenants`] skips tables that
//! already have tenants, so the migrations also run on a PostgreSQL database where
//! `krusta-postgres` already created the same tables. Timestamps are integer milliseconds
//! everywhere.

use krusta_core::id::TenantId;
use krusta_core::{Error, ErrorCode};
use laravel::db::{self, AnyConnection, AnyTransaction, Driver};

/// Same tables and column types as `krusta-postgres`, so an app can switch between the two
/// stores on one database.
const POSTGRES: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_threads (
        id           TEXT PRIMARY KEY,
        resource_id  TEXT NOT NULL,
        title        TEXT,
        metadata     JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at   BIGINT NOT NULL,
        next_message BIGINT NOT NULL DEFAULT 0,
        owner        JSONB
    )",
    // Adopts `krusta_threads` created by a `krusta-postgres` release without owners.
    "ALTER TABLE krusta_threads ADD COLUMN IF NOT EXISTS owner JSONB",
    "CREATE INDEX IF NOT EXISTS krusta_threads_resource_idx
        ON krusta_threads (resource_id, created_at DESC, id)",
    "CREATE TABLE IF NOT EXISTS krusta_messages (
        thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
        position  BIGINT NOT NULL,
        body      JSONB NOT NULL,
        PRIMARY KEY (thread_id, position)
    )",
    "CREATE TABLE IF NOT EXISTS krusta_runs (
        id   TEXT PRIMARY KEY,
        body JSONB NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS krusta_checkpoints (
        run_id     TEXT NOT NULL,
        seq        BIGINT NOT NULL CHECK (seq >= 0),
        state      JSONB NOT NULL,
        created_at BIGINT NOT NULL,
        PRIMARY KEY (run_id, seq)
    )",
];

/// MySQL and MariaDB cannot index a `TEXT` primary key, so ids are `VARCHAR(255)`. Ids use a
/// binary collation: Krusta ids are case-sensitive and sort by bytes, like on the other
/// databases.
const MYSQL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_threads (
        id           VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
        resource_id  VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        title        TEXT,
        metadata     JSON NOT NULL,
        created_at   BIGINT NOT NULL,
        next_message BIGINT NOT NULL DEFAULT 0,
        owner        JSON,
        INDEX krusta_threads_resource_idx (resource_id, created_at DESC, id)
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
    "CREATE TABLE IF NOT EXISTS krusta_messages (
        thread_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        position  BIGINT NOT NULL,
        body      JSON NOT NULL,
        PRIMARY KEY (thread_id, position),
        CONSTRAINT krusta_messages_thread_fk FOREIGN KEY (thread_id)
            REFERENCES krusta_threads (id) ON DELETE CASCADE
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
    "CREATE TABLE IF NOT EXISTS krusta_runs (
        id   VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
        body JSON NOT NULL
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
    "CREATE TABLE IF NOT EXISTS krusta_checkpoints (
        run_id     VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        seq        BIGINT NOT NULL CHECK (seq >= 0),
        state      JSON NOT NULL,
        created_at BIGINT NOT NULL,
        PRIMARY KEY (run_id, seq)
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
];

/// Same tables as `krusta-sqlite` (JSON as `TEXT`), plus `next_message`. `owner` is the
/// thread's owner (a `Principal`) as JSON, NULL when it has none.
const SQLITE: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_threads (
        id           TEXT PRIMARY KEY NOT NULL,
        resource_id  TEXT NOT NULL,
        title        TEXT,
        metadata     TEXT NOT NULL DEFAULT '{}',
        created_at   INTEGER NOT NULL,
        next_message INTEGER NOT NULL DEFAULT 0,
        owner        TEXT
    ) STRICT",
    "CREATE INDEX IF NOT EXISTS krusta_threads_resource_idx
        ON krusta_threads (resource_id, created_at DESC, id)",
    "CREATE TABLE IF NOT EXISTS krusta_messages (
        thread_id TEXT NOT NULL REFERENCES krusta_threads (id) ON DELETE CASCADE,
        position  INTEGER NOT NULL,
        body      TEXT NOT NULL,
        PRIMARY KEY (thread_id, position)
    ) STRICT",
    "CREATE TABLE IF NOT EXISTS krusta_runs (
        id   TEXT PRIMARY KEY NOT NULL,
        body TEXT NOT NULL
    ) STRICT",
    "CREATE TABLE IF NOT EXISTS krusta_checkpoints (
        run_id     TEXT NOT NULL,
        seq        INTEGER NOT NULL CHECK (seq >= 0),
        state      TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (run_id, seq)
    ) STRICT",
];

/// `krusta_queued_runs`: one opaque JSON record (`QueuedRun`) per run id. Independent of
/// `krusta_runs`, like `krusta_checkpoints`: no foreign key, so a record may exist without
/// its run and is never deleted with it.
const POSTGRES_QUEUED_RUNS: &[&str] = &["CREATE TABLE IF NOT EXISTS krusta_queued_runs (
        run_id TEXT PRIMARY KEY,
        body   JSONB NOT NULL
    )"];

const MYSQL_QUEUED_RUNS: &[&str] = &["CREATE TABLE IF NOT EXISTS krusta_queued_runs (
        run_id VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
        body   JSON NOT NULL
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4"];

const SQLITE_QUEUED_RUNS: &[&str] = &["CREATE TABLE IF NOT EXISTS krusta_queued_runs (
        run_id TEXT PRIMARY KEY NOT NULL,
        body   TEXT NOT NULL
    ) STRICT"];

/// Run claims and named leases (RFC 0012) on PostgreSQL: the tables of `krusta-postgres`
/// store schema 5, recorded in `krusta_schema_versions`.
const POSTGRES_RUN_CLAIMS: &str = include_str!("sql/postgres_run_claims.sql");

/// Run claims and named leases on MySQL and MariaDB. Ids and tenants have the types of the
/// `krusta_runs` key they reference. MySQL has no partial index, so the index that
/// recovery reads leads with `released`; MySQL also has no `CREATE INDEX IF NOT EXISTS`,
/// so it is part of the table.
const MYSQL_RUN_CLAIMS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_run_claims (
        tenant_id  VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        run_id     VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        owner      VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        generation BIGINT NOT NULL CHECK (generation >= 1),
        expires_at BIGINT NOT NULL,
        takeovers  BIGINT NOT NULL CHECK (takeovers >= 0),
        released   BOOLEAN NOT NULL,
        PRIMARY KEY (tenant_id, run_id),
        INDEX krusta_run_claims_lapsed (released, expires_at),
        CONSTRAINT krusta_run_claims_run_fk FOREIGN KEY (tenant_id, run_id)
            REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
    "CREATE TABLE IF NOT EXISTS krusta_leases (
        name       VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
        owner      VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        expires_at BIGINT NOT NULL
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4",
];

/// Run claims and named leases on SQLite: the tables of `krusta-sqlite` (schema 5).
const SQLITE_RUN_CLAIMS: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS krusta_run_claims (
        tenant_id  TEXT NOT NULL,
        run_id     TEXT NOT NULL,
        owner      TEXT NOT NULL,
        generation INTEGER NOT NULL CHECK (generation >= 1),
        expires_at INTEGER NOT NULL,
        takeovers  INTEGER NOT NULL CHECK (takeovers >= 0),
        released   INTEGER NOT NULL CHECK (released IN (0, 1)),
        PRIMARY KEY (tenant_id, run_id),
        FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
    ) STRICT",
    "CREATE INDEX IF NOT EXISTS krusta_run_claims_lapsed ON krusta_run_claims (expires_at)
        WHERE released = 0",
    "CREATE TABLE IF NOT EXISTS krusta_leases (
        name       TEXT NOT NULL PRIMARY KEY,
        owner      TEXT NOT NULL,
        expires_at INTEGER NOT NULL
    ) STRICT",
];

/// Creates `krusta_run_claims` and `krusta_leases` for the connection's driver, unless they
/// exist. Needs the tenant keys of [`add_tenants`], which the claims reference.
pub(crate) async fn create_run_claims_tables(connection: &AnyConnection) -> laravel::Result<()> {
    match connection.driver() {
        Driver::Postgres => {
            connection
                .transaction(async |tx| {
                    // The lock `krusta-postgres` holds while it migrates, as in
                    // [`add_tenants`].
                    tx.query("SELECT pg_advisory_xact_lock(118139340944481)")
                        .statement()
                        .await?;
                    tx.query(POSTGRES_RUN_CLAIMS).unprepared().await?;
                    Ok(())
                })
                .await
        }
        Driver::Sqlite => {
            connection
                .transaction(async |tx| {
                    for statement in SQLITE_RUN_CLAIMS {
                        tx.query(*statement).statement().await?;
                    }
                    Ok(())
                })
                .await
        }
        Driver::MySql | Driver::MariaDb => run(connection, MYSQL_RUN_CLAIMS).await,
    }
}

/// Checkpoint journal fields (RFC 0012) on PostgreSQL: the columns of `krusta-postgres`
/// store schema 6, which it also records in `krusta_schema_versions`.
const POSTGRES_CHECKPOINT_JOURNAL: &str = include_str!("sql/postgres_checkpoint_journal.sql");

/// Checkpoint journal fields on SQLite: the columns of `krusta-sqlite` (schema 7).
const SQLITE_CHECKPOINT_JOURNAL: [&str; 2] = [
    "ALTER TABLE krusta_checkpoints ADD COLUMN journal_seq INTEGER CHECK (journal_seq >= 0)",
    "ALTER TABLE krusta_checkpoints ADD COLUMN state_version INTEGER NOT NULL DEFAULT 0
        CHECK (state_version BETWEEN 0 AND 4294967295)",
];

/// Checkpoint journal fields on MySQL and MariaDB: each column with the statement that adds
/// it.
pub(super) const MYSQL_CHECKPOINT_JOURNAL: [(&str, &str); 2] = [
    (
        "journal_seq",
        "ALTER TABLE krusta_checkpoints ADD COLUMN journal_seq BIGINT NULL \
         CHECK (journal_seq >= 0)",
    ),
    (
        "state_version",
        "ALTER TABLE krusta_checkpoints ADD COLUMN state_version BIGINT NOT NULL DEFAULT 0 \
         CHECK (state_version BETWEEN 0 AND 4294967295)",
    ),
];

/// Adds `journal_seq` and `state_version` to `krusta_checkpoints` for the connection's
/// driver, unless they exist. Existing checkpoints get no journal position and state
/// version 0.
pub(crate) async fn add_checkpoint_journal_fields(
    connection: &AnyConnection,
) -> laravel::Result<()> {
    match connection.driver() {
        Driver::Postgres => {
            connection
                .transaction(async |tx| {
                    // The lock `krusta-postgres` holds while it migrates, as in
                    // [`add_tenants`].
                    tx.query("SELECT pg_advisory_xact_lock(118139340944481)")
                        .statement()
                        .await?;
                    tx.query(POSTGRES_CHECKPOINT_JOURNAL).unprepared().await?;
                    Ok(())
                })
                .await
        }
        Driver::Sqlite => {
            connection
                .transaction(async |tx| {
                    let found = tx
                        .query(
                            "SELECT 1 FROM pragma_table_info('krusta_checkpoints') \
                             WHERE name = 'journal_seq'",
                        )
                        .select_one()
                        .await?;
                    if found.is_none() {
                        for statement in SQLITE_CHECKPOINT_JOURNAL {
                            tx.query(statement).statement().await?;
                        }
                    }
                    Ok(())
                })
                .await
        }
        Driver::MySql | Driver::MariaDb => {
            for (column, statement) in MYSQL_CHECKPOINT_JOURNAL {
                if !mysql_has_column(connection, "krusta_checkpoints", column).await? {
                    connection.query(statement).statement().await?;
                }
            }
            Ok(())
        }
    }
}

/// The run journal (RFC 0012) on PostgreSQL: the table of `krusta-postgres` store schema 7,
/// which it also records in `krusta_schema_versions`.
const POSTGRES_RUN_JOURNAL: &str = include_str!("sql/postgres_run_journal.sql");

/// The run journal on MySQL and MariaDB. Ids and tenants have the types of the
/// `krusta_runs` key they reference. `usage` is a reserved word there, so it is quoted.
const MYSQL_RUN_JOURNAL: &str = "CREATE TABLE IF NOT EXISTS krusta_steps (
        tenant_id   VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        run_id      VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        seq         BIGINT NOT NULL CHECK (seq >= 0),
        kind        JSON NOT NULL,
        state       JSON NOT NULL,
        attempt     BIGINT NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
        started_at  BIGINT NOT NULL,
        finished_at BIGINT NULL,
        `usage`     JSON NULL,
        PRIMARY KEY (tenant_id, run_id, seq),
        CONSTRAINT krusta_steps_run_fk FOREIGN KEY (tenant_id, run_id)
            REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4";

/// The run journal on SQLite: the table of `krusta-sqlite` (schema 9), JSON as `TEXT`.
const SQLITE_RUN_JOURNAL: &str = "CREATE TABLE IF NOT EXISTS krusta_steps (
        tenant_id   TEXT NOT NULL,
        run_id      TEXT NOT NULL,
        seq         INTEGER NOT NULL CHECK (seq >= 0),
        kind        TEXT NOT NULL,
        state       TEXT NOT NULL,
        attempt     INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
        started_at  INTEGER NOT NULL,
        finished_at INTEGER,
        usage       TEXT,
        PRIMARY KEY (tenant_id, run_id, seq),
        FOREIGN KEY (tenant_id, run_id) REFERENCES krusta_runs (tenant_id, id) ON DELETE CASCADE
    ) STRICT";

/// Creates `krusta_steps`, the run journal, for the connection's driver, unless it exists.
/// Needs the tenant keys of [`add_tenants`], which the steps reference.
pub(crate) async fn create_run_journal_table(connection: &AnyConnection) -> laravel::Result<()> {
    match connection.driver() {
        Driver::Postgres => {
            connection
                .transaction(async |tx| {
                    // The lock `krusta-postgres` holds while it migrates, as in
                    // [`add_tenants`].
                    tx.query("SELECT pg_advisory_xact_lock(118139340944481)")
                        .statement()
                        .await?;
                    tx.query(POSTGRES_RUN_JOURNAL).unprepared().await?;
                    Ok(())
                })
                .await
        }
        Driver::Sqlite => run(connection, &[SQLITE_RUN_JOURNAL]).await,
        Driver::MySql | Driver::MariaDb => run(connection, &[MYSQL_RUN_JOURNAL]).await,
    }
}

/// Creates the tables of the first migration (threads, messages, runs and checkpoints) for
/// the connection's driver, unless they exist.
pub(crate) async fn create_tables(connection: &AnyConnection) -> laravel::Result<()> {
    let statements = match connection.driver() {
        Driver::Postgres => POSTGRES,
        Driver::MySql | Driver::MariaDb => MYSQL,
        Driver::Sqlite => SQLITE,
    };
    run(connection, statements).await
}

/// Creates `krusta_queued_runs` for the connection's driver, unless it exists.
pub(crate) async fn create_queued_runs_table(connection: &AnyConnection) -> laravel::Result<()> {
    let statements = match connection.driver() {
        Driver::Postgres => POSTGRES_QUEUED_RUNS,
        Driver::MySql | Driver::MariaDb => MYSQL_QUEUED_RUNS,
        Driver::Sqlite => SQLITE_QUEUED_RUNS,
    };
    run(connection, statements).await
}

async fn run(connection: &AnyConnection, statements: &[&'static str]) -> laravel::Result<()> {
    for statement in statements {
        connection.query(*statement).statement().await?;
    }
    Ok(())
}

/// Tables whose `tenant_id` [`add_tenants`] computed from stored owners, bodies and
/// contexts (messages take their thread's).
const MIGRATED_TENANT_TABLES: [&str; 4] = [
    "krusta_threads",
    "krusta_runs",
    "krusta_checkpoints",
    "krusta_queued_runs",
];

/// The tenant migration of PostgreSQL: the one of `krusta-postgres`, which also records it
/// in `krusta_schema_versions`.
const POSTGRES_TENANT: &str = include_str!("sql/postgres_tenant.sql");

/// The tenant migration of SQLite: the one of `krusta-sqlite`, keeping `next_message`.
const SQLITE_TENANT: &str = include_str!("sql/sqlite_tenant.sql");

/// Keys every table by tenant (RFC 0011) and creates `krusta_resources`, moving existing
/// rows to the tenant recorded in their owner or context, or `default`. Skips tables that
/// already have tenants, such as tables migrated by `krusta-postgres`.
///
/// On PostgreSQL and SQLite it runs in one transaction and checks every tenant it wrote
/// before committing, so a stored tenant that [`TenantId`] rejects fails the migration and
/// changes nothing. MySQL and MariaDB commit each DDL statement, so there it checks the
/// tenants before changing anything, and every step is skipped when already done: after a
/// failure the migration runs again from where it stopped.
pub(crate) async fn add_tenants(connection: &AnyConnection) -> laravel::Result<()> {
    match connection.driver() {
        Driver::Postgres => {
            connection
                .transaction(async |tx| {
                    // The lock `krusta-postgres` holds while it migrates (`0x6b72_7573_7461`),
                    // so the two never migrate the same tables at once.
                    tx.query("SELECT pg_advisory_xact_lock(118139340944481)")
                        .statement()
                        .await?;
                    if !has_tenants(tx).await? {
                        tx.query(POSTGRES_TENANT).unprepared().await?;
                        check_migrated_tenants(tx).await?;
                    }
                    Ok(())
                })
                .await
        }
        Driver::Sqlite => {
            connection
                .transaction(async |tx| {
                    if !has_tenants(tx).await? {
                        check_no_foreign_keys_into_krusta(tx).await?;
                        tx.query(SQLITE_TENANT).unprepared().await?;
                        check_migrated_tenants(tx).await?;
                    }
                    Ok(())
                })
                .await
        }
        Driver::MySql | Driver::MariaDb => add_tenants_mysql(connection).await,
    }
}

/// Whether `krusta_threads` already has a `tenant_id` column.
async fn has_tenants(tx: &mut AnyTransaction<'_>) -> laravel::Result<bool> {
    let query = match tx.driver() {
        Driver::Postgres => tx.query(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() \
             AND table_name = 'krusta_threads' AND column_name = 'tenant_id'",
        ),
        Driver::Sqlite => {
            tx.query("SELECT 1 FROM pragma_table_info('krusta_threads') WHERE name = 'tenant_id'")
        }
        Driver::MySql | Driver::MariaDb => tx.query(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() \
             AND table_name = 'krusta_threads' AND column_name = 'tenant_id'",
        ),
    };
    Ok(query.select_one().await?.is_some())
}

/// Fails when an application table has a foreign key into a `krusta_` table. The SQLite
/// migration drops and rebuilds those tables, which would delete application rows that
/// cascade from them, or leave keys that no longer point at a unique column; the operator
/// drops such keys first and migrates again.
async fn check_no_foreign_keys_into_krusta(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    let found = tx
        .query(
            "SELECT m.name, f.\"table\" FROM sqlite_master AS m, \
             pragma_foreign_key_list(m.name) AS f \
             WHERE m.type = 'table' AND m.name NOT LIKE 'krusta\\_%' ESCAPE '\\' \
               AND f.\"table\" LIKE 'krusta\\_%' ESCAPE '\\' LIMIT 1",
        )
        .select_one()
        .await?;
    let Some(row) = found else {
        return Ok(());
    };
    let (table, target): (String, String) = (row.try_get(0)?, row.try_get(1)?);
    Err(Error::new(
        ErrorCode::Backend,
        format!(
            "cannot migrate to tenants: table {table} has a foreign key into {target}, which \
             the migration rebuilds; drop the key and migrate again"
        ),
    )
    .into())
}

/// Checks every tenant id the migration wrote. Earlier releases stored tenants as free-form
/// strings; a row moved to a tenant that [`TenantId`] rejects could never be read, so the
/// migration fails instead, naming the table and value, for the operator to fix the stored
/// owner and migrate again.
async fn check_migrated_tenants(tx: &mut AnyTransaction<'_>) -> laravel::Result<()> {
    for table in MIGRATED_TENANT_TABLES {
        let rows = tx
            .query(db::sqlx::AssertSqlSafe(format!(
                "SELECT DISTINCT tenant_id FROM {table}"
            )))
            .select()
            .await?;
        for row in &rows {
            check_tenant(&row.try_get::<String>(0)?, table)?;
        }
    }
    Ok(())
}

/// `backend` when `tenant`, read from `table` or computed for it, is not a [`TenantId`].
fn check_tenant(tenant: &str, table: &str) -> laravel::Result<()> {
    match TenantId::try_from(tenant) {
        Ok(_) => Ok(()),
        Err(err) => Err(Error::new(
            ErrorCode::Backend,
            format!(
                "cannot migrate {table} to tenants: `{tenant}`, recorded in an earlier owner, \
                 context or run body, is not a valid tenant id; fix it and migrate again"
            ),
        )
        .with_source(err)
        .into()),
    }
}

/// MySQL and MariaDB: the tenant each table's rows move to, computed as the updates of
/// [`MYSQL_MOVE_ROWS`] compute it, for [`add_tenants_mysql`] to check before it changes
/// anything. `JSON_VALUE` reads a JSON `null` as SQL `NULL`, like `->>` on PostgreSQL.
const MYSQL_TENANTS: [(&str, &str); 3] = [
    (
        "krusta_threads",
        "SELECT DISTINCT JSON_VALUE(owner, '$.tenant_id') FROM krusta_threads \
         WHERE JSON_TYPE(owner) = 'OBJECT' AND NOT JSON_CONTAINS_PATH(owner, 'one', '$.type') \
           AND JSON_VALUE(owner, '$.tenant_id') IS NOT NULL",
    ),
    (
        "krusta_runs",
        "SELECT DISTINCT tenant FROM (
            SELECT CASE WHEN JSON_TYPE(JSON_EXTRACT(body, '$.owner')) = 'OBJECT'
                              AND NOT JSON_CONTAINS_PATH(body, 'one', '$.owner.type')
                        THEN COALESCE(JSON_VALUE(body, '$.owner.tenant_id'),
                                      JSON_VALUE(body, '$.tenant_id'))
                        ELSE JSON_VALUE(body, '$.tenant_id') END AS tenant
            FROM krusta_runs
        ) AS runs WHERE tenant IS NOT NULL",
    ),
    (
        "krusta_queued_runs",
        "SELECT DISTINCT tenant FROM (
            SELECT CASE WHEN JSON_TYPE(JSON_EXTRACT(body, '$.context')) = 'OBJECT'
                              AND NOT JSON_CONTAINS_PATH(body, 'one', '$.context.caller')
                              AND JSON_CONTAINS_PATH(body, 'one', '$.context.user_id',
                                                     '$.context.tenant_id')
                        THEN JSON_VALUE(body, '$.context.tenant_id')
                        ELSE JSON_VALUE(body, '$.context.caller.scope.tenant_id') END AS tenant
            FROM krusta_queued_runs
        ) AS queued WHERE tenant IS NOT NULL",
    ),
];

/// MySQL and MariaDB: `tenant_id` for each table, `default` for the rows already there.
/// The default goes at the end of the migration, so every later write names its tenant.
pub(super) const MYSQL_ADD_COLUMNS: [(&str, &str); 5] = [
    (
        "krusta_threads",
        "ALTER TABLE krusta_threads ADD COLUMN tenant_id \
         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default'",
    ),
    (
        "krusta_messages",
        "ALTER TABLE krusta_messages ADD COLUMN tenant_id \
         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default'",
    ),
    (
        "krusta_runs",
        "ALTER TABLE krusta_runs ADD COLUMN tenant_id \
         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default'",
    ),
    (
        "krusta_checkpoints",
        "ALTER TABLE krusta_checkpoints ADD COLUMN tenant_id \
         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default'",
    ),
    (
        "krusta_queued_runs",
        "ALTER TABLE krusta_queued_runs ADD COLUMN tenant_id \
         VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT 'default'",
    ),
];

/// MySQL and MariaDB: moves rows to their tenant, with the rules of the PostgreSQL
/// migration (`sql/postgres_tenant.sql`). Each update touches only rows that move or
/// change and writes the same values when run again, so a migration that failed after
/// them can run them again until the threads key changes. No assignment reads a column
/// that an earlier one of the same `SET` wrote.
pub(super) const MYSQL_MOVE_ROWS: [&str; 5] = [
    "UPDATE krusta_threads SET
        tenant_id = COALESCE(JSON_VALUE(owner, '$.tenant_id'), 'default'),
        owner = CASE WHEN JSON_VALUE(owner, '$.user_id') IS NOT NULL
                     THEN JSON_OBJECT('type', 'user', 'user_id', JSON_VALUE(owner, '$.user_id'))
                     END
    WHERE JSON_TYPE(owner) = 'OBJECT' AND NOT JSON_CONTAINS_PATH(owner, 'one', '$.type')",
    "UPDATE krusta_messages AS m JOIN krusta_threads AS t ON t.id = m.thread_id
    SET m.tenant_id = t.tenant_id WHERE m.tenant_id <> t.tenant_id",
    "UPDATE krusta_runs AS r JOIN (
        SELECT id, earlier,
            CASE WHEN earlier
                 THEN COALESCE(JSON_VALUE(body, '$.owner.tenant_id'),
                               JSON_VALUE(body, '$.tenant_id'), 'default')
                 ELSE COALESCE(JSON_VALUE(body, '$.tenant_id'), 'default') END AS tenant
        FROM (
            SELECT id, body,
                COALESCE(JSON_TYPE(JSON_EXTRACT(body, '$.owner')) = 'OBJECT'
                         AND NOT JSON_CONTAINS_PATH(body, 'one', '$.owner.type'), FALSE)
                    AS earlier
            FROM krusta_runs
        ) AS runs
    ) AS m ON m.id = r.id
    SET r.tenant_id = m.tenant,
        r.body = CASE WHEN m.earlier
                      THEN JSON_SET(r.body, '$.tenant_id', m.tenant, '$.owner',
                               CASE WHEN JSON_VALUE(r.body, '$.owner.user_id') IS NOT NULL
                                    THEN JSON_OBJECT('type', 'user', 'user_id',
                                                     JSON_VALUE(r.body, '$.owner.user_id'))
                                    END)
                      WHEN JSON_TYPE(r.body) = 'OBJECT'
                      THEN JSON_SET(r.body, '$.tenant_id', m.tenant)
                      ELSE r.body END
    WHERE m.earlier OR CAST(m.tenant AS BINARY) <> 'default'",
    // Run ids are still unique: the runs key changes after this.
    "UPDATE krusta_checkpoints AS c JOIN krusta_runs AS r ON r.id = c.run_id
    SET c.tenant_id = r.tenant_id WHERE c.tenant_id <> r.tenant_id",
    "UPDATE krusta_queued_runs AS q JOIN (
        SELECT run_id, earlier,
            CASE WHEN earlier
                 THEN COALESCE(JSON_VALUE(body, '$.context.tenant_id'), 'default')
                 ELSE COALESCE(JSON_VALUE(body, '$.context.caller.scope.tenant_id'), 'default')
                 END AS tenant
        FROM (
            SELECT run_id, body,
                COALESCE(JSON_TYPE(JSON_EXTRACT(body, '$.context')) = 'OBJECT'
                         AND NOT JSON_CONTAINS_PATH(body, 'one', '$.context.caller')
                         AND JSON_CONTAINS_PATH(body, 'one', '$.context.user_id',
                                                '$.context.tenant_id'), FALSE) AS earlier
            FROM krusta_queued_runs
        ) AS queued
    ) AS m ON m.run_id = q.run_id
    SET q.tenant_id = m.tenant,
        q.body = CASE WHEN m.earlier
                      THEN JSON_SET(
                               JSON_REMOVE(q.body, '$.context.user_id', '$.context.tenant_id'),
                               '$.context.caller',
                               JSON_OBJECT(
                                   'principal',
                                   CASE WHEN JSON_VALUE(q.body, '$.context.user_id') IS NOT NULL
                                        THEN JSON_OBJECT('type', 'user', 'user_id',
                                                 JSON_VALUE(q.body, '$.context.user_id'))
                                        END,
                                   'scope', JSON_OBJECT('tenant_id', m.tenant),
                                   'roles', JSON_ARRAY()))
                      ELSE q.body END
    WHERE m.earlier OR CAST(m.tenant AS BINARY) <> 'default'",
];

/// MySQL and MariaDB: the new primary key of each table, with what changes alongside it in
/// the same (atomic) statement. Messages lose their foreign key first
/// ([`add_tenants_mysql`]), since the threads key it points at changes.
pub(super) const MYSQL_NEW_KEYS: [(&str, &str); 5] = [
    (
        "krusta_threads",
        "ALTER TABLE krusta_threads DROP PRIMARY KEY, ADD PRIMARY KEY (tenant_id, id), \
         DROP INDEX krusta_threads_resource_idx, \
         ADD INDEX krusta_threads_resource_idx (tenant_id, resource_id, created_at DESC, id)",
    ),
    (
        "krusta_messages",
        "ALTER TABLE krusta_messages DROP PRIMARY KEY, \
         ADD PRIMARY KEY (tenant_id, thread_id, position), \
         ADD CONSTRAINT krusta_messages_thread_fk FOREIGN KEY (tenant_id, thread_id) \
             REFERENCES krusta_threads (tenant_id, id) ON DELETE CASCADE",
    ),
    (
        "krusta_runs",
        "ALTER TABLE krusta_runs DROP PRIMARY KEY, ADD PRIMARY KEY (tenant_id, id)",
    ),
    (
        "krusta_checkpoints",
        "ALTER TABLE krusta_checkpoints DROP PRIMARY KEY, ADD PRIMARY KEY (tenant_id, run_id, seq)",
    ),
    (
        "krusta_queued_runs",
        "ALTER TABLE krusta_queued_runs DROP PRIMARY KEY, ADD PRIMARY KEY (tenant_id, run_id)",
    ),
];

/// MySQL and MariaDB: drops the defaults that [`MYSQL_ADD_COLUMNS`] added.
const MYSQL_DROP_DEFAULTS: [&str; 5] = [
    "ALTER TABLE krusta_threads ALTER COLUMN tenant_id DROP DEFAULT",
    "ALTER TABLE krusta_messages ALTER COLUMN tenant_id DROP DEFAULT",
    "ALTER TABLE krusta_runs ALTER COLUMN tenant_id DROP DEFAULT",
    "ALTER TABLE krusta_checkpoints ALTER COLUMN tenant_id DROP DEFAULT",
    "ALTER TABLE krusta_queued_runs ALTER COLUMN tenant_id DROP DEFAULT",
];

/// Resources (RFC 0011), keyed by tenant, owner key (empty for no owner) and id; the body
/// is the JSON `Resource`. An owner key is at most 261 characters (`user:` and a user id),
/// and `utf8mb4` takes 4 bytes a character: with `VARCHAR(255)` tenants and ids the key
/// would be 3084 bytes, over `InnoDB`'s 3072-byte limit. Ids and tenants are ASCII (at
/// most 128 characters), so the key is 1300 bytes.
const MYSQL_RESOURCES: &str = "CREATE TABLE IF NOT EXISTS krusta_resources (
        tenant_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        owner_key VARCHAR(261) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
        id        VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
        body      JSON NOT NULL,
        PRIMARY KEY (tenant_id, owner_key, id)
    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4";

/// [`add_tenants`] on MySQL and MariaDB, where each DDL statement commits: checks the
/// tenants first, then runs each step unless the catalog shows it done.
async fn add_tenants_mysql(connection: &AnyConnection) -> laravel::Result<()> {
    check_mysql_tenants(connection).await?;
    mysql_move_rows(connection).await?;
    mysql_key_by_tenant(connection).await?;
    for sql in MYSQL_DROP_DEFAULTS {
        connection.query(sql).statement().await?;
    }
    connection.query(MYSQL_RESOURCES).statement().await?;
    connection
        .transaction(async |tx| check_migrated_tenants(tx).await)
        .await
}

/// Checks the tenants that [`MYSQL_MOVE_ROWS`] would write, before anything changes.
async fn check_mysql_tenants(connection: &AnyConnection) -> laravel::Result<()> {
    for (table, sql) in MYSQL_TENANTS {
        for row in &connection.query(sql).select().await? {
            check_tenant(&row.try_get::<String>(0)?, table)?;
        }
    }
    Ok(())
}

/// Adds the missing `tenant_id` columns and moves rows to their tenant.
async fn mysql_move_rows(connection: &AnyConnection) -> laravel::Result<()> {
    for (table, sql) in MYSQL_ADD_COLUMNS {
        if !mysql_has_tenant_column(connection, table).await? {
            connection.query(sql).statement().await?;
        }
    }
    // Every move finishes before the first key changes, and ids are unique only until then:
    // once threads are keyed by tenant, moving again could follow an id into another tenant.
    if !mysql_keyed_by_tenant(connection, "krusta_threads").await? {
        for sql in MYSQL_MOVE_ROWS {
            connection.query(sql).statement().await?;
        }
    }
    Ok(())
}

/// Puts `tenant_id` first in every primary key ([`MYSQL_NEW_KEYS`]), skipping the tables
/// already keyed by tenant. The messages foreign key goes first, since it points at the
/// threads key; the new messages key brings it back.
async fn mysql_key_by_tenant(connection: &AnyConnection) -> laravel::Result<()> {
    if !mysql_keyed_by_tenant(connection, "krusta_messages").await?
        && mysql_has_message_foreign_key(connection).await?
    {
        connection
            .query("ALTER TABLE krusta_messages DROP FOREIGN KEY krusta_messages_thread_fk")
            .statement()
            .await?;
    }
    for (table, sql) in MYSQL_NEW_KEYS {
        if !mysql_keyed_by_tenant(connection, table).await? {
            connection.query(sql).statement().await?;
        }
    }
    Ok(())
}

async fn mysql_has_tenant_column(connection: &AnyConnection, table: &str) -> laravel::Result<bool> {
    mysql_has_column(connection, table, "tenant_id").await
}

/// Whether `table` has `column` on MySQL or MariaDB.
async fn mysql_has_column(
    connection: &AnyConnection,
    table: &str,
    column: &str,
) -> laravel::Result<bool> {
    let found = db::query!(
        connection,
        "SELECT 1 FROM information_schema.columns WHERE table_schema = DATABASE() \
         AND table_name = {table} AND column_name = {column}"
    )
    .select_one()
    .await?;
    Ok(found.is_some())
}

/// Whether `tenant_id` is the first column of `table`'s primary key.
async fn mysql_keyed_by_tenant(connection: &AnyConnection, table: &str) -> laravel::Result<bool> {
    let found = db::query!(
        connection,
        "SELECT 1 FROM information_schema.key_column_usage WHERE table_schema = DATABASE() \
         AND table_name = {table} AND constraint_name = 'PRIMARY' \
         AND ordinal_position = 1 AND column_name = 'tenant_id'"
    )
    .select_one()
    .await?;
    Ok(found.is_some())
}

async fn mysql_has_message_foreign_key(connection: &AnyConnection) -> laravel::Result<bool> {
    let found = connection
        .query(
            "SELECT 1 FROM information_schema.table_constraints \
             WHERE table_schema = DATABASE() AND table_name = 'krusta_messages' \
             AND constraint_name = 'krusta_messages_thread_fk' \
             AND constraint_type = 'FOREIGN KEY'",
        )
        .select_one()
        .await?;
    Ok(found.is_some())
}
