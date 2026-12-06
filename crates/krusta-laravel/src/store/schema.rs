//! Tables of `LaravelStore`: threads, messages, runs, checkpoints and queued-run records.
//!
//! The package migrations in `database/migrations` call [`create_tables`] and
//! [`create_queued_runs_table`]; tests call them directly on a connection made without an
//! app. A released migration never changes, so a table added later gets its own statements
//! and its own migration.
//!
//! Every statement uses `IF NOT EXISTS`, so the migration also runs on a PostgreSQL
//! database where `krusta-postgres` already created the same tables. Timestamps are integer
//! milliseconds everywhere.

use laravel::db::{AnyConnection, Driver};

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
