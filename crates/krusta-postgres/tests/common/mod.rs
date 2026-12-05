//! Shared setup: every test gets its own schema in the database named by
//! `KRUSTA_TEST_POSTGRES_URL`, so tests run in parallel and never see each other's rows.

// Test helpers: panicking on a broken setup is the point.
#![allow(dead_code, clippy::unwrap_used)]

use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use krusta_postgres::PgPool;
use krusta_postgres::sqlx;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

pub(crate) const ENV: &str = "KRUSTA_TEST_POSTGRES_URL";

/// Same key as the crate's migration lock, so creating the extension here cannot race
/// with a concurrent `migrate()`.
const MIGRATION_LOCK: i64 = 0x6b72_7573_7461;

/// Makes schema names unique within the process.
static N: AtomicU64 = AtomicU64::new(0);

/// A schema that lives for one test.
pub(crate) struct TestDb {
    admin: PgPool,
    schema: String,
    /// A pool whose `search_path` is the test schema (then `public`, for pgvector).
    pub(crate) pool: PgPool,
}

impl TestDb {
    /// `None` (and a note on stderr) when `KRUSTA_TEST_POSTGRES_URL` is not set.
    #[allow(clippy::print_stderr)]
    pub(crate) async fn new() -> Option<Self> {
        let Ok(url) = std::env::var(ENV) else {
            eprintln!("skipped: set {ENV} to run the Postgres tests");
            return None;
        };
        let admin = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .unwrap();

        // Install pgvector in `public` once, before any test schema is on a search_path:
        // otherwise `CREATE EXTENSION` in `migrate()` would put it in the test schema.
        let mut tx = admin.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MIGRATION_LOCK)
            .execute(&mut *tx)
            .await
            .unwrap();
        sqlx::query("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let schema = format!(
            "krusta_test_{}_{nanos}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(&admin)
            .await
            .unwrap();
        let options = PgConnectOptions::from_str(&url)
            .unwrap()
            .options([("search_path", format!("{schema},public"))]);
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .unwrap();
        Some(Self {
            admin,
            schema,
            pool,
        })
    }

    /// Drops the schema. Not done on panic, so a failed test leaves its rows to inspect
    /// (schemas are named `krusta_test_*`).
    pub(crate) async fn drop(self) {
        self.pool.close().await;
        sqlx::query(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .execute(&self.admin)
            .await
            .unwrap();
    }
}
