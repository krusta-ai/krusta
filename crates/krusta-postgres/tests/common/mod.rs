//! Shared setup: every test gets its own schema in the database named by
//! `KRUSTA_TEST_POSTGRES_URL`, so tests run in parallel and never see each other's rows.

// Test helpers: panicking on a broken setup is the point.
#![allow(
    dead_code,
    clippy::unwrap_used,
    reason = "shared helpers; each test uses a subset; tests fail loudly on errors"
)]

use std::sync::atomic::{AtomicU64, Ordering};

use krusta_postgres::PgPool;
use krusta_postgres::deadpool_postgres::{Manager, Pool};
use krusta_postgres::tokio_postgres::{Config, NoTls};

pub(crate) const ENV: &str = "KRUSTA_TEST_POSTGRES_URL";

/// Same key as the crate's migration lock, so creating the extension here cannot race
/// with a concurrent `migrate()`.
const MIGRATION_LOCK: i64 = 0x6b72_7573_7461;

/// Makes schema names unique within the process.
static N: AtomicU64 = AtomicU64::new(0);

/// A schema that lives for one test.
pub(crate) struct TestDb {
    admin: PgPool,
    pub(crate) schema: String,
    /// A pool whose `search_path` is the test schema (then `public`, for pgvector).
    pub(crate) pool: PgPool,
}

impl TestDb {
    /// `None` (and a note on stderr) when `KRUSTA_TEST_POSTGRES_URL` is not set.
    #[expect(clippy::print_stderr, reason = "tells why a test is skipped")]
    pub(crate) async fn new() -> Option<Self> {
        let Ok(url) = std::env::var(ENV) else {
            eprintln!("skipped: set {ENV} to run the Postgres tests");
            return None;
        };
        let admin = pool(url.parse().unwrap(), 2);

        // Install pgvector in `public` once, before any test schema is on a search_path:
        // otherwise `CREATE EXTENSION` in `migrate()` would put it in the test schema.
        {
            let mut client = admin.get().await.unwrap();
            let tx = client.transaction().await.unwrap();
            tx.execute(
                "SELECT pg_advisory_xact_lock($1::BIGINT)",
                &[&MIGRATION_LOCK],
            )
            .await
            .unwrap();
            tx.batch_execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let schema = format!(
            "krusta_test_{}_{nanos}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        );
        admin
            .get()
            .await
            .unwrap()
            .batch_execute(&format!("CREATE SCHEMA {schema}"))
            .await
            .unwrap();
        let mut config: Config = url.parse().unwrap();
        config.options(format!("-c search_path={schema},public"));
        let pool = pool(config, 8);
        Some(Self {
            admin,
            schema,
            pool,
        })
    }

    /// Drops the schema. Not done on panic, so a failed test leaves its rows to inspect
    /// (schemas are named `krusta_test_*`).
    pub(crate) async fn drop(self) {
        self.pool.close();
        self.admin
            .get()
            .await
            .unwrap()
            .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .await
            .unwrap();
    }
}

/// A pool without TLS (the test server is local) of at most `size` connections.
pub(crate) fn pool(config: Config, size: usize) -> PgPool {
    Pool::builder(Manager::new(config, NoTls))
        .max_size(size)
        .build()
        .unwrap()
}
