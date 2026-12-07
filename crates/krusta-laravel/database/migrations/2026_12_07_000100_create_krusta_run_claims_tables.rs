//! Creates `krusta_run_claims` and `krusta_leases`, the run claims and named leases of
//! `krusta_laravel::LaravelStore` (RFC 0012).
//!
//! On PostgreSQL and SQLite it runs in its own transaction. MySQL and MariaDB commit each
//! DDL statement; every statement there uses `IF NOT EXISTS`, so after a failure the
//! migration can simply run again. On PostgreSQL the tables are those of `krusta-postgres`
//! store schema 5, which this migration records in `krusta_schema_versions`.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::create_run_claims_tables(connection).await
}
