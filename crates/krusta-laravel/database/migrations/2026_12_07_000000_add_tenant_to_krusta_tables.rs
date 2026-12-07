//! Keys the tables of `krusta_laravel::LaravelStore` by tenant (RFC 0011) and creates
//! `krusta_resources`. Existing rows move to the tenant recorded in their owner or
//! context, or `default`.
//!
//! On PostgreSQL and SQLite it runs in its own transaction. MySQL and MariaDB commit each
//! DDL statement, so there every step is skipped when already done, and after a failure
//! the migration can simply run again. Tables that already have tenants (migrated by
//! `krusta-postgres`) are left as they are.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::add_tenants(connection).await
}
