//! Adds `owner_key` to the threads of `krusta_laravel::LaravelStore` (RFC 0011), so threads
//! are listed per owner and resource in the query. Existing threads get the key of their
//! stored owner: an empty string without one, none for an owner without a key.
//!
//! On PostgreSQL and SQLite it runs in its own transaction. MySQL and MariaDB commit each
//! DDL statement, so there every step is skipped when already done, and after a failure
//! the migration can simply run again. Tables that already have the column (migrated by
//! `krusta-postgres`) are left as they are. Stop processes of earlier releases before
//! migrating: a thread they create afterwards has no owner key, and no listing returns it.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::add_thread_owner_keys(connection).await
}
