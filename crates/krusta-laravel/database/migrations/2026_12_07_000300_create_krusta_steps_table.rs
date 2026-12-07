//! Creates `krusta_steps`, the run journal of `krusta_laravel::LaravelStore` (RFC 0012):
//! one record per effect of a run, numbered from 0 without gaps.
//!
//! One `CREATE TABLE IF NOT EXISTS`, so after a failure the migration can simply run again.
//! On PostgreSQL it runs in its own transaction, and the table is the one of
//! `krusta-postgres` store schema 7, which this migration records in
//! `krusta_schema_versions`.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::create_run_journal_table(connection).await
}
