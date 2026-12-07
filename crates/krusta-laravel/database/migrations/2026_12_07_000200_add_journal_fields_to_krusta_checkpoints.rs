//! Adds `journal_seq` and `state_version` to `krusta_checkpoints` (RFC 0012): how far the
//! run journal is included in a checkpoint's state, and the version of the state's shape.
//!
//! On PostgreSQL and SQLite it runs in its own transaction. MySQL and MariaDB commit each
//! DDL statement; each column is added only when the catalog does not show it yet, so after
//! a failure the migration can simply run again. On PostgreSQL the columns are those of
//! `krusta-postgres` store schema 6, which this migration records in
//! `krusta_schema_versions`.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::add_checkpoint_journal_fields(connection).await
}
