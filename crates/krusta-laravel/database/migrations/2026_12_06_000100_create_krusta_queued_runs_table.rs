//! Creates `krusta_queued_runs`, the queued-run records of `krusta_laravel::LaravelStore`
//! (one JSON document per run id).
//!
//! Runs outside a transaction because MySQL and MariaDB commit implicitly after each DDL
//! statement. The statement uses `IF NOT EXISTS`, so after a failure the migration can
//! simply run again.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::create_queued_runs_table(connection).await
}
