//! Creates the tables of `krusta_laravel::LaravelStore`: `krusta_threads`,
//! `krusta_messages`, `krusta_runs` and `krusta_checkpoints`.
//!
//! Runs outside a transaction because MySQL and MariaDB commit implicitly after each DDL
//! statement. Every statement uses `IF NOT EXISTS`, so after a failure the migration can
//! simply run again.

use laravel::db::AnyConnection;

pub(crate) async fn migrate(connection: &AnyConnection) -> laravel::Result<()> {
    crate::store::schema::create_tables(connection).await
}
