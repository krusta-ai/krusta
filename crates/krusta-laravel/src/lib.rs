//! Krusta agents inside a [Laravel Rust](https://laravel.com/rust/docs) app (RFC 0007).
//!
//! This crate plugs Krusta into a Laravel Rust app the way Laravel packages do: a
//! [`KrustaServiceProvider`] registered in `src/app.rs`, callers taken from the app's own
//! authentication ([`KrustaUser`], [`caller`]), and Krusta errors turned into Laravel errors
//! with the right HTTP status ([`to_laravel_error`]).
//!
//! With a database driver feature, [`LaravelStore`] keeps threads, messages, runs and
//! checkpoints on the app's own database connection, in tables that the package migrations
//! create when the app runs `laravel migrate`.
//!
//! The routes that mount the HTTP API v1 inside the app, the `Krusta` service and queued
//! runs follow in later releases, as described in RFC 0007.
//!
//! # Features
//!
//! - `queue` (default): queued runs on the app's queue workers (empty until the job lands).
//! - `postgres`, `mysql`, `sqlite`: [`LaravelStore`] and the package migrations. Turn on the
//!   one that matches the app's own `laravel-rust` database driver feature (MariaDB uses
//!   `mysql`).

mod caller;
mod error;
mod provider;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
mod store;

pub use caller::{KrustaUser, caller};
pub use error::to_laravel_error;
pub use provider::KrustaServiceProvider;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
pub use store::LaravelStore;

/// Request and job timeout for work that waits for a run segment to end: 10 minutes.
///
/// Laravel Rust stops requests after 30 seconds by default, which is shorter than many
/// agent runs.
///
/// ```
/// assert_eq!(krusta_laravel::RUN_TIMEOUT.as_secs(), 600);
/// ```
pub const RUN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
