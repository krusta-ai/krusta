//! Krusta agents inside a [Laravel Rust](https://laravel.com/rust/docs) app (RFC 0007).
//!
//! This crate plugs Krusta into a Laravel Rust app the way Laravel packages do: a
//! [`KrustaServiceProvider`] registered in `src/app.rs`, callers taken from the app's own
//! authentication ([`KrustaUser`], [`caller`]), and Krusta errors turned into Laravel errors
//! with the right HTTP status ([`to_laravel_error`]).
//!
//! The app builds a [`Krusta`] service from its agents and a store, and mounts the HTTP API
//! v1 in its own route file with [`routes`]. Laravel authenticates each request and
//! [`LaravelAuth`] makes its user the Krusta caller, so each user sees only their own runs,
//! threads and traces.
//!
//! With a database driver feature, [`LaravelStore`] keeps threads, messages, runs,
//! checkpoints, run claims and run journals on the app's own database connection, in tables
//! that the package migrations create when the app runs `laravel migrate`.
//!
//! With the `queue` feature, [`Krusta::dispatch`] runs agents on the app's queue workers.
//!
//! # Features
//!
//! - `queue` (default): [`Krusta::dispatch`] and the [`RunAgent`] job, for runs on the app's
//!   queue workers.
//! - `postgres`, `mysql`, `sqlite`: [`LaravelStore`] and the package migrations. Turn on the
//!   one that matches the app's own `laravel-rust` database driver feature (MariaDB uses
//!   `mysql`).

mod auth;
mod caller;
mod error;
mod krusta;
mod provider;
#[cfg(feature = "queue")]
mod queue;
mod routes;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "sqlite"))]
mod store;

pub use auth::{LaravelAuth, LaravelCaller};
pub use caller::{KrustaUser, caller};
pub use error::to_laravel_error;
pub use krusta::Krusta;
pub use provider::KrustaServiceProvider;
#[cfg(feature = "queue")]
pub use queue::RunAgent;
pub use routes::{forward, routes};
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
