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
//! The store on the app's database and queued runs follow in later releases, as described
//! in RFC 0007.
//!
//! # Features
//!
//! - `queue` (default): queued runs on the app's queue workers (empty until the job lands).
//! - `postgres`, `mysql`, `sqlite`: the store on the app's database. Turn on the one that
//!   matches the app's own `laravel-rust` database driver feature.

mod auth;
mod caller;
mod error;
mod krusta;
mod provider;
mod routes;

pub use auth::{LaravelAuth, LaravelCaller};
pub use caller::{KrustaUser, caller};
pub use error::to_laravel_error;
pub use krusta::Krusta;
pub use provider::KrustaServiceProvider;
pub use routes::{forward, routes};

/// Request and job timeout for work that waits for a run segment to end: 10 minutes.
///
/// Laravel Rust stops requests after 30 seconds by default, which is shorter than many
/// agent runs.
///
/// ```
/// assert_eq!(krusta_laravel::RUN_TIMEOUT.as_secs(), 600);
/// ```
pub const RUN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
