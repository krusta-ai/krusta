//! Conformance suites for Krusta connector backends and scorers.
//!
//! Every backend crate runs the suite of the traits it implements in its own tests:
//!
//! ```
//! # fn main() {
//! # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
//! krusta_testkit::store::run_all(krusta_core::memory::MemoryStore::new).await;
//! # });
//! # }
//! ```
//!
//! A suite takes a *factory*, a function that returns the backend for one check. It may
//! return a fresh backend or the same shared one every time: the store, blob, queue and
//! vector checks build unique ids and names (see [`unique_name`]), so they do not depend on
//! an empty backend and do not collide with each other or with earlier runs. Checks panic
//! with a descriptive message on the first broken rule, like any test assertion, and name
//! the backend call that failed.

// This crate only runs inside tests, where panicking on a failed check is the point.
#![expect(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::missing_panics_doc,
    reason = "this crate only runs inside tests, where a failed check panics"
)]

pub mod audit;
pub mod blob;
pub mod cache;
pub mod dataset_store;
pub mod embedding;
pub mod experiment_store;
pub mod model;
pub mod observe;
pub mod queue;
pub mod sandbox;
pub mod sandbox_tools;
pub mod score_store;
pub mod scorer;
pub mod store;
pub mod trace;
pub mod trace_store;
pub mod vector;

/// A name unique to this check and process: `kt-<check>-<time>-<n>`.
///
/// Only lowercase letters, digits and dashes when `check` has only those, and under 32
/// characters for a `check` of up to 8, so it is valid as a queue name, a Vectorize index
/// name, a blob folder and an id.
///
/// ```
/// let (a, b) = (krusta_testkit::unique_name("x"), krusta_testkit::unique_name("x"));
/// assert_ne!(a, b);
/// assert!(a.starts_with("kt-x-"));
/// ```
pub fn unique_name(check: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let millis = krusta_core::time::Timestamp::now().as_millis() % 100_000_000;
    format!("kt-{check}-{millis}-{}", N.fetch_add(1, Ordering::Relaxed))
}
