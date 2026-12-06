//! Conformance suites for Krusta connector backends.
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
//! A suite takes a *factory* (a function that returns a fresh, empty backend) so each check
//! starts from a clean state. Checks panic with a descriptive message on the first broken
//! rule, like any test assertion.

// This crate only runs inside tests, where panicking on a failed check is the point.
#![expect(
    clippy::panic,
    clippy::unwrap_used,
    clippy::missing_panics_doc,
    reason = "this crate only runs inside tests, where a failed check panics"
)]

pub mod blob;
pub mod cache;
pub mod embedding;
pub mod model;
pub mod queue;
pub mod sandbox;
pub mod sandbox_tools;
pub mod store;
pub mod vector;
