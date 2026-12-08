//! Core contracts of [Krusta](https://krusta.ai).
//!
//! This crate holds everything other Krusta crates agree on, and nothing else:
//!
//! - **Wire types** ([`message`], [`run`], [`event`], [`trace`], [`audit`]): serializable
//!   with Serde, described with JSON Schema (`schemars`), and exported to `spec/schemas/`
//!   so that clients in other languages (TypeScript today, Go later) speak the same
//!   format.
//! - **Errors** ([`Error`], [`ErrorCode`]): one error type for the whole SDK, with a stable
//!   machine-readable code that is also used on the HTTP API.
//! - **Connector traits** ([`connector`]): `Store`, `Cache`, `VectorStore`, `BlobStore`,
//!   `Queue`, `Sandbox`, `ModelProvider`, `TraceExporter` and `AuditSink`. Backends live in
//!   their own crates and must pass the conformance suite in `krusta-testkit`.
//!
//! Most users depend on the `krusta` facade crate instead of this one.

pub mod api;
pub mod app;
pub mod audit;
pub mod cancel;
pub mod claim;
pub mod connector;
pub mod dataset;
pub mod error;
pub mod event;
pub mod experiment;
pub mod factory;
pub mod feedback;
pub mod id;
pub mod journal;
pub mod limits;
pub mod message;
pub mod observe;
pub mod online;
pub mod page;
pub mod policy;
pub mod principal;
pub mod run;
pub mod runner;
pub mod scope;
pub mod score;
pub mod time;
pub mod tool;
pub mod trace;

#[cfg(feature = "memory")]
pub mod memory;

pub use error::{Error, ErrorBody, ErrorCode, Result};

/// Re-exported so connector and tool implementations do not need their own dependency.
pub use async_trait::async_trait;

/// Version of the language-neutral wire contract (HTTP API, JSON Schemas, events).
///
/// Bumped only on breaking changes to `spec/`. Independent from the crate version.
pub const WIRE_VERSION: &str = "v1";
