//! Connector traits: the pluggable backends of Krusta.
//!
//! Each kind of data or capability sits behind one trait. A single app can mix backends
//! (memory in Redis, runs in Postgres, vectors in Vectorize). Backends live in their own
//! crates (`krusta-postgres`, `krusta-redis`, `krusta-sqlite`, `krusta-cloudflare`,
//! `krusta-daytona`, `krusta-otlp`, ...) and must pass the matching conformance suite in
//! `krusta-testkit`, named after the trait (`krusta_testkit::store`, `cache`, `vector`,
//! `blob`, `queue`, `sandbox`, `model`, `embedding`, `trace`, `observe`, `dataset_store`,
//! `score_store` and `experiment_store`).
//!
//! All traits are *object-safe* (usable as `Arc<dyn Store>`), `Send + Sync`, and async
//! through [`async_trait`]. Rust 1.75+ supports `async fn` in traits natively, but those
//! traits cannot be used as `dyn Trait` yet; pluggable backends need `dyn`, so we use
//! `async_trait` until the language catches up (tracked in RFC 0002).
//!
//! | Trait | Holds or does |
//! |---|---|
//! | [`ThreadStore`], [`RunStore`] (together: [`Store`]) | threads, messages, runs, checkpoints |
//! | [`Cache`] | short-lived key/value data |
//! | [`VectorStore`] | embeddings for recall and RAG |
//! | [`BlobStore`] | files and artifacts |
//! | [`Queue`] | background jobs, durable workflows |
//! | [`SandboxProvider`], [`Sandbox`] | isolated code execution |
//! | [`ModelProvider`], [`EmbeddingModel`] | language and embedding models |
//! | [`TraceExporter`] | sending finished spans |
//! | [`EventExporter`] | sending observability events (spans as they start and end; RFC 0015) |
//! | [`AuditSink`] | the append-only audit log |
//! | [`DatasetStore`] | datasets, their versioned items and item history (RFC 0017) |
//! | [`ExperimentStore`] | experiments and the results of their items (RFC 0017) |
//! | [`ScoreStore`] | scores of experiments, online scoring, feedback and reviews (RFC 0017) |
//!
//! `Arc<T>` and `Box<T>` implement each trait whenever `T` does, so `Arc<dyn Store>` is a
//! `Store`.

mod audit;
mod blob;
mod cache;
mod dataset;
mod experiment;
mod forward;
mod model;
mod observe;
mod queue;
mod sandbox;
mod score;
mod store;
mod tenant;
mod trace;
mod vector;

pub use audit::AuditSink;
pub use blob::{Blob, BlobMeta, BlobStore};
pub use cache::{Cache, CacheExt};
pub use dataset::DatasetStore;
pub use experiment::ExperimentStore;
pub use model::{
    EmbeddingModel, FinishReason, ModelEvent, ModelInfo, ModelProvider, ModelRequest,
    ModelResponse, ModelSettings,
};
pub use observe::{EventExporter, ObserveSink, Signal, TraceExporterAdapter};
pub use queue::{Job, Lease, NewJob, Queue};
pub use sandbox::{ExecOutput, ExecRequest, Sandbox, SandboxProvider, SandboxSpec};
pub use score::ScoreStore;
pub use store::{
    Checkpoint, QueuedRun, Resource, RunStore, Store, SubthreadKind, Thread, ThreadParent,
    ThreadStore, decode_stored, ensure_local_tenant, ensure_same_tenant, resource_owner_key,
    stored_number,
};
pub use tenant::{TenantCache, TenantQueue, tenant_key};
pub use trace::{
    MAX_TRACE_SPANS, MAX_WRITE_SPANS, SampledExporter, StoreExporter, TraceExporter, TraceStore,
};
pub use vector::{DistanceMetric, Filter, VectorMatch, VectorQuery, VectorRecord, VectorStore};
