//! `SQLite` backend for [Krusta](https://krusta.ai).
//!
//! [`SqliteStore`] keeps threads, messages, runs, checkpoints, queued-run records, run
//! claims and the run journal ([`Store`](krusta_core::connector::Store)), traces
//! ([`TraceStore`](krusta_core::connector::TraceStore)), datasets
//! ([`DatasetStore`](krusta_core::connector::DatasetStore)), scores
//! ([`ScoreStore`](krusta_core::connector::ScoreStore)) and experiments
//! ([`ExperimentStore`](krusta_core::connector::ExperimentStore)), in a single `SQLite` file, or in
//! memory. It suits local apps, CLIs, tests and single-node servers that want durable
//! state without running a database server.
//!
//! # Opening and migrations
//!
//! - [`SqliteStore::open`] opens (or creates) a database file with write-ahead logging
//!   (`journal_mode = WAL`), a busy timeout of 5 seconds and foreign keys on.
//! - [`SqliteStore::in_memory`] opens a private in-memory database, gone when the last
//!   clone of the store is dropped.
//!
//! Both apply the embedded migrations before returning. Migrations are versioned with
//! `PRAGMA user_version`: each one runs once, in a write transaction, so opening is
//! idempotent and safe from several processes at once. Opening a database written by a
//! newer version of this crate (a higher `user_version`) fails instead of guessing.
//! Every key starts with the tenant (RFC 0011). Schema version 4 moved the rows of earlier
//! releases to the tenant recorded in their owner (or a queued run's context), or
//! `default`, and rewrote those owners and contexts in the current shape; an earlier
//! tenant that is not a valid [`TenantId`](krusta_core::id::TenantId) fails the migration,
//! which rolls back. It rebuilds the `krusta_` tables, so application views or triggers on
//! them must be dropped before it and created again after; a foreign key from an
//! application table into them fails the migration before it changes anything.
//! Stop processes running an earlier release before opening the file with this one: their
//! reads are not bound to a tenant.
//! Schema version 5 adds `krusta_run_claims` and `krusta_leases`, the run claims and
//! named leases of RFC 0012. Schema version 6 adds `krusta_spans` and `krusta_traces`,
//! the trace store of RFC 0013 ([`TraceStore`](krusta_core::connector::TraceStore)).
//! Schema version 7 adds `journal_seq` and `state_version` to `krusta_checkpoints`
//! (RFC 0012); checkpoints written before it read with no journal position and version 0.
//! Schema version 8 adds `krusta_datasets`, `krusta_dataset_items`,
//! `krusta_dataset_revisions` and `krusta_dataset_versions`, the dataset store of RFC 0017
//! ([`DatasetStore`](krusta_core::connector::DatasetStore)).
//! Schema version 9 adds `krusta_steps`, the run journal of RFC 0012, deleted with its
//! run.
//! Schema version 10 adds `krusta_scores`, the score store of RFC 0017
//! ([`ScoreStore`](krusta_core::connector::ScoreStore)).
//! Schema version 11 adds `krusta_experiments`, `krusta_experiment_results` and
//! `krusta_experiment_tombstones`, the experiment store of RFC 0017
//! ([`ExperimentStore`](krusta_core::connector::ExperimentStore)).
//! Schema version 12 adds `krusta_annotation_queues` and `krusta_queue_entries`, the
//! annotation queues of the score store (RFC 0017).
//! Tables are prefixed with `krusta_`, so the file can be shared with application tables.
//! They are `STRICT` tables, which need `SQLite` 3.37 or newer; the bundled `SQLite` that
//! this crate builds satisfies it. Opening an up-to-date database only reads
//! `user_version`, so it does not wait for writers holding the lock.
//!
//! # Concurrency
//!
//! A store holds one connection behind a mutex, and every call runs on Tokio's blocking
//! thread pool (`spawn_blocking`), so async tasks are never blocked by disk I/O. Clones
//! share the connection. Writes run in `BEGIN IMMEDIATE` transactions, so several stores
//! (or processes) on the same file serialize their writes and wait up to the busy timeout
//! for each other.
//!
//! Dropping the last clone of a store on a file closes its connection, which
//! checkpoints the write-ahead log into the database file. Inside a Tokio runtime the
//! close runs on the blocking thread pool; outside one (or while the runtime shuts down)
//! it runs on the dropping thread, which may block briefly. Inside a runtime the drop
//! returns before the close finishes, so wait a moment (or reopen the file, which
//! recovers the log) before copying or deleting the database file.
//!
//! # Example
//!
//! ```
//! use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
//! use krusta_core::id::{ResourceId, RunId, TenantId};
//! use krusta_core::message::Message;
//! use krusta_core::page::PageRequest;
//! use krusta_core::time::Timestamp;
//! use krusta_core::ErrorCode;
//! use krusta_sqlite::SqliteStore;
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> krusta_core::Result<()> {
//!     // `SqliteStore::open("app.db").await?` for a file.
//!     let store = SqliteStore::in_memory()?;
//!
//!     let thread = Thread::new(ResourceId::try_from("user_1")?);
//!     store.create_thread(&thread).await?;
//!     // Threads, runs and resources are kept per tenant (RFC 0011).
//!     let tenant = TenantId::local();
//!     let message = Message::user("Olá!");
//!     store.append_messages(&tenant, &thread.id, &[message.clone()]).await?;
//!     let page = store.list_messages(&tenant, &thread.id, &PageRequest::first(10)).await?;
//!     assert_eq!(page.items, vec![message]);
//!
//!     let checkpoint = Checkpoint {
//!         run_id: RunId::generate(),
//!         seq: 0,
//!         state: serde_json::json!({ "step": 1 }),
//!         created_at: Timestamp::now(),
//!         journal_seq: None,
//!         state_version: 0,
//!     };
//!     store.put_checkpoint(&tenant, &checkpoint).await?;
//!     // Writing the same `seq` again is a conflict.
//!     let err = store.put_checkpoint(&tenant, &checkpoint).await.unwrap_err();
//!     assert_eq!(err.code(), ErrorCode::Conflict);
//!     Ok(())
//! }
//! ```

mod annotation;
mod dataset;
mod experiment;
mod score;
mod store;
mod trace;

pub use store::SqliteStore;
