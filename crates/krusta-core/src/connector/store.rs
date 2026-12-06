use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::api::CreateRunRequest;
use crate::error::{Error, Result};
use crate::id::{ResourceId, RunId, ThreadId};
use crate::message::Message;
use crate::owner::Owner;
use crate::page::{Page, PageRequest};
use crate::run::{Run, RunStatus};
use crate::runner::RequestContext;
use crate::time::Timestamp;

/// A conversation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Thread {
    /// Unique id.
    pub id: ThreadId,
    /// Resource the thread belongs to (for example a user's memory scope). Threads are
    /// always listed per resource.
    pub resource_id: ResourceId,
    /// Optional display title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Free-form application data.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// Who created the thread, if a caller with a user or tenant did. Stored and returned
    /// as is; servers show a thread only to its owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Owner>,
    /// Creation time.
    pub created_at: Timestamp,
}

impl Thread {
    /// A new thread with a generated id, owned by `resource_id`.
    pub fn new(resource_id: ResourceId) -> Self {
        Self {
            id: ThreadId::generate(),
            resource_id,
            title: None,
            metadata: Map::new(),
            owner: None,
            created_at: Timestamp::now(),
        }
    }
}

/// Serialized state of a run at a point in time, used to resume it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Checkpoint {
    /// Run the checkpoint belongs to.
    pub run_id: RunId,
    /// Position, starting at 0. Each new checkpoint must be exactly `last + 1`.
    pub seq: u64,
    /// Opaque state, owned by the agent or workflow engine.
    pub state: Value,
    /// Creation time.
    pub created_at: Timestamp,
}

/// What a server keeps to start a stored `pending` run later, for example from a queue
/// worker: the validated request and the caller's full context.
///
/// A store-only record, not a wire type of the HTTP API: it holds the caller's context,
/// which clients never see. Stores keep it as an opaque JSON document next to the run.
/// Stored records outlive a release, so a field added later must be optional or have a
/// default, or older records stop reading back.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QueuedRun {
    /// The request, already validated.
    pub request: CreateRunRequest,
    /// Who asked for the run, with every value the application attached.
    pub context: RequestContext,
}

impl QueuedRun {
    /// A record for `request` made by `context`.
    pub fn new(request: CreateRunRequest, context: RequestContext) -> Self {
        Self { request, context }
    }
}

/// Threads and their messages.
///
/// # Contract (checked by `krusta_testkit::store`)
///
/// - `create_thread` fails with `conflict` if the id exists; `get_thread` and
///   `list_threads` return every field as created, `owner` included.
/// - `get_thread` returns `Ok(None)` for unknown ids; absence is not an error.
/// - `list_threads` returns only the resource's threads, newest first.
/// - `append_messages` fails with `not_found` if the thread does not exist, and appends
///   all messages or none.
/// - `list_messages` returns messages oldest first, in append order.
/// - `delete_thread` also deletes its messages and is idempotent.
#[async_trait]
pub trait ThreadStore: Send + Sync {
    /// Creates a thread.
    async fn create_thread(&self, thread: &Thread) -> Result<()>;
    /// Reads a thread.
    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>>;
    /// Lists a resource's threads, newest first.
    async fn list_threads(&self, resource: &ResourceId, page: &PageRequest)
    -> Result<Page<Thread>>;
    /// Deletes a thread and its messages. Deleting a missing thread succeeds.
    async fn delete_thread(&self, id: &ThreadId) -> Result<()>;
    /// Appends messages to a thread, atomically.
    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()>;
    /// Lists a thread's messages, oldest first.
    async fn list_messages(&self, thread: &ThreadId, page: &PageRequest) -> Result<Page<Message>>;
}

/// Runs and their checkpoints.
///
/// # Contract (checked by `krusta_testkit::store`)
///
/// - `put_run` inserts or replaces the run with the same id.
/// - `get_run` returns `Ok(None)` for unknown ids.
/// - `put_checkpoint` fails with `conflict` unless `seq` is 0 for the first checkpoint or
///   the latest `seq + 1` afterwards. This is what makes two workers resuming the same run
///   safe: only one of them can write the next checkpoint.
/// - `latest_checkpoint` returns the one with the highest `seq`.
/// - `transition_run` first fails with `invalid_input` when `to.id` is not `id` (even for a
///   missing run). Then, in one atomic step, it replaces run `id` (and only it) with `to`,
///   stored whole, owner included, if the status `get_run` would return is `from`, and
///   says whether it did; a missing run is `Ok(false)` and nothing is created. It does not
///   check that `from -> to` is a valid lifecycle step: callers do.
/// - `put_queued_run` inserts or replaces the record of run `id` (and only it);
///   `get_queued_run` returns `Ok(None)` for unknown ids; `delete_queued_run` is
///   idempotent. Records are independent of runs: deleting one never touches the run.
/// - These four are optional: each method a backend cannot do answers `unsupported` (the
///   provided methods do). Queued runs need all four, so a backend implements either all
///   of them or none.
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Inserts or replaces a run.
    async fn put_run(&self, run: &Run) -> Result<()>;
    /// Reads a run.
    async fn get_run(&self, id: &RunId) -> Result<Option<Run>>;
    /// Writes the next checkpoint of a run.
    async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()>;
    /// Reads the latest checkpoint of a run.
    async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>>;

    /// Replaces run `id` with `to` only if its stored status is `from`, atomically. `true`
    /// when it did. Lets two processes race on a run (a queue delivering a job twice, a
    /// cancel against a start) without one overwriting the other.
    ///
    /// Provided: answers `unsupported`.
    async fn transition_run(&self, id: &RunId, from: RunStatus, to: &Run) -> Result<bool> {
        let _ = (id, from, to);
        Err(Error::unsupported(
            "this store cannot change a run conditionally",
        ))
    }

    /// Inserts or replaces the [`QueuedRun`] record of run `id`.
    ///
    /// Provided: answers `unsupported`.
    async fn put_queued_run(&self, id: &RunId, queued: &QueuedRun) -> Result<()> {
        let _ = (id, queued);
        Err(Error::unsupported("this store cannot keep queued runs"))
    }

    /// Reads the [`QueuedRun`] record of run `id`.
    ///
    /// Provided: answers `unsupported`.
    async fn get_queued_run(&self, id: &RunId) -> Result<Option<QueuedRun>> {
        let _ = id;
        Err(Error::unsupported("this store cannot keep queued runs"))
    }

    /// Deletes the [`QueuedRun`] record of run `id`. Deleting a missing record succeeds.
    ///
    /// Provided: answers `unsupported`.
    async fn delete_queued_run(&self, id: &RunId) -> Result<()> {
        let _ = id;
        Err(Error::unsupported("this store cannot keep queued runs"))
    }
}

/// Everything the agent runtime persists. Implemented automatically for any type that
/// implements both [`ThreadStore`] and [`RunStore`]: backends never implement it by hand.
pub trait Store: ThreadStore + RunStore {}

impl<T: ThreadStore + RunStore + ?Sized> Store for T {}
