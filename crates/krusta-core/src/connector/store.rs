use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::api::CreateRunRequest;
use crate::error::{Error, ErrorCode, Result};
use crate::id::{ResourceId, RunId, TenantId, ThreadId};
use crate::message::Message;
use crate::page::{Page, PageRequest};
use crate::principal::Principal;
use crate::run::{Run, RunStatus};
use crate::runner::RequestContext;
use crate::time::Timestamp;

/// A conversation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Thread {
    /// Unique id within its tenant.
    pub id: ThreadId,
    /// The tenant the thread lives in; records of earlier releases read as `default`.
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,
    /// Resource the thread belongs to (for example a user's memory scope). Threads are
    /// always listed per resource.
    pub resource_id: ResourceId,
    /// Optional display title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Free-form application data.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// Who created the thread: the subject of the caller's principal; absent when
    /// authentication was off. Stored and returned as is; servers show a thread only to
    /// its owner.
    // Also reads the owner object of earlier releases (`deserialize_stored_owner`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::principal::deserialize_stored_owner"
    )]
    #[schemars(with = "Option<Principal>")]
    pub owner: Option<Principal>,
    /// Creation time.
    pub created_at: Timestamp,
}

impl Thread {
    /// A new thread with a generated id, owned by `resource_id`.
    pub fn new(resource_id: ResourceId) -> Self {
        Self {
            id: ThreadId::generate(),
            tenant_id: TenantId::local(),
            resource_id,
            title: None,
            metadata: Map::new(),
            owner: None,
            created_at: Timestamp::now(),
        }
    }
}

/// For backends whose tables have no tenant column yet (RFC 0011, order of work, step
/// 4): `unsupported` for a record of any tenant but `default`, so a record is never stored
/// without its tenant and read back in another one.
///
/// ```
/// use krusta_core::connector::ensure_local_tenant;
/// use krusta_core::id::TenantId;
///
/// assert!(ensure_local_tenant(&TenantId::local(), "SQLite").is_ok());
/// let err = ensure_local_tenant(&TenantId::try_from("acme")?, "SQLite").unwrap_err();
/// assert_eq!(err.code(), krusta_core::ErrorCode::Unsupported);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn ensure_local_tenant(tenant: &TenantId, backend: &str) -> Result<()> {
    if *tenant == TenantId::local() {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Unsupported,
        format!("{backend} stores threads of the `default` tenant only, not `{tenant}`"),
    ))
}

/// Where a subthread hangs in its tree (RFC 0011): a subagent's conversation, a workflow
/// step, a fork. A subthread has its root's tenant and project.
///
/// ```
/// use krusta_core::connector::{SubthreadKind, ThreadParent};
/// use krusta_core::id::ThreadId;
///
/// let root = ThreadId::try_from("t1")?;
/// // A direct child: the parent is the root.
/// let parent = ThreadParent::new(root.clone(), root, SubthreadKind::Subagent);
/// assert_eq!(parent.run_id, None);
/// # Ok::<(), krusta_core::Error>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct ThreadParent {
    /// The parent thread.
    pub thread_id: ThreadId,
    /// The root of the tree (the parent itself for a direct child), so a whole tree loads
    /// with one query.
    pub root_id: ThreadId,
    /// The run that created the subthread, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    /// Why the subthread exists.
    pub kind: SubthreadKind,
}

impl ThreadParent {
    /// A parent link with no run.
    pub fn new(thread_id: ThreadId, root_id: ThreadId, kind: SubthreadKind) -> Self {
        Self {
            thread_id,
            root_id,
            run_id: None,
            kind,
        }
    }

    /// The same link, created by `run_id`.
    #[must_use]
    pub fn with_run(self, run_id: RunId) -> Self {
        Self {
            run_id: Some(run_id),
            ..self
        }
    }
}

/// Why a subthread exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SubthreadKind {
    /// The conversation of a subagent that a run delegated to.
    Subagent,
    /// A step of a workflow.
    WorkflowStep,
    /// A copy of a conversation that continues on its own.
    Fork,
    /// A kind this version does not know.
    #[serde(other)]
    Unknown,
}

/// A stored resource: whose long-term memory a conversation feeds (RFC 0011). Keyed by
/// `(tenant, owner, id)`, so two owners may use the same id without seeing each other's
/// memory (RFC 0006, "Resources"). A resource labels memory; it grants no access.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct Resource {
    /// The tenant the resource lives in.
    pub tenant_id: TenantId,
    /// The id, unique per tenant and owner.
    pub id: ResourceId,
    /// Who the resource belongs to (the subject of the principal that created it); `None`
    /// when authentication is off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Principal>,
    /// Creation time.
    pub created_at: Timestamp,
}

impl Resource {
    /// A new resource created now. `owner` is reduced to its
    /// [`subject`](Principal::subject): a resource an agent creates belongs to the user or
    /// service account it acts for.
    pub fn new(tenant_id: TenantId, id: ResourceId, owner: Option<&Principal>) -> Self {
        Self {
            tenant_id,
            id,
            owner: owner.map(|principal| principal.subject().clone()),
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
///   `list_threads` return every field as created, `owner` and `tenant_id` included. A
///   backend that cannot keep the tenant yet answers `create_thread` of any tenant but
///   `default` with `unsupported` ([`ensure_local_tenant`]).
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

#[cfg(test)]
mod tenancy_tests {
    use super::*;
    use crate::id::{AgentId, UserId};
    use serde_json::json;

    #[test]
    fn a_resource_belongs_to_the_subject_of_its_creator() {
        let ana = Principal::User {
            user_id: UserId::try_from("ana").unwrap(),
        };
        let agent = AgentId::try_from("support").unwrap();
        let agent = Principal::agent(agent, RunId::generate(), ana.clone()).unwrap();
        let id = ResourceId::try_from("r1").unwrap();
        let resource = Resource::new(TenantId::local(), id.clone(), Some(&agent));
        assert_eq!(resource.owner, Some(ana));
        assert_eq!(Resource::new(TenantId::local(), id, None).owner, None);
    }

    #[test]
    fn thread_parents_follow_the_wire_rules() {
        let t1 = ThreadId::try_from("t1").unwrap();
        let parent = ThreadParent::new(t1.clone(), t1, SubthreadKind::WorkflowStep);
        let wire = serde_json::to_value(&parent).unwrap();
        assert_eq!(
            wire,
            json!({ "thread_id": "t1", "root_id": "t1", "kind": "workflow_step" })
        );
        assert_eq!(
            serde_json::from_value::<ThreadParent>(wire).unwrap(),
            parent
        );

        let with_run = parent.with_run(RunId::try_from("r1").unwrap());
        assert_eq!(serde_json::to_value(&with_run).unwrap()["run_id"], "r1");

        let kind: SubthreadKind = serde_json::from_value(json!("branch")).unwrap();
        assert_eq!(kind, SubthreadKind::Unknown);
    }
}
