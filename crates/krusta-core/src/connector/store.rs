use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::api::CreateRunRequest;
use crate::claim::{Fence, RunClaim};
use crate::error::{Error, ErrorCode, Result};
use crate::id::{ResourceId, RunId, TenantId, ThreadId, WorkerId};
use crate::message::Message;
use crate::page::{Page, PageRequest};
use crate::principal::{Principal, PrincipalKey};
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
/// 4): `unsupported` for a write in any tenant but `default`, so a record is never stored
/// without its tenant and read back in another one. Such a backend answers reads in
/// another tenant as empty, or `not_found` where a missing container is an error (a
/// vector index) ([`TenantId::is_local`]): nothing can have been written there.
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
    if tenant.is_local() {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Unsupported,
        format!("{backend} keeps records of the `default` tenant only, not `{tenant}`"),
    ))
}

/// The `internal` error of a write whose `tenant` argument is not the tenant of the record
/// it writes (a bug in the caller): `Ok` when they match. Backends call it first, before
/// changing anything.
///
/// ```
/// use krusta_core::connector::ensure_same_tenant;
/// use krusta_core::id::TenantId;
///
/// let acme = TenantId::try_from("acme")?;
/// assert!(ensure_same_tenant(&acme, &acme).is_ok());
/// let err = ensure_same_tenant(&acme, &TenantId::local()).unwrap_err();
/// assert_eq!(err.code(), krusta_core::ErrorCode::Internal);
/// # Ok::<(), krusta_core::Error>(())
/// ```
pub fn ensure_same_tenant(tenant: &TenantId, record: &TenantId) -> Result<()> {
    if tenant == record {
        return Ok(());
    }
    Err(Error::new(
        ErrorCode::Internal,
        format!("a write in tenant `{tenant}` carries a record of tenant `{record}`"),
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

    /// The owner part of the resource's storage key: its owner's [`PrincipalKey`], or an
    /// empty string for a resource with no owner (so SQL backends never hold `NULL` in a
    /// key column). Fails with `invalid_input` for an owner whose subject has no key
    /// ([`Principal::Unknown`], or an agent acting for it).
    ///
    /// ```
    /// use krusta_core::connector::Resource;
    /// use krusta_core::id::{ResourceId, TenantId, UserId};
    /// use krusta_core::principal::Principal;
    ///
    /// let ana = Principal::User { user_id: UserId::try_from("ana")? };
    /// let id = ResourceId::try_from("notes")?;
    /// let owned = Resource::new(TenantId::local(), id.clone(), Some(&ana));
    /// assert_eq!(owned.owner_key()?, "user:ana");
    /// let ownerless = Resource::new(TenantId::local(), id, None);
    /// assert_eq!(ownerless.owner_key()?, "");
    /// # Ok::<(), krusta_core::Error>(())
    /// ```
    pub fn owner_key(&self) -> Result<String> {
        match &self.owner {
            None => Ok(String::new()),
            Some(owner) => owner.key().map(String::from).ok_or_else(|| {
                Error::invalid_input(format!("resource `{}` has an owner without a key", self.id))
            }),
        }
    }
}

/// The owner part of a resource key for a read: `owner`'s key, or an empty string for the
/// resource with no owner (the same key as [`Resource::owner_key`]).
///
/// ```
/// use krusta_core::connector::resource_owner_key;
///
/// assert_eq!(resource_owner_key(None), "");
/// ```
pub fn resource_owner_key(owner: Option<&PrincipalKey>) -> &str {
    owner.map_or("", PrincipalKey::as_str)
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
/// - Every method works in one tenant: `create_thread` in the thread's `tenant_id`, the
///   others in their `tenant` argument (RFC 0011). A thread or message written in one
///   tenant is never read, listed, changed or deleted through another, even with the same
///   id. A backend that cannot keep the tenant yet answers writes in any tenant but
///   `default` with `unsupported` and reads there as empty ([`ensure_local_tenant`]).
/// - `create_thread` fails with `conflict` if the id exists in the thread's tenant;
///   `get_thread` and `list_threads` return every field as created, `owner` and
///   `tenant_id` included.
/// - `get_thread` returns `Ok(None)` for unknown ids; absence is not an error.
/// - `list_threads` returns only the resource's threads, newest first.
/// - `append_messages` fails with `not_found` if the thread does not exist, and appends
///   all messages or none.
/// - `list_messages` returns messages oldest first, in append order.
/// - `delete_thread` also deletes its messages and is idempotent.
#[async_trait]
pub trait ThreadStore: Send + Sync {
    /// Creates a thread in its `tenant_id`.
    async fn create_thread(&self, thread: &Thread) -> Result<()>;
    /// Reads a thread of `tenant`.
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>>;
    /// Lists a resource's threads in `tenant`, newest first.
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>>;
    /// Deletes a thread of `tenant` and its messages. Deleting a missing thread succeeds.
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()>;
    /// Appends messages to a thread of `tenant`, atomically.
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()>;
    /// Lists the messages of a thread of `tenant`, oldest first.
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>>;

    /// Inserts or replaces a [`Resource`], keyed by `(tenant_id, owner key, id)`
    /// ([`Resource::owner_key`]): two owners may use the same id. A resource with no owner
    /// is stored under an empty owner key. Fails with `invalid_input` for an owner whose
    /// subject has no key ([`Principal::Unknown`], or an agent acting for it), and writes
    /// nothing.
    ///
    /// Provided: answers `unsupported`.
    async fn put_resource(&self, resource: &Resource) -> Result<()> {
        let _ = resource;
        Err(Error::unsupported("this store cannot keep resources"))
    }

    /// The resource `id` of `owner` in `tenant`; `owner: None` reads the resource that has
    /// no owner. `Ok(None)` when there is none: another owner's resource of the same id is
    /// never returned.
    ///
    /// Provided: answers `unsupported`.
    async fn get_resource(
        &self,
        tenant: &TenantId,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        let _ = (tenant, owner, id);
        Err(Error::unsupported("this store cannot keep resources"))
    }
}

/// Runs and their checkpoints.
///
/// # Contract (checked by `krusta_testkit::store`)
///
/// - Every method works in one tenant: `put_run` in the run's `tenant_id`, the others in
///   their `tenant` argument (RFC 0011). A run, checkpoint or queued-run record written in
///   one tenant is never read, changed or deleted through another, even with the same id.
///   A write whose `tenant` argument differs from the tenant of the record it writes
///   (`to.tenant_id` of `transition_run`, `queued.context.caller.scope.tenant_id` of
///   `put_queued_run`) fails with `internal` and changes nothing. A backend that cannot
///   keep the tenant yet answers writes in any tenant but `default` with `unsupported`
///   and reads there as empty ([`ensure_local_tenant`]).
/// - `put_run` inserts or replaces the run with the same id in its tenant.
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
/// - Run claims (RFC 0012, [`crate::claim`]) are optional too: `claim_run`, `renew_claim`,
///   `release_claim` and `put_fenced_checkpoint` come together or not at all. A fence is
///   *current* while the run's claim has its generation and was not released; expiry
///   alone does not make it stale.
///   - `claim_run` fails with `invalid_input` for a `ttl` under one millisecond and with
///     `not_found` for a run missing in the tenant. When the run has no live claim (never
///     claimed, released, or expired by the store's clock), it atomically writes a claim
///     for `owner` with the next generation (1 for the first) that expires `ttl` from now,
///     and returns it; `takeovers` is the previous claim's plus one when that claim
///     expired without a release, and 0 otherwise. While another claim is live, it
///     returns `Ok(None)` and changes nothing, whoever holds it.
///   - `renew_claim` fails with `invalid_input` for a `ttl` under one millisecond and with
///     `conflict` when `fence` is not current (`not_found` for a missing run); otherwise
///     the claim expires `ttl` from now and is returned, generation unchanged.
///   - `release_claim` ends the claim when `fence` is current, keeping its generation and
///     resetting `takeovers`, and does nothing otherwise (a stale fence, a missing run).
///   - `put_fenced_checkpoint` follows `put_checkpoint` and also fails with `conflict`,
///     writing nothing, when `fence` is not current, in one atomic step.
///   - `renew_claim` and `put_fenced_checkpoint` fail with `invalid_input` for a fence of
///     another run than the one they write. Claims are kept per tenant like runs and are
///     deleted with their run.
#[async_trait]
pub trait RunStore: Send + Sync {
    /// Inserts or replaces a run in its `tenant_id`.
    async fn put_run(&self, run: &Run) -> Result<()>;
    /// Reads a run of `tenant`.
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>>;
    /// Writes the next checkpoint of a run of `tenant`.
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()>;
    /// Reads the latest checkpoint of a run of `tenant`.
    async fn latest_checkpoint(&self, tenant: &TenantId, run: &RunId)
    -> Result<Option<Checkpoint>>;

    /// Replaces run `id` with `to` only if its stored status is `from`, atomically. `true`
    /// when it did. Lets two processes race on a run (a queue delivering a job twice, a
    /// cancel against a start) without one overwriting the other.
    ///
    /// Provided: answers `unsupported`.
    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        let _ = (tenant, id, from, to);
        Err(Error::unsupported(
            "this store cannot change a run conditionally",
        ))
    }

    /// Inserts or replaces the [`QueuedRun`] record of run `id`.
    ///
    /// Provided: answers `unsupported`.
    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        let _ = (tenant, id, queued);
        Err(Error::unsupported("this store cannot keep queued runs"))
    }

    /// Reads the [`QueuedRun`] record of run `id`.
    ///
    /// Provided: answers `unsupported`.
    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        let _ = (tenant, id);
        Err(Error::unsupported("this store cannot keep queued runs"))
    }

    /// Deletes the [`QueuedRun`] record of run `id`. Deleting a missing record succeeds.
    ///
    /// Provided: answers `unsupported`.
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        let _ = (tenant, id);
        Err(Error::unsupported("this store cannot keep queued runs"))
    }

    /// Takes the claim of run `id` for `owner`, expiring `ttl` from now, when nobody holds
    /// it. `Ok(None)` while another claim is live.
    ///
    /// Provided: answers `unsupported`.
    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &WorkerId,
        ttl: Duration,
    ) -> Result<Option<RunClaim>> {
        let _ = (tenant, id, owner, ttl);
        Err(Error::unsupported("this store cannot keep run claims"))
    }

    /// Extends the claim of `fence` to expire `ttl` from now. `conflict` once the run was
    /// claimed again or the claim released.
    ///
    /// Provided: answers `unsupported`.
    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &Fence,
        ttl: Duration,
    ) -> Result<RunClaim> {
        let _ = (tenant, fence, ttl);
        Err(Error::unsupported("this store cannot keep run claims"))
    }

    /// Gives up the claim of `fence`. Does nothing when it is no longer held.
    ///
    /// Provided: answers `unsupported`.
    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()> {
        let _ = (tenant, fence);
        Err(Error::unsupported("this store cannot keep run claims"))
    }

    /// Writes the next checkpoint like [`RunStore::put_checkpoint`], only while `fence` is
    /// current: a worker that lost the run gets `conflict` and writes nothing.
    ///
    /// Provided: answers `unsupported`.
    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &Fence,
    ) -> Result<()> {
        let _ = (tenant, checkpoint, fence);
        Err(Error::unsupported("this store cannot keep run claims"))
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
