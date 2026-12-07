//! A store handle bound to one tenant (RFC 0011, "Storage traits"; RFC 0006,
//! "Ownership"): what the `/v1` routes and custom routes use, so a route cannot name
//! another tenant.

use krusta_core::Result;
use krusta_core::connector::{
    Checkpoint, QueuedRun, Resource, Store, Thread, ThreadFilter, ensure_same_tenant,
};
use krusta_core::id::{ResourceId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::PrincipalKey;
use krusta_core::run::{Run, RunStatus};

/// A store bound to one tenant. Every read and delete works in that tenant, and every
/// write whose record carries a tenant ([`create_thread`](Self::create_thread),
/// [`put_run`](Self::put_run), [`transition_run`](Self::transition_run),
/// [`put_resource`](Self::put_resource), [`put_queued_run`](Self::put_queued_run)) fails
/// with `internal` and writes nothing when the record's tenant is not the handle's: that is
/// a bug in server or route code, never the caller's input.
///
/// Get one from [`ServerState::scoped`](crate::ServerState::scoped).
///
/// ```
/// use axum::extract::State;
/// use krusta_core::id::ThreadId;
/// use krusta_server::{CallerContext, ServerState};
///
/// // A custom route: it reads the thread in the caller's tenant, and cannot name another.
/// async fn has_thread(
///     State(state): State<ServerState>,
///     CallerContext(context): CallerContext,
/// ) -> krusta_core::Result<String> {
///     let id = ThreadId::try_from("t1")?;
///     let thread = state.scoped(&context.caller).get_thread(&id).await?;
///     Ok(thread.is_some().to_string())
/// }
/// ```
pub struct Scoped<'a, S: ?Sized> {
    store: &'a S,
    tenant: TenantId,
}

impl<S: ?Sized> std::fmt::Debug for Scoped<'_, S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scoped")
            .field("tenant", &self.tenant)
            .finish_non_exhaustive()
    }
}

impl<'a, S: Store + ?Sized> Scoped<'a, S> {
    /// Binds `store` to `tenant`.
    pub(crate) fn new(store: &'a S, tenant: TenantId) -> Self {
        Self { store, tenant }
    }

    /// Creates `thread`. Its `tenant_id` must be the handle's.
    pub async fn create_thread(&self, thread: &Thread) -> Result<()> {
        ensure_same_tenant(&self.tenant, &thread.tenant_id)?;
        self.store.create_thread(thread).await
    }

    /// Reads thread `id`.
    pub async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        self.store.get_thread(&self.tenant, id).await
    }

    /// Lists the threads of `filter`'s resource, newest first.
    pub async fn list_threads(
        &self,
        filter: &ThreadFilter,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.store.list_threads(&self.tenant, filter, page).await
    }

    /// Deletes thread `id` and its messages. Deleting a missing thread succeeds.
    pub async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        self.store.delete_thread(&self.tenant, id).await
    }

    /// Appends `messages` to `thread`, atomically.
    pub async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        self.store
            .append_messages(&self.tenant, thread, messages)
            .await
    }

    /// Lists the messages of `thread`, oldest first.
    pub async fn list_messages(
        &self,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.store.list_messages(&self.tenant, thread, page).await
    }

    /// Inserts or replaces `resource`. Its `tenant_id` must be the handle's.
    pub async fn put_resource(&self, resource: &Resource) -> Result<()> {
        ensure_same_tenant(&self.tenant, &resource.tenant_id)?;
        self.store.put_resource(resource).await
    }

    /// The resource `id` of `owner` (`None`: the resource with no owner).
    pub async fn get_resource(
        &self,
        owner: Option<&PrincipalKey>,
        id: &ResourceId,
    ) -> Result<Option<Resource>> {
        self.store.get_resource(&self.tenant, owner, id).await
    }

    /// Inserts or replaces `run`. Its `tenant_id` must be the handle's.
    pub async fn put_run(&self, run: &Run) -> Result<()> {
        ensure_same_tenant(&self.tenant, &run.tenant_id)?;
        self.store.put_run(run).await
    }

    /// Reads run `id`.
    pub async fn get_run(&self, id: &RunId) -> Result<Option<Run>> {
        self.store.get_run(&self.tenant, id).await
    }

    /// Writes the next checkpoint of a run.
    pub async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()> {
        self.store.put_checkpoint(&self.tenant, checkpoint).await
    }

    /// Reads the latest checkpoint of `run`.
    pub async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>> {
        self.store.latest_checkpoint(&self.tenant, run).await
    }

    /// Replaces run `id` with `to` only if its stored status is `from`; `true` when it did.
    /// `to.tenant_id` must be the handle's.
    pub async fn transition_run(&self, id: &RunId, from: RunStatus, to: &Run) -> Result<bool> {
        ensure_same_tenant(&self.tenant, &to.tenant_id)?;
        self.store.transition_run(&self.tenant, id, from, to).await
    }

    /// Inserts or replaces the queued-run record of run `id`. The tenant of its caller
    /// (`queued.context.caller.scope.tenant_id`) must be the handle's.
    pub async fn put_queued_run(&self, id: &RunId, queued: &QueuedRun) -> Result<()> {
        ensure_same_tenant(&self.tenant, &queued.context.caller.scope.tenant_id)?;
        self.store.put_queued_run(&self.tenant, id, queued).await
    }

    /// Reads the queued-run record of run `id`.
    pub async fn get_queued_run(&self, id: &RunId) -> Result<Option<QueuedRun>> {
        self.store.get_queued_run(&self.tenant, id).await
    }

    /// Deletes the queued-run record of run `id`. Deleting a missing record succeeds.
    pub async fn delete_queued_run(&self, id: &RunId) -> Result<()> {
        self.store.delete_queued_run(&self.tenant, id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use krusta_core::ErrorCode;
    use krusta_core::api::CreateRunRequest;
    use krusta_core::connector::{RunStore, ThreadStore};
    use krusta_core::id::AgentId;
    use krusta_core::memory::MemoryStore;
    use krusta_core::runner::RequestContext;

    fn acme() -> TenantId {
        TenantId::try_from("acme").unwrap()
    }

    #[tokio::test]
    async fn writes_of_another_tenant_fail_and_write_nothing() {
        let store = MemoryStore::default();
        let local = TenantId::local();
        let scoped = Scoped::new(&store, acme());

        let thread = Thread::new(ResourceId::try_from("r").unwrap());
        let err = scoped.create_thread(&thread).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(
            store
                .get_thread(&local, &thread.id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .get_thread(&acme(), &thread.id)
                .await
                .unwrap()
                .is_none()
        );

        let run = Run::for_agent(AgentId::try_from("a").unwrap());
        let err = scoped.put_run(&run).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert!(store.get_run(&local, &run.id).await.unwrap().is_none());
        assert!(store.get_run(&acme(), &run.id).await.unwrap().is_none());

        let resource = Resource::new(local.clone(), ResourceId::try_from("r").unwrap(), None);
        let err = scoped.put_resource(&resource).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        for tenant in [&local, &acme()] {
            let read = store
                .get_resource(tenant, None, &resource.id)
                .await
                .unwrap();
            assert!(read.is_none(), "{tenant}");
        }

        // The tenant of a queued run is its caller's.
        let request: CreateRunRequest = serde_json::from_value(serde_json::json!({
            "messages": [{"role": "user", "content": [{"type": "text", "text": "Oi"}]}]
        }))
        .unwrap();
        let queued = QueuedRun::new(request, RequestContext::default());
        let err = scoped.put_queued_run(&run.id, &queued).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        for tenant in [&local, &acme()] {
            let read = store.get_queued_run(tenant, &run.id).await.unwrap();
            assert!(read.is_none(), "{tenant}");
        }
    }

    #[tokio::test]
    async fn a_transition_to_a_run_of_another_tenant_changes_nothing() {
        let store = MemoryStore::default();
        let scoped = Scoped::new(&store, acme());
        let mut pending = Run::for_agent(AgentId::try_from("a").unwrap());
        pending.tenant_id = acme();
        scoped.put_run(&pending).await.unwrap();

        let mut moved = pending.clone();
        moved.transition(RunStatus::Running).unwrap();
        moved.tenant_id = TenantId::local();
        let err = scoped
            .transition_run(&pending.id, RunStatus::Pending, &moved)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Internal);
        assert_eq!(scoped.get_run(&pending.id).await.unwrap(), Some(pending));
    }

    #[tokio::test]
    async fn reads_stay_in_the_handle_tenant() {
        let store = MemoryStore::default();
        let mut run = Run::for_agent(AgentId::try_from("a").unwrap());
        run.tenant_id = acme();
        Scoped::new(&store, acme()).put_run(&run).await.unwrap();

        let local = Scoped::new(&store, TenantId::local());
        assert!(local.get_run(&run.id).await.unwrap().is_none());
        let scoped = Scoped::new(&store, acme());
        assert_eq!(scoped.get_run(&run.id).await.unwrap(), Some(run));
    }
}
