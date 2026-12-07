//! Runs stored to be started later (`RunManager::store_pending`, `start_stored` and
//! `StoredRunGuard`), as a queue worker uses them (RFC 0007).
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests fail loudly on errors"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, QueuedRun, RunStore, Thread, ThreadStore};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
use krusta_core::memory::MemoryStore;
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{RunManager, Server, StreamConfig};
use serde_json::{Value, json};
use tokio::sync::mpsc;

/// What a fake agent does when started.
enum Script {
    /// Streams these events.
    Events(Vec<RunEvent>),
    /// Streams whatever the test sends; never ends on its own.
    Channel(Mutex<Option<mpsc::UnboundedReceiver<RunEvent>>>),
    /// Fails to start.
    Fails,
    /// Waits for the gate to open, then streams these events.
    Gated(
        Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        Vec<RunEvent>,
    ),
}

struct FakeAgent {
    id: AgentId,
    script: Script,
    seen: Mutex<Vec<RunInput>>,
}

impl FakeAgent {
    fn new(id: &str, script: Script) -> Arc<Self> {
        Arc::new(Self {
            id: AgentId::try_from(id).unwrap(),
            script,
            seen: Mutex::new(Vec::new()),
        })
    }

    fn hello() -> Arc<Self> {
        Self::new("hello", Script::Events(hello_script()))
    }

    fn channel() -> (Arc<Self>, mpsc::UnboundedSender<RunEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let agent = Self::new("hello", Script::Channel(Mutex::new(Some(rx))));
        (agent, tx)
    }

    fn starts(&self) -> usize {
        self.seen.lock().unwrap().len()
    }
}

#[async_trait::async_trait]
impl AgentRunner for FakeAgent {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn description(&self) -> Option<&str> {
        None
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        self.seen.lock().unwrap().push(input);
        match &self.script {
            Script::Events(events) => Ok(futures_util::stream::iter(events.clone()).boxed()),
            Script::Channel(rx) => {
                let rx = rx.lock().unwrap().take().expect("channel agent runs once");
                Ok(futures_util::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|e| (e, rx))
                })
                .boxed())
            }
            Script::Fails => Err(Error::new(ErrorCode::Model, "the model is down")),
            Script::Gated(gate, events) => {
                let gate = gate.lock().unwrap().take().expect("gated agent runs once");
                drop(gate.await);
                Ok(futures_util::stream::iter(events.clone()).boxed())
            }
        }
    }

    async fn resume(
        &self,
        _run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        Err(Error::unsupported("no resume"))
    }
}

fn finished() -> RunEvent {
    RunEvent::RunFinished {
        status: RunStatus::Completed,
        usage: Usage {
            input_tokens: 3,
            output_tokens: 2,
        },
        error: None,
    }
}

fn hello_script() -> Vec<RunEvent> {
    vec![
        RunEvent::RunStarted,
        RunEvent::Message {
            message: Message::assistant("Olá"),
        },
        finished(),
    ]
}

/// A manager over `store`.
fn manager_on(store: Arc<dyn krusta_core::connector::Store>) -> (Server, Arc<RunManager>) {
    let server = Server::builder().store(store).build().unwrap();
    let runs = Arc::clone(server.state().runs());
    (server, runs)
}

fn manager() -> (Server, Arc<RunManager>) {
    manager_on(Arc::new(MemoryStore::new()))
}

fn request() -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user("Oi")],
        thread_id: Some(ThreadId::try_from("t_queued").unwrap()),
        resource_id: Some(ResourceId::try_from("user_1").unwrap()),
    }
}

fn caller() -> RequestContext {
    let mut context = RequestContext::for_user(krusta_core::id::UserId::from_static("ana"));
    context.values.insert("plan".into(), json!("pro"));
    context
}

fn as_runner(agent: &Arc<FakeAgent>) -> Arc<dyn AgentRunner> {
    Arc::clone(agent) as Arc<dyn AgentRunner>
}

/// Waits (up to a second) until `check` holds for the stored run.
async fn eventually(server: &Server, id: &RunId, check: impl Fn(&Run) -> bool) -> Run {
    for _ in 0..100 {
        if let Some(run) = server
            .state()
            .store()
            .get_run(&TenantId::local(), id)
            .await
            .unwrap()
            && check(&run)
        {
            return run;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the stored run never reached the expected state");
}

#[tokio::test]
async fn a_stored_run_waits_until_it_is_started() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();

    let store = server.state().store();
    let run = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Pending);
    assert_eq!(
        run.owner.and_then(|o| o.key()).map(String::from).as_deref(),
        Some("user:ana")
    );
    let thread = store
        .get_thread(&TenantId::local(), &ThreadId::try_from("t_queued").unwrap())
        .await
        .unwrap()
        .expect("the thread was created");
    assert_eq!(
        thread
            .owner
            .and_then(|o| o.key())
            .map(String::from)
            .as_deref(),
        Some("user:ana")
    );
    let queued = store
        .get_queued_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(queued.request, request());
    assert_eq!(queued.context, caller());
    assert_eq!(agent.starts(), 0, "store_pending ran the agent");
}

#[tokio::test]
async fn a_stored_run_is_started_only_in_its_tenant() {
    let store = Arc::new(MemoryStore::new());
    let (_server, runs) = manager_on(store.clone());
    let agent = FakeAgent::hello();
    let acme = TenantId::try_from("acme").unwrap();
    let mut context = caller();
    context.caller.scope = krusta_core::scope::Scope::tenant(acme.clone());
    let id = runs
        .store_pending(&as_runner(&agent), request(), context)
        .await
        .unwrap();
    let local = TenantId::local();
    let thread = request().thread_id.unwrap();
    assert_eq!(store.get_run(&local, &id).await.unwrap(), None);
    assert_eq!(store.get_thread(&local, &thread).await.unwrap(), None);
    assert!(store.get_thread(&acme, &thread).await.unwrap().is_some());

    // The same run id in another tenant names no run.
    let Err(err) = runs.start_stored(as_runner(&agent), &local, &id).await else {
        panic!("the run of acme started in default");
    };
    assert_eq!(err.code(), ErrorCode::NotFound);
    assert_eq!(agent.starts(), 0);

    let guard = runs
        .start_stored(as_runner(&agent), &acme, &id)
        .await
        .unwrap()
        .expect("the run was pending");
    let result = guard.wait().await.unwrap();
    assert_eq!(result.run.status(), RunStatus::Completed);
    assert_eq!(result.run.tenant_id, acme);
    assert_eq!(
        store.get_queued_run(&acme, &id).await.unwrap(),
        None,
        "the finished run kept its record"
    );
}

#[tokio::test]
async fn a_started_stored_run_runs_with_the_callers_context() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();

    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .expect("the run was pending");
    assert_eq!(guard.run_id(), id);
    let result = guard.wait().await.unwrap();
    assert_eq!(result.run.status(), RunStatus::Completed);
    let texts = |messages: &[Message]| -> Vec<_> {
        messages
            .iter()
            .map(|m| (m.role, m.content.clone()))
            .collect()
    };
    assert_eq!(texts(&result.messages), texts(&[Message::assistant("Olá")]));

    let seen = agent.seen.lock().unwrap().pop().unwrap();
    assert_eq!(seen.context, caller());
    assert_eq!(texts(&seen.messages), texts(&[Message::user("Oi")]));
    assert_eq!(
        seen.thread_id,
        Some(ThreadId::try_from("t_queued").unwrap())
    );

    let store = server.state().store();
    let stored = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status(), RunStatus::Completed);
    assert_eq!(
        store.get_queued_run(&TenantId::local(), &id).await.unwrap(),
        None,
        "a finished run keeps its queued-run record"
    );
    // The run left the in-memory table: listing (which only shows live runs) is empty.
    let listed = runs
        .list(&caller(), None, None, &PageRequest::default())
        .unwrap();
    assert!(listed.items.is_empty(), "the finished run is still live");
}

#[tokio::test]
async fn a_second_delivery_is_skipped() {
    let (_server, runs) = manager();
    let (agent, events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();

    let local = TenantId::local();
    let (first, second) = tokio::join!(
        runs.start_stored(as_runner(&agent), &local, &id),
        runs.start_stored(as_runner(&agent), &local, &id)
    );
    let (first, second) = (first.unwrap(), second.unwrap());
    assert!(
        first.is_some() != second.is_some(),
        "exactly one delivery must start the run"
    );
    assert_eq!(agent.starts(), 1);

    events.send(finished()).unwrap();
    let guard = first.or(second).unwrap();
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Completed
    );
    assert!(
        runs.start_stored(as_runner(&agent), &TenantId::local(), &id)
            .await
            .unwrap()
            .is_none(),
        "a finished run started again"
    );
}

#[tokio::test]
async fn missing_runs_and_records_are_not_found() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &RunId::generate())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // A pending run without its record (written by something else than store_pending).
    let run = Run::for_agent(AgentId::try_from("hello").unwrap());
    server.state().store().put_run(&run).await.unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &run.id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
    assert_eq!(agent.starts(), 0);
}

#[tokio::test]
async fn a_run_of_another_agent_is_refused() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let other = FakeAgent::new("other", Script::Events(hello_script()));
    let err = runs
        .start_stored(as_runner(&other), &TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let run = server
        .state()
        .store()
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Pending, "a refused run changed");
}

#[tokio::test]
async fn invalid_requests_store_nothing() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let mut empty = request();
    empty.messages.clear();
    let err = runs
        .store_pending(&as_runner(&agent), empty, caller())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let thread = server
        .state()
        .store()
        .get_thread(&TenantId::local(), &ThreadId::try_from("t_queued").unwrap())
        .await
        .unwrap();
    assert_eq!(thread, None, "an invalid request created a thread");
}

#[tokio::test]
async fn a_failed_start_fails_the_run_and_deletes_its_record() {
    let (server, runs) = manager();
    let agent = FakeAgent::new("hello", Script::Fails);
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model);
    let store = server.state().store();
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Failed
    );
    assert_eq!(
        store.get_queued_run(&TenantId::local(), &id).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn dropping_the_guard_fails_the_run() {
    let (server, runs) = manager();
    let (agent, _events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    drop(guard);

    let run = eventually(&server, &id, |run| run.status() == RunStatus::Failed).await;
    assert_eq!(run.error().unwrap().code, ErrorCode::Timeout);
    assert_eq!(
        server
            .state()
            .store()
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn dropping_wait_midway_fails_the_run() {
    let (server, runs) = manager();
    let (agent, _events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    let timed_out = tokio::time::timeout(Duration::from_millis(20), guard.wait()).await;
    assert!(timed_out.is_err(), "the run cannot finish on its own");

    eventually(&server, &id, |run| run.status() == RunStatus::Failed).await;
}

#[tokio::test]
async fn a_suspended_stored_run_keeps_its_record_and_leaves_the_table() {
    let (server, runs) = manager();
    let script = vec![
        RunEvent::RunStarted,
        RunEvent::Suspended {
            reason: "approval".into(),
            payload: json!({"tool": "refund"}),
        },
    ];
    let agent = FakeAgent::new("hello", Script::Events(script));
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Suspended
    );
    let store = server.state().store();
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Suspended
    );
    assert!(
        store
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .is_some()
    );
    let listed = runs
        .list(&caller(), None, None, &PageRequest::default())
        .unwrap();
    assert!(listed.items.is_empty(), "the suspended run is still live");
}

#[tokio::test]
async fn cancelling_a_started_stored_run_deletes_its_record() {
    let (server, runs) = manager();
    let (agent, _events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    let cancelled = runs.cancel(&id, &caller()).await.unwrap();
    assert_eq!(cancelled.status(), RunStatus::Cancelled);
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Cancelled
    );
    assert_eq!(
        server
            .state()
            .store()
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap(),
        None
    );
}

/// A store without queued-run records: only the required methods.
struct PlainStore(MemoryStore);

#[async_trait::async_trait]
impl ThreadStore for PlainStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.0.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        self.0.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.0.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.0.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.0.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.0.list_messages(tenant, thread, page).await
    }
}

#[async_trait::async_trait]
impl RunStore for PlainStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.0.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        self.0.get_run(tenant, id).await
    }
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        self.0.put_checkpoint(tenant, checkpoint).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        self.0.latest_checkpoint(tenant, run).await
    }
}

#[tokio::test]
async fn a_store_without_queued_runs_answers_unsupported() {
    let (server, runs) = manager_on(Arc::new(PlainStore(MemoryStore::new())));
    let agent = FakeAgent::hello();
    let err = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    let thread = runs_store_thread(&server).await;
    assert_eq!(
        thread, None,
        "an unsupported store_pending created a thread"
    );
}

async fn runs_store_thread(server: &Server) -> Option<Thread> {
    server
        .state()
        .store()
        .get_thread(&TenantId::local(), &ThreadId::try_from("t_queued").unwrap())
        .await
        .unwrap()
}

/// What [`OddStore`] does with writes of finished or suspended runs.
#[derive(Clone, Copy)]
enum Odd {
    /// Slow, to drop a guard while the run's task is storing the run.
    Slow,
    /// Failing.
    Fails,
    /// Panicking when a queued-run record is read (other writes are normal).
    PanicsOnQueuedRead,
}

/// A store whose writes of finished or suspended runs are slow or fail.
struct OddStore(MemoryStore, Odd);

#[async_trait::async_trait]
impl ThreadStore for OddStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.0.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        self.0.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.0.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.0.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.0.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.0.list_messages(tenant, thread, page).await
    }
}

#[async_trait::async_trait]
impl RunStore for OddStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        if run.status().is_terminal() || run.status() == RunStatus::Suspended {
            match self.1 {
                Odd::Slow => tokio::time::sleep(Duration::from_millis(100)).await,
                Odd::Fails => return Err(Error::new(ErrorCode::Backend, "the disk is full")),
                Odd::PanicsOnQueuedRead => {}
            }
        }
        self.0.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        self.0.get_run(tenant, id).await
    }
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        self.0.put_checkpoint(tenant, checkpoint).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        self.0.latest_checkpoint(tenant, run).await
    }
    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        self.0.transition_run(tenant, id, from, to).await
    }
    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        self.0.put_queued_run(tenant, id, queued).await
    }
    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if matches!(self.1, Odd::PanicsOnQueuedRead) {
            panic!("the store panicked");
        }
        self.0.get_queued_run(tenant, id).await
    }
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.0.delete_queued_run(tenant, id).await
    }
}

/// A panic while starting a stored run is `internal`, with the task's `JoinError` as its
/// source.
#[tokio::test]
async fn a_panic_while_starting_a_stored_run_keeps_the_join_error() {
    let (_server, runs) = manager_on(Arc::new(OddStore(
        MemoryStore::new(),
        Odd::PanicsOnQueuedRead,
    )));
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let Err(err) = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
    else {
        panic!("the start did not fail");
    };
    assert_eq!(err.code(), ErrorCode::Internal);
    let source = std::error::Error::source(&err).expect("the join error is kept");
    assert!(
        source.downcast_ref::<tokio::task::JoinError>().is_some(),
        "{source:?}"
    );
    assert_eq!(agent.starts(), 0);
}

/// The guard dropped while the run's task is storing the finished run: the run is still
/// stored as it ended, its record deleted, and it leaves the table.
#[tokio::test]
async fn dropping_the_guard_while_the_run_is_stored_still_stores_it() {
    let (server, runs) = manager_on(Arc::new(OddStore(MemoryStore::new(), Odd::Slow)));
    let (agent, events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    events.send(finished()).unwrap();
    let timed_out = tokio::time::timeout(Duration::from_millis(30), guard.wait()).await;
    assert!(
        timed_out.is_err(),
        "the slow store let the run be stored in time"
    );

    eventually(&server, &id, |run| run.status() == RunStatus::Completed).await;
    for _ in 0..100 {
        if server
            .state()
            .store()
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        server
            .state()
            .store()
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap(),
        None
    );
    let listed = runs
        .list(&caller(), None, None, &PageRequest::default())
        .unwrap();
    assert!(listed.items.is_empty(), "the abandoned run is still live");
}

#[tokio::test]
async fn a_full_table_leaves_the_run_pending() {
    let server = Server::builder()
        .streams(StreamConfig::default().max_live_runs(1))
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    let (busy, _busy_events) = FakeAgent::channel();
    let first = runs
        .store_pending(&as_runner(&busy), request(), caller())
        .await
        .unwrap();
    let _guard = runs
        .start_stored(as_runner(&busy), &TenantId::local(), &first)
        .await
        .unwrap()
        .unwrap();

    let agent = FakeAgent::hello();
    let second = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &second)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::RateLimited);
    let run = server
        .state()
        .store()
        .get_run(&TenantId::local(), &second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Pending);
    assert_eq!(agent.starts(), 0);
}

#[tokio::test]
async fn an_invalid_stored_record_is_a_backend_error() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let mut broken = request();
    broken.messages.clear();
    server
        .state()
        .store()
        .put_queued_run(&TenantId::local(), &id, &QueuedRun::new(broken, caller()))
        .await
        .unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(
        std::error::Error::source(&err).is_some(),
        "the cause was dropped"
    );
}

fn suspending_agent() -> Arc<FakeAgent> {
    let script = vec![
        RunEvent::RunStarted,
        RunEvent::Suspended {
            reason: "approval".into(),
            payload: json!({"tool": "refund"}),
        },
    ];
    FakeAgent::new("hello", Script::Events(script))
}

/// A queued run cannot be resumed, even in the moment between its suspension and its
/// leaving the table (while the suspended run is being stored).
#[tokio::test]
async fn a_queued_run_cannot_be_resumed_in_the_worker() {
    let (_server, runs) = manager_on(Arc::new(OddStore(MemoryStore::new(), Odd::Slow)));
    let agent = suspending_agent();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    // Let the run suspend; the slow store keeps it in the table while it is stored.
    let mut suspended = false;
    for _ in 0..100 {
        let run = runs.get(&id, &caller()).await.unwrap().unwrap();
        if run.status() == RunStatus::Suspended {
            suspended = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(suspended, "the run never suspended");
    let err = runs
        .resume(&id, json!({"approved": true}), caller())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Suspended
    );
}

/// A guard dropped after its run was stored and left the table writes nothing: the store
/// may hold a newer state by then.
#[tokio::test]
async fn a_late_guard_drop_keeps_a_newer_stored_state() {
    let (server, runs) = manager();
    let agent = suspending_agent();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    eventually(&server, &id, |run| run.status() == RunStatus::Suspended).await;
    for _ in 0..100 {
        let listed = runs
            .list(&caller(), None, None, &PageRequest::default())
            .unwrap();
        if listed.items.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Not live any more: cancelled through the store, as another process would.
    let cancelled = runs.cancel(&id, &caller()).await.unwrap();
    assert_eq!(cancelled.status(), RunStatus::Cancelled);

    drop(guard);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let run = server
        .state()
        .store()
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        run.status(),
        RunStatus::Cancelled,
        "the guard undid the cancel"
    );
}

/// With no retention, a guard dropped mid-run still stores the run as failed, even if a
/// prune takes the run out of the table before the write.
#[tokio::test]
async fn an_abandoned_run_is_stored_even_when_pruned() {
    let server = Server::builder()
        .streams(StreamConfig::default().retain_finished_for(Duration::ZERO))
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    let (agent, _events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    drop(guard);
    // Prunes the closed run before the spawned write runs.
    let _ = runs.list(&caller(), None, None, &PageRequest::default());
    eventually(&server, &id, |run| run.status() == RunStatus::Failed).await;
}

/// When the final state cannot be stored, `wait` says so, so the job fails.
#[tokio::test]
async fn wait_reports_a_failed_final_write() {
    let (_server, runs) = manager_on(Arc::new(OddStore(MemoryStore::new(), Odd::Fails)));
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    let err = guard.wait().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
}

/// A queued run still `pending` (no worker took it yet) is cancelled from any process; the
/// job then skips it.
#[tokio::test]
async fn a_pending_queued_run_is_cancelled_and_then_skipped() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let cancelled = runs.cancel(&id, &caller()).await.unwrap();
    assert_eq!(cancelled.status(), RunStatus::Cancelled);
    assert_eq!(
        server
            .state()
            .store()
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap(),
        None
    );
    assert!(
        runs.start_stored(as_runner(&agent), &TenantId::local(), &id)
            .await
            .unwrap()
            .is_none(),
        "a cancelled run started"
    );
    assert_eq!(agent.starts(), 0);
}

/// A queued run `running` on a worker (not live in this process) cannot be cancelled here:
/// writing `cancelled` would race the worker's own writes.
#[tokio::test]
async fn a_queued_run_running_elsewhere_answers_conflict() {
    let (server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    // Another process (a worker) started it.
    let store = server.state().store();
    let mut running = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    running.transition(RunStatus::Running).unwrap();
    assert!(
        store
            .transition_run(&TenantId::local(), &id, RunStatus::Pending, &running)
            .await
            .unwrap()
    );

    let err = runs.cancel(&id, &caller()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Running
    );
    assert!(
        store
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .is_some()
    );
}

/// A queued run that suspended (and left the worker's table) is cancelled and its record
/// deleted.
#[tokio::test]
async fn a_suspended_queued_run_is_cancelled_and_its_record_deleted() {
    let (server, runs) = manager();
    let agent = suspending_agent();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Suspended
    );
    let cancelled = runs.cancel(&id, &caller()).await.unwrap();
    assert_eq!(cancelled.status(), RunStatus::Cancelled);
    let store = server.state().store();
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Cancelled
    );
    assert_eq!(
        store.get_queued_run(&TenantId::local(), &id).await.unwrap(),
        None
    );
}

/// Another caller cannot cancel (or learn about) a queued run.
#[tokio::test]
async fn a_queued_run_of_another_caller_is_not_found() {
    let (_server, runs) = manager();
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let err = runs
        .cancel(
            &id,
            &RequestContext::for_user(krusta_core::id::UserId::from_static("bia")),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

/// What another process does to a stored run, once, while this process is in a cancel or
/// a `start_stored`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hook {
    /// On the first `get_queued_run`: a worker runs the whole run and deletes the record.
    WorkerFinishes,
    /// On the first `get_queued_run`: a worker starts the run (the record stays).
    WorkerStarts,
    /// On the first `get_run`: answers the run as read, then a cancel elsewhere stores it
    /// as cancelled and deletes the record.
    CancelledElsewhere,
}

/// A memory store with one [`Hook`].
struct HookStore {
    inner: MemoryStore,
    hook: Hook,
    fired: std::sync::atomic::AtomicBool,
}

impl HookStore {
    fn new(hook: Hook) -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(),
            hook,
            fired: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Whether `hook` is this store's hook and has not fired yet; marks it fired.
    fn fires(&self, hook: Hook) -> bool {
        self.hook == hook && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst)
    }

    /// Stores a pending queued run of the `hello` agent, bypassing the hook.
    async fn queued(&self) -> Run {
        let mut run = Run::for_agent(AgentId::try_from("hello").unwrap());
        run.owner = caller().caller.owner();
        self.inner.put_run(&run).await.unwrap();
        self.inner
            .put_queued_run(
                &TenantId::local(),
                &run.id,
                &QueuedRun::new(request(), caller()),
            )
            .await
            .unwrap();
        run
    }

    async fn status(&self, id: &RunId) -> RunStatus {
        self.inner
            .get_run(&TenantId::local(), id)
            .await
            .unwrap()
            .unwrap()
            .status()
    }
}

#[async_trait::async_trait]
impl ThreadStore for HookStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.inner.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        self.inner.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.inner.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.inner.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.inner.list_messages(tenant, thread, page).await
    }
}

#[async_trait::async_trait]
impl RunStore for HookStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.inner.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let read = self.inner.get_run(tenant, id).await?;
        if self.fires(Hook::CancelledElsewhere) {
            let mut run = read.clone().expect("the run is stored");
            run.transition(RunStatus::Cancelled)?;
            self.inner.put_run(&run).await?;
            self.inner.delete_queued_run(tenant, id).await?;
        }
        Ok(read)
    }
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        self.inner.put_checkpoint(tenant, checkpoint).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        self.inner.latest_checkpoint(tenant, run).await
    }
    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        self.inner.transition_run(tenant, id, from, to).await
    }
    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        self.inner.put_queued_run(tenant, id, queued).await
    }
    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if self.fires(Hook::WorkerFinishes) {
            let mut run = self
                .inner
                .get_run(tenant, id)
                .await?
                .expect("the run is stored");
            run.transition(RunStatus::Running)?;
            run.transition(RunStatus::Completed)?;
            self.inner.put_run(&run).await?;
            self.inner.delete_queued_run(tenant, id).await?;
        }
        if self.fires(Hook::WorkerStarts) {
            let mut run = self
                .inner
                .get_run(tenant, id)
                .await?
                .expect("the run is stored");
            run.transition(RunStatus::Running)?;
            self.inner.put_run(&run).await?;
        }
        self.inner.get_queued_run(tenant, id).await
    }
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.inner.delete_queued_run(tenant, id).await
    }
}

/// A cancel that finds the queued record gone, because a worker finished the run
/// meanwhile, never overwrites the finished run.
#[tokio::test]
async fn a_cancel_never_overwrites_a_run_that_finished_meanwhile() {
    let store = HookStore::new(Hook::WorkerFinishes);
    let (_server, runs) = manager_on(Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>);
    let run = store.queued().await;

    let err = runs.cancel(&run.id, &caller()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert_eq!(store.status(&run.id).await, RunStatus::Completed);
}

/// A cancel that read a queued run as `pending` while a worker started it answers
/// `conflict` and leaves the run and its record to the worker.
#[tokio::test]
async fn a_cancel_racing_a_worker_start_answers_conflict() {
    let store = HookStore::new(Hook::WorkerStarts);
    let (_server, runs) = manager_on(Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>);
    let run = store.queued().await;

    let err = runs.cancel(&run.id, &caller()).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
    assert_eq!(store.status(&run.id).await, RunStatus::Running);
    assert!(
        store
            .inner
            .get_queued_run(&TenantId::local(), &run.id)
            .await
            .unwrap()
            .is_some()
    );
}

/// `start_stored` skips a run cancelled between its read of the run and its read of the
/// record.
#[tokio::test]
async fn a_run_cancelled_while_starting_is_skipped() {
    let store = HookStore::new(Hook::CancelledElsewhere);
    let (_server, runs) = manager_on(Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>);
    let agent = FakeAgent::hello();
    let run = store.queued().await;

    let started = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &run.id)
        .await
        .unwrap();
    assert!(started.is_none());
    assert_eq!(agent.starts(), 0);
    assert_eq!(store.status(&run.id).await, RunStatus::Cancelled);
}

/// On a store without conditional writes, a cancel still cancels a `running` run left by
/// a previous process.
#[tokio::test]
async fn a_leftover_running_run_is_cancelled_without_conditional_writes() {
    let store = Arc::new(PlainStore(MemoryStore::new()));
    let (_server, runs) = manager_on(Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>);
    let mut run = Run::for_agent(AgentId::try_from("hello").unwrap());
    run.owner = caller().caller.owner();
    run.transition(RunStatus::Running).unwrap();
    store.0.put_run(&run).await.unwrap();

    runs.cancel(&run.id, &caller()).await.unwrap();
    assert_eq!(
        store
            .0
            .get_run(&TenantId::local(), &run.id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Cancelled
    );
}

/// A request run whose agent fails to start answers the agent's error, even when storing
/// the failed run fails too.
#[tokio::test]
async fn a_failed_start_answers_the_agents_error_when_storing_fails() {
    let (_server, runs) = manager_on(Arc::new(OddStore(MemoryStore::new(), Odd::Fails)));
    let agent = FakeAgent::new("hello", Script::Fails);
    let err = runs
        .start(as_runner(&agent), request(), caller())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model, "{err}");
    assert_eq!(agent.starts(), 1);
}

/// Issue #539: run ids are unique per tenant only. Two tenants' live runs with the same id
/// are two runs: each caller sees its own, and finishing one leaves the other live.
#[tokio::test]
async fn live_runs_of_two_tenants_with_the_same_id_are_kept_apart() {
    let store = Arc::new(MemoryStore::new());
    let (_server, runs) = manager_on(store.clone());
    let in_tenant = |tenant: &TenantId| {
        let mut context = caller();
        context.caller.scope = krusta_core::scope::Scope::tenant(tenant.clone());
        context
    };
    let acme = TenantId::try_from("acme").unwrap();
    let globex = TenantId::try_from("globex").unwrap();
    let (acme_agent, acme_tx) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&acme_agent), request(), in_tenant(&acme))
        .await
        .unwrap();
    // The same run id, stored in globex as a worker of that tenant would.
    let mut theirs = store.get_run(&acme, &id).await.unwrap().unwrap();
    theirs.tenant_id = globex.clone();
    store.put_run(&theirs).await.unwrap();
    let queued = QueuedRun::new(request(), in_tenant(&globex));
    store.put_queued_run(&globex, &id, &queued).await.unwrap();

    let (globex_agent, globex_tx) = FakeAgent::channel();
    let acme_guard = runs
        .start_stored(as_runner(&acme_agent), &acme, &id)
        .await
        .unwrap()
        .unwrap();
    let globex_guard = runs
        .start_stored(as_runner(&globex_agent), &globex, &id)
        .await
        .unwrap()
        .unwrap();
    for tenant in [&acme, &globex] {
        let run = runs.get(&id, &in_tenant(tenant)).await.unwrap();
        let run = run.expect("each tenant sees its own live run");
        assert_eq!(&run.tenant_id, tenant);
        assert_eq!(run.status(), RunStatus::Running);
        let live = runs
            .list(&in_tenant(tenant), None, None, &PageRequest::default())
            .unwrap();
        assert_eq!(live.items.len(), 1, "{tenant} lists only its own live run");
    }

    acme_tx.send(finished()).unwrap();
    drop(acme_tx);
    assert_eq!(
        acme_guard.wait().await.unwrap().run.status(),
        RunStatus::Completed
    );
    let run = runs.get(&id, &in_tenant(&globex)).await.unwrap().unwrap();
    assert_eq!(
        run.status(),
        RunStatus::Running,
        "globex's run is still live"
    );
    globex_tx.send(finished()).unwrap();
    drop(globex_tx);
    assert_eq!(
        globex_guard.wait().await.unwrap().run.status(),
        RunStatus::Completed
    );
}

/// A server on `store` whose stored runs keep a claim of `ttl`.
fn manager_with_claims(
    store: Arc<dyn krusta_core::connector::Store>,
    ttl: Duration,
) -> (Server, Arc<RunManager>) {
    let ttl = krusta_core::claim::ClaimTtl::try_from(ttl).unwrap();
    let server = Server::builder()
        .store(store)
        .streams(StreamConfig::default().claim_ttl(ttl))
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    (server, runs)
}

/// The claim another worker sees on run `id`: the one the running server holds.
async fn held_claim(store: &MemoryStore, id: &RunId) -> krusta_core::claim::RunClaim {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    match store
        .claim_run(
            &TenantId::local(),
            id,
            &WorkerId::generate(),
            ClaimTtl::DEFAULT,
        )
        .await
        .unwrap()
    {
        ClaimOutcome::Held(claim) => claim,
        other => panic!("the running run is not held: {other:?}"),
    }
}

/// Two servers on one store get the same job: the one that claims the run starts it, the
/// other skips it, and the claim is renewed while the run is longer than its TTL.
#[tokio::test]
async fn two_servers_on_one_store_start_a_run_once_and_keep_its_claim() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(300);
    let (_a_server, a) = manager_with_claims(store.clone(), ttl);
    let (_b_server, b) = manager_with_claims(store.clone(), ttl);
    let (agent, events) = FakeAgent::channel();
    let id = a
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();

    let local = TenantId::local();
    let guard = a
        .start_stored(as_runner(&agent), &local, &id)
        .await
        .unwrap()
        .expect("the first server starts the run");
    let claim = held_claim(&store, &id).await;
    assert_eq!(claim.generation, 1);
    assert!(
        b.start_stored(as_runner(&agent), &local, &id)
            .await
            .unwrap()
            .is_none(),
        "the second server started a claimed run"
    );

    // Three TTLs later the claim is still held, renewed by the first server.
    tokio::time::sleep(ttl * 3).await;
    let renewed = held_claim(&store, &id).await;
    assert_eq!(renewed.generation, 1);
    assert!(
        renewed.expires_at > claim.expires_at,
        "the claim was not renewed"
    );

    events.send(finished()).unwrap();
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Completed
    );
    // The finished run's claim was released: no lapsed claim is left for recovery.
    assert!(
        store
            .list_lapsed_claims(Duration::ZERO, None, 100)
            .await
            .unwrap()
            .iter()
            .all(|lapsed| lapsed.run_id != id)
    );
}

/// When another worker takes the run (here: its claim is ended under the server), the
/// server stops the run and stores nothing more: its job fails with `conflict`, and the
/// stored run is left as the new owner sees it.
#[tokio::test]
async fn a_server_that_loses_the_claim_stops_and_writes_nothing() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(300);
    let (_server, runs) = manager_with_claims(store.clone(), ttl);
    let (agent, events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .expect("the run starts");
    let claim = held_claim(&store, &id).await;
    store
        .release_claim(&TenantId::local(), &claim.fence())
        .await
        .unwrap();

    let err = tokio::time::timeout(Duration::from_secs(5), guard.wait())
        .await
        .expect("the run stops after losing its claim")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    let stored = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.status(),
        RunStatus::Running,
        "the stale worker wrote the run"
    );
    drop(events);
}

/// How [`FaultyClaims`] answers `renew_claim`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Renewals {
    /// Like the memory store.
    Work,
    /// Never answer.
    Stall,
    /// Answer `not_found`.
    NotFound,
    /// Fail at once with `backend`.
    Fail,
}

/// A memory store whose renewals and fenced run writes can be made to fail.
struct FaultyClaims {
    inner: MemoryStore,
    renewals: Mutex<Renewals>,
    /// `transition_fenced_run` to this status fails with `backend`.
    failing_writes: Mutex<Option<RunStatus>>,
    /// `list_lapsed_claims` releases the claims it lists, as their workers would have
    /// just after the listing.
    release_listed: Mutex<bool>,
    /// `get_queued_run` fails with `backend`.
    failing_queued_reads: Mutex<bool>,
    /// `release_lease` never answers.
    stalled_lease_releases: Mutex<bool>,
}

impl FaultyClaims {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(),
            renewals: Mutex::new(Renewals::Work),
            failing_writes: Mutex::new(None),
            release_listed: Mutex::new(false),
            failing_queued_reads: Mutex::new(false),
            stalled_lease_releases: Mutex::new(false),
        })
    }

    fn renewals(&self, renewals: Renewals) {
        *self.renewals.lock().unwrap() = renewals;
    }

    /// Makes fenced writes of runs moving to `status` fail.
    fn fail_writes_to(&self, status: RunStatus) {
        *self.failing_writes.lock().unwrap() = Some(status);
    }

    /// Whether `run`'s claim is among the lapsed ones.
    async fn lapsed(&self, run: &RunId) -> bool {
        self.inner
            .list_lapsed_claims(Duration::ZERO, None, 100)
            .await
            .unwrap()
            .iter()
            .any(|claim| &claim.run_id == run)
    }
}

#[async_trait::async_trait]
impl ThreadStore for FaultyClaims {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.inner.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        self.inner.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.inner.list_threads(tenant, resource, page).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        messages: &[Message],
    ) -> Result<()> {
        self.inner.append_messages(tenant, thread, messages).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        thread: &ThreadId,
        page: &PageRequest,
    ) -> Result<Page<Message>> {
        self.inner.list_messages(tenant, thread, page).await
    }
}

#[async_trait::async_trait]
impl RunStore for FaultyClaims {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.inner.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        self.inner.get_run(tenant, id).await
    }
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()> {
        self.inner.put_checkpoint(tenant, checkpoint).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        run: &RunId,
    ) -> Result<Option<Checkpoint>> {
        self.inner.latest_checkpoint(tenant, run).await
    }
    async fn transition_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
    ) -> Result<bool> {
        self.inner.transition_run(tenant, id, from, to).await
    }
    async fn put_queued_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        queued: &QueuedRun,
    ) -> Result<()> {
        self.inner.put_queued_run(tenant, id, queued).await
    }
    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>> {
        if *self.failing_queued_reads.lock().unwrap() {
            return Err(Error::backend(std::io::Error::other("the store is down")));
        }
        self.inner.get_queued_run(tenant, id).await
    }
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.inner.delete_queued_run(tenant, id).await
    }
    async fn claim_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        owner: &krusta_core::id::WorkerId,
        ttl: krusta_core::claim::ClaimTtl,
    ) -> Result<krusta_core::claim::ClaimOutcome> {
        self.inner.claim_run(tenant, id, owner, ttl).await
    }
    async fn renew_claim(
        &self,
        tenant: &TenantId,
        fence: &krusta_core::claim::Fence,
        ttl: krusta_core::claim::ClaimTtl,
    ) -> Result<krusta_core::claim::RunClaim> {
        let renewals = *self.renewals.lock().unwrap();
        match renewals {
            Renewals::Work => self.inner.renew_claim(tenant, fence, ttl).await,
            Renewals::Stall => std::future::pending().await,
            Renewals::NotFound => Err(Error::not_found("run", fence.run_id())),
            Renewals::Fail => Err(Error::backend(std::io::Error::other("the store is down"))),
        }
    }
    async fn release_claim(
        &self,
        tenant: &TenantId,
        fence: &krusta_core::claim::Fence,
    ) -> Result<()> {
        self.inner.release_claim(tenant, fence).await
    }
    async fn put_fenced_checkpoint(
        &self,
        tenant: &TenantId,
        checkpoint: &Checkpoint,
        fence: &krusta_core::claim::Fence,
    ) -> Result<()> {
        self.inner
            .put_fenced_checkpoint(tenant, checkpoint, fence)
            .await
    }
    async fn transition_fenced_run(
        &self,
        tenant: &TenantId,
        id: &RunId,
        from: RunStatus,
        to: &Run,
        fence: &krusta_core::claim::Fence,
    ) -> Result<bool> {
        if *self.failing_writes.lock().unwrap() == Some(to.status()) {
            return Err(Error::backend(std::io::Error::other("the store is down")));
        }
        self.inner
            .transition_fenced_run(tenant, id, from, to, fence)
            .await
    }
    async fn list_lapsed_claims(
        &self,
        grace: Duration,
        after: Option<&krusta_core::claim::LapsedCursor>,
        limit: u32,
    ) -> Result<Vec<krusta_core::claim::RunClaim>> {
        let listed = self.inner.list_lapsed_claims(grace, after, limit).await?;
        if *self.release_listed.lock().unwrap() {
            for claim in &listed {
                self.inner
                    .release_claim(&claim.tenant_id, &claim.fence())
                    .await?;
            }
        }
        Ok(listed)
    }
    async fn hold_lease(
        &self,
        name: &krusta_core::id::LeaseName,
        owner: &krusta_core::id::WorkerId,
        ttl: krusta_core::claim::ClaimTtl,
    ) -> Result<Option<krusta_core::claim::NamedLease>> {
        self.inner.hold_lease(name, owner, ttl).await
    }
    async fn release_lease(
        &self,
        name: &krusta_core::id::LeaseName,
        owner: &krusta_core::id::WorkerId,
    ) -> Result<()> {
        if *self.stalled_lease_releases.lock().unwrap() {
            return std::future::pending().await;
        }
        self.inner.release_lease(name, owner).await
    }
}

/// A started run on `store` with a claim of `ttl`, its id, and the sender of its events.
async fn claimed_run_on(
    store: &Arc<FaultyClaims>,
    ttl: Duration,
) -> (
    Server,
    krusta_server::StoredRunGuard,
    RunId,
    mpsc::UnboundedSender<RunEvent>,
) {
    let (server, runs) = manager_with_claims(
        Arc::clone(store) as Arc<dyn krusta_core::connector::Store>,
        ttl,
    );
    let (agent, events) = FakeAgent::channel();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let guard = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap()
        .expect("the run starts");
    (server, guard, id, events)
}

/// A run whose renewals never answer stops by this process's own clock, before the store
/// would let another worker in, and writes nothing more.
#[tokio::test]
async fn a_run_whose_renewals_stall_stops_by_its_own_clock() {
    let store = FaultyClaims::new();
    let (_server, guard, id, events) = claimed_run_on(&store, Duration::from_millis(300)).await;
    store.renewals(Renewals::Stall);

    let err = tokio::time::timeout(Duration::from_secs(5), guard.wait())
        .await
        .expect("the run stops when it cannot renew its claim")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    let stored = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status(), RunStatus::Running);
    drop(events);
}

/// A renewal answered `not_found` means the claim is gone: the run stops at the first
/// renewal (a third of the TTL), not at its own deadline (four fifths of it).
#[tokio::test]
async fn a_renewal_answered_not_found_stops_the_run() {
    let store = FaultyClaims::new();
    store.renewals(Renewals::NotFound);
    let (_server, guard, _id, events) = claimed_run_on(&store, Duration::from_secs(3)).await;

    let err = tokio::time::timeout(Duration::from_millis(2_000), guard.wait())
        .await
        .expect("the run stops at the first renewal")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    drop(events);
}

/// A run whose final state cannot be stored stays active in the store: its claim is left
/// to lapse, not released, so recovery finds it.
#[tokio::test]
async fn a_run_whose_final_write_fails_keeps_its_claim_for_recovery() {
    let store = FaultyClaims::new();
    let (_server, guard, id, events) = claimed_run_on(&store, Duration::from_millis(300)).await;
    store.fail_writes_to(RunStatus::Completed);

    events.send(finished()).unwrap();
    drop(guard.wait().await);
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Running
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let lapsed = store
        .list_lapsed_claims(Duration::ZERO, None, 100)
        .await
        .unwrap();
    assert!(
        lapsed.iter().any(|claim| claim.run_id == id),
        "the claim of a run left running was released: {lapsed:?}"
    );
}

/// Renewals that fail at once (not with `conflict`) are retried, but the run still stops
/// by its own deadline, before the store would let another worker in.
#[tokio::test]
async fn a_run_whose_renewals_keep_failing_stops_before_its_claim_expires() {
    let store = FaultyClaims::new();
    store.renewals(Renewals::Fail);
    let ttl = Duration::from_secs(1);
    let started = tokio::time::Instant::now();
    let (_server, guard, _id, events) = claimed_run_on(&store, ttl).await;

    let err = tokio::time::timeout(Duration::from_secs(5), guard.wait())
        .await
        .expect("the run stops when it cannot renew its claim")
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict, "{err}");
    assert!(
        started.elapsed() < ttl,
        "the run stopped {:?} after its claim, past the TTL",
        started.elapsed()
    );
    drop(events);
}

/// A start whose `pending` to `running` write fails may still have written it: the claim
/// is left to lapse, so recovery finds the run whatever happened.
#[tokio::test]
async fn a_start_whose_first_write_fails_keeps_its_claim_for_recovery() {
    let store = FaultyClaims::new();
    store.fail_writes_to(RunStatus::Running);
    let (_server, runs) = manager_with_claims(
        Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>,
        Duration::from_millis(300),
    );
    let agent = FakeAgent::hello();
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(store.lapsed(&id).await, "the claim was released");
}

/// An agent that fails to start, on a store that cannot store the failed run: the run
/// stays `running`, and its claim is left to lapse for recovery.
#[tokio::test]
async fn a_failed_start_that_cannot_be_stored_keeps_its_claim_for_recovery() {
    let store = FaultyClaims::new();
    store.fail_writes_to(RunStatus::Failed);
    let (_server, runs) = manager_with_claims(
        Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>,
        Duration::from_millis(300),
    );
    let agent = FakeAgent::new("hello", Script::Fails);
    let id = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &TenantId::local(), &id)
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model, "{err}");
    assert_eq!(
        store
            .get_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .unwrap()
            .status(),
        RunStatus::Running
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(store.lapsed(&id).await, "the claim was released");
}

/// A server on `store` with `agent`, claims of `ttl` and recovery with no grace.
fn recovering_server(
    store: Arc<dyn krusta_core::connector::Store>,
    agent: &Arc<FakeAgent>,
    ttl: Duration,
) -> Server {
    Server::builder()
        .store(store)
        .agent(as_runner(agent))
        .streams(
            StreamConfig::default().claim_ttl(krusta_core::claim::ClaimTtl::try_from(ttl).unwrap()),
        )
        .recovery(krusta_server::RecoveryConfig::default().grace(Duration::ZERO))
        .build()
        .unwrap()
}

/// A stored run that a worker started and then died with: `running`, with a claim of
/// `ttl` held by a worker that will never renew it.
async fn orphaned_run(
    store: &impl RunStore,
    runs: &RunManager,
    agent: &Arc<FakeAgent>,
    ttl: Duration,
) -> RunId {
    use krusta_core::claim::{ClaimOutcome, ClaimTtl};
    use krusta_core::id::WorkerId;
    let id = runs
        .store_pending(&as_runner(agent), request(), caller())
        .await
        .unwrap();
    let local = TenantId::local();
    let outcome = store
        .claim_run(
            &local,
            &id,
            &WorkerId::generate(),
            ClaimTtl::try_from(ttl).unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(outcome, ClaimOutcome::Claimed(_)));
    let mut run = store.get_run(&local, &id).await.unwrap().unwrap();
    run.transition(RunStatus::Running).unwrap();
    store.put_run(&run).await.unwrap();
    id
}

/// A run whose worker died is restarted once its claim lapses: from its queued-run
/// record, with the claim's TTL doubled for the takeover, and it then finishes normally.
#[tokio::test]
async fn a_run_whose_worker_died_is_restarted_with_a_longer_claim() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(500);
    let (agent, events) = FakeAgent::channel();
    let server = recovering_server(store.clone(), &agent, ttl);
    let id = orphaned_run(&store, server.state().runs(), &agent, ttl).await;

    assert_eq!(
        server.recover_lapsed_runs().await.unwrap(),
        0,
        "a live claim was restarted"
    );
    tokio::time::sleep(ttl * 2).await;
    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 1);
    assert_eq!(agent.starts(), 1);
    assert_eq!(agent.seen.lock().unwrap()[0].run_id, id);

    let claim = held_claim(&store, &id).await;
    assert_eq!((claim.generation, claim.takeovers), (2, 1));
    let left = claim.expires_at.as_millis() - krusta_core::time::Timestamp::now().as_millis();
    assert!(left > 500, "the claim was not doubled: {left} ms left");
    assert_eq!(
        server.recover_lapsed_runs().await.unwrap(),
        0,
        "a restarted run was restarted again"
    );

    events.send(finished()).unwrap();
    let done = eventually(&server, &id, |run| run.status() == RunStatus::Completed).await;
    assert_eq!(done.status(), RunStatus::Completed);
}

/// Of two servers on one store, only the one that holds the `run_recovery` lease restarts
/// lapsed runs.
#[tokio::test]
async fn only_the_recovery_leader_restarts_runs() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let leader = recovering_server(store.clone(), &agent, ttl);
    let other = recovering_server(store.clone(), &agent, ttl);
    assert_eq!(leader.recover_lapsed_runs().await.unwrap(), 0);

    orphaned_run(&store, leader.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;
    assert_eq!(other.recover_lapsed_runs().await.unwrap(), 0);
    assert_eq!(
        agent.starts(),
        0,
        "a server without the lease restarted a run"
    );
    assert_eq!(leader.recover_lapsed_runs().await.unwrap(), 1);
    assert_eq!(agent.starts(), 1);
}

/// A store without run claims cannot recover runs.
#[tokio::test]
async fn recovery_needs_a_store_with_claims() {
    let (agent, _events) = FakeAgent::channel();
    let server = Server::builder()
        .store(Arc::new(PlainStore(MemoryStore::new())))
        .agent(as_runner(&agent))
        .build()
        .unwrap();
    let err = server.recover_lapsed_runs().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
}

/// The run claim of `id` as the store lists it once lapsed, if it is.
async fn listed_lapsed(store: &MemoryStore, id: &RunId) -> Option<krusta_core::claim::RunClaim> {
    store
        .list_lapsed_claims(Duration::ZERO, None, 100)
        .await
        .unwrap()
        .into_iter()
        .find(|claim| &claim.run_id == id)
}

/// A leader at capacity leaves a lapsed run alone, listed for a later round, rather than
/// taking its claim and giving it up.
#[tokio::test]
async fn a_leader_at_capacity_leaves_lapsed_runs_for_a_later_round() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = Server::builder()
        .store(store.clone())
        .agent(as_runner(&agent))
        .streams(
            StreamConfig::default()
                .max_live_runs(1)
                .claim_ttl(krusta_core::claim::ClaimTtl::try_from(ttl).unwrap()),
        )
        .recovery(krusta_server::RecoveryConfig::default().grace(Duration::ZERO))
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    let (busy, _busy_events) = FakeAgent::channel();
    let first = runs
        .store_pending(&as_runner(&busy), request(), caller())
        .await
        .unwrap();
    let _guard = runs
        .start_stored(as_runner(&busy), &TenantId::local(), &first)
        .await
        .unwrap()
        .unwrap();
    let id = orphaned_run(&store, &runs, &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    assert_eq!(agent.starts(), 0);
    let claim = listed_lapsed(&store, &id)
        .await
        .expect("the run left the list");
    assert_eq!(claim.generation, 1, "the claim was taken");

    // The full leader gave the lease up: a server with room leads and restarts the run.
    let (spare, _spare_events) = FakeAgent::channel();
    let other = recovering_server(store.clone(), &spare, ttl);
    assert_eq!(other.recover_lapsed_runs().await.unwrap(), 1);
    assert_eq!(spare.starts(), 1);
}

/// A run whose queued-run record is gone can never restart: recovery stores it as failed
/// and gives up its claim, so it leaves the list.
#[tokio::test]
async fn a_lapsed_run_without_its_record_is_failed() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = recovering_server(store.clone(), &agent, ttl);
    let id = orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    store
        .delete_queued_run(&TenantId::local(), &id)
        .await
        .unwrap();
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    let run = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(run.error().unwrap().code, ErrorCode::Backend);
    assert!(listed_lapsed(&store, &id).await.is_none());
    assert_eq!(agent.starts(), 0);
}

/// An experiment run is never restarted, since a restart would run without its mocks
/// (RFC 0017): recovery stores it as failed with `timeout` and gives up its claim.
#[tokio::test]
async fn a_lapsed_experiment_run_is_failed_not_restarted() {
    use krusta_core::experiment::ExperimentRef;
    use krusta_core::id::{DatasetItemId, ExperimentId};

    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = recovering_server(store.clone(), &agent, ttl);
    let id = orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    let local = TenantId::local();
    let mut run = store.get_run(&local, &id).await.unwrap().unwrap();
    run.experiment = Some(ExperimentRef::new(
        ExperimentId::try_from("exp_1").unwrap(),
        DatasetItemId::try_from("dsi_1").unwrap(),
    ));
    store.put_run(&run).await.unwrap();
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    let run = store.get_run(&local, &id).await.unwrap().unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(run.error().unwrap().code, ErrorCode::Timeout);
    assert!(run.experiment.is_some());
    assert!(listed_lapsed(&store, &id).await.is_none());
    assert!(store.get_queued_run(&local, &id).await.unwrap().is_none());
    assert_eq!(agent.starts(), 0);
}

/// A leader without the agent of a lapsed run gives the lease up, so a server that has the
/// agent leads the next round and restarts it.
#[tokio::test]
async fn a_leader_without_the_agent_hands_the_lease_on() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let other_agent = FakeAgent::new("other", Script::Events(hello_script()));
    let without = recovering_server(store.clone(), &other_agent, ttl);
    let with = recovering_server(store.clone(), &agent, ttl);
    orphaned_run(&store, with.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(without.recover_lapsed_runs().await.unwrap(), 0);
    assert_eq!(with.recover_lapsed_runs().await.unwrap(), 1);
    assert_eq!(agent.starts(), 1);
}

/// A round dropped while it restarts a run (a caller's timeout, a server stopping) never
/// cuts the restart short: the run still starts and completes.
#[tokio::test]
async fn a_dropped_round_still_restarts_the_run() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (open, gate) = tokio::sync::oneshot::channel();
    let agent = FakeAgent::new(
        "hello",
        Script::Gated(Mutex::new(Some(gate)), hello_script()),
    );
    let server = recovering_server(store.clone(), &agent, ttl);
    let id = orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    let round = tokio::time::timeout(Duration::from_millis(100), server.recover_lapsed_runs());
    assert!(
        round.await.is_err(),
        "the round ended before the gate opened"
    );
    for _ in 0..100 {
        if agent.starts() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(agent.starts(), 1);
    open.send(()).unwrap();
    let done = eventually(&server, &id, |run| run.status().is_terminal()).await;
    assert_eq!(done.status(), RunStatus::Completed);
}

/// The lease a test server holds, as another worker sees it: `true` when it cannot take it.
async fn lease_is_held(store: &MemoryStore) -> bool {
    use krusta_core::claim::ClaimTtl;
    use krusta_core::id::{LeaseName, WorkerId};
    let name = LeaseName::try_from("run_recovery").unwrap();
    let worker = WorkerId::generate();
    let held = store
        .hold_lease(&name, &worker, ClaimTtl::MIN)
        .await
        .unwrap()
        .is_none();
    if !held {
        store.release_lease(&name, &worker).await.unwrap();
    }
    held
}

/// `serve` runs a recovery round at boot, and gives the leader lease up when it stops.
#[tokio::test]
async fn serving_recovers_at_boot_and_hands_the_lease_on_when_stopping() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = recovering_server(store.clone(), &agent, ttl);
    orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(server.serve_with_shutdown("127.0.0.1:0", async move {
        drop(stopped.await);
    }));
    for _ in 0..100 {
        if agent.starts() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(agent.starts(), 1, "no round ran at boot");
    assert!(lease_is_held(&store).await);

    stop.send(()).unwrap();
    for _ in 0..100 {
        if !lease_is_held(&store).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !lease_is_held(&store).await,
        "the lease was kept after the stop"
    );
    serving.abort();
}

/// With recovery disabled, `serve` restarts nothing.
#[tokio::test]
async fn a_server_with_recovery_disabled_restarts_nothing() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = Server::builder()
        .store(store.clone())
        .agent(as_runner(&agent))
        .recovery(krusta_server::RecoveryConfig::disabled())
        .build()
        .unwrap();
    orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    let serving = tokio::spawn(server.serve_with_shutdown("127.0.0.1:0", std::future::pending()));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(agent.starts(), 0);
    assert!(!lease_is_held(&store).await);
    serving.abort();
}

/// A server on the faulty `store` with a fresh channel agent, claims of `ttl` and
/// recovery with no grace.
fn recovering_faulty(store: &Arc<FaultyClaims>, ttl: Duration) -> (Server, Arc<FakeAgent>) {
    let (agent, _events) = FakeAgent::channel();
    let server = recovering_server(
        Arc::clone(store) as Arc<dyn krusta_core::connector::Store>,
        &agent,
        ttl,
    );
    (server, agent)
}

/// A claim released between the listing and the restart (its worker stored the run's last
/// state) is a fresh claim, not a takeover: recovery gives it back and starts nothing.
#[tokio::test]
async fn a_claim_released_after_the_listing_is_left_alone() {
    let store = FaultyClaims::new();
    let ttl = Duration::from_millis(200);
    let (server, agent) = recovering_faulty(&store, ttl);
    let id = orphaned_run(&store.inner, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;
    *store.release_listed.lock().unwrap() = true;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    assert_eq!(agent.starts(), 0);
    // Recovery took a fresh claim (generation 2) and gave it back: a third worker gets one
    // at once, again with no takeover.
    let outcome = store
        .inner
        .claim_run(
            &TenantId::local(),
            &id,
            &krusta_core::id::WorkerId::generate(),
            krusta_core::claim::ClaimTtl::DEFAULT,
        )
        .await
        .unwrap();
    let krusta_core::claim::ClaimOutcome::Claimed(claim) = outcome else {
        panic!("the fresh claim was kept: {outcome:?}");
    };
    assert_eq!((claim.generation, claim.takeovers), (3, 0));
}

/// A read that fails after the claim was taken leaves the claim to lapse again, so a later
/// round retries the run.
#[tokio::test]
async fn a_restart_that_fails_after_the_claim_leaves_it_to_lapse() {
    let store = FaultyClaims::new();
    let ttl = Duration::from_millis(200);
    let (server, agent) = recovering_faulty(&store, ttl);
    let id = orphaned_run(&store.inner, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;
    *store.failing_queued_reads.lock().unwrap() = true;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    assert_eq!(agent.starts(), 0);
    // The claim taken by the restart has twice the TTL; it lapses after that.
    tokio::time::sleep(ttl * 3).await;
    assert!(store.lapsed(&id).await, "the claim was released");
    let run = store
        .inner
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Running);
}

/// A run whose queued-run record is corrupt can never restart: recovery stores it as
/// failed and deletes the record.
#[tokio::test]
async fn a_lapsed_run_with_a_corrupt_record_is_failed() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let server = recovering_server(store.clone(), &agent, ttl);
    let id = orphaned_run(&store, server.state().runs(), &agent, ttl).await;
    let mut broken = request();
    broken.messages.clear();
    store
        .put_queued_run(&TenantId::local(), &id, &QueuedRun::new(broken, caller()))
        .await
        .unwrap();
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 0);
    let run = store
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(run.error().unwrap().code, ErrorCode::Backend);
    assert!(
        store
            .get_queued_run(&TenantId::local(), &id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(listed_lapsed(&store, &id).await.is_none());
    assert_eq!(agent.starts(), 0);
}

/// A store that never answers a lease release does not hold a stopping server up: the
/// lease is given up within a bound, and otherwise left to lapse.
#[tokio::test]
async fn a_hung_lease_release_does_not_hold_the_shutdown_up() {
    let store = FaultyClaims::new();
    *store.stalled_lease_releases.lock().unwrap() = true;
    let (server, _agent) = recovering_faulty(&store, Duration::from_millis(200));
    let serving = server.serve_with_shutdown("127.0.0.1:0", std::future::ready(()));
    let stopped = tokio::time::timeout(Duration::from_secs(6), serving).await;
    assert!(stopped.is_ok(), "the shutdown waited on the lease release");
}

/// Lapsed runs this server cannot restart never hide the ones it can: with a batch of one
/// claim, the older run of an agent it does not have is paged past.
#[tokio::test]
async fn runs_nobody_here_can_restart_do_not_block_recovery() {
    let store = Arc::new(MemoryStore::new());
    let ttl = Duration::from_millis(200);
    let (agent, _events) = FakeAgent::channel();
    let unknown = FakeAgent::new("unknown", Script::Events(hello_script()));
    let server = Server::builder()
        .store(store.clone())
        .agent(as_runner(&agent))
        .streams(
            StreamConfig::default().claim_ttl(krusta_core::claim::ClaimTtl::try_from(ttl).unwrap()),
        )
        .recovery(
            krusta_server::RecoveryConfig::default()
                .grace(Duration::ZERO)
                .batch(1),
        )
        .build()
        .unwrap();
    let stuck = orphaned_run(&*store, server.state().runs(), &unknown, ttl).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let id = orphaned_run(&*store, server.state().runs(), &agent, ttl).await;
    tokio::time::sleep(ttl * 2).await;

    assert_eq!(server.recover_lapsed_runs().await.unwrap(), 1);
    assert_eq!(agent.seen.lock().unwrap()[0].run_id, id);
    assert!(listed_lapsed(&store, &stuck).await.is_some());
}
