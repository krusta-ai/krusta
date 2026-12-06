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
use krusta_core::connector::{Checkpoint, RunStore, Thread, ThreadStore};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::memory::MemoryStore;
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{RunManager, Server};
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
    let mut context = RequestContext::for_user("ana");
    context.values.insert("plan".into(), json!("pro"));
    context
}

fn as_runner(agent: &Arc<FakeAgent>) -> Arc<dyn AgentRunner> {
    Arc::clone(agent) as Arc<dyn AgentRunner>
}

/// Waits (up to a second) until `check` holds for the stored run.
async fn eventually(server: &Server, id: &RunId, check: impl Fn(&Run) -> bool) -> Run {
    for _ in 0..100 {
        if let Some(run) = server.state().store().get_run(id).await.unwrap()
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
    let run = store.get_run(&id).await.unwrap().unwrap();
    assert_eq!(run.status(), RunStatus::Pending);
    assert_eq!(run.owner.unwrap().user_id.as_deref(), Some("ana"));
    let thread = store
        .get_thread(&ThreadId::try_from("t_queued").unwrap())
        .await
        .unwrap()
        .expect("the thread was created");
    assert_eq!(thread.owner.unwrap().user_id.as_deref(), Some("ana"));
    let queued = store.get_queued_run(&id).await.unwrap().unwrap();
    assert_eq!(queued.request, request());
    assert_eq!(queued.context, caller());
    assert_eq!(agent.starts(), 0, "store_pending ran the agent");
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
        .start_stored(as_runner(&agent), &id)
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
    let stored = store.get_run(&id).await.unwrap().unwrap();
    assert_eq!(stored.status(), RunStatus::Completed);
    assert_eq!(
        store.get_queued_run(&id).await.unwrap(),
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

    let (first, second) = tokio::join!(
        runs.start_stored(as_runner(&agent), &id),
        runs.start_stored(as_runner(&agent), &id)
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
        runs.start_stored(as_runner(&agent), &id)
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
        .start_stored(as_runner(&agent), &RunId::generate())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // A pending run without its record (written by something else than store_pending).
    let run = Run::for_agent(AgentId::try_from("hello").unwrap());
    server.state().store().put_run(&run).await.unwrap();
    let err = runs
        .start_stored(as_runner(&agent), &run.id)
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
    let err = runs.start_stored(as_runner(&other), &id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let run = server.state().store().get_run(&id).await.unwrap().unwrap();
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
        .get_thread(&ThreadId::try_from("t_queued").unwrap())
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
    let err = runs.start_stored(as_runner(&agent), &id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Model);
    let store = server.state().store();
    assert_eq!(
        store.get_run(&id).await.unwrap().unwrap().status(),
        RunStatus::Failed
    );
    assert_eq!(store.get_queued_run(&id).await.unwrap(), None);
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
        .start_stored(as_runner(&agent), &id)
        .await
        .unwrap()
        .unwrap();
    drop(guard);

    let run = eventually(&server, &id, |run| run.status() == RunStatus::Failed).await;
    assert_eq!(run.error().unwrap().code, ErrorCode::Timeout);
    assert_eq!(
        server.state().store().get_queued_run(&id).await.unwrap(),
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
        .start_stored(as_runner(&agent), &id)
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
        .start_stored(as_runner(&agent), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        guard.wait().await.unwrap().run.status(),
        RunStatus::Suspended
    );
    let store = server.state().store();
    assert_eq!(
        store.get_run(&id).await.unwrap().unwrap().status(),
        RunStatus::Suspended
    );
    assert!(store.get_queued_run(&id).await.unwrap().is_some());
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
        .start_stored(as_runner(&agent), &id)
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
        server.state().store().get_queued_run(&id).await.unwrap(),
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
    async fn get_thread(&self, id: &ThreadId) -> Result<Option<Thread>> {
        self.0.get_thread(id).await
    }
    async fn list_threads(
        &self,
        resource: &ResourceId,
        page: &PageRequest,
    ) -> Result<Page<Thread>> {
        self.0.list_threads(resource, page).await
    }
    async fn delete_thread(&self, id: &ThreadId) -> Result<()> {
        self.0.delete_thread(id).await
    }
    async fn append_messages(&self, thread: &ThreadId, messages: &[Message]) -> Result<()> {
        self.0.append_messages(thread, messages).await
    }
    async fn list_messages(&self, thread: &ThreadId, page: &PageRequest) -> Result<Page<Message>> {
        self.0.list_messages(thread, page).await
    }
}

#[async_trait::async_trait]
impl RunStore for PlainStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.0.put_run(run).await
    }
    async fn get_run(&self, id: &RunId) -> Result<Option<Run>> {
        self.0.get_run(id).await
    }
    async fn put_checkpoint(&self, checkpoint: &Checkpoint) -> Result<()> {
        self.0.put_checkpoint(checkpoint).await
    }
    async fn latest_checkpoint(&self, run: &RunId) -> Result<Option<Checkpoint>> {
        self.0.latest_checkpoint(run).await
    }
}

#[tokio::test]
async fn a_store_without_queued_runs_answers_unsupported() {
    let (_server, runs) = manager_on(Arc::new(PlainStore(MemoryStore::new())));
    let agent = FakeAgent::hello();
    let err = runs
        .store_pending(&as_runner(&agent), request(), caller())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
}
