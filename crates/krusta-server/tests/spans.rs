//! A run's background tasks run inside the span of the request that started them, so an
//! app exporting traces sees the run's work nested under its request.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "tests fail loudly on errors"
)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::Result;
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::connector::{Checkpoint, QueuedRun, RunStore, Thread, ThreadStore};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId};
use krusta_core::memory::MemoryStore;
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_server::{RunManager, Server};
use serde_json::Value;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Instrument, Metadata, Subscriber};
use tracing_core::span::Current;

/// A minimal subscriber that tracks the span each thread is in (enough for
/// `Span::current()`) and notes, for each event, its `step` field and that span.
///
/// It is set with `set_default`, which covers one thread: the tests keep
/// `#[tokio::test]`'s current-thread runtime, so spawned tasks see it too.
#[derive(Default)]
struct Spans {
    next: AtomicU64,
    metadata: Mutex<HashMap<u64, &'static Metadata<'static>>>,
    entered: Mutex<HashMap<std::thread::ThreadId, Vec<Id>>>,
    seen: Mutex<Vec<(String, Option<Id>)>>,
}

/// Reads an event's `step` field.
#[derive(Default)]
struct Step(String);

impl Visit for Step {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "step" {
            value.clone_into(&mut self.0);
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
}

impl Spans {
    fn current(&self) -> Option<Id> {
        let thread = std::thread::current().id();
        self.entered
            .lock()
            .unwrap()
            .get(&thread)
            .and_then(|stack| stack.last().cloned())
    }

    /// Waits (up to a second) for an event with this `step` and returns its span.
    async fn span_of(&self, step: &str) -> Option<Id> {
        for _ in 0..100 {
            let found = self
                .seen
                .lock()
                .unwrap()
                .iter()
                .find(|(seen, _)| seen == step)
                .map(|(_, span)| span.clone());
            if let Some(span) = found {
                return span;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no `{step}` event: {:?}", self.seen.lock().unwrap());
    }
}

/// The subscriber itself, sharing its notes with the test.
struct Recorder(Arc<Spans>);

impl Subscriber for Recorder {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let id = self.0.next.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.metadata.lock().unwrap().insert(id, span.metadata());
        Id::from_u64(id)
    }

    fn current_span(&self) -> Current {
        let Some(id) = self.0.current() else {
            return Current::none();
        };
        let metadata = self.0.metadata.lock().unwrap()[&id.into_u64()];
        Current::new(id, metadata)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut step = Step::default();
        event.record(&mut step);
        if !step.0.is_empty() {
            let current = self.0.current();
            self.0.seen.lock().unwrap().push((step.0, current));
        }
    }

    fn enter(&self, span: &Id) {
        let thread = std::thread::current().id();
        self.0
            .entered
            .lock()
            .unwrap()
            .entry(thread)
            .or_default()
            .push(span.clone());
    }

    fn exit(&self, _: &Id) {
        let thread = std::thread::current().id();
        if let Some(stack) = self.0.entered.lock().unwrap().get_mut(&thread) {
            stack.pop();
        }
    }
}

/// What a [`SpanAgent`]'s run does after logging `stream`.
#[derive(Clone, Copy)]
enum Script {
    Finishes,
    /// Suspends; resuming it logs `resume` and `resumed`, then finishes.
    Suspends,
    /// Never ends.
    Hangs,
}

/// An agent that logs an event when it starts and when its stream is polled.
struct SpanAgent {
    id: AgentId,
    script: Script,
}

fn finished() -> RunEvent {
    RunEvent::RunFinished {
        status: RunStatus::Completed,
        usage: Usage::default(),
        error: None,
    }
}

#[async_trait::async_trait]
impl AgentRunner for SpanAgent {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn description(&self) -> Option<&str> {
        None
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, _input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        tracing::info!(step = "start");
        let script = self.script;
        let first = futures_util::stream::once(async move {
            tracing::info!(step = "stream");
            match script {
                Script::Finishes => finished(),
                Script::Suspends => RunEvent::Suspended {
                    reason: "approval".into(),
                    payload: Value::Null,
                },
                Script::Hangs => RunEvent::RunStarted,
            }
        });
        Ok(match script {
            Script::Hangs => first.chain(futures_util::stream::pending()).boxed(),
            Script::Finishes | Script::Suspends => first.boxed(),
        })
    }

    async fn resume(
        &self,
        _run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        tracing::info!(step = "resume");
        Ok(futures_util::stream::once(async {
            tracing::info!(step = "resumed");
            finished()
        })
        .boxed())
    }
}

/// A memory store that logs some writes once `logging` is on, and can hang `put_run`.
#[derive(Default)]
struct LoggingStore {
    inner: MemoryStore,
    logging: AtomicBool,
    hang_put_run: AtomicBool,
}

impl LoggingStore {
    fn log(&self, step: &str) {
        if self.logging.load(Ordering::SeqCst) {
            tracing::info!(step);
        }
    }
}

#[async_trait::async_trait]
impl ThreadStore for LoggingStore {
    async fn create_thread(&self, thread: &Thread) -> Result<()> {
        self.inner.create_thread(thread).await
    }
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>> {
        self.inner.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        resource: &krusta_core::connector::ThreadFilter,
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
impl RunStore for LoggingStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        if self.hang_put_run.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        self.log("put_run");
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
        self.log("transition_run");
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
        self.inner.get_queued_run(tenant, id).await
    }
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.log("delete_queued_run");
        self.inner.delete_queued_run(tenant, id).await
    }
}

struct Setup {
    spans: Arc<Spans>,
    store: Arc<LoggingStore>,
    _server: Server,
    runs: Arc<RunManager>,
    agent: Arc<dyn AgentRunner>,
    _subscriber: tracing::subscriber::DefaultGuard,
}

fn setup(script: Script) -> Setup {
    let spans = Arc::new(Spans::default());
    let subscriber = tracing::subscriber::set_default(Recorder(Arc::clone(&spans)));
    let store = Arc::new(LoggingStore::default());
    let server = Server::builder()
        .store(Arc::clone(&store) as Arc<dyn krusta_core::connector::Store>)
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    let agent = Arc::new(SpanAgent {
        id: AgentId::try_from("hello").unwrap(),
        script,
    }) as Arc<dyn AgentRunner>;
    Setup {
        spans,
        store,
        _server: server,
        runs,
        agent,
        _subscriber: subscriber,
    }
}

fn request() -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user("Oi")],
        thread_id: None,
        resource_id: None,
    }
}

fn caller() -> RequestContext {
    RequestContext::for_user(krusta_core::id::UserId::from_static("ana"))
}

/// The span's id, which exists since the test subscriber enables every span.
fn id_of(span: &tracing::Span) -> Option<Id> {
    let id = span.id();
    assert!(id.is_some(), "the span is enabled");
    id
}

/// A run started by a request handler (`RunManager::start`) starts and streams inside the
/// request's span.
#[tokio::test]
async fn a_started_run_works_inside_the_request_span() {
    let t = setup(Script::Finishes);
    let request_span = tracing::info_span!("request");

    t.runs
        .start(Arc::clone(&t.agent), request(), caller())
        .instrument(request_span.clone())
        .await
        .unwrap();

    assert_eq!(t.spans.span_of("start").await, id_of(&request_span));
    assert_eq!(t.spans.span_of("stream").await, id_of(&request_span));
}

/// A stored run started by a queue job starts and streams inside the job's span.
#[tokio::test]
async fn a_stored_run_works_inside_the_job_span() {
    let t = setup(Script::Finishes);
    let id = t
        .runs
        .store_pending(&t.agent, request(), caller())
        .await
        .unwrap();
    let job_span = tracing::info_span!("job");

    let guard = t
        .runs
        .start_stored(Arc::clone(&t.agent), &TenantId::local(), &id)
        .instrument(job_span.clone())
        .await
        .unwrap()
        .expect("the run is pending");
    guard.wait().await.unwrap();

    assert_eq!(t.spans.span_of("start").await, id_of(&job_span));
    assert_eq!(t.spans.span_of("stream").await, id_of(&job_span));
}

/// A resumed run resumes and streams inside the span of the resume request, not the one
/// that started it.
#[tokio::test]
async fn a_resumed_run_works_inside_the_resume_span() {
    let t = setup(Script::Suspends);
    let id = t
        .runs
        .start(Arc::clone(&t.agent), request(), caller())
        .instrument(tracing::info_span!("request"))
        .await
        .unwrap();
    let mut suspended = false;
    for _ in 0..100 {
        let run = t.runs.get(&id, &caller()).await.unwrap().unwrap();
        if run.status() == RunStatus::Suspended {
            suspended = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(suspended, "the run suspends");
    let resume_span = tracing::info_span!("resume");

    t.runs
        .resume(&id, Value::Null, caller())
        .instrument(resume_span.clone())
        .await
        .unwrap();

    assert_eq!(t.spans.span_of("resume").await, id_of(&resume_span));
    assert_eq!(t.spans.span_of("resumed").await, id_of(&resume_span));
}

/// Cancelling a stored run writes to the store inside the cancel request's span.
#[tokio::test]
async fn a_cancel_works_inside_the_cancel_span() {
    let t = setup(Script::Finishes);
    let id = t
        .runs
        .store_pending(&t.agent, request(), caller())
        .await
        .unwrap();
    t.store.logging.store(true, Ordering::SeqCst);
    let cancel_span = tracing::info_span!("cancel");

    t.runs
        .cancel(&id, &caller())
        .instrument(cancel_span.clone())
        .await
        .unwrap();

    assert_eq!(t.spans.span_of("transition_run").await, id_of(&cancel_span));
    assert_eq!(
        t.spans.span_of("delete_queued_run").await,
        id_of(&cancel_span)
    );
}

/// A stored run whose guard is dropped (outside any span) is stored inside the span the
/// run was started in.
#[tokio::test]
async fn a_dropped_guard_cleans_up_inside_the_job_span() {
    let t = setup(Script::Hangs);
    let id = t
        .runs
        .store_pending(&t.agent, request(), caller())
        .await
        .unwrap();
    let job_span = tracing::info_span!("job");
    let guard = t
        .runs
        .start_stored(Arc::clone(&t.agent), &TenantId::local(), &id)
        .instrument(job_span.clone())
        .await
        .unwrap()
        .expect("the run is pending");
    t.spans.span_of("stream").await;
    t.store.logging.store(true, Ordering::SeqCst);

    drop(guard);

    assert_eq!(t.spans.span_of("put_run").await, id_of(&job_span));
}

/// A `store_pending` call polled inside a span and dropped (outside any span) before the
/// run is stored deletes the record inside the call's span.
#[tokio::test]
async fn a_dropped_store_pending_cleans_up_inside_its_span() {
    let t = setup(Script::Finishes);
    t.store.hang_put_run.store(true, Ordering::SeqCst);
    t.store.logging.store(true, Ordering::SeqCst);
    let pending_span = tracing::info_span!("store_pending");

    let mut stored = Box::pin(t.runs.store_pending(&t.agent, request(), caller()));
    {
        let _entered = pending_span.enter();
        assert!(stored.as_mut().now_or_never().is_none(), "the store hangs");
    }
    drop(stored);

    assert_eq!(
        t.spans.span_of("delete_queued_run").await,
        id_of(&pending_span)
    );
}
