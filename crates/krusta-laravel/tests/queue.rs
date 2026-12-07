//! Queued runs in a Laravel Rust test app (RFC 0007, "Background runs on the app's queues").
#![cfg(feature = "queue")]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests fail loudly on errors"
)]

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::CreateRunRequest;
use krusta_core::connector::{Checkpoint, QueuedRun, RunStore, Store, Thread, ThreadStore};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, ResourceId, RunId, TenantId, ThreadId};
use krusta_core::memory::MemoryStore;
use krusta_core::message::Message;
use krusta_core::page::{Page, PageRequest};
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, ErrorCode, Result};
use krusta_laravel::{Krusta, KrustaUser, RunAgent, routes};
use krusta_server::Server;
use laravel::Application;
use laravel::auth::Authenticatable;
use laravel::config::queue::ConnectionConfig;
use laravel::hash::PasswordHash;
use laravel::queue::{self, Driver, Reservation, ReservedJob};
use laravel::testing::prelude::*;
use serde_json::{Value, json};

#[derive(Debug, Clone)]
struct User {
    id: u64,
}

impl Authenticatable for User {
    type Id = u64;

    fn auth_id(&self) -> u64 {
        self.id
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}

impl KrustaUser for User {
    const KIND: &'static str = "user";
}

/// What the fake agent does.
#[derive(Clone, Copy)]
enum Behaviour {
    /// Answers and finishes.
    Answer,
    /// Fails to start.
    FailToStart,
    /// Answers after this long.
    Slow(Duration),
}

struct FakeAgent {
    id: AgentId,
    behaviour: Behaviour,
}

#[async_trait::async_trait]
impl AgentRunner for FakeAgent {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, _input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        let events = vec![
            RunEvent::RunStarted,
            RunEvent::Message {
                message: Message::assistant("Olá"),
            },
            RunEvent::RunFinished {
                status: RunStatus::Completed,
                usage: Usage::default(),
                error: None,
            },
        ];
        match self.behaviour {
            Behaviour::Answer => Ok(futures_util::stream::iter(events).boxed()),
            Behaviour::FailToStart => Err(Error::model("model down")),
            Behaviour::Slow(delay) => Ok(futures_util::stream::once(async move {
                tokio::time::sleep(delay).await;
                futures_util::stream::iter(events)
            })
            .flatten()
            .boxed()),
        }
    }
}

fn krusta(behaviour: Behaviour) -> Krusta {
    let agent = FakeAgent {
        id: AgentId::try_from("echo").unwrap(),
        behaviour,
    };
    let builder = Server::builder()
        .agent(Arc::new(agent))
        .store(Arc::new(MemoryStore::default()));
    Krusta::new(builder).unwrap()
}

fn app(krusta: &Krusta) -> Application {
    let krusta = krusta.clone();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_services(move |app| {
            app.instance(krusta);
        })
        .with_routing(|routing, _| {
            routing.routes(|route| {
                route.prefix("/krusta").group(routes::<User>);
            });
        })
        .create()
}

fn request(messages: &Value) -> CreateRunRequest {
    serde_json::from_value(json!({
        "messages": messages,
        "thread_id": "thread-1",
        "resource_id": "resource-1",
    }))
    .unwrap()
}

fn hello() -> CreateRunRequest {
    request(&json!([{"role": "user", "content": [{"type": "text", "text": "oi"}]}]))
}

fn echo() -> AgentId {
    AgentId::try_from("echo").unwrap()
}

fn ana() -> RequestContext {
    RequestContext::for_user(krusta_core::id::UserId::from_static("user:1"))
}

async fn status(krusta: &Krusta, run_id: &RunId) -> RunStatus {
    let store: &Arc<dyn Store> = krusta.server().state().store();
    store
        .get_run(&TenantId::local(), run_id)
        .await
        .unwrap()
        .unwrap()
        .status()
}

/// Dispatches a run with the queue faked, so the job is pushed but not run.
async fn dispatch_without_running(app: &Application, krusta: &Krusta) -> RunId {
    app.scope(async || {
        let fake = queue::fake();
        let run_id = krusta.dispatch(&echo(), hello(), ana()).await.unwrap();
        fake.assert_pushed_where::<RunAgent>(|job| job.run_id == run_id);
        run_id
    })
    .await
}

#[tokio::test]
async fn a_dispatched_run_finishes_on_the_queue_and_is_stored() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);

    // Tests send every job to the `sync` connection, which runs it at once.
    let run_id = app
        .scope(async || krusta.dispatch(&echo(), hello(), ana()).await)
        .await
        .unwrap();
    assert_eq!(status(&krusta, &run_id).await, RunStatus::Completed);

    let path = format!("/krusta/v1/runs/{run_id}");
    let response = app.get(&path).acting_as(&User { id: 1 }).await;
    response.assert_status(200);
    assert_eq!(response.json()["status"], "completed");
    app.get(&path)
        .acting_as(&User { id: 2 })
        .await
        .assert_status(404);
}

#[tokio::test]
async fn the_job_carries_only_the_tenant_and_the_run_id() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);
    let run_id = dispatch_without_running(&app, &krusta).await;

    assert_eq!(status(&krusta, &run_id).await, RunStatus::Pending);
    let payload = serde_json::to_value(RunAgent {
        tenant_id: TenantId::local(),
        run_id,
    })
    .unwrap();
    let mut keys: Vec<&str> = payload
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["run_id", "tenant_id"]);
}

#[tokio::test]
async fn invalid_input_fails_in_dispatch_with_nothing_queued() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);

    app.scope(async || {
        let fake = queue::fake();
        let empty = krusta.dispatch(&echo(), request(&json!([])), ana()).await;
        assert_eq!(empty.unwrap_err().code(), ErrorCode::InvalidInput);
        let guest = krusta
            .dispatch(&echo(), hello(), RequestContext::default())
            .await;
        assert_eq!(guest.unwrap_err().code(), ErrorCode::InvalidInput);
        let agent = AgentId::try_from("missing").unwrap();
        let unknown = krusta.dispatch(&agent, hello(), ana()).await;
        assert_eq!(unknown.unwrap_err().code(), ErrorCode::NotFound);
        fake.assert_nothing_pushed();
    })
    .await;
}

/// A `MemoryStore` that remembers the id of every run it stored.
#[derive(Default)]
struct Recording {
    inner: MemoryStore,
    runs: std::sync::Mutex<Vec<RunId>>,
}

#[async_trait::async_trait]
impl ThreadStore for Recording {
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
impl RunStore for Recording {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.runs.lock().unwrap().push(run.id.clone());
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
        self.inner.get_queued_run(tenant, id).await
    }
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()> {
        self.inner.delete_queued_run(tenant, id).await
    }
}

/// A queue driver whose pushes fail, or never finish when `hangs`.
#[derive(Clone, Copy)]
struct Broken {
    hangs: bool,
}

/// The jobs `Broken` reserves: none.
enum NoJob {}

impl Driver for Broken {
    type Job = NoJob;

    fn push(
        &self,
        _queue: &str,
        _payload: String,
        _delay: Duration,
    ) -> impl Future<Output = laravel::Result<()>> {
        let hangs = self.hangs;
        async move {
            if hangs {
                std::future::pending::<()>().await;
            }
            Err(laravel::Error::from(std::io::Error::other(
                "queue down at 10.0.0.5:6379",
            )))
        }
    }

    fn reserve(&self, _queues: &[String]) -> impl Future<Output = laravel::Result<Option<NoJob>>> {
        std::future::ready(Ok(None))
    }

    fn clear(&self, _queue: &str) -> impl Future<Output = laravel::Result<u64>> {
        std::future::ready(Ok(0))
    }
}

impl ReservedJob for NoJob {
    fn queue(&self) -> &str {
        match *self {}
    }

    fn payload(&self) -> &str {
        match *self {}
    }

    fn attempts(&self) -> u32 {
        match *self {}
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        match *self {}
    }

    async fn delete(&self) -> laravel::Result<Reservation> {
        match *self {}
    }

    async fn release(&self, _delay: Duration) -> laravel::Result<Reservation> {
        match *self {}
    }
}

/// A Krusta on a `Recording` store, and an app whose queue uses `Broken`.
fn broken_queue(hangs: bool) -> (Krusta, Arc<Recording>, Application) {
    let store = Arc::new(Recording::default());
    let agent = FakeAgent {
        id: echo(),
        behaviour: Behaviour::Answer,
    };
    let builder = Server::builder()
        .agent(Arc::new(agent))
        .store(store.clone());
    let krusta = Krusta::new(builder).unwrap();
    let app = {
        let krusta = krusta.clone();
        Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_config(|config, _| {
                config
                    .queue
                    .add_connection("broken", ConnectionConfig::custom("broken"));
                "broken".clone_into(&mut config.queue.default);
            })
            .with_services(move |app| {
                app.instance(krusta);
                if hangs {
                    app.queue().extend("broken", async |_app, _definition| {
                        Ok(Broken { hangs: true })
                    });
                } else {
                    app.queue().extend("broken", async |_app, _definition| {
                        Ok(Broken { hangs: false })
                    });
                }
            })
            .create()
    };
    (krusta, store, app)
}

/// The run `store` stored first, with its stored error.
async fn first_run(store: &Recording) -> Run {
    let runs = store.runs.lock().unwrap().clone();
    let run_id = runs.first().expect("the run was stored before the push");
    store
        .get_run(&TenantId::local(), run_id)
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn a_failed_push_stores_the_run_as_failed() {
    let (krusta, store, app) = broken_queue(false);

    let error = app
        .scope(async || krusta.dispatch(&echo(), hello(), ana()).await)
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backend);

    let run = first_run(&store).await;
    assert_eq!(run.status(), RunStatus::Failed);
    // The owner reads the run: the driver's error (a host) stays out of it.
    let stored = run.error().unwrap();
    assert_eq!(stored.message, "the queued job could not be pushed");
    assert!(
        store
            .get_queued_run(&TenantId::local(), &run.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_dispatch_dropped_mid_push_leaves_no_pending_run() {
    let (krusta, store, app) = broken_queue(true);

    let dropped = app
        .scope(async || {
            tokio::time::timeout(
                Duration::from_millis(50),
                krusta.dispatch(&echo(), hello(), ana()),
            )
            .await
        })
        .await;
    assert!(dropped.is_err(), "the push never finishes");

    // The cleanup runs on a spawned task.
    let mut run = first_run(&store).await;
    for _ in 0..100 {
        if run.status() != RunStatus::Pending {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        run = first_run(&store).await;
    }
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(run.error().map(|e| e.code), Some(ErrorCode::Cancelled));
    assert!(
        store
            .get_queued_run(&TenantId::local(), &run.id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_job_that_fails_before_starting_the_run_fails_it_in_its_failed_hook() {
    // The worker's Krusta shares the store but lacks the agent, so `handle` fails before
    // `start_stored`; the `sync` connection then runs the `failed` hook.
    let store: Arc<dyn Store> = Arc::new(MemoryStore::default());
    let web = {
        let agent = FakeAgent {
            id: echo(),
            behaviour: Behaviour::Answer,
        };
        let builder = Server::builder()
            .agent(Arc::new(agent))
            .store(Arc::clone(&store));
        Krusta::new(builder).unwrap()
    };
    let worker = Krusta::new(Server::builder().store(Arc::clone(&store))).unwrap();
    let app = app(&worker);

    let run_id = app
        .scope(async || {
            let fake = queue::fake();
            let run_id = web.dispatch(&echo(), hello(), ana()).await.unwrap();
            fake.assert_pushed::<RunAgent>();
            run_id
        })
        .await;
    assert_eq!(status(&web, &run_id).await, RunStatus::Pending);

    let error = app
        .scope(async || {
            RunAgent {
                tenant_id: TenantId::local(),
                run_id: run_id.clone(),
            }
            .dispatch()
            .await
        })
        .await;
    assert!(error.is_err(), "the job fails on the sync connection");
    let run = store
        .get_run(&TenantId::local(), &run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(
        run.error().map(|e| e.message.as_str()),
        Some("the queued job failed")
    );
}

#[tokio::test]
async fn a_run_that_fails_to_start_is_stored_as_failed() {
    let krusta = krusta(Behaviour::FailToStart);
    let app = app(&krusta);
    let run_id = dispatch_without_running(&app, &krusta).await;

    app.job(RunAgent {
        tenant_id: TenantId::local(),
        run_id: run_id.clone(),
    })
    .await
    .assert_failed();
    assert_eq!(status(&krusta, &run_id).await, RunStatus::Failed);
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_run_is_stored_as_failed() {
    let krusta = krusta(Behaviour::Slow(Duration::from_mins(11)));
    let app = app(&krusta);
    let run_id = dispatch_without_running(&app, &krusta).await;

    // The worker drops a job that outlives its timeout (`tokio::time::timeout`); the test
    // runner does not apply it, so drop the attempt the same way.
    let attempt = app.job(RunAgent {
        tenant_id: TenantId::local(),
        run_id: run_id.clone(),
    });
    let timed_out = tokio::time::timeout(Duration::from_mins(10), async move {
        attempt.await;
    })
    .await;
    assert!(timed_out.is_err(), "the run outlives the job's timeout");
    // Dropping the run's guard stores it on a spawned task.
    for _ in 0..100 {
        if status(&krusta, &run_id).await == RunStatus::Failed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let store = krusta.server().state().store();
    let run = store
        .get_run(&TenantId::local(), &run_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    assert_eq!(run.error().map(|e| e.code), Some(ErrorCode::Timeout));
}

#[tokio::test]
async fn a_job_delivered_twice_runs_once() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);
    let run_id = dispatch_without_running(&app, &krusta).await;

    for _ in 0..2 {
        app.job(RunAgent {
            tenant_id: TenantId::local(),
            run_id: run_id.clone(),
        })
        .await
        .assert_succeeded();
    }
    assert_eq!(status(&krusta, &run_id).await, RunStatus::Completed);
}

#[tokio::test]
async fn a_run_cancelled_before_its_job_runs_leaves_no_record() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);
    let run_id = dispatch_without_running(&app, &krusta).await;

    let runs = krusta.server().state().runs();
    runs.cancel(&run_id, &ana()).await.unwrap();
    app.job(RunAgent {
        tenant_id: TenantId::local(),
        run_id: run_id.clone(),
    })
    .await
    .assert_succeeded();

    assert_eq!(status(&krusta, &run_id).await, RunStatus::Cancelled);
    let store = krusta.server().state().store();
    assert!(
        store
            .get_queued_run(&TenantId::local(), &run_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn a_job_for_a_missing_run_fails() {
    let krusta = krusta(Behaviour::Answer);
    let app = app(&krusta);

    app.job(RunAgent {
        tenant_id: TenantId::local(),
        run_id: RunId::generate(),
    })
    .await
    .assert_failed();
}
