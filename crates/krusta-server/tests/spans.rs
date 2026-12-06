//! A run's background tasks run inside the span of the request that started them, so an
//! app exporting traces sees the run's work nested under its request.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests fail loudly on errors"
)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::ThreadId;
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::{CreateRunRequest, InputMessage};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, RunId};
use krusta_core::memory::MemoryStore;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, Result};
use krusta_server::{RunManager, Server};
use serde_json::Value;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Instrument, Metadata, Subscriber};
use tracing_core::span::Current;

/// A minimal subscriber that tracks the span each thread is in (enough for
/// `Span::current()`) and notes, for each event, its `step` field and that span.
#[derive(Default)]
struct Spans {
    next: AtomicU64,
    metadata: Mutex<HashMap<u64, &'static Metadata<'static>>>,
    entered: Mutex<HashMap<ThreadId, Vec<Id>>>,
    seen: Mutex<Vec<(String, Option<Id>)>>,
}

/// Reads an event's `step` field.
#[derive(Default)]
struct Step(String);

impl Visit for Step {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "step" {
            self.0 = value.to_owned();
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

    fn seen(&self) -> Vec<(String, Option<Id>)> {
        self.seen.lock().unwrap().clone()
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

/// An agent that logs an event when it starts and when its stream is polled.
struct SpanAgent {
    id: AgentId,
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
        Ok(futures_util::stream::once(async move {
            tracing::info!(step = "stream");
            RunEvent::RunFinished {
                status: RunStatus::Completed,
                usage: Usage::default(),
                error: None,
            }
        })
        .boxed())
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

fn setup() -> (Arc<Spans>, Server, Arc<RunManager>, Arc<dyn AgentRunner>) {
    let spans = Arc::new(Spans::default());
    let server = Server::builder()
        .store(Arc::new(MemoryStore::new()))
        .build()
        .unwrap();
    let runs = Arc::clone(server.state().runs());
    let agent = Arc::new(SpanAgent {
        id: AgentId::try_from("hello").unwrap(),
    }) as Arc<dyn AgentRunner>;
    (spans, server, runs, agent)
}

fn request() -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user("Oi")],
        thread_id: None,
        resource_id: None,
    }
}

/// Waits (up to a second) until the agent logged both its start and its stream.
async fn both_seen(spans: &Spans) -> Vec<(String, Option<Id>)> {
    for _ in 0..100 {
        let seen = spans.seen();
        if seen.len() == 2 {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the agent did not start and stream: {:?}", spans.seen());
}

fn in_span(span: &tracing::Span) -> Vec<(String, Option<Id>)> {
    let id = span.id();
    assert!(id.is_some(), "the span is enabled");
    vec![("start".to_owned(), id.clone()), ("stream".to_owned(), id)]
}

/// A run started over HTTP starts and streams inside the request's span.
#[tokio::test]
async fn a_started_run_works_inside_the_request_span() {
    let (spans, _server, runs, agent) = setup();
    let _guard = tracing::subscriber::set_default(Recorder(Arc::clone(&spans)));
    let request_span = tracing::info_span!("request");

    runs.start(agent, request(), RequestContext::for_user("ana"))
        .instrument(request_span.clone())
        .await
        .unwrap();

    assert_eq!(both_seen(&spans).await, in_span(&request_span));
}

/// A stored run started by a queue job starts and streams inside the job's span.
#[tokio::test]
async fn a_stored_run_works_inside_the_job_span() {
    let (spans, _server, runs, agent) = setup();
    let _guard = tracing::subscriber::set_default(Recorder(Arc::clone(&spans)));
    let id = runs
        .store_pending(&agent, request(), RequestContext::for_user("ana"))
        .await
        .unwrap();
    let job_span = tracing::info_span!("job");

    let guard = runs
        .start_stored(Arc::clone(&agent), &id)
        .instrument(job_span.clone())
        .await
        .unwrap()
        .expect("the run is pending");
    guard.wait().await.unwrap();

    assert_eq!(both_seen(&spans).await, in_span(&job_span));
}
