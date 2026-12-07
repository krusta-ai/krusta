//! End-to-end tests of the client against a real `krusta_server::Server` on a local port.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::stream::{BoxStream, StreamExt};
use krusta_client::{Client, ReconnectPolicy, RunStream};
use krusta_core::api::{CreateRunRequest, InputMessage, ResumeRunRequest};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::PageRequest;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::trace::TraceId;
use krusta_core::{ErrorCode, Result};
use krusta_server::axum;
use krusta_server::axum::body::Body;
use krusta_server::axum::extract::Request;
use krusta_server::axum::http::header::CONTENT_TYPE;
use krusta_server::axum::middleware::{Next, from_fn};
use krusta_server::axum::response::Response;
use krusta_server::{Server, SimpleAuth};
use serde_json::{Value, json};
use tokio::sync::mpsc;

const TOKEN: &str = "test-token";

/// A scripted agent: fixed events, or whatever the test sends on a channel.
struct FakeAgent {
    id: AgentId,
    events: Vec<RunEvent>,
    channel: Mutex<Option<mpsc::UnboundedReceiver<RunEvent>>>,
    resume_events: Vec<RunEvent>,
}

impl FakeAgent {
    fn scripted(id: &str, events: Vec<RunEvent>) -> Self {
        Self {
            id: AgentId::try_from(id).unwrap(),
            events,
            channel: Mutex::new(None),
            resume_events: Vec::new(),
        }
    }

    fn channel(id: &str) -> (Self, mpsc::UnboundedSender<RunEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut agent = Self::scripted(id, Vec::new());
        agent.channel = Mutex::new(Some(rx));
        (agent, tx)
    }
}

#[async_trait::async_trait]
impl AgentRunner for FakeAgent {
    fn id(&self) -> &AgentId {
        &self.id
    }

    fn description(&self) -> Option<&str> {
        Some("a fake agent")
    }

    fn tools(&self) -> Vec<ToolSpec> {
        Vec::new()
    }

    async fn start(&self, _input: RunInput) -> Result<BoxStream<'static, RunEvent>> {
        if let Some(rx) = self.channel.lock().unwrap().take() {
            return Ok(futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|e| (e, rx))
            })
            .boxed());
        }
        Ok(futures_util::stream::iter(self.events.clone()).boxed())
    }

    async fn resume(
        &self,
        _run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        Ok(futures_util::stream::iter(self.resume_events.clone()).boxed())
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

/// Eight events: started, six deltas and a message, finished.
fn long_script() -> Vec<RunEvent> {
    let mut events = vec![RunEvent::RunStarted];
    events.extend(["O", "l", "á", " ", "!"].map(|t| RunEvent::TextDelta { text: t.into() }));
    events.push(RunEvent::Message {
        message: Message::assistant("Olá !"),
    });
    events.push(finished());
    events
}

/// Cuts the body of the next `remaining` SSE responses after `frames` events, as a
/// dropped connection would.
struct Cut {
    remaining: AtomicUsize,
    frames: usize,
}

impl Cut {
    /// Whether to cut this response; counts it.
    fn take(&self) -> bool {
        let mut current = self.remaining.load(Ordering::SeqCst);
        while current > 0 {
            match self.remaining.compare_exchange(
                current,
                current - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(seen) => current = seen,
            }
        }
        false
    }
}

struct TestServer {
    url: String,
    live: mpsc::UnboundedSender<RunEvent>,
}

async fn start_server(cut: Arc<Cut>) -> TestServer {
    let (live, live_tx) = FakeAgent::channel("live");
    let mut suspender = FakeAgent::scripted(
        "suspender",
        vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: "approve".into(),
                payload: Value::Null,
            },
        ],
    );
    suspender.resume_events = vec![RunEvent::TextDelta { text: "ok".into() }, finished()];
    let cutter = from_fn(move |req: Request, next: Next| {
        let cut = Arc::clone(&cut);
        async move {
            let response = next.run(req).await;
            let is_sse = response
                .headers()
                .get(CONTENT_TYPE)
                .is_some_and(|v| v.as_bytes().starts_with(b"text/event-stream"));
            if is_sse && cut.take() {
                let (parts, body) = response.into_parts();
                let truncated = body.into_data_stream().take(cut.frames);
                return Response::from_parts(parts, Body::from_stream(truncated));
            }
            response
        }
    });
    let server = Server::builder()
        .auth(Arc::new(SimpleAuth::new().token(TOKEN, "tester").unwrap()))
        .agent(Arc::new(FakeAgent::scripted("hello", long_script())))
        .agent(Arc::new(live))
        .agent(Arc::new(suspender))
        .layer(cutter)
        .build()
        .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    TestServer {
        url: format!("http://{addr}"),
        live: live_tx,
    }
}

fn no_cut() -> Arc<Cut> {
    Arc::new(Cut {
        remaining: AtomicUsize::new(0),
        frames: 0,
    })
}

fn client(server: &TestServer) -> Client {
    Client::new(&server.url)
        .unwrap()
        .with_token(TOKEN)
        .unwrap()
        .with_reconnect(
            ReconnectPolicy::default()
                .initial_backoff(Duration::from_millis(10))
                .max_backoff(Duration::from_millis(50)),
        )
}

fn agent(id: &str) -> AgentId {
    AgentId::try_from(id).unwrap()
}

fn request(text: &str) -> CreateRunRequest {
    CreateRunRequest {
        messages: vec![InputMessage::user(text)],
        thread_id: None,
        resource_id: None,
    }
}

async fn collect(stream: RunStream) -> Vec<EventEnvelope> {
    tokio::time::timeout(
        Duration::from_secs(10),
        stream.map(|item| item.unwrap()).collect::<Vec<_>>(),
    )
    .await
    .unwrap()
}

fn seqs(events: &[EventEnvelope]) -> Vec<u64> {
    events.iter().map(|e| e.seq).collect()
}

#[tokio::test]
async fn health_agents_and_auth() {
    let server = start_server(no_cut()).await;
    let anonymous = Client::new(&server.url).unwrap();
    let health = anonymous.health().await.unwrap();
    assert_eq!(health.wire_version, "v1");

    let err = anonymous.list_agents().await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized);
    let err = Client::new(&server.url)
        .unwrap()
        .with_token("wrong")
        .unwrap()
        .list_agents()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized);

    let agents = client(&server).list_agents().await.unwrap();
    let ids: Vec<_> = agents.iter().map(|a| a.id.as_str()).collect();
    assert_eq!(ids, ["hello", "live", "suspender"]);
    assert_eq!(agents[0].description.as_deref(), Some("a fake agent"));
}

#[tokio::test]
async fn create_run_waits_for_the_result() {
    let server = start_server(no_cut()).await;
    let client = client(&server);
    let result = client
        .create_run(&agent("hello"), &request("Oi"))
        .await
        .unwrap();
    assert_eq!(result.run.status(), RunStatus::Completed);
    assert_eq!(result.messages.len(), 1);
    assert_eq!(result.messages[0].text(), "Olá !");

    let run = client.get_run(&result.run.id).await.unwrap().unwrap();
    assert_eq!(run.id, result.run.id);
    let unknown = RunId::try_from("run_nope").unwrap();
    assert!(client.get_run(&unknown).await.unwrap().is_none());

    let err = client
        .create_run(&agent("nobody"), &request("Oi"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
    let err = client
        .create_run(
            &agent("hello"),
            &CreateRunRequest {
                messages: vec![],
                ..request("")
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn stream_run_yields_sequential_events_until_run_finished() {
    let server = start_server(no_cut()).await;
    let stream = client(&server)
        .stream_run(&agent("hello"), &request("Oi"))
        .await
        .unwrap();
    let run_id = stream.run_id().cloned().unwrap();
    let events = collect(stream).await;
    assert_eq!(seqs(&events), (0..8).collect::<Vec<_>>());
    assert!(events.iter().all(|e| e.run_id == run_id));
    assert!(matches!(
        events.last().unwrap().event,
        RunEvent::RunFinished {
            status: RunStatus::Completed,
            ..
        }
    ));
}

#[tokio::test]
async fn dropped_connections_are_resumed_without_gaps_or_duplicates() {
    // The POST response and the first reconnection are both cut after three events.
    let cut = Arc::new(Cut {
        remaining: AtomicUsize::new(2),
        frames: 3,
    });
    let server = start_server(Arc::clone(&cut)).await;
    let stream = client(&server)
        .stream_run(&agent("hello"), &request("Oi"))
        .await
        .unwrap();
    let events = collect(stream).await;
    assert_eq!(seqs(&events), (0..8).collect::<Vec<_>>());
    assert_eq!(cut.remaining.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_stream_dropped_by_the_caller_resumes_from_its_last_seq() {
    let server = start_server(no_cut()).await;
    let client = client(&server);
    let mut stream = client
        .stream_run(&agent("hello"), &request("Oi"))
        .await
        .unwrap();
    let first = stream.next().await.unwrap().unwrap();
    let second = stream.next().await.unwrap().unwrap();
    assert_eq!((first.seq, second.seq), (0, 1));
    let run_id = stream.run_id().cloned().unwrap();
    assert_eq!(stream.last_seq(), Some(1));
    drop(stream);

    let rest = collect(client.stream_run_events(&run_id, Some(1)).await.unwrap()).await;
    assert_eq!(seqs(&rest), (2..8).collect::<Vec<_>>());
    let all = collect(client.stream_run_events(&run_id, None).await.unwrap()).await;
    assert_eq!(seqs(&all), (0..8).collect::<Vec<_>>());
}

#[tokio::test]
async fn reconnection_gives_up_after_the_retries() {
    // Every SSE response is cut before its first event: the stream fails once retries run out.
    let cut = Arc::new(Cut {
        remaining: AtomicUsize::new(usize::MAX),
        frames: 0,
    });
    let server = start_server(cut).await;
    let client = client(&server).with_reconnect(
        ReconnectPolicy::default()
            .max_retries(2)
            .initial_backoff(Duration::from_millis(1)),
    );
    let mut stream = client
        .stream_run(&agent("hello"), &request("Oi"))
        .await
        .unwrap();
    let err = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend);
    assert!(stream.next().await.is_none());
}

#[tokio::test]
async fn cancel_ends_a_live_stream() {
    let server = start_server(no_cut()).await;
    let client = client(&server);
    let mut stream = client
        .stream_run(&agent("live"), &request("Oi"))
        .await
        .unwrap();
    server.live.send(RunEvent::RunStarted).unwrap();
    let started = stream.next().await.unwrap().unwrap();
    assert_eq!(started.event, RunEvent::RunStarted);

    let run_id = stream.run_id().cloned().unwrap();
    let run = client.cancel_run(&run_id).await.unwrap();
    assert_eq!(run.status(), RunStatus::Cancelled);
    let rest = collect(stream).await;
    assert_eq!(seqs(&rest), [1]);
    assert!(matches!(
        rest[0].event,
        RunEvent::RunFinished {
            status: RunStatus::Cancelled,
            ..
        }
    ));

    let err = client.cancel_run(&run_id).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
}

#[tokio::test]
async fn suspended_runs_resume_and_continue_the_sequence() {
    let server = start_server(no_cut()).await;
    let client = client(&server);
    let stream = client
        .stream_run(&agent("suspender"), &request("Oi"))
        .await
        .unwrap();
    let run_id = stream.run_id().cloned().unwrap();
    let first = collect(stream).await;
    assert_eq!(seqs(&first), [0, 1]);
    assert!(matches!(first[1].event, RunEvent::Suspended { .. }));

    let resume = ResumeRunRequest {
        payload: json!({"approved": true}),
    };
    client.resume_run(&run_id, &resume).await.unwrap();
    let rest = collect(client.stream_run_events(&run_id, Some(1)).await.unwrap()).await;
    assert_eq!(seqs(&rest), [2, 3]);
}

#[tokio::test]
async fn threads_messages_and_traces() {
    let server = start_server(no_cut()).await;
    let client = client(&server);
    let thread = ThreadId::try_from("t1").unwrap();
    let resource = ResourceId::try_from("user_1").unwrap();
    let mut req = request("Oi");
    req.thread_id = Some(thread.clone());
    req.resource_id = Some(resource.clone());
    let created = client.create_run(&agent("hello"), &req).await.unwrap();

    let runs = client
        .list_runs(
            Some(RunStatus::Completed),
            Some(&agent("hello")),
            &PageRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(runs.items[0].run.id, created.run.id);
    assert!(runs.items[0].suspension.is_none());
    let none = client
        .list_runs(Some(RunStatus::Suspended), None, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(none.items.len(), 0);

    let page = client
        .list_threads(&resource, &PageRequest::default())
        .await
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].id, thread);
    assert!(client.get_thread(&thread).await.unwrap().is_some());
    // The fake agent does not save messages; the call itself must succeed.
    client
        .list_messages(&thread, &PageRequest::first(10))
        .await
        .unwrap();
    let err = client
        .list_threads(&resource, &PageRequest::first(0))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    client.delete_thread(&thread).await.unwrap();
    assert!(client.get_thread(&thread).await.unwrap().is_none());
    client.delete_thread(&thread).await.unwrap();
    let err = client
        .list_messages(&thread, &PageRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    // This server keeps no traces.
    let err = client
        .list_traces(
            &krusta_core::observe::SpanFilter::default(),
            &PageRequest::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    let err = client.get_trace(&TraceId::from_u128(1)).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
}

/// Serves `router` on a local port and returns its URL.
async fn serve(router: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

#[tokio::test]
async fn only_api_not_found_responses_are_absence() {
    use krusta_server::axum::http::StatusCode;
    use krusta_server::axum::routing::get;

    let plain = || async { (StatusCode::NOT_FOUND, "404 page not found") };
    let envelope = || async {
        (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"error": {"code": "not_found", "message": "gone"}})),
        )
    };
    let url = serve(
        axum::Router::new()
            .route("/v1/runs/{id}", get(plain))
            .route("/v1/threads/{id}", get(envelope)),
    )
    .await;
    let client = Client::new(&url).unwrap();

    let run = RunId::try_from("run_1").unwrap();
    let err = client.get_run(&run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);

    let thread = ThreadId::try_from("t_1").unwrap();
    assert!(client.get_thread(&thread).await.unwrap().is_none());

    // No route at all: Axum's empty 404.
    let err = client
        .get_trace(&TraceId::from_u128(0xa))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::NotFound);
}

#[tokio::test]
async fn a_wrong_base_url_is_an_error_not_absence() {
    let server = start_server(no_cut()).await;
    let client = Client::new(&format!("{}/api", server.url))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let run = RunId::try_from("run_nope").unwrap();
    assert!(client.get_run(&run).await.is_err());
    let thread = ThreadId::try_from("t_nope").unwrap();
    assert!(client.get_thread(&thread).await.is_err());
}

#[tokio::test]
async fn a_base_url_ending_in_v1_is_an_error_not_absence() {
    // Requests go to `/v1/v1/...`, which the server answers with its own envelope, but
    // with `route_not_found` instead of `not_found`.
    let server = start_server(no_cut()).await;
    let client = Client::new(&format!("{}/v1", server.url))
        .unwrap()
        .with_token(TOKEN)
        .unwrap();
    let run = RunId::try_from("run_nope").unwrap();
    let err = client.get_run(&run).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::RouteNotFound);
    let thread = ThreadId::try_from("t_nope").unwrap();
    let err = client.get_thread(&thread).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::RouteNotFound);
}
