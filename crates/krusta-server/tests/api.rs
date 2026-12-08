//! End-to-end tests of the v1 routes through the Axum router.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests fail loudly on errors"
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use axum::response::Response;
use axum::routing::get;
use axum::{Router, extract::State};
use futures_util::stream::{BoxStream, StreamExt};
use http_body_util::BodyExt;
use krusta_core::api::{AgentInfo, RunInfo, RunResult};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::{AgentId, RunId, TenantId, ThreadId};
use krusta_core::message::Message;
use krusta_core::page::Page;
use krusta_core::principal::Principal;
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::trace::{SpanId, TraceId};
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{CallerContext, Server, ServerState, SimpleAuth, StreamConfig};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tower::ServiceExt;

const TOKEN: &str = "test-token";
/// Token of a second user, who must not see the first user's runs.
const OTHER_TOKEN: &str = "other-token";

/// How a fake agent produces events.
enum Script {
    /// A fixed list.
    Events(Vec<RunEvent>),
    /// Whatever the test sends on the channel.
    Channel(Mutex<Option<mpsc::UnboundedReceiver<RunEvent>>>),
}

struct FakeAgent {
    id: AgentId,
    script: Script,
    resume_script: Vec<RunEvent>,
    resume_delay: Duration,
    resume_panics: bool,
    resume_calls: AtomicUsize,
    seen: Mutex<Vec<RunInput>>,
}

impl FakeAgent {
    fn new(id: &str, events: Vec<RunEvent>) -> Self {
        Self {
            id: AgentId::try_from(id).unwrap(),
            script: Script::Events(events),
            resume_script: Vec::new(),
            resume_delay: Duration::ZERO,
            resume_panics: false,
            resume_calls: AtomicUsize::new(0),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn channel(id: &str) -> (Self, mpsc::UnboundedSender<RunEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let agent = Self {
            id: AgentId::try_from(id).unwrap(),
            script: Script::Channel(Mutex::new(Some(rx))),
            resume_script: Vec::new(),
            resume_delay: Duration::ZERO,
            resume_panics: false,
            resume_calls: AtomicUsize::new(0),
            seen: Mutex::new(Vec::new()),
        };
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
        }
    }

    async fn resume(
        &self,
        _run_id: &RunId,
        payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        self.resume_calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.resume_delay).await;
        assert!(!self.resume_panics, "agent bug");
        if payload.get("approved") != Some(&Value::Bool(true)) {
            return Err(Error::invalid_input("expected approval"));
        }
        Ok(futures_util::stream::iter(self.resume_script.clone()).boxed())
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
        RunEvent::TextDelta { text: "Ol".into() },
        RunEvent::TextDelta { text: "á".into() },
        RunEvent::Message {
            message: Message::assistant("Olá"),
        },
        finished(),
    ]
}

fn server_with(agents: Vec<Arc<dyn AgentRunner>>, streams: StreamConfig) -> Router {
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let mut builder = Server::builder().auth(Arc::new(auth)).streams(streams);
    for agent in agents {
        builder = builder.agent(agent);
    }
    builder.build().unwrap().router()
}

fn server(agents: Vec<Arc<dyn AgentRunner>>) -> Router {
    server_with(agents, StreamConfig::default())
}

fn request(method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"));
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

async fn send(router: &Router, req: Request<Body>) -> Response {
    router.clone().oneshot(req).await.unwrap()
}

async fn json_body(response: Response) -> Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

fn run_body(text: &str) -> Value {
    json!({"messages": [{"role": "user", "content": [{"type": "text", "text": text}]}]})
}

/// Parses complete SSE frames: (id, event, data).
fn parse_sse(text: &str) -> Vec<(u64, String, EventEnvelope)> {
    text.split("\n\n")
        .filter_map(|frame| {
            let mut id = None;
            let mut event = None;
            let mut data = String::new();
            for line in frame.lines() {
                if let Some(v) = line.strip_prefix("id:") {
                    id = Some(v.trim().parse().unwrap());
                } else if let Some(v) = line.strip_prefix("event:") {
                    event = Some(v.trim().to_owned());
                } else if let Some(v) = line.strip_prefix("data:") {
                    data.push_str(v.trim_start());
                }
            }
            Some((id?, event?, serde_json::from_str(&data).unwrap()))
        })
        .collect()
}

async fn sse_body(response: Response) -> Vec<(u64, String, EventEnvelope)> {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    parse_sse(std::str::from_utf8(&bytes).unwrap())
}

#[tokio::test]
async fn health_is_public_and_the_rest_needs_a_token() {
    let router = server(vec![]);
    let health = Request::get("/v1/health").body(Body::empty()).unwrap();
    let res = send(&router, health).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(
        json_body(res).await,
        json!({"status": "ok", "wire_version": "v1"})
    );

    for auth in [None, Some("Bearer wrong")] {
        let mut req = Request::get("/v1/agents");
        if let Some(auth) = auth {
            req = req.header(header::AUTHORIZATION, auth);
        }
        let res = send(&router, req.body(Body::empty()).unwrap()).await;
        assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(res.headers()[header::WWW_AUTHENTICATE], "Bearer");
        assert_eq!(json_body(res).await["error"]["code"], "unauthorized");
    }
    let res = send(&router, request(Method::GET, "/v1/agents", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn lists_agents() {
    let router = server(vec![Arc::new(FakeAgent::new("support", vec![]))]);
    let res = send(&router, request(Method::GET, "/v1/agents", None)).await;
    let page: Page<AgentInfo> = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].id.as_str(), "support");
    assert_eq!(page.items[0].description.as_deref(), Some("a fake agent"));
}

#[tokio::test]
async fn create_run_waits_and_returns_messages() {
    let agent = Arc::new(FakeAgent::new("support", hello_script()));
    let router = server(vec![agent.clone()]);
    let res = send(
        &router,
        request(
            Method::POST,
            "/v1/agents/support/runs",
            Some(run_body("Oi")),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let run_id = res.headers()["krusta-run-id"].to_str().unwrap().to_owned();
    let result: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(result.run.id.as_str(), run_id);
    assert_eq!(result.run.status(), RunStatus::Completed);
    assert_eq!(result.run.usage.total(), 5);
    assert_eq!(result.messages.len(), 1);
    assert_eq!(result.messages[0].text(), "Olá");

    // The agent got the input and the caller's identity.
    {
        let seen = agent.seen.lock().unwrap();
        assert_eq!(seen[0].messages[0].text(), "Oi");
        assert_eq!(
            seen[0]
                .context
                .caller
                .principal
                .as_ref()
                .and_then(Principal::key)
                .map(String::from)
                .as_deref(),
            Some("user:tester")
        );
    }

    let res = send(
        &router,
        request(Method::GET, &format!("/v1/runs/{run_id}"), None),
    )
    .await;
    let run: Run = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(run.status(), RunStatus::Completed);
}

#[tokio::test]
async fn create_run_streams_sse_with_sequential_ids() {
    let router = server(vec![Arc::new(FakeAgent::new("support", hello_script()))]);
    let mut req = request(
        Method::POST,
        "/v1/agents/support/runs",
        Some(run_body("Oi")),
    );
    req.headers_mut()
        .insert(header::ACCEPT, "text/event-stream".parse().unwrap());
    let res = send(&router, req).await;
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        res.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/event-stream")
    );
    let frames = sse_body(res).await;
    let ids: Vec<u64> = frames.iter().map(|f| f.0).collect();
    assert_eq!(ids, vec![0, 1, 2, 3, 4]);
    assert_eq!(frames[1].1, "text_delta");
    assert_eq!(frames[4].1, "run_finished");
    assert!(frames.iter().all(|(id, _, env)| env.seq == *id));
}

/// Issue #18: disconnect after N events, reconnect, receive N+1.. without gaps or
/// duplicates.
#[tokio::test]
async fn reconnecting_with_last_event_id_resumes_without_gaps() {
    let (agent, tx) = FakeAgent::channel("support");
    let router = server(vec![Arc::new(agent)]);
    let mut req = request(
        Method::POST,
        "/v1/agents/support/runs",
        Some(run_body("Oi")),
    );
    req.headers_mut()
        .insert(header::ACCEPT, "text/event-stream".parse().unwrap());
    let res = send(&router, req).await;
    let run_id = res.headers()["krusta-run-id"].to_str().unwrap().to_owned();

    tx.send(RunEvent::RunStarted).unwrap();
    for i in 0..3 {
        tx.send(RunEvent::TextDelta {
            text: i.to_string(),
        })
        .unwrap();
    }
    // Read until 3 frames arrived, then drop the connection.
    let mut body = res.into_body();
    let mut text = String::new();
    while parse_sse(&text).len() < 3 {
        let frame = body.frame().await.unwrap().unwrap();
        if let Ok(data) = frame.into_data() {
            text.push_str(std::str::from_utf8(&data).unwrap());
        }
    }
    let first = parse_sse(&text);
    let last_seen = first.last().unwrap().0;
    drop(body);

    // The run keeps going without a client.
    for i in 3..6 {
        tx.send(RunEvent::TextDelta {
            text: i.to_string(),
        })
        .unwrap();
    }
    tx.send(finished()).unwrap();

    let mut req = request(Method::GET, &format!("/v1/runs/{run_id}/events"), None);
    req.headers_mut()
        .insert("last-event-id", last_seen.to_string().parse().unwrap());
    let res = send(&router, req).await;
    assert_eq!(res.status(), StatusCode::OK);
    let rest = sse_body(res).await;

    assert_eq!(rest.first().unwrap().0, last_seen + 1);
    let expected: Vec<u64> = (0..=7).collect();
    let mut merged = first.iter().map(|f| f.0).collect::<Vec<_>>();
    merged.extend(rest.iter().map(|f| f.0));
    assert_eq!(merged, expected);
    assert_eq!(rest.last().unwrap().1, "run_finished");
}

#[tokio::test]
async fn resuming_before_the_retained_window_is_a_conflict() {
    let mut events = vec![RunEvent::RunStarted];
    events.extend((0..10).map(|i| RunEvent::TextDelta {
        text: i.to_string(),
    }));
    events.push(finished());
    let router = server_with(
        vec![Arc::new(FakeAgent::new("support", events))],
        StreamConfig::default().max_events_per_run(4),
    );
    let res = send(
        &router,
        request(
            Method::POST,
            "/v1/agents/support/runs",
            Some(run_body("Oi")),
        ),
    )
    .await;
    let run_id = res.headers()["krusta-run-id"].to_str().unwrap().to_owned();
    let mut req = request(Method::GET, &format!("/v1/runs/{run_id}/events"), None);
    req.headers_mut()
        .insert("last-event-id", "1".parse().unwrap());
    let res = send(&router, req).await;
    assert_eq!(res.status(), StatusCode::CONFLICT);
    assert_eq!(json_body(res).await["error"]["code"], "conflict");

    let mut req = request(Method::GET, &format!("/v1/runs/{run_id}/events"), None);
    req.headers_mut()
        .insert("last-event-id", "8".parse().unwrap());
    let frames = sse_body(send(&router, req).await).await;
    assert_eq!(
        frames.iter().map(|f| f.0).collect::<Vec<_>>(),
        vec![9, 10, 11]
    );
}

#[tokio::test]
async fn cancel_stops_a_running_run() {
    let (agent, tx) = FakeAgent::channel("support");
    let router = server(vec![Arc::new(agent)]);
    let mut req = request(
        Method::POST,
        "/v1/agents/support/runs",
        Some(run_body("Oi")),
    );
    req.headers_mut()
        .insert(header::ACCEPT, "text/event-stream".parse().unwrap());
    let res = send(&router, req).await;
    let run_id = res.headers()["krusta-run-id"].to_str().unwrap().to_owned();
    tx.send(RunEvent::RunStarted).unwrap();

    let res = send(
        &router,
        request(Method::POST, &format!("/v1/runs/{run_id}/cancel"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let run: Run = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(run.status(), RunStatus::Cancelled);
    // The agent stream was dropped.
    assert!(tx.send(RunEvent::RunStarted).is_err());

    let res = send(
        &router,
        request(Method::POST, &format!("/v1/runs/{run_id}/cancel"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn suspended_runs_resume_with_the_next_seq() {
    let mut agent = FakeAgent::new(
        "support",
        vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: "approve tool".into(),
                payload: json!({"call_id": "c1"}),
            },
        ],
    );
    agent.resume_script = vec![RunEvent::TextDelta { text: "ok".into() }, finished()];
    let router = server(vec![Arc::new(agent)]);
    let res = send(
        &router,
        request(
            Method::POST,
            "/v1/agents/support/runs",
            Some(run_body("Oi")),
        ),
    )
    .await;
    let result: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(result.run.status(), RunStatus::Suspended);
    let run_id = result.run.id.as_str().to_owned();

    let res = send(
        &router,
        request(
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": false}})),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);

    let res = send(
        &router,
        request(
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::ACCEPTED);

    let mut req = request(Method::GET, &format!("/v1/runs/{run_id}/events"), None);
    req.headers_mut()
        .insert("last-event-id", "1".parse().unwrap());
    let frames = sse_body(send(&router, req).await).await;
    assert_eq!(
        frames
            .iter()
            .map(|f| (f.0, f.1.as_str()))
            .collect::<Vec<_>>(),
        vec![(2, "text_delta"), (3, "run_finished")]
    );
}

/// The run record names the trace and root span of its latest segment (RFC 0017).
#[tokio::test]
async fn runs_record_the_trace_of_their_latest_segment() {
    let traced = |trace: u128, span: u64| RunEvent::TraceStarted {
        trace_id: TraceId::from_u128(trace),
        root_span_id: SpanId::from_u64(span),
    };
    let mut agent = FakeAgent::new(
        "support",
        vec![
            RunEvent::RunStarted,
            traced(1, 2),
            RunEvent::Suspended {
                reason: "approve tool".into(),
                payload: json!({"call_id": "c1"}),
            },
        ],
    );
    agent.resume_script = vec![traced(3, 4), finished()];
    let router = server(vec![Arc::new(agent)]);
    let res = send(
        &router,
        request(
            Method::POST,
            "/v1/agents/support/runs",
            Some(run_body("Oi")),
        ),
    )
    .await;
    let result: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(result.run.trace_id, Some(TraceId::from_u128(1)));
    assert_eq!(result.run.root_span_id, Some(SpanId::from_u64(2)));
    let run_id = result.run.id.as_str().to_owned();

    let res = send(
        &router,
        request(
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::ACCEPTED);
    // The event stream ends with the run.
    let frames = sse_body(
        send(
            &router,
            request(Method::GET, &format!("/v1/runs/{run_id}/events"), None),
        )
        .await,
    )
    .await;
    assert!(frames.iter().any(|f| f.1 == "trace_started"));

    let res = send(
        &router,
        request(Method::GET, &format!("/v1/runs/{run_id}"), None),
    )
    .await;
    let run: Run = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(run.status(), RunStatus::Completed);
    assert_eq!(run.trace_id, Some(TraceId::from_u128(3)));
    assert_eq!(run.root_span_id, Some(SpanId::from_u64(4)));
}

async fn list_runs(router: &Router, query: &str) -> Page<RunInfo> {
    let res = send(
        router,
        request(Method::GET, &format!("/v1/runs{query}"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    serde_json::from_value(json_body(res).await).unwrap()
}

/// Starts one run per agent, in order, with distinct creation times.
async fn start_runs(router: &Router, agents: &[&str]) -> Vec<RunId> {
    let mut ids = Vec::new();
    for agent in agents {
        let res = send(
            router,
            request(
                Method::POST,
                &format!("/v1/agents/{agent}/runs"),
                Some(run_body("Oi")),
            ),
        )
        .await;
        let result: RunResult = serde_json::from_value(json_body(res).await).unwrap();
        ids.push(result.run.id);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    ids
}

#[tokio::test]
async fn runs_are_listed_with_their_suspension() {
    let mut support = FakeAgent::new(
        "support",
        vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: "approve tool".into(),
                payload: json!({"call_id": "c1"}),
            },
        ],
    );
    support.resume_script = vec![finished()];
    let hello = FakeAgent::new("hello", vec![RunEvent::RunStarted, finished()]);
    let router = server(vec![Arc::new(support), Arc::new(hello)]);
    let ids = start_runs(&router, &["hello", "support", "hello"]).await;

    let all = list_runs(&router, "").await;
    let listed: Vec<_> = all.items.iter().map(|info| info.run.id.clone()).collect();
    assert_eq!(listed, ids.iter().rev().cloned().collect::<Vec<_>>());
    assert!(all.next_cursor.is_none());

    let waiting = list_runs(&router, "?status=suspended").await;
    assert_eq!(waiting.items.len(), 1);
    let info = &waiting.items[0];
    assert_eq!(info.run.id, ids[1]);
    let suspension = info.suspension.as_ref().unwrap();
    assert_eq!(suspension.reason, "approve tool");
    assert_eq!(suspension.payload, json!({"call_id": "c1"}));

    let first = list_runs(&router, "?agent_id=hello&limit=1").await;
    assert_eq!(first.items.len(), 1);
    assert_eq!(first.items[0].run.id, ids[2]);
    assert!(first.items[0].suspension.is_none());
    let cursor = first.next_cursor.unwrap();
    // A run started between two pages does not shift the next page.
    start_runs(&router, &["hello"]).await;
    let second = list_runs(&router, &format!("?agent_id=hello&limit=1&cursor={cursor}")).await;
    assert_eq!(second.items[0].run.id, ids[0]);
    assert!(second.next_cursor.is_none());

    for bad in ["?status=sleeping", "?cursor=x", "?limit=0", "?agent_id=.."] {
        let res = send(
            &router,
            request(Method::GET, &format!("/v1/runs{bad}"), None),
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{bad}");
    }

    let res = send(
        &router,
        request(
            Method::POST,
            &format!("/v1/runs/{}/resume", ids[1]),
            Some(json!({"payload": {"approved": true}})),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::ACCEPTED);
    sse_body(
        send(
            &router,
            request(Method::GET, &format!("/v1/runs/{}/events", ids[1]), None),
        )
        .await,
    )
    .await;
    assert_eq!(list_runs(&router, "?status=suspended").await.items.len(), 0);
    let done = list_runs(&router, "?status=completed&agent_id=support").await;
    assert_eq!(done.items.len(), 1);
    assert!(done.items[0].suspension.is_none());
}

/// Suspends a run of `support` and returns the router and the run id.
async fn suspended_run() -> (Router, RunId) {
    let mut support = FakeAgent::new(
        "support",
        vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: "approve tool".into(),
                payload: json!({"call_id": "c1"}),
            },
        ],
    );
    support.resume_script = vec![finished()];
    let router = server(vec![Arc::new(support)]);
    let id = start_runs(&router, &["support"]).await.remove(0);
    (router, id)
}

#[tokio::test]
async fn cancelled_runs_are_listed_without_suspension() {
    let (router, id) = suspended_run().await;
    let res = send(
        &router,
        request(Method::POST, &format!("/v1/runs/{id}/cancel"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(list_runs(&router, "?status=suspended").await.items.len(), 0);
    let cancelled = list_runs(&router, "?status=cancelled").await;
    assert_eq!(cancelled.items.len(), 1);
    assert_eq!(cancelled.items[0].run.id, id);
    assert!(cancelled.items[0].suspension.is_none());
}

/// A request with the second user's token.
fn as_other(method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let mut req = request(method, uri, body);
    req.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {OTHER_TOKEN}").parse().unwrap(),
    );
    req
}

/// Every route of run `id` answers 404 to the second user, like an unknown run.
async fn assert_run_hidden_from_others(router: &Router, id: &RunId) {
    for (method, uri, body) in [
        (Method::GET, format!("/v1/runs/{id}"), None),
        (Method::GET, format!("/v1/runs/{id}/events"), None),
        (
            Method::POST,
            format!("/v1/runs/{id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
        (Method::POST, format!("/v1/runs/{id}/cancel"), None),
    ] {
        let res = send(router, as_other(method, &uri, body)).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{uri}");
    }
}

/// Issue #271: after a run leaves memory, the stored run is still only its owner's.
#[tokio::test]
async fn stored_runs_are_hidden_from_other_users() {
    let hello = FakeAgent::new("hello", hello_script());
    let router = server_with(
        vec![Arc::new(hello)],
        StreamConfig::default().retain_finished_for(Duration::ZERO),
    );
    let id = start_runs(&router, &["hello"]).await.remove(0);
    // Listing prunes finished runs past the retention: the run now lives only in the store.
    assert_eq!(list_runs(&router, "").await.items.len(), 0);

    assert_run_hidden_from_others(&router, &id).await;

    let res = send(
        &router,
        request(Method::GET, &format!("/v1/runs/{id}"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let run: Run = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(run.status(), RunStatus::Completed);
    assert_eq!(
        run.owner
            .and_then(|owner| owner.key())
            .map(String::from)
            .as_deref(),
        Some("user:tester")
    );
    let res = send(
        &router,
        request(Method::GET, &format!("/v1/runs/{id}/events"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CONFLICT);
}

/// A run left `running` in the store by a previous process, owned by `owner`.
async fn stored_running_run(server: &Server, owner: Option<&str>) -> RunId {
    let mut run = Run::for_agent(AgentId::try_from("hello").unwrap());
    run.owner = owner.map(|user| Principal::User {
        user_id: user.try_into().expect("a valid id"),
    });
    run.transition(RunStatus::Running).unwrap();
    server.state().store().put_run(&run).await.unwrap();
    run.id
}

/// Another user cannot cancel (or see) an unfinished run left by a previous process.
#[tokio::test]
async fn stored_unfinished_runs_are_hidden_from_other_users() {
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let server = Server::builder().auth(Arc::new(auth)).build().unwrap();
    let router = server.router();
    let id = stored_running_run(&server, Some("tester")).await;

    assert_run_hidden_from_others(&router, &id).await;
    let stored = server
        .state()
        .store()
        .get_run(&TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status(), RunStatus::Running);

    // The owner can still cancel it.
    let res = send(
        &router,
        request(Method::POST, &format!("/v1/runs/{id}/cancel"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
}

/// Without authentication, callers see only runs without an owner.
#[tokio::test]
async fn without_auth_only_ownerless_runs_are_visible() {
    let server = Server::builder().build().unwrap();
    let router = server.router();
    let owned = stored_running_run(&server, Some("tester")).await;
    let ownerless = stored_running_run(&server, None).await;
    let get = |id: &RunId| {
        Request::get(format!("/v1/runs/{id}"))
            .body(Body::empty())
            .unwrap()
    };
    assert_eq!(
        send(&router, get(&owned)).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&router, get(&ownerless)).await.status(),
        StatusCode::OK
    );
}

#[tokio::test]
async fn runs_of_other_users_are_hidden() {
    let (router, id) = suspended_run().await;
    let res = send(&router, as_other(Method::GET, "/v1/runs", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let page: Page<RunInfo> = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(page.items.len(), 0);
    assert_run_hidden_from_others(&router, &id).await;
    // The owner still sees it, untouched.
    let mine = list_runs(&router, "?status=suspended").await;
    assert_eq!(mine.items[0].run.id, id);
}

#[tokio::test]
async fn failures_are_recorded_and_secrets_hidden() {
    let failing = FakeAgent::new(
        "failing",
        vec![RunEvent::RunFinished {
            status: RunStatus::Failed,
            usage: Usage::default(),
            error: Some(Error::backend("postgres://u:hunter2@db refused").to_body()),
        }],
    );
    let early = FakeAgent::new("early", vec![RunEvent::RunStarted]);
    let router = server(vec![Arc::new(failing), Arc::new(early)]);

    let res = send(
        &router,
        request(Method::POST, "/v1/agents/failing/runs", Some(run_body("x"))),
    )
    .await;
    let text =
        String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    assert!(!text.contains("hunter2"), "{text}");
    let res = send(&router, request(Method::GET, "/v1/agents", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let result: RunResult = serde_json::from_str(&text).unwrap();
    assert_eq!(result.run.status(), RunStatus::Failed);

    let res = send(
        &router,
        request(Method::POST, "/v1/agents/early/runs", Some(run_body("x"))),
    )
    .await;
    let result: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(result.run.status(), RunStatus::Failed);
    assert_eq!(
        result.run.error().map(|e| e.code),
        Some(ErrorCode::Internal)
    );
}

#[tokio::test]
async fn input_is_validated() {
    let router = server(vec![Arc::new(FakeAgent::new("support", hello_script()))]);
    let cases = [
        ("/v1/agents/support/runs", json!({"messages": []}), 400),
        (
            "/v1/agents/support/runs",
            json!({"messages": [{"role": "system", "content": [{"type": "text", "text": "x"}]}]}),
            400,
        ),
        ("/v1/agents/support/runs", json!({"nope": 1}), 400),
        ("/v1/agents/missing/runs", run_body("x"), 404),
        ("/v1/agents/bad%20id/runs", run_body("x"), 400),
        (
            "/v1/agents/support/runs",
            json!({"messages": [{"role": "user", "content": [{"type": "text", "text": "x"}]}], "thread_id": "t1"}),
            400,
        ),
    ];
    for (uri, body, status) in cases {
        let res = send(&router, request(Method::POST, uri, Some(body.clone()))).await;
        assert_eq!(res.status().as_u16(), status, "{uri} {body}");
        let value = json_body(res).await;
        assert!(value["error"]["code"].is_string(), "{value}");
    }
    let res = send(&router, request(Method::GET, "/v1/nope", None)).await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    assert_eq!(json_body(res).await["error"]["code"], "route_not_found");
}

#[tokio::test]
async fn a_method_a_path_lacks_answers_the_error_envelope() {
    let router = server(vec![Arc::new(FakeAgent::new("support", hello_script()))]);
    for (method, uri, allow) in [
        (Method::PUT, "/v1/agents", "GET,HEAD"),
        (Method::POST, "/v1/health", "GET,HEAD"),
    ] {
        let res = send(&router, request(method.clone(), uri, None)).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(res.headers()[header::ALLOW], allow, "{method} {uri}");
        assert_eq!(
            json_body(res).await["error"]["code"],
            "route_not_found",
            "{method} {uri}"
        );
    }
}

#[tokio::test]
async fn invalid_input_is_not_answered_as_rate_limited() {
    let (agent, _tx) = FakeAgent::channel("support");
    let router = server_with(
        vec![Arc::new(agent)],
        StreamConfig::default().max_live_runs(1),
    );
    let mut req = request(
        Method::POST,
        "/v1/agents/support/runs",
        Some(run_body("Oi")),
    );
    req.headers_mut()
        .insert(header::ACCEPT, "text/event-stream".parse().unwrap());
    assert_eq!(send(&router, req).await.status(), StatusCode::OK);

    let res = send(
        &router,
        request(
            Method::POST,
            "/v1/agents/support/runs",
            Some(json!({"messages": []})),
        ),
    )
    .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json_body(res).await["error"]["code"], "invalid_input");

    let res = send(
        &router,
        request(Method::POST, "/v1/agents/support/runs", Some(run_body("x"))),
    )
    .await;
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn undecodable_path_ids_answer_the_error_envelope() {
    let router = server(vec![Arc::new(FakeAgent::new("support", hello_script()))]);
    let cases = [
        (Method::POST, "/v1/agents/%FF/runs", Some(run_body("x"))),
        (Method::GET, "/v1/runs/%FF", None),
        (Method::GET, "/v1/runs/%FF/events", None),
        (Method::POST, "/v1/runs/%FF/cancel", None),
        (Method::POST, "/v1/runs/%FF/resume", Some(json!({}))),
        (Method::GET, "/v1/threads/%FF", None),
        (Method::DELETE, "/v1/threads/%FF", None),
        (Method::GET, "/v1/threads/%FF/messages", None),
        (Method::GET, "/v1/traces/%FF", None),
    ];
    for (method, uri, body) in cases {
        let res = send(&router, request(method.clone(), uri, body)).await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{method} {uri}");
        let value = json_body(res).await;
        assert_eq!(value["error"]["code"], "invalid_input", "{method} {uri}");
    }
}

#[tokio::test]
async fn threads_are_created_listed_and_deleted() {
    let router = server(vec![Arc::new(FakeAgent::new("support", hello_script()))]);
    let mut body = run_body("Oi");
    body["thread_id"] = "t1".into();
    body["resource_id"] = "user_1".into();
    let res = send(
        &router,
        request(Method::POST, "/v1/agents/support/runs", Some(body)),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);

    let res = send(
        &router,
        request(Method::GET, "/v1/threads?resource_id=user_1", None),
    )
    .await;
    let page = json_body(res).await;
    assert_eq!(page["items"][0]["id"], "t1");

    // Another resource cannot reuse the thread.
    let mut body = run_body("Oi");
    body["thread_id"] = "t1".into();
    body["resource_id"] = "user_2".into();
    let res = send(
        &router,
        request(Method::POST, "/v1/agents/support/runs", Some(body)),
    )
    .await;
    assert_eq!(res.status(), StatusCode::CONFLICT);

    let res = send(&router, request(Method::GET, "/v1/threads/t1", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = send(
        &router,
        request(Method::GET, "/v1/threads/t1/messages", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = send(&router, request(Method::DELETE, "/v1/threads/t1", None)).await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let res = send(&router, request(Method::GET, "/v1/threads/t1", None)).await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let res = send(
        &router,
        request(Method::GET, "/v1/threads/t1/messages", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let res = send(
        &router,
        request(Method::GET, "/v1/threads?resource_id=user_1&limit=0", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

/// An authenticator can trust a request extension that an outer layer set (RFC 0007's
/// auth bridge) through `authenticate_parts`; clients cannot set extensions.
#[tokio::test]
async fn authenticate_parts_can_read_request_extensions() {
    #[derive(Clone)]
    struct Forwarded(String);
    struct ForwardedAuth;
    #[async_trait::async_trait]
    impl krusta_server::Authenticator for ForwardedAuth {
        async fn authenticate(&self, _headers: &axum::http::HeaderMap) -> Result<RequestContext> {
            Err(Error::unauthorized("no forwarded user"))
        }
        async fn authenticate_parts(
            &self,
            parts: &axum::http::request::Parts,
        ) -> Result<RequestContext> {
            match parts.extensions.get::<Forwarded>() {
                Some(Forwarded(user)) => Ok(RequestContext::for_user(user.as_str().try_into()?)),
                None => self.authenticate(&parts.headers).await,
            }
        }
    }
    async fn whoami(CallerContext(caller): CallerContext) -> String {
        match caller.caller.principal {
            Some(Principal::User { user_id }) => user_id.into(),
            _ => String::new(),
        }
    }
    let server = Server::builder()
        .auth(Arc::new(ForwardedAuth))
        .routes(Router::new().route("/whoami", get(whoami)))
        .build()
        .unwrap();
    let router = server.router();

    let mut forwarded = Request::get("/whoami").body(Body::empty()).unwrap();
    forwarded.extensions_mut().insert(Forwarded("ana".into()));
    let res = send(&router, forwarded).await;
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&bytes[..], b"ana");

    let mut api = Request::get("/v1/agents").body(Body::empty()).unwrap();
    api.extensions_mut().insert(Forwarded("ana".into()));
    assert_eq!(send(&router, api).await.status(), StatusCode::OK);

    let plain = Request::get("/v1/agents").body(Body::empty()).unwrap();
    assert_eq!(
        send(&router, plain).await.status(),
        StatusCode::UNAUTHORIZED
    );
}

/// An authenticator that lets a request in without naming a caller would put it with the
/// callers of an open API, sharing what has no owner: the server answers `401` instead.
#[tokio::test]
async fn an_authenticated_context_without_a_principal_is_rejected() {
    struct Anonymous;
    #[async_trait::async_trait]
    impl krusta_server::Authenticator for Anonymous {
        async fn authenticate(&self, _headers: &axum::http::HeaderMap) -> Result<RequestContext> {
            Ok(RequestContext::default())
        }
    }
    let server = Server::builder().auth(Arc::new(Anonymous)).build().unwrap();
    let res = send(&server.router(), request(Method::GET, "/v1/agents", None)).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

/// By default the server is single-tenant (RFC 0006, `TenancyMode::Single`): a caller
/// that an authenticator puts in another tenant is rejected, never served from `default`.
#[tokio::test]
async fn a_caller_of_another_tenant_is_rejected() {
    struct Acme;
    #[async_trait::async_trait]
    impl krusta_server::Authenticator for Acme {
        async fn authenticate(&self, _headers: &axum::http::HeaderMap) -> Result<RequestContext> {
            let ana = Principal::User {
                user_id: krusta_core::id::UserId::from_static("ana"),
            };
            let scope = krusta_core::scope::Scope::tenant("acme".try_into()?);
            Ok(RequestContext::new(krusta_core::principal::Caller::new(
                Some(ana),
                scope,
            )))
        }
    }
    let server = Server::builder().auth(Arc::new(Acme)).build().unwrap();
    let res = send(&server.router(), request(Method::GET, "/v1/agents", None)).await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

/// Puts `ana` in the tenant its token names (`<tenant>-token`), so two callers share a
/// user id and differ only by tenant.
struct TenantAuth;

#[async_trait::async_trait]
impl krusta_server::Authenticator for TenantAuth {
    async fn authenticate(&self, headers: &axum::http::HeaderMap) -> Result<RequestContext> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or_else(|| Error::unauthorized("no token"))?;
        let tenant = token
            .strip_suffix("-token")
            .ok_or_else(|| Error::unauthorized("unknown token"))?;
        let ana = Principal::User {
            user_id: krusta_core::id::UserId::from_static("ana"),
        };
        let scope = krusta_core::scope::Scope::tenant(tenant.try_into()?);
        Ok(RequestContext::new(krusta_core::principal::Caller::new(
            Some(ana),
            scope,
        )))
    }
}

fn as_tenant(tenant: &str, method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let mut req = request(method, uri, body);
    req.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {tenant}-token").parse().unwrap(),
    );
    req
}

/// Issue #539: under `TenancyMode::Multi` the authenticator names the tenant, and two
/// tenants use the same thread and resource ids, with the same user id, without seeing
/// or changing each other's data.
#[tokio::test]
async fn multi_tenant_callers_with_the_same_ids_are_isolated() {
    let router = Server::builder()
        .auth(Arc::new(TenantAuth))
        .tenancy(krusta_server::TenancyMode::Multi)
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .build()
        .unwrap()
        .router();
    let mut run_ids = Vec::new();
    for tenant in ["acme", "globex"] {
        let mut body = run_body("Oi");
        body["thread_id"] = json!("t1");
        body["resource_id"] = json!("r1");
        let res = send(
            &router,
            as_tenant(tenant, Method::POST, "/v1/agents/hello/runs", Some(body)),
        )
        .await;
        assert_eq!(res.status(), StatusCode::OK, "{tenant}");
        run_ids.push(
            json_body(res).await["run"]["id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    for (tenant, own, other) in [
        ("acme", &run_ids[0], &run_ids[1]),
        ("globex", &run_ids[1], &run_ids[0]),
    ] {
        let res = send(
            &router,
            as_tenant(tenant, Method::GET, "/v1/threads?resource_id=r1", None),
        )
        .await;
        let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
        assert_eq!(page.items.len(), 1, "{tenant}");
        let res = send(&router, as_tenant(tenant, Method::GET, "/v1/runs", None)).await;
        let page: Page<RunInfo> = serde_json::from_value(json_body(res).await).unwrap();
        let ids: Vec<String> = page.items.iter().map(|r| r.run.id.to_string()).collect();
        assert_eq!(ids, std::slice::from_ref(own), "{tenant}");
        let uri = format!("/v1/runs/{other}");
        let res = send(&router, as_tenant(tenant, Method::GET, &uri, None)).await;
        assert_eq!(
            res.status(),
            StatusCode::NOT_FOUND,
            "{tenant} reads {other}"
        );
    }

    // Deleting the thread in one tenant leaves the other tenant's thread of the same id.
    let res = send(
        &router,
        as_tenant("acme", Method::DELETE, "/v1/threads/t1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let res = send(
        &router,
        as_tenant("acme", Method::GET, "/v1/threads/t1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
    let res = send(
        &router,
        as_tenant("globex", Method::GET, "/v1/threads/t1/messages", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let res = send(
        &router,
        as_tenant("globex", Method::GET, "/v1/threads/t1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
}

/// Under `TenancyMode::Multi`, an authenticator that leaves the caller in `default` is a
/// misconfiguration: the server answers `401` instead of serving the `default` tenant.
#[tokio::test]
async fn a_multi_tenant_server_rejects_callers_in_default() {
    let router = Server::builder()
        .auth(Arc::new(TenantAuth))
        .tenancy(krusta_server::TenancyMode::Multi)
        .build()
        .unwrap()
        .router();
    let res = send(
        &router,
        as_tenant("default", Method::GET, "/v1/agents", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    let res = send(&router, as_tenant("acme", Method::GET, "/v1/agents", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
}

/// Without an authenticator every caller is anonymous in `default`, in both modes.
#[tokio::test]
async fn a_multi_tenant_server_without_auth_serves_default() {
    let router = Server::builder()
        .tenancy(krusta_server::TenancyMode::Multi)
        .build()
        .unwrap()
        .router();
    let req = Request::get("/v1/agents").body(Body::empty()).unwrap();
    assert_eq!(send(&router, req).await.status(), StatusCode::OK);
}

/// Issue #35: a custom route reaches an agent through the shared state, behind auth.
#[tokio::test]
async fn custom_routes_reach_agents_and_require_auth() {
    async fn ask(State(state): State<ServerState>, CallerContext(caller): CallerContext) -> String {
        let agent = state.agent(&AgentId::try_from("support").unwrap()).unwrap();
        let id = state
            .runs()
            .start(
                agent,
                serde_json::from_value(run_body("from custom route")).unwrap(),
                caller.clone(),
            )
            .await
            .unwrap();
        let result = state.runs().wait(&id, &caller).await.unwrap();
        result.messages[0].text()
    }
    let server = Server::builder()
        .agent(Arc::new(FakeAgent::new("support", hello_script())))
        .auth(Arc::new(SimpleAuth::new().token(TOKEN, "tester").unwrap()))
        .routes(Router::new().route("/custom/ask", get(ask)))
        .merge(Router::new().route("/public", get(|| async { "hi" })))
        .build()
        .unwrap();
    let router = server.router();

    let res = send(&router, request(Method::GET, "/custom/ask", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&bytes[..], "Olá".as_bytes());

    let unauth = Request::get("/custom/ask").body(Body::empty()).unwrap();
    assert_eq!(
        send(&router, unauth).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let public = Request::get("/public").body(Body::empty()).unwrap();
    assert_eq!(send(&router, public).await.status(), StatusCode::OK);
}

#[tokio::test]
async fn overlapping_custom_routes_are_a_conflict() {
    let err = Server::builder()
        .merge(Router::new().route("/x", get(|| async { "a" })))
        .merge(Router::new().route("/x", get(|| async { "b" })))
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
}

/// Runs `agent` with a thread and resource as `token`'s user; returns the status code.
async fn run_in_thread(
    router: &Router,
    token: &str,
    thread: Option<&str>,
    resource: Option<&str>,
) -> StatusCode {
    let mut body = run_body("Oi");
    if let Some(thread) = thread {
        body["thread_id"] = json!(thread);
    }
    if let Some(resource) = resource {
        body["resource_id"] = json!(resource);
    }
    let mut req = request(Method::POST, "/v1/agents/hello/runs", Some(body));
    req.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    send(router, req).await.status()
}

/// Issue #290: threads and their messages belong to the caller that created them; other
/// callers get the answers of an unknown id.
#[tokio::test]
async fn threads_of_other_users_are_hidden() {
    let router = server(vec![Arc::new(FakeAgent::new("hello", hello_script()))]);
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t1"), Some("r1")).await,
        StatusCode::OK
    );

    let res = send(
        &router,
        as_other(Method::GET, "/v1/threads?resource_id=r1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(page.items.len(), 0);
    for uri in ["/v1/threads/t1", "/v1/threads/t1/messages"] {
        let res = send(&router, as_other(Method::GET, uri, None)).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{uri}");
    }
    let res = send(&router, as_other(Method::DELETE, "/v1/threads/t1", None)).await;
    assert_eq!(res.status(), StatusCode::NO_CONTENT);

    // Another caller cannot run in the thread, even with a mismatched resource (which
    // would be a `conflict` for the owner).
    for resource in [None, Some("r2"), Some("r1")] {
        assert_eq!(
            run_in_thread(&router, OTHER_TOKEN, Some("t1"), resource).await,
            StatusCode::NOT_FOUND,
            "{resource:?}"
        );
    }
    // A resource id is scoped by its owner: the other caller uses `r1` too, in its own
    // threads, and still lists none of the owner's.
    for thread in [Some("t2"), None] {
        assert_eq!(
            run_in_thread(&router, OTHER_TOKEN, thread, Some("r1")).await,
            StatusCode::OK,
            "{thread:?}"
        );
    }
    let res = send(
        &router,
        as_other(Method::GET, "/v1/threads?resource_id=r1", None),
    )
    .await;
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    assert!(page.items.iter().all(|thread| thread["id"] != "t1"));
    assert!(page.items.iter().any(|thread| thread["id"] == "t2"));
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t1"), Some("r2")).await,
        StatusCode::CONFLICT
    );

    // The owner's thread is untouched and still listed.
    let res = send(&router, request(Method::GET, "/v1/threads/t1", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let thread: Value = json_body(res).await;
    assert_eq!(
        thread["owner"],
        json!({ "type": "user", "user_id": "tester" })
    );
    let res = send(
        &router,
        request(Method::GET, "/v1/threads?resource_id=r1", None),
    )
    .await;
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    assert_eq!(page.items.len(), 1);
}

/// A store whose first `get_thread` misses a thread that another caller already created,
/// as when both create the same new thread id at the same moment.
struct RacingStore {
    inner: krusta_core::memory::MemoryStore,
    missed: std::sync::atomic::AtomicBool,
    /// Makes `list_threads` fail, like a backend outage.
    fail_list: bool,
}

#[async_trait::async_trait]
impl krusta_core::connector::ThreadStore for RacingStore {
    async fn create_thread(&self, t: &krusta_core::connector::Thread) -> Result<()> {
        self.inner.create_thread(t).await
    }
    async fn get_thread(
        &self,
        tenant: &TenantId,
        id: &ThreadId,
    ) -> Result<Option<krusta_core::connector::Thread>> {
        if !self.missed.swap(true, Ordering::SeqCst) {
            return Ok(None);
        }
        self.inner.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        r: &krusta_core::id::ResourceId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<krusta_core::connector::Thread>> {
        if self.fail_list {
            return Err(Error::backend("database unavailable"));
        }
        self.inner.list_threads(tenant, r, p).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()> {
        self.inner.delete_thread(tenant, id).await
    }
    async fn append_messages(&self, tenant: &TenantId, t: &ThreadId, m: &[Message]) -> Result<()> {
        self.inner.append_messages(tenant, t, m).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        t: &ThreadId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<Message>> {
        self.inner.list_messages(tenant, t, p).await
    }
}

#[async_trait::async_trait]
impl krusta_core::connector::RunStore for RacingStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        self.inner.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        self.inner.get_run(tenant, id).await
    }
    async fn put_checkpoint(
        &self,
        tenant: &TenantId,
        c: &krusta_core::connector::Checkpoint,
    ) -> Result<()> {
        self.inner.put_checkpoint(tenant, c).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        id: &RunId,
    ) -> Result<Option<krusta_core::connector::Checkpoint>> {
        self.inner.latest_checkpoint(tenant, id).await
    }
}

/// A server whose store misses thread `t9` (resource `r9`, owned by `owner`) on the first
/// lookup, as if it was created at the same moment by `owner`.
async fn racing_server(owner: &str) -> Router {
    let store = Arc::new(RacingStore {
        inner: krusta_core::memory::MemoryStore::default(),
        missed: std::sync::atomic::AtomicBool::new(false),
        fail_list: false,
    });
    let mut theirs =
        krusta_core::connector::Thread::new(krusta_core::id::ResourceId::try_from("r9").unwrap());
    theirs.id = ThreadId::try_from("t9").unwrap();
    theirs.owner = Some(Principal::User {
        user_id: owner.try_into().expect("a valid id"),
    });
    krusta_core::connector::ThreadStore::create_thread(&store.inner, &theirs)
        .await
        .unwrap();
    let auth = SimpleAuth::new().token(TOKEN, "tester").unwrap();
    Server::builder()
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .store(store)
        .auth(Arc::new(auth))
        .build()
        .unwrap()
        .router()
}

/// A store failure while listing a resource's threads is an error, not an empty listing.
#[tokio::test]
async fn a_failing_store_is_not_an_empty_thread_listing() {
    let store = Arc::new(RacingStore {
        inner: krusta_core::memory::MemoryStore::default(),
        missed: std::sync::atomic::AtomicBool::new(true),
        fail_list: true,
    });
    let auth = SimpleAuth::new().token(TOKEN, "tester").unwrap();
    let router = Server::builder()
        .store(store)
        .auth(Arc::new(auth))
        .build()
        .unwrap()
        .router();
    let res = send(
        &router,
        request(Method::GET, "/v1/threads?resource_id=r1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::BAD_GATEWAY);
}

/// A thread id taken by another caller at the same moment answers `404`, like any taken
/// id, not `409`.
#[tokio::test]
async fn a_thread_id_taken_concurrently_is_not_found() {
    // The first read misses the thread; creating it then conflicts.
    let router = racing_server("other").await;
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t9"), Some("r1")).await,
        StatusCode::NOT_FOUND
    );
}

/// When the caller itself created the thread at the same moment, the run uses it, and a
/// different resource is still a `conflict`.
#[tokio::test]
async fn a_thread_created_concurrently_by_the_caller_is_used() {
    let router = racing_server("tester").await;
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t9"), Some("r1")).await,
        StatusCode::CONFLICT
    );
    let router = racing_server("tester").await;
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t9"), Some("r9")).await,
        StatusCode::OK
    );
}

/// A resource id is scoped by its owner (RFC 0006, "Resources"): another caller's newer
/// thread under the same resource id changes nothing for the caller, who keeps running in
/// its own thread, starts new ones there, and lists only its own.
#[tokio::test]
async fn a_resource_id_used_by_another_caller_stays_usable() {
    use krusta_core::connector::ThreadStore;

    let store = Arc::new(krusta_core::memory::MemoryStore::default());
    let resource = krusta_core::id::ResourceId::try_from("r1").unwrap();
    for (id, user, millis) in [("t1", "tester", 1_000), ("t2", "other", 2_000)] {
        let mut thread = krusta_core::connector::Thread::new(resource.clone());
        thread.id = ThreadId::try_from(id).unwrap();
        thread.owner = Some(Principal::User {
            user_id: user.try_into().expect("a valid id"),
        });
        thread.created_at = krusta_core::time::Timestamp(millis);
        store.create_thread(&thread).await.unwrap();
    }
    let auth = SimpleAuth::new().token(TOKEN, "tester").unwrap();
    let router = Server::builder()
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .store(store)
        .auth(Arc::new(auth))
        .build()
        .unwrap()
        .router();
    for resource in [Some("r1"), None] {
        assert_eq!(
            run_in_thread(&router, TOKEN, Some("t1"), resource).await,
            StatusCode::OK,
            "{resource:?}"
        );
    }
    assert_eq!(
        run_in_thread(&router, TOKEN, Some("t3"), Some("r1")).await,
        StatusCode::OK
    );
    assert_eq!(
        run_in_thread(&router, TOKEN, None, Some("r1")).await,
        StatusCode::OK
    );
    let res = send(
        &router,
        request(Method::GET, "/v1/threads?resource_id=r1", None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::OK);
    let mut ids: Vec<String> = json_body(res).await["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|thread| thread["id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, ["t1", "t3"]);
}

/// A span of `trace` that names `run`.
fn run_span(trace: &str, span: u64, run: Option<&RunId>) -> krusta_core::trace::SpanRecord {
    let mut attributes = serde_json::Map::new();
    if let Some(run) = run {
        attributes.insert(
            krusta_core::trace::attr::KRUSTA_RUN_ID.into(),
            run.as_str().into(),
        );
    }
    krusta_core::trace::SpanRecord {
        trace_id: krusta_core::trace::TraceId::try_from(trace).unwrap(),
        span_id: krusta_core::trace::SpanId::try_from(format!("{span:016x}")).unwrap(),
        parent_span_id: None,
        name: format!("span {span}"),
        kind: krusta_core::trace::SpanKind::Agent,
        start_time_unix_nano: krusta_core::trace::UnixNanos(1),
        end_time_unix_nano: krusta_core::trace::UnixNanos(2),
        status: krusta_core::trace::SpanStatus::Ok,
        attributes,
    }
}

/// Issue #539: trace reads stay in the caller's tenant before any other rule. Spans are
/// stored under their `krusta.tenant.id` (`default` without one), so a trace that names
/// the caller's own run is still hidden when it was recorded in another tenant, and a
/// trace id used in two tenants shows each tenant only its own spans.
#[tokio::test]
async fn traces_of_another_tenant_are_hidden_even_for_the_owner_of_the_run() {
    use krusta_core::connector::TraceExporter;
    use krusta_core::trace::attr::KRUSTA_TENANT_ID;

    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(100).unwrap());
    let router = Server::builder()
        .auth(Arc::new(TenantAuth))
        .tenancy(krusta_server::TenancyMode::Multi)
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .trace_store(traces.clone())
        .build()
        .unwrap()
        .router();
    let res = send(
        &router,
        as_tenant(
            "acme",
            Method::POST,
            "/v1/agents/hello/runs",
            Some(run_body("Oi")),
        ),
    )
    .await;
    let run: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    let run = run.run.id;

    let in_acme = "a".repeat(32);
    let in_globex = "b".repeat(32);
    let untagged = "c".repeat(32);
    let mixed = "d".repeat(32);
    let mut spans = Vec::new();
    for (trace, span, tenant) in [
        (&in_acme, 1, Some("acme")),
        (&in_globex, 2, Some("globex")),
        (&untagged, 3, None),
        (&mixed, 4, Some("acme")),
        (&mixed, 5, Some("globex")),
    ] {
        let mut record = run_span(trace, span, Some(&run));
        if let Some(tenant) = tenant {
            record
                .attributes
                .insert(KRUSTA_TENANT_ID.into(), tenant.into());
        }
        spans.push(record);
    }
    krusta_core::connector::StoreExporter::new(traces.clone())
        .export(&spans)
        .await
        .unwrap();

    let res = send(&router, as_tenant("acme", Method::GET, "/v1/traces", None)).await;
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    let ids: Vec<&str> = page
        .items
        .iter()
        .filter_map(|t| t["trace_id"].as_str())
        .collect();
    let mut ids = ids;
    ids.sort_unstable();
    assert_eq!(ids, [in_acme.as_str(), mixed.as_str()]);
    for (trace, status) in [
        (&in_acme, StatusCode::OK),
        (&in_globex, StatusCode::NOT_FOUND),
        (&untagged, StatusCode::NOT_FOUND),
        (&mixed, StatusCode::OK),
    ] {
        let uri = format!("/v1/traces/{trace}");
        let res = send(&router, as_tenant("acme", Method::GET, &uri, None)).await;
        assert_eq!(res.status(), status, "{trace}");
        if status == StatusCode::OK {
            let detail = json_body(res).await;
            let tenants: Vec<&str> = detail["spans"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|s| s["attributes"][KRUSTA_TENANT_ID].as_str())
                .collect();
            assert_eq!(tenants, ["acme"], "{trace}");
        }
    }
}

/// Issue #290: a trace is visible only to the owner of every run it names.
#[tokio::test]
async fn traces_are_visible_to_the_owner_of_their_runs() {
    use krusta_core::connector::TraceExporter;

    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(100).unwrap());
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let server = Server::builder()
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .auth(Arc::new(auth))
        .trace_store(traces.clone())
        .build()
        .unwrap();
    let router = server.router();
    let mine = start_runs(&router, &["hello"]).await.remove(0);
    let mut req = request(Method::POST, "/v1/agents/hello/runs", Some(run_body("Oi")));
    req.headers_mut().insert(
        header::AUTHORIZATION,
        format!("Bearer {OTHER_TOKEN}").parse().unwrap(),
    );
    let theirs: RunResult =
        serde_json::from_value(json_body(send(&router, req).await).await).unwrap();
    let theirs = theirs.run.id;

    let own = "a".repeat(32);
    let mixed = "b".repeat(32);
    let orphan = "c".repeat(32);
    krusta_core::connector::StoreExporter::new(traces.clone())
        .export(&[
            run_span(&own, 1, Some(&mine)),
            run_span(&mixed, 2, Some(&mine)),
            run_span(&mixed, 3, Some(&theirs)),
            run_span(&orphan, 4, None),
        ])
        .await
        .unwrap();

    let res = send(&router, request(Method::GET, "/v1/traces", None)).await;
    assert_eq!(res.status(), StatusCode::OK);
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    let ids: Vec<&str> = page
        .items
        .iter()
        .filter_map(|t| t["trace_id"].as_str())
        .collect();
    assert_eq!(ids, [own.as_str()]);
    for (trace, status) in [
        (&own, StatusCode::OK),
        (&mixed, StatusCode::NOT_FOUND),
        (&orphan, StatusCode::NOT_FOUND),
    ] {
        let res = send(
            &router,
            request(Method::GET, &format!("/v1/traces/{trace}"), None),
        )
        .await;
        assert_eq!(res.status(), status, "{trace}");
    }
    let res = send(
        &router,
        as_other(Method::GET, &format!("/v1/traces/{own}"), None),
    )
    .await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn traces_are_unsupported_without_a_backend() {
    let router = server(vec![]);
    let res = send(&router, request(Method::GET, "/v1/traces", None)).await;
    assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED);
    let res = send(&router, request(Method::GET, "/v1/traces/xyz", None)).await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

/// A server with authentication, the `hello` agent and an in-memory trace store.
fn traced_server() -> (Router, Arc<krusta_core::memory::MemoryTraceStore>) {
    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(100).unwrap());
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let router = Server::builder()
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .auth(Arc::new(auth))
        .trace_store(traces.clone())
        .build()
        .unwrap()
        .router();
    (router, traces)
}

async fn listed_traces(router: &Router, uri: &str) -> Vec<String> {
    let res = send(router, request(Method::GET, uri, None)).await;
    assert_eq!(res.status(), StatusCode::OK, "{uri}");
    let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
    page.items
        .iter()
        .filter_map(|t| t["trace_id"].as_str().map(str::to_owned))
        .collect()
}

/// RFC 0013: `GET /v1/traces` filters on the root span by status, run, agent, thread and
/// start time, and answers `400` for a value it cannot read.
#[tokio::test]
async fn trace_listings_filter_on_the_root_span() {
    use krusta_core::connector::{StoreExporter, TraceExporter};
    use krusta_core::trace::{SpanStatus, UnixNanos, attr};

    let (router, traces) = traced_server();
    let runs = start_runs(&router, &["hello", "hello"]).await;
    let (early, late) = ("a".repeat(32), "b".repeat(32));
    let mut first = run_span(&early, 1, Some(&runs[0]));
    first.status = SpanStatus::Error {
        message: "boom".into(),
    };
    first
        .attributes
        .insert(attr::GEN_AI_AGENT_NAME.into(), "hello".into());
    let mut second = run_span(&late, 2, Some(&runs[1]));
    second.start_time_unix_nano = UnixNanos(100);
    second.end_time_unix_nano = UnixNanos(200);
    StoreExporter::new(traces.clone())
        .export(&[first, second])
        .await
        .unwrap();

    assert_eq!(
        listed_traces(&router, "/v1/traces").await,
        [late.clone(), early.clone()]
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?status=error").await,
        std::slice::from_ref(&early)
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?status=ok").await,
        std::slice::from_ref(&late)
    );
    let by_run = format!("/v1/traces?run_id={}", runs[1]);
    assert_eq!(
        listed_traces(&router, &by_run).await,
        std::slice::from_ref(&late)
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?agent_id=hello").await,
        std::slice::from_ref(&early)
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?start=50").await,
        std::slice::from_ref(&late)
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?end=50").await,
        std::slice::from_ref(&early)
    );
    assert_eq!(
        listed_traces(&router, "/v1/traces?thread_id=nobody").await,
        Vec::<String>::new()
    );
    for bad in [
        "status=lost",
        "start=-1",
        "start=soon",
        "start=9&end=3",
        "run_id=",
        "agent_id=no%20spaces",
        // A misspelled condition is refused instead of listing every trace (#791).
        "agant_id=hello",
        "status=error&page=2",
    ] {
        let res = send(
            &router,
            request(Method::GET, &format!("/v1/traces?{bad}"), None),
        )
        .await;
        assert_eq!(res.status(), StatusCode::BAD_REQUEST, "{bad}");
    }
}

/// RFC 0006: a trace whose summary does not list all its runs is read and checked span by
/// span, and the detail of a trace cut at 10 000 spans is refused.
#[tokio::test]
async fn traces_with_partial_run_lists_are_checked_span_by_span() {
    use krusta_core::connector::{MAX_TRACE_SPANS, StoreExporter, TraceExporter, TraceStore};
    use krusta_core::page::PageRequest;
    use krusta_core::trace::attr;

    let (router, traces) = traced_server();
    let mine = start_runs(&router, &["hello"]).await.remove(0);
    let (bad_id, cut) = ("a".repeat(32), "b".repeat(32));
    // A `krusta.run.id` that is not a run id: the summary's list is incomplete.
    let mut odd = run_span(&bad_id, 2, None);
    odd.attributes
        .insert(attr::KRUSTA_RUN_ID.into(), "not a run id".into());
    let spans: Vec<_> = (1..=u64::try_from(MAX_TRACE_SPANS).unwrap() + 1)
        .map(|n| run_span(&cut, n, Some(&mine)))
        .collect();
    let exporter = StoreExporter::new(traces.clone());
    exporter
        .export(&[run_span(&bad_id, 1, Some(&mine)), odd])
        .await
        .unwrap();
    for chunk in spans.chunks(5_000) {
        exporter.export(chunk).await.unwrap();
    }
    let summary = traces
        .query_traces(
            &krusta_core::id::TenantId::local(),
            &krusta_core::observe::TraceFilter::default(),
            &PageRequest::first(10),
        )
        .await
        .unwrap();
    assert!(
        summary
            .items
            .iter()
            .all(|t| !t.run_ids_complete || t.trace_id.as_str() == cut)
    );

    // The cut trace's summary lists every run of the spans kept, so it is listed; its
    // detail is refused, as the spans past the cut were never checked.
    assert_eq!(
        listed_traces(&router, "/v1/traces").await,
        std::slice::from_ref(&cut)
    );
    for trace in [&bad_id, &cut] {
        let res = send(
            &router,
            request(Method::GET, &format!("/v1/traces/{trace}"), None),
        )
        .await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND, "{trace}");
    }
}

/// A trace store whose reads never answer, except `query_traces` when it lists one trace
/// with an incomplete run list (so the route reads that trace). Counts `prune` calls.
#[derive(Default)]
struct StalledTraces {
    lists_one: bool,
    prunes: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl krusta_core::connector::TraceStore for StalledTraces {
    async fn write_spans(
        &self,
        _: &krusta_core::id::TenantId,
        _: &[krusta_core::trace::SpanRecord],
    ) -> Result<()> {
        Ok(())
    }
    async fn get_trace(
        &self,
        _: &krusta_core::id::TenantId,
        _: &krusta_core::trace::TraceId,
    ) -> Result<Option<krusta_core::api::TraceDetail>> {
        std::future::pending().await
    }
    async fn query_traces(
        &self,
        _: &krusta_core::id::TenantId,
        _: &krusta_core::observe::TraceFilter,
        _: &krusta_core::page::PageRequest,
    ) -> Result<Page<krusta_core::api::TraceSummary>> {
        use krusta_core::trace::{SpanStatus, TraceId, UnixNanos};
        if !self.lists_one {
            return std::future::pending().await;
        }
        let summary = krusta_core::api::TraceSummary {
            trace_id: TraceId::from_u128(1),
            name: "run".into(),
            start_time_unix_nano: UnixNanos(1),
            end_time_unix_nano: UnixNanos(2),
            status: SpanStatus::Ok,
            span_count: 1,
            agent_id: None,
            run_id: None,
            run_ids: Vec::new(),
            run_ids_complete: false,
            thread_id: None,
            error_count: 0,
            input_tokens: 0,
            output_tokens: 0,
        };
        Ok(Page {
            items: vec![summary],
            next_cursor: None,
        })
    }
    async fn query_spans(
        &self,
        _: &krusta_core::id::TenantId,
        _: &krusta_core::observe::SpanFilter,
        _: &krusta_core::page::PageRequest,
    ) -> Result<Page<krusta_core::trace::SpanRecord>> {
        std::future::pending().await
    }
    async fn prune(&self, _: krusta_core::trace::UnixNanos, _: u32) -> Result<u64> {
        self.prunes.notify_one();
        Ok(0)
    }
}

/// A trace store slower than the route's timeout answers `504 timeout`, for the listing,
/// for a trace the listing must read to check its runs, and for a trace read.
#[tokio::test]
async fn slow_trace_stores_time_out() {
    let trace = "a".repeat(32);
    for (lists_one, uri) in [
        (false, "/v1/traces".to_owned()),
        (true, "/v1/traces".to_owned()),
        (false, format!("/v1/traces/{trace}")),
    ] {
        let store = StalledTraces {
            lists_one,
            ..StalledTraces::default()
        };
        let router = Server::builder()
            .trace_store(Arc::new(store))
            .trace_query_timeout(Duration::from_millis(20))
            .build()
            .unwrap()
            .router();
        let res = send(&router, request(Method::GET, &uri, None)).await;
        assert_eq!(res.status(), StatusCode::GATEWAY_TIMEOUT, "{uri}");
        assert_eq!(json_body(res).await["error"]["code"], "timeout", "{uri}");
    }
}

/// RFC 0013, Retention: a served server prunes at boot, and stops with the server.
#[tokio::test]
async fn serving_prunes_old_traces_at_boot() {
    use krusta_core::observe::RetentionPolicy;

    let store = Arc::new(StalledTraces::default());
    let server = Server::builder()
        .trace_store(store.clone())
        .trace_retention(RetentionPolicy::new(Duration::from_secs(60)).unwrap())
        .build()
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(server.serve_with_shutdown("127.0.0.1:0", async move {
        let _ = stopped.await;
    }));
    tokio::time::timeout(Duration::from_secs(5), store.prunes.notified())
        .await
        .expect("a prune at boot");
    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(15), serving)
        .await
        .expect("the server stops")
        .unwrap()
        .unwrap();
}

#[test]
fn trace_settings_are_checked_when_the_server_is_built() {
    use krusta_core::observe::RetentionPolicy;

    let day = RetentionPolicy::new(Duration::from_secs(86_400)).unwrap();
    let err = Server::builder().trace_retention(day).build().unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let store = Arc::new(krusta_core::memory::MemoryTraceStore::default());
    let err = Server::builder()
        .trace_store(store.clone())
        .trace_query_timeout(Duration::ZERO)
        .build()
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    assert!(
        Server::builder()
            .trace_store(store)
            .trace_retention(day)
            .build()
            .is_ok()
    );
}

/// A store whose writes of suspended runs are slow, to widen race windows.
struct SlowStore(krusta_core::memory::MemoryStore);

#[async_trait::async_trait]
impl krusta_core::connector::ThreadStore for SlowStore {
    async fn create_thread(&self, t: &krusta_core::connector::Thread) -> Result<()> {
        self.0.create_thread(t).await
    }
    async fn get_thread(
        &self,
        tenant: &TenantId,
        id: &krusta_core::id::ThreadId,
    ) -> Result<Option<krusta_core::connector::Thread>> {
        self.0.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        r: &krusta_core::id::ResourceId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<krusta_core::connector::Thread>> {
        self.0.list_threads(tenant, r, p).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &krusta_core::id::ThreadId) -> Result<()> {
        self.0.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        t: &krusta_core::id::ThreadId,
        m: &[Message],
    ) -> Result<()> {
        self.0.append_messages(tenant, t, m).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        t: &krusta_core::id::ThreadId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<Message>> {
        self.0.list_messages(tenant, t, p).await
    }
}

#[async_trait::async_trait]
impl krusta_core::connector::RunStore for SlowStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        if run.status() == RunStatus::Suspended {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        self.0.put_run(run).await
    }
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        self.0.get_run(tenant, id).await
    }
    async fn put_checkpoint(
        &self,
        tenant: &TenantId,
        c: &krusta_core::connector::Checkpoint,
    ) -> Result<()> {
        self.0.put_checkpoint(tenant, c).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        r: &RunId,
    ) -> Result<Option<krusta_core::connector::Checkpoint>> {
        self.0.latest_checkpoint(tenant, r).await
    }
}

fn suspending_agent(resume_delay: Duration) -> FakeAgent {
    let mut agent = FakeAgent::new(
        "support",
        vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: "approve".into(),
                payload: Value::Null,
            },
        ],
    );
    agent.resume_script = vec![finished()];
    agent.resume_delay = resume_delay;
    agent
}

async fn all_events(server: &Server, run_id: &RunId) -> Vec<(u64, String)> {
    let events: Vec<EventEnvelope> = server
        .state()
        .runs()
        .subscribe(run_id, None, &RequestContext::default())
        .await
        .unwrap()
        .collect()
        .await;
    events
        .into_iter()
        .map(|e| {
            let kind = serde_json::to_value(&e).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_owned();
            (e.seq, kind)
        })
        .collect()
}

/// Cancel right after a run suspends, while the suspended run is still being stored: the
/// log must end with `run_finished`, and the stored run must be cancelled.
#[tokio::test]
async fn cancel_after_suspend_with_a_slow_store_is_consistent() {
    let store = Arc::new(SlowStore(krusta_core::memory::MemoryStore::default()));
    let server = Server::builder()
        .agent(Arc::new(suspending_agent(Duration::ZERO)))
        .store(store.clone())
        .build()
        .unwrap();
    let state = server.state().clone();
    let agent = state.agent(&AgentId::try_from("support").unwrap()).unwrap();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    let suspended = state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    assert_eq!(suspended.run.status(), RunStatus::Suspended);
    let run = state
        .runs()
        .cancel(&id, &RequestContext::default())
        .await
        .unwrap();
    assert_eq!(run.status(), RunStatus::Cancelled);
    assert_eq!(
        all_events(&server, &id).await,
        vec![
            (0, "run_started".to_owned()),
            (1, "suspended".to_owned()),
            (2, "run_finished".to_owned())
        ]
    );
    let stored = krusta_core::connector::RunStore::get_run(store.as_ref(), &TenantId::local(), &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status(), RunStatus::Cancelled);
}

/// A store that keeps runs as JSON, like the database backends, so a target this
/// version does not know survives in storage.
#[derive(Default)]
struct JsonRunStore {
    threads: krusta_core::memory::MemoryStore,
    runs: Mutex<std::collections::HashMap<RunId, Value>>,
}

#[async_trait::async_trait]
impl krusta_core::connector::ThreadStore for JsonRunStore {
    async fn create_thread(&self, t: &krusta_core::connector::Thread) -> Result<()> {
        self.threads.create_thread(t).await
    }
    async fn get_thread(
        &self,
        tenant: &TenantId,
        id: &krusta_core::id::ThreadId,
    ) -> Result<Option<krusta_core::connector::Thread>> {
        self.threads.get_thread(tenant, id).await
    }
    async fn list_threads(
        &self,
        tenant: &TenantId,
        r: &krusta_core::id::ResourceId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<krusta_core::connector::Thread>> {
        self.threads.list_threads(tenant, r, p).await
    }
    async fn delete_thread(&self, tenant: &TenantId, id: &krusta_core::id::ThreadId) -> Result<()> {
        self.threads.delete_thread(tenant, id).await
    }
    async fn append_messages(
        &self,
        tenant: &TenantId,
        t: &krusta_core::id::ThreadId,
        m: &[Message],
    ) -> Result<()> {
        self.threads.append_messages(tenant, t, m).await
    }
    async fn list_messages(
        &self,
        tenant: &TenantId,
        t: &krusta_core::id::ThreadId,
        p: &krusta_core::page::PageRequest,
    ) -> Result<Page<Message>> {
        self.threads.list_messages(tenant, t, p).await
    }
}

#[async_trait::async_trait]
impl krusta_core::connector::RunStore for JsonRunStore {
    async fn put_run(&self, run: &Run) -> Result<()> {
        let value = serde_json::to_value(run).unwrap();
        self.runs.lock().unwrap().insert(run.id.clone(), value);
        Ok(())
    }
    async fn get_run(&self, _tenant: &TenantId, id: &RunId) -> Result<Option<Run>> {
        let value = self.runs.lock().unwrap().get(id).cloned();
        Ok(value.map(|v| serde_json::from_value(v).unwrap()))
    }
    async fn put_checkpoint(
        &self,
        tenant: &TenantId,
        c: &krusta_core::connector::Checkpoint,
    ) -> Result<()> {
        self.threads.put_checkpoint(tenant, c).await
    }
    async fn latest_checkpoint(
        &self,
        tenant: &TenantId,
        r: &RunId,
    ) -> Result<Option<krusta_core::connector::Checkpoint>> {
        self.threads.latest_checkpoint(tenant, r).await
    }
}

/// Cancelling a stored run whose target this version does not know is refused, and the
/// stored target is kept instead of being overwritten with `unknown`.
#[tokio::test]
async fn cancel_keeps_a_stored_run_with_an_unknown_target() {
    let store = Arc::new(JsonRunStore::default());
    let mut run = Run::for_agent(AgentId::try_from("hello").unwrap());
    run.transition(RunStatus::Running).unwrap();
    let id = run.id.clone();
    let mut value = serde_json::to_value(&run).unwrap();
    value["target"] = json!({"type": "workflow", "workflow_id": "w1"});
    store.runs.lock().unwrap().insert(id.clone(), value);
    let server = Server::builder().store(store.clone()).build().unwrap();

    let err = server
        .state()
        .runs()
        .cancel(&id, &RequestContext::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unsupported);
    let stored = store.runs.lock().unwrap().get(&id).cloned().unwrap();
    assert_eq!(stored["target"]["type"], "workflow");
    assert_eq!(stored["target"]["workflow_id"], "w1");
    assert_eq!(stored["status"], "running");
}

#[tokio::test]
async fn concurrent_resumes_call_the_agent_once() {
    let agent = Arc::new(suspending_agent(Duration::from_millis(50)));
    let server = Server::builder().agent(agent.clone()).build().unwrap();
    let state = server.state().clone();
    let id = state
        .runs()
        .start(
            agent.clone(),
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    let ok = json!({"approved": true});
    let (a, b) = tokio::join!(
        state
            .runs()
            .resume(&id, ok.clone(), RequestContext::default()),
        state.runs().resume(&id, ok, RequestContext::default()),
    );
    assert_eq!(agent.resume_calls.load(Ordering::SeqCst), 1);
    assert!(a.is_ok() != b.is_ok(), "exactly one resume wins");
    let err = a.err().or(b.err()).unwrap();
    assert_eq!(err.code(), ErrorCode::Conflict);
    let done = state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    assert_eq!(done.run.status(), RunStatus::Completed);
}

#[tokio::test]
async fn cancel_during_resume_wins_and_does_not_hang() {
    let agent = Arc::new(suspending_agent(Duration::from_millis(50)));
    let server = Server::builder().agent(agent.clone()).build().unwrap();
    let state = server.state().clone();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    let resume = state
        .runs()
        .resume(&id, json!({"approved": true}), RequestContext::default());
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        state.runs().cancel(&id, &RequestContext::default()).await
    };
    let (resumed, cancelled) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(resume, cancel)
    })
    .await
    .expect("no hang");
    assert_eq!(resumed.unwrap_err().code(), ErrorCode::Conflict);
    assert_eq!(cancelled.unwrap().status(), RunStatus::Cancelled);
    let events = all_events(&server, &id).await;
    assert_eq!(events.last().unwrap().1, "run_finished");
    assert_eq!(events.len(), 3);
}

#[tokio::test]
async fn custom_router_fallbacks_require_auth() {
    let server = Server::builder()
        .auth(Arc::new(SimpleAuth::new().token(TOKEN, "tester").unwrap()))
        .routes(Router::new().fallback(|| async { "secret" }))
        .build()
        .unwrap();
    let req = Request::get("/anything").body(Body::empty()).unwrap();
    assert_eq!(
        send(&server.router(), req).await.status(),
        StatusCode::UNAUTHORIZED
    );
}

/// A resume whose caller goes away (client disconnect, timeout layer) must not wedge the
/// run: it completes in the background and a later cancel answers promptly.
#[tokio::test]
async fn a_dropped_resume_does_not_wedge_the_run() {
    let agent = Arc::new(suspending_agent(Duration::from_millis(100)));
    let server = Server::builder().agent(agent.clone()).build().unwrap();
    let state = server.state().clone();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    let dropped = tokio::time::timeout(
        Duration::from_millis(10),
        state
            .runs()
            .resume(&id, json!({"approved": true}), RequestContext::default()),
    )
    .await;
    assert!(dropped.is_err(), "the resume was dropped mid-way");
    let done = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let result = state
                .runs()
                .wait(&id, &RequestContext::default())
                .await
                .unwrap();
            if result.run.status().is_terminal() {
                return result;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the run finishes on its own");
    assert_eq!(done.run.status(), RunStatus::Completed);
}

/// A resume that panics after its caller went away fails the run instead of wedging it.
#[tokio::test]
async fn a_panicking_resume_without_a_caller_fails_the_run() {
    let mut agent = suspending_agent(Duration::from_millis(50));
    agent.resume_panics = true;
    let agent = Arc::new(agent);
    let server = Server::builder().agent(agent.clone()).build().unwrap();
    let state = server.state().clone();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    let dropped = tokio::time::timeout(
        Duration::from_millis(10),
        state
            .runs()
            .resume(&id, json!({"approved": true}), RequestContext::default()),
    )
    .await;
    assert!(dropped.is_err());
    tokio::time::sleep(Duration::from_millis(150)).await;
    let run = state
        .runs()
        .get(&id, &RequestContext::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.status(), RunStatus::Failed);
    let err = tokio::time::timeout(
        Duration::from_secs(2),
        state.runs().cancel(&id, &RequestContext::default()),
    )
    .await
    .expect("cancel answers")
    .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Conflict);
}

/// A cancel during a slow resume does not wait for the agent.
#[tokio::test]
async fn cancel_does_not_wait_for_a_hanging_resume() {
    let agent = Arc::new(suspending_agent(Duration::from_secs(3600)));
    let server = Server::builder().agent(agent.clone()).build().unwrap();
    let state = server.state().clone();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    let resume = state
        .runs()
        .resume(&id, json!({"approved": true}), RequestContext::default());
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        state.runs().cancel(&id, &RequestContext::default()).await
    };
    let (resumed, cancelled) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(resume, cancel)
    })
    .await
    .expect("no hang");
    assert!(resumed.is_err());
    assert_eq!(cancelled.unwrap().status(), RunStatus::Cancelled);
}

/// `usage` events are summed; a cancelled run keeps the usage of finished model calls, and
/// `RunFinished.usage` is not counted twice.
#[tokio::test]
async fn usage_events_are_summed_and_kept_on_cancel() {
    let call = Usage {
        input_tokens: 10,
        output_tokens: 4,
    };
    let done = FakeAgent::new(
        "done",
        vec![
            RunEvent::RunStarted,
            RunEvent::Usage { usage: call },
            RunEvent::Usage { usage: call },
            RunEvent::RunFinished {
                status: RunStatus::Completed,
                usage: call + call,
                error: None,
            },
        ],
    );
    let (cancelled, tx) = FakeAgent::channel("cancelled");
    let server = Server::builder()
        .agent(Arc::new(done))
        .agent(Arc::new(cancelled))
        .build()
        .unwrap();
    let state = server.state().clone();

    let agent = state.agent(&AgentId::try_from("done").unwrap()).unwrap();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    let result = state
        .runs()
        .wait(&id, &RequestContext::default())
        .await
        .unwrap();
    assert_eq!(result.run.usage, call + call);

    let agent = state
        .agent(&AgentId::try_from("cancelled").unwrap())
        .unwrap();
    let id = state
        .runs()
        .start(
            agent,
            serde_json::from_value(run_body("x")).unwrap(),
            RequestContext::default(),
        )
        .await
        .unwrap();
    tx.send(RunEvent::Usage { usage: call }).unwrap();
    // Wait until the usage event is in the log, then cancel.
    let mut events = state
        .runs()
        .subscribe(&id, None, &RequestContext::default())
        .await
        .unwrap();
    assert!(matches!(
        events.next().await.unwrap().event,
        RunEvent::Usage { .. }
    ));
    let run = state
        .runs()
        .cancel(&id, &RequestContext::default())
        .await
        .unwrap();
    assert_eq!(run.status(), RunStatus::Cancelled);
    assert_eq!(run.usage, call);
}

/// RFC 0007: `require_store` turns the in-memory fallback into a build error, whatever
/// the order of `store` and `require_store`.
#[tokio::test]
async fn require_store_fails_without_an_explicit_store() {
    let err = Server::builder().require_store().build().unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);

    let store: Arc<dyn krusta_core::connector::Store> =
        Arc::new(krusta_core::memory::MemoryStore::default());
    let before = Server::builder()
        .store(Arc::clone(&store))
        .require_store()
        .build()
        .unwrap();
    assert!(Arc::ptr_eq(before.state().store(), &store));
    let after = Server::builder()
        .require_store()
        .store(Arc::clone(&store))
        .build()
        .unwrap();
    assert!(Arc::ptr_eq(after.state().store(), &store));
}

/// [`SimpleAuth`] whose callers are owners at the tenant level, as trace queries need.
struct OwnerAuth(SimpleAuth);

#[async_trait::async_trait]
impl krusta_server::Authenticator for OwnerAuth {
    async fn authenticate(&self, headers: &axum::http::HeaderMap) -> Result<RequestContext> {
        let mut context = self.0.authenticate(headers).await?;
        context.caller = context
            .caller
            .with_roles(vec![krusta_core::principal::ProjectRole::Owner]);
        Ok(context)
    }
}

/// RFC 0013: `POST /v1/traces/query` needs a tenant owner, and lists only the traces
/// whose runs the caller owns, as `GET /v1/traces` does.
#[tokio::test]
async fn trace_queries_list_only_owned_traces() {
    use krusta_core::connector::{StoreExporter, TraceExporter};

    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(100).unwrap());
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let router = Server::builder()
        .agent(Arc::new(FakeAgent::new("hello", hello_script())))
        .auth(Arc::new(OwnerAuth(auth)))
        .trace_store(traces.clone())
        .build()
        .unwrap()
        .router();
    let mine = start_runs(&router, &["hello"]).await.remove(0);
    let (owned, orphan) = ("a".repeat(32), "b".repeat(32));
    StoreExporter::new(traces)
        .export(&[run_span(&owned, 1, Some(&mine)), run_span(&orphan, 1, None)])
        .await
        .unwrap();

    let query = |token: &str| {
        let mut req = request(Method::POST, "/v1/traces/query", Some(json!({})));
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        req
    };
    for (token, expected) in [(TOKEN, vec![owned.clone()]), (OTHER_TOKEN, vec![])] {
        let res = send(&router, query(token)).await;
        assert_eq!(res.status(), StatusCode::OK, "{token}");
        let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
        let ids: Vec<String> = page
            .items
            .iter()
            .filter_map(|t| t["trace_id"].as_str().map(str::to_owned))
            .collect();
        assert_eq!(ids, expected, "{token}");
    }

    // A caller who is not a tenant owner is refused.
    let (plain, _) = traced_server();
    let res = send(&plain, query(TOKEN)).await;
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
}

/// Pages through `uri` (which ends in `limit=<limit>`) as `token`'s caller, checking RFC 0006
/// "Listing pages": only the last page is short, and every cursor that `id_of` can read
/// (the store's cursors are opaque; the memory thread store pages by offset) names the
/// item just returned. Returns the ids listed, in order.
async fn page_through(
    router: &Router,
    token: &str,
    uri: &str,
    limit: usize,
    id_of: impl Fn(&str) -> Option<String>,
) -> Vec<String> {
    let mut ids = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let uri = match &cursor {
            Some(cursor) => format!("{uri}&cursor={}", urlencoding_min(cursor)),
            None => uri.to_owned(),
        };
        let mut req = request(Method::GET, &uri, None);
        req.headers_mut().insert(
            header::AUTHORIZATION,
            format!("Bearer {token}").parse().unwrap(),
        );
        let res = send(router, req).await;
        assert_eq!(res.status(), StatusCode::OK, "{uri}");
        let page: Page<Value> = serde_json::from_value(json_body(res).await).unwrap();
        let listed: Vec<String> = page
            .items
            .iter()
            .map(|item| {
                item["id"]
                    .as_str()
                    .or_else(|| item["trace_id"].as_str())
                    .unwrap()
                    .to_owned()
            })
            .collect();
        ids.extend(listed.iter().cloned());
        let Some(next) = page.next_cursor else {
            return ids;
        };
        assert_eq!(listed.len(), limit, "a page with a cursor is full: {uri}");
        if let Some(id) = id_of(&next) {
            assert_eq!(
                Some(&id),
                listed.last(),
                "the cursor follows the item returned"
            );
        }
        cursor = Some(next);
    }
}

/// Percent-encodes the characters of a cursor that a query string cannot hold as is.
fn urlencoding_min(text: &str) -> String {
    text.replace('%', "%25")
        .replace(':', "%3A")
        .replace('&', "%26")
        .replace('+', "%2B")
}

/// Issue #851: a trace listing fills its pages past other callers' traces, and its
/// cursors only ever continue after a trace the caller was given.
#[tokio::test]
async fn trace_listing_cursors_follow_only_returned_traces() {
    use krusta_core::connector::{StoreExporter, TraceExporter};
    use krusta_core::page::TraceCursor;

    let (router, traces) = traced_server();
    let mine = start_runs(&router, &["hello"]).await.remove(0);
    let res = send(
        &router,
        as_other(Method::POST, "/v1/agents/hello/runs", Some(run_body("Oi"))),
    )
    .await;
    let theirs: RunResult = serde_json::from_value(json_body(res).await).unwrap();
    let theirs = theirs.run.id;
    // Newest first: theirs, mine, theirs, theirs, mine, theirs.
    let owners = [&theirs, &mine, &theirs, &theirs, &mine, &theirs];
    let spans: Vec<_> = owners
        .iter()
        .enumerate()
        .map(|(index, run)| {
            let mut span = run_span(&format!("{:032x}", index + 1), 1, Some(run));
            span.start_time_unix_nano = krusta_core::trace::UnixNanos(100 - index as u64);
            span.end_time_unix_nano = krusta_core::trace::UnixNanos(101 - index as u64);
            span
        })
        .collect();
    StoreExporter::new(traces).export(&spans).await.unwrap();

    let trace_of = |cursor: &str| Some(TraceCursor::try_from(cursor).unwrap().trace_id.to_string());
    // `limit=2` also reads store pages holding more of the caller's traces than the page
    // needs, which are read again shorter so the store's cursor ends on the last one.
    for limit in [1, 2] {
        let uri = format!("/v1/traces?limit={limit}");
        let listed = page_through(&router, TOKEN, &uri, limit, trace_of).await;
        assert_eq!(
            listed,
            [format!("{:032x}", 2), format!("{:032x}", 5)],
            "{limit}"
        );
        let listed = page_through(&router, OTHER_TOKEN, &uri, limit, trace_of).await;
        let expected: Vec<String> = [1, 3, 4, 6].iter().map(|i| format!("{i:032x}")).collect();
        assert_eq!(listed, expected, "{limit}");
    }
}

/// Issue #851: a thread listing of a resource id that two callers share fills its pages
/// past the other caller's threads, and its cursors only ever continue after a thread
/// the caller was given.
#[tokio::test]
async fn thread_listing_cursors_follow_only_returned_threads() {
    let router = server(vec![Arc::new(FakeAgent::new("hello", hello_script()))]);
    // Oldest first: o1, m1, o2, o3, m2, o4.
    for (token, thread) in [
        (OTHER_TOKEN, "o1"),
        (TOKEN, "m1"),
        (OTHER_TOKEN, "o2"),
        (OTHER_TOKEN, "o3"),
        (TOKEN, "m2"),
        (OTHER_TOKEN, "o4"),
    ] {
        assert_eq!(
            run_in_thread(&router, token, Some(thread), Some("r1")).await,
            StatusCode::OK,
            "{thread}"
        );
        tokio::time::sleep(Duration::from_millis(3)).await;
    }

    // The memory store pages threads by offset, so only the page sizes and the ids
    // listed are checked here.
    let thread_of = |_: &str| None;
    let uri = "/v1/threads?resource_id=r1&limit=1";
    assert_eq!(
        page_through(&router, TOKEN, uri, 1, thread_of).await,
        ["m2", "m1"]
    );
    assert_eq!(
        page_through(&router, OTHER_TOKEN, uri, 1, thread_of).await,
        ["o4", "o3", "o2", "o1"]
    );
}
