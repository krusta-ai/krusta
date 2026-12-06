//! End-to-end tests of the v1 routes through the Axum router.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use axum::response::Response;
use axum::routing::get;
use axum::{Router, extract::State};
use futures_util::stream::{BoxStream, StreamExt};
use http_body_util::BodyExt;
use krusta_core::api::{AgentInfo, RunResult};
use krusta_core::event::{EventEnvelope, RunEvent};
use krusta_core::id::{AgentId, RunId};
use krusta_core::message::Message;
use krusta_core::page::Page;
use krusta_core::run::{Run, RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{Caller, Server, ServerState, SimpleAuth, StreamConfig};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tower::ServiceExt;

const TOKEN: &str = "test-token";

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
    seen: Mutex<Vec<RunInput>>,
}

impl FakeAgent {
    fn new(id: &str, events: Vec<RunEvent>) -> Self {
        Self {
            id: AgentId::try_from(id).unwrap(),
            script: Script::Events(events),
            resume_script: Vec::new(),
            seen: Mutex::new(Vec::new()),
        }
    }

    fn channel(id: &str) -> (Self, mpsc::UnboundedSender<RunEvent>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let agent = Self {
            id: AgentId::try_from(id).unwrap(),
            script: Script::Channel(Mutex::new(Some(rx))),
            resume_script: Vec::new(),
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
    let mut builder = Server::builder()
        .auth(Arc::new(SimpleAuth::new().token(TOKEN, "tester").unwrap()))
        .streams(streams);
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
        assert_eq!(seen[0].context.user_id.as_deref(), Some("tester"));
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
    assert_eq!(json_body(res).await["error"]["code"], "not_found");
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

/// Issue #35: a custom route reaches an agent through the shared state, behind auth.
#[tokio::test]
async fn custom_routes_reach_agents_and_require_auth() {
    async fn ask(State(state): State<ServerState>, Caller(caller): Caller) -> String {
        let agent = state.agent(&AgentId::try_from("support").unwrap()).unwrap();
        let id = state
            .runs()
            .start(
                agent,
                serde_json::from_value(run_body("from custom route")).unwrap(),
                caller,
            )
            .await
            .unwrap();
        let result = state.runs().wait(&id).await.unwrap();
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

#[tokio::test]
async fn traces_are_unsupported_without_a_backend() {
    let router = server(vec![]);
    let res = send(&router, request(Method::GET, "/v1/traces", None)).await;
    assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED);
    let res = send(&router, request(Method::GET, "/v1/traces/xyz", None)).await;
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}
