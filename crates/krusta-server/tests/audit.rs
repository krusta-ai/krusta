//! Audit events recorded by the server (RFC 0011, issue #541): approvals before the agent
//! resumes, and accesses denied to another caller's runs and threads.
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use futures_util::stream::{BoxStream, StreamExt};
use http_body_util::BodyExt;
use krusta_core::api::RunResult;
use krusta_core::audit::{AccessDecision, AuditAction, AuditEvent, AuditTarget};
use krusta_core::connector::{AuditSink, Store};
use krusta_core::event::RunEvent;
use krusta_core::id::{AgentId, RunId, TenantId, ToolCallId};
use krusta_core::memory::{MemoryAuditSink, MemoryStore};
use krusta_core::page::{Page, PageRequest};
use krusta_core::principal::Principal;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::{TOOL_APPROVAL_REASON, ToolSpec};
use krusta_core::{Error, ErrorCode, Result};
use krusta_server::{Server, SimpleAuth};
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "test-token";
const OTHER_TOKEN: &str = "other-token";

/// Suspends with `suspension` as its payload; a resume finishes the run.
struct Agent {
    id: AgentId,
    suspension: Value,
    resumes: AtomicUsize,
}

impl Agent {
    fn new(suspension: Value) -> Arc<Self> {
        Arc::new(Self {
            id: AgentId::try_from("support").unwrap(),
            suspension,
            resumes: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl AgentRunner for Agent {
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
        let events = vec![
            RunEvent::RunStarted,
            RunEvent::Suspended {
                reason: TOOL_APPROVAL_REASON.into(),
                payload: self.suspension.clone(),
            },
        ];
        Ok(futures_util::stream::iter(events).boxed())
    }

    async fn resume(
        &self,
        _run_id: &RunId,
        _payload: Value,
        _context: RequestContext,
    ) -> Result<BoxStream<'static, RunEvent>> {
        self.resumes.fetch_add(1, Ordering::SeqCst);
        let finished = RunEvent::RunFinished {
            status: RunStatus::Completed,
            usage: Usage::default(),
            error: None,
        };
        Ok(futures_util::stream::iter(vec![finished]).boxed())
    }
}

/// A sink whose `record` always fails with `code`.
#[derive(Debug)]
struct Broken(ErrorCode);

#[async_trait::async_trait]
impl AuditSink for Broken {
    async fn record(&self, _event: &AuditEvent) -> Result<()> {
        Err(Error::new(self.0, "the audit log is down"))
    }
    async fn list(&self, _: &TenantId, _: &PageRequest) -> Result<Page<AuditEvent>> {
        Err(Error::unsupported("write-only"))
    }
}

fn two_calls() -> Value {
    json!({"calls": [
        {"call_id": "c1", "name": "refund", "arguments": {}},
        {"call_id": "c2", "name": "email", "arguments": {}},
    ]})
}

/// A sink whose `record` never returns.
#[derive(Debug)]
struct Hanging;

#[async_trait::async_trait]
impl AuditSink for Hanging {
    async fn record(&self, _event: &AuditEvent) -> Result<()> {
        std::future::pending().await
    }
    async fn list(&self, _: &TenantId, _: &PageRequest) -> Result<Page<AuditEvent>> {
        Err(Error::unsupported("write-only"))
    }
}

fn router(agent: Arc<Agent>, sink: Arc<dyn AuditSink>, auth: bool) -> Router {
    router_on(agent, sink, auth, Arc::new(MemoryStore::new()))
}

fn router_on(
    agent: Arc<Agent>,
    sink: Arc<dyn AuditSink>,
    auth: bool,
    store: Arc<dyn Store>,
) -> Router {
    let mut builder = Server::builder().agent(agent).audit(sink).store(store);
    if auth {
        let auth = SimpleAuth::new()
            .token(TOKEN, "tester")
            .unwrap()
            .token(OTHER_TOKEN, "intruder")
            .unwrap();
        builder = builder.auth(Arc::new(auth));
    }
    builder.build().unwrap().router()
}

fn request(token: Option<&str>, method: Method, uri: &str, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    match body {
        Some(body) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    }
}

async fn send(router: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let res = router.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Starts a run of `support` as `token`; it suspends at once.
async fn suspended_run(router: &Router, token: Option<&str>, body: Value) -> RunId {
    let (status, body) = send(
        router,
        request(token, Method::POST, "/v1/agents/support/runs", Some(body)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let result: RunResult = serde_json::from_value(body).unwrap();
    assert_eq!(result.run.status(), RunStatus::Suspended);
    result.run.id
}

fn run_body() -> Value {
    json!({"messages": [{"role": "user", "content": [{"type": "text", "text": "Oi"}]}]})
}

fn default_tenant() -> TenantId {
    TenantId::local()
}

fn user(id: &str) -> Principal {
    Principal::User {
        user_id: id.try_into().unwrap(),
    }
}

/// The events of `default`, once at least `count` are there (denials are recorded by a
/// spawned task), or after a second.
async fn events(sink: &MemoryAuditSink, count: usize) -> Vec<AuditEvent> {
    for _ in 0..100 {
        let page = sink
            .list(&default_tenant(), &PageRequest::first(100))
            .await
            .unwrap();
        if page.items.len() >= count {
            return page.items;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    sink.list(&default_tenant(), &PageRequest::first(100))
        .await
        .unwrap()
        .items
}

/// What an event says, without its time.
fn summary(event: &AuditEvent) -> (Principal, AuditAction, AuditTarget, AccessDecision) {
    (
        event.principal.clone(),
        event.action,
        event.target.clone(),
        event.decision,
    )
}

#[tokio::test]
async fn each_answer_to_a_pending_tool_call_is_recorded_before_the_resume() {
    let sink = Arc::new(MemoryAuditSink::new());
    let agent = Agent::new(two_calls());
    let router = router(Arc::clone(&agent), sink.clone(), true);
    let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;

    let payload = json!({"payload": {
        "approved": true,
        "calls": [{"call_id": "c2", "approved": false, "reason": "no"}],
    }});
    let (status, body) = send(
        &router,
        request(
            Some(TOKEN),
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(payload),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let call = |id: &str| AuditTarget::ToolCall {
        run_id: run_id.clone(),
        tool_call_id: ToolCallId::try_from(id).unwrap(),
    };
    let recorded: Vec<_> = events(&sink, 2).await.iter().map(summary).collect();
    assert_eq!(
        recorded,
        vec![
            (
                user("tester"),
                AuditAction::Approve,
                call("c1"),
                AccessDecision::Allow
            ),
            (
                user("tester"),
                AuditAction::Reject,
                call("c2"),
                AccessDecision::Allow
            ),
        ]
    );
}

#[tokio::test]
async fn a_resume_that_is_not_an_approval_records_nothing() {
    let sink = Arc::new(MemoryAuditSink::new());
    let agent = Agent::new(json!({"question": "which order?"}));
    let router = router(Arc::clone(&agent), sink.clone(), true);
    let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;
    let (status, _) = send(
        &router,
        request(
            Some(TOKEN),
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"answer": "the last one"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(events(&sink, 0).await, Vec::<AuditEvent>::new());
    assert_eq!(agent.resumes.load(Ordering::SeqCst), 1);
}

/// An approval whose audit event cannot be recorded does not take effect: the agent is
/// not called and the run stays suspended, answered as `backend` even when the sink says
/// `internal` (the sink's failure, never the run's).
#[tokio::test]
async fn an_approval_that_cannot_be_recorded_does_not_resume_the_run() {
    for code in [ErrorCode::Backend, ErrorCode::Internal] {
        let agent = Agent::new(two_calls());
        let router = router(Arc::clone(&agent), Arc::new(Broken(code)), true);
        let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;
        let (status, body) = send(
            &router,
            request(
                Some(TOKEN),
                Method::POST,
                &format!("/v1/runs/{run_id}/resume"),
                Some(json!({"payload": {"approved": true}})),
            ),
        )
        .await;
        assert!(status.is_server_error(), "{status} {body}");
        assert_eq!(body["error"]["code"], json!(ErrorCode::Backend.as_str()));
        assert_eq!(agent.resumes.load(Ordering::SeqCst), 0);
        let (_, run) = send(
            &router,
            request(
                Some(TOKEN),
                Method::GET,
                &format!("/v1/runs/{run_id}"),
                None,
            ),
        )
        .await;
        assert_eq!(run["status"], json!("suspended"), "sink answered {code}");
    }
}

#[tokio::test]
async fn accesses_to_another_callers_run_are_recorded_as_denied() {
    let sink = Arc::new(MemoryAuditSink::new());
    let router = router(Agent::new(two_calls()), sink.clone(), true);
    let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;
    for (method, uri, body) in [
        (Method::GET, format!("/v1/runs/{run_id}"), None),
        (Method::GET, format!("/v1/runs/{run_id}/events"), None),
        (
            Method::POST,
            format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
        (Method::POST, format!("/v1/runs/{run_id}/cancel"), None),
    ] {
        let (status, _) = send(&router, request(Some(OTHER_TOKEN), method, &uri, body)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
    let run = AuditTarget::Run {
        run_id: run_id.clone(),
    };
    let mut recorded: Vec<_> = events(&sink, 4).await.iter().map(summary).collect();
    // Recorded by spawned tasks: their order is not the order of the requests.
    recorded.sort_by_key(|(_, action, _, _)| format!("{action:?}"));
    let denied = |action| (user("intruder"), action, run.clone(), AccessDecision::Deny);
    assert_eq!(
        recorded,
        vec![
            denied(AuditAction::Cancel),
            denied(AuditAction::Read),
            denied(AuditAction::Read),
            denied(AuditAction::Resume),
        ]
    );
}

#[tokio::test]
async fn running_in_another_callers_thread_is_recorded_as_denied() {
    let sink = Arc::new(MemoryAuditSink::new());
    let router = router(Agent::new(two_calls()), sink.clone(), true);
    let mut body = run_body();
    body["thread_id"] = json!("thr_mine");
    body["resource_id"] = json!("ana");
    suspended_run(&router, Some(TOKEN), body.clone()).await;
    let (status, _) = send(
        &router,
        request(
            Some(OTHER_TOKEN),
            Method::POST,
            "/v1/agents/support/runs",
            Some(body),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let recorded: Vec<_> = events(&sink, 1).await.iter().map(summary).collect();
    assert_eq!(
        recorded,
        vec![(
            user("intruder"),
            AuditAction::Run,
            AuditTarget::Thread {
                thread_id: "thr_mine".try_into().unwrap()
            },
            AccessDecision::Deny,
        )]
    );
}

/// Without authentication there is no principal, so nothing is recorded.
#[tokio::test]
async fn nothing_is_recorded_without_authentication() {
    let sink = Arc::new(MemoryAuditSink::new());
    let router = router(Agent::new(two_calls()), sink.clone(), false);
    let run_id = suspended_run(&router, None, run_body()).await;
    let (status, _) = send(
        &router,
        request(
            None,
            Method::POST,
            &format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(events(&sink, 0).await, Vec::<AuditEvent>::new());
}

/// A response the agent would refuse (an unknown or twice-decided call) records nothing.
#[tokio::test]
async fn a_response_the_agent_would_refuse_records_nothing() {
    for calls in [
        json!([{"call_id": "c9", "approved": false}]),
        json!([
            {"call_id": "c1", "approved": false},
            {"call_id": "c1", "approved": true},
        ]),
        json!([{"call_id": "c1", "approved": false, "output": 1}]),
    ] {
        let sink = Arc::new(MemoryAuditSink::new());
        let router = router(Agent::new(two_calls()), sink.clone(), true);
        let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;
        let payload = json!({"payload": {"approved": true, "calls": calls}});
        send(
            &router,
            request(
                Some(TOKEN),
                Method::POST,
                &format!("/v1/runs/{run_id}/resume"),
                Some(payload),
            ),
        )
        .await;
        assert_eq!(events(&sink, 0).await, Vec::<AuditEvent>::new(), "{calls}");
    }
}

/// A run that is only in the store (not live on this server) is audited the same way.
#[tokio::test]
async fn accesses_to_another_callers_stored_run_are_recorded_as_denied() {
    let sink = Arc::new(MemoryAuditSink::new());
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let first = router_on(
        Agent::new(two_calls()),
        sink.clone(),
        true,
        Arc::clone(&store),
    );
    let run_id = suspended_run(&first, Some(TOKEN), run_body()).await;
    // Another server on the same store: the run is not live there.
    let second = router_on(Agent::new(two_calls()), sink.clone(), true, store);
    for (method, uri, body) in [
        (Method::GET, format!("/v1/runs/{run_id}"), None),
        (Method::GET, format!("/v1/runs/{run_id}/events"), None),
        (
            Method::POST,
            format!("/v1/runs/{run_id}/resume"),
            Some(json!({"payload": {"approved": true}})),
        ),
        (Method::POST, format!("/v1/runs/{run_id}/cancel"), None),
    ] {
        let (status, _) = send(&second, request(Some(OTHER_TOKEN), method, &uri, body)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
    }
    let run = AuditTarget::Run {
        run_id: run_id.clone(),
    };
    let mut recorded: Vec<_> = events(&sink, 4).await.iter().map(summary).collect();
    recorded.sort_by_key(|(_, action, _, _)| format!("{action:?}"));
    let denied = |action| (user("intruder"), action, run.clone(), AccessDecision::Deny);
    assert_eq!(
        recorded,
        vec![
            denied(AuditAction::Cancel),
            denied(AuditAction::Read),
            denied(AuditAction::Read),
            denied(AuditAction::Resume),
        ]
    );
}

/// A sink that never answers does not keep a cancel from ending the run.
#[tokio::test]
async fn a_hanging_sink_does_not_block_a_cancel() {
    let agent = Agent::new(two_calls());
    let router = router(Arc::clone(&agent), Arc::new(Hanging), true);
    let run_id = suspended_run(&router, Some(TOKEN), run_body()).await;
    let resume = tokio::spawn({
        let router = router.clone();
        let uri = format!("/v1/runs/{run_id}/resume");
        async move {
            send(
                &router,
                request(
                    Some(TOKEN),
                    Method::POST,
                    &uri,
                    Some(json!({"payload": {"approved": true}})),
                ),
            )
            .await
        }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let cancel = send(
        &router,
        request(
            Some(TOKEN),
            Method::POST,
            &format!("/v1/runs/{run_id}/cancel"),
            None,
        ),
    );
    let (status, run) = tokio::time::timeout(Duration::from_secs(5), cancel)
        .await
        .expect("the cancel waited for the audit sink");
    assert_eq!(status, StatusCode::OK, "{run}");
    assert_eq!(run["status"], json!("cancelled"));
    let (status, _) = tokio::time::timeout(Duration::from_secs(5), resume)
        .await
        .expect("the resume waited for the audit sink")
        .unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(agent.resumes.load(Ordering::SeqCst), 0);
}

/// Listing and reading traces only checks whose runs they name: it records no denial the
/// caller did not ask for.
#[tokio::test]
async fn trace_reads_record_nothing() {
    use krusta_core::connector::TraceExporter;
    use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};

    let sink = Arc::new(MemoryAuditSink::new());
    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(100).unwrap());
    let auth = SimpleAuth::new()
        .token(TOKEN, "tester")
        .unwrap()
        .token(OTHER_TOKEN, "intruder")
        .unwrap();
    let router = Server::builder()
        .agent(Agent::new(two_calls()))
        .auth(Arc::new(auth))
        .audit(sink.clone())
        .trace_store(traces.clone())
        .build()
        .unwrap()
        .router();
    let mine = suspended_run(&router, Some(TOKEN), run_body()).await;
    let trace = "a".repeat(32);
    let mut attributes = serde_json::Map::new();
    attributes.insert(attr::KRUSTA_RUN_ID.into(), mine.as_str().into());
    krusta_core::connector::StoreExporter::new(traces.clone())
        .export(&[SpanRecord {
            trace_id: TraceId::try_from(trace.as_str()).unwrap(),
            span_id: SpanId::try_from("0000000000000001").unwrap(),
            parent_span_id: None,
            name: "run".into(),
            kind: SpanKind::Agent,
            start_time_unix_nano: UnixNanos(1),
            end_time_unix_nano: UnixNanos(2),
            status: SpanStatus::Ok,
            attributes,
        }])
        .await
        .unwrap();
    let (status, _) = send(
        &router,
        request(Some(OTHER_TOKEN), Method::GET, "/v1/traces", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &router,
        request(
            Some(OTHER_TOKEN),
            Method::GET,
            &format!("/v1/traces/{trace}"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Denials are recorded by spawned tasks: give them time to show up.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(events(&sink, 0).await, Vec::<AuditEvent>::new());
}
