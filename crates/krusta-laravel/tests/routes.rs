//! The Krusta API mounted in a Laravel Rust test app (RFC 0007, "Routes", "Auth bridge" and
//! "Ownership").
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "tests fail loudly on errors"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use futures_util::stream::{BoxStream, StreamExt};
use krusta_core::api::CreateRunRequest;
use krusta_core::event::RunEvent;
use krusta_core::id::AgentId;
use krusta_core::memory::MemoryStore;
use krusta_core::message::Message;
use krusta_core::run::{RunStatus, Usage};
use krusta_core::runner::{AgentRunner, RequestContext, RunInput};
use krusta_core::tool::ToolSpec;
use krusta_core::{ErrorCode, Result};
use krusta_laravel::{Krusta, KrustaUser, routes};
use krusta_server::{Server, TenancyMode};
use laravel::Application;
use laravel::auth::{Authenticatable, Authenticate, RequestGuard, UserProvider};
use laravel::hash::PasswordHash;
use laravel::http::Request;
use laravel::testing::prelude::*;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tower::ServiceExt;

/// The app's users, logged in with the session guard (or `acting_as` in tests).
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

/// A second user type whose ids overlap with `User`'s.
#[derive(Debug, Clone)]
struct Admin {
    id: u64,
}

impl Authenticatable for Admin {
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

impl KrustaUser for Admin {
    const KIND: &'static str = "admin";
}

/// A user type whose `KIND` is not a valid kind (an app mistake).
#[derive(Debug, Clone)]
struct Misnamed {
    id: u64,
}

impl Authenticatable for Misnamed {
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

impl KrustaUser for Misnamed {
    const KIND: &'static str = "User";
}

/// A user type with string ids, which may be too long for a `UserId`.
#[derive(Debug, Clone)]
struct Robot {
    id: String,
}

impl Authenticatable for Robot {
    type Id = String;

    fn auth_id(&self) -> String {
        self.id.clone()
    }

    fn auth_password(&self) -> Option<&PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}

impl KrustaUser for Robot {
    const KIND: &'static str = "robot";
}

/// A third user type, with a tenant: its current team, if any.
#[derive(Debug, Clone)]
struct Member {
    id: u64,
    team: Option<&'static str>,
}

impl Authenticatable for Member {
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

impl KrustaUser for Member {
    const KIND: &'static str = "member";

    fn tenant(&self) -> Option<String> {
        self.team.map(|team| format!("team:{team}"))
    }
}

/// The session guard's provider: every id is a user.
struct Users;

impl UserProvider for Users {
    type User = User;

    fn find(&self, id: &u64) -> impl Future<Output = laravel::Result<Option<User>>> {
        std::future::ready(Ok(Some(User { id: *id })))
    }

    fn find_for_login(&self, _login: &str) -> impl Future<Output = laravel::Result<Option<User>>> {
        std::future::ready(Ok(None))
    }

    fn update_password(
        &self,
        _user: &User,
        _password: &PasswordHash,
    ) -> impl Future<Output = laravel::Result<()>> {
        std::future::ready(Ok(()))
    }

    fn update_remember_token(
        &self,
        _user: &User,
        _token: &str,
    ) -> impl Future<Output = laravel::Result<()>> {
        std::future::ready(Ok(()))
    }
}

/// `Authorization: Bearer user-<id>` is user `<id>`, for the `api` mount.
struct Tokens;

impl RequestGuard for Tokens {
    type User = User;

    fn user(&self, request: &Request) -> impl Future<Output = laravel::Result<Option<User>>> {
        std::future::ready(Ok(request
            .bearer_token()
            .and_then(|token| token.strip_prefix("user-"))
            .and_then(|id| id.parse().ok())
            .map(|id| User { id })))
    }
}

/// How the fake agent produces events.
enum Script {
    /// A fixed list.
    Events(Vec<RunEvent>),
    /// A fixed list after a delay.
    Delayed(Duration, Vec<RunEvent>),
    /// Whatever the test sends on the channel.
    Channel(Mutex<Option<mpsc::UnboundedReceiver<RunEvent>>>),
}

struct FakeAgent {
    id: AgentId,
    script: Script,
}

impl FakeAgent {
    fn with(script: Script) -> Arc<dyn AgentRunner> {
        Arc::new(Self {
            id: AgentId::try_from("echo").unwrap(),
            script,
        })
    }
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
        match &self.script {
            Script::Events(events) => Ok(futures_util::stream::iter(events.clone()).boxed()),
            Script::Delayed(delay, events) => {
                let (delay, events) = (*delay, events.clone());
                Ok(futures_util::stream::once(async move {
                    tokio::time::sleep(delay).await;
                    futures_util::stream::iter(events)
                })
                .flatten()
                .boxed())
            }
            Script::Channel(rx) => {
                let rx = rx.lock().unwrap().take().expect("channel agent runs once");
                Ok(futures_util::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|event| (event, rx))
                })
                .boxed())
            }
        }
    }
}

fn finished() -> RunEvent {
    RunEvent::RunFinished {
        status: RunStatus::Completed,
        usage: Usage {
            input_tokens: 1,
            output_tokens: 1,
        },
        error: None,
    }
}

fn hello() -> Vec<RunEvent> {
    vec![
        RunEvent::RunStarted,
        RunEvent::Message {
            message: Message::assistant("Olá"),
        },
        finished(),
    ]
}

fn krusta(agent: Arc<dyn AgentRunner>) -> Krusta {
    krusta_in(agent, TenancyMode::Single)
}

fn krusta_in(agent: Arc<dyn AgentRunner>, mode: TenancyMode) -> Krusta {
    let builder = Server::builder()
        .agent(agent)
        .store(Arc::new(MemoryStore::default()))
        .tenancy(mode);
    Krusta::new(builder).unwrap()
}

/// A test app with Krusta mounted seven times:
///
/// - `/krusta`: `web` group behind `Authenticate`, for `User`;
/// - `/open`: `web` group without `Authenticate` (an app mistake), for `User`;
/// - `/api/krusta`: `api` group behind `Authenticate::via::<Tokens>()`, for `User`;
/// - `/admin`: no group, for `Admin` (logged in with `acting_as`);
/// - `/misnamed` and `/robots`: no group, for `Misnamed` and `Robot` (with `acting_as`);
/// - `/teams`: no group, for `Member` (logged in with `acting_as`).
fn app(krusta: &Krusta) -> Application {
    app_with_envs(krusta, [])
}

/// [`app`] with environment variables on top of the testing ones.
fn app_with_envs<const N: usize>(krusta: &Krusta, envs: [(&str, &str); N]) -> Application {
    let krusta = krusta.clone();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs(envs)
        .with_services(move |app| {
            app.instance(Users);
            app.instance(Tokens);
            app.instance(krusta);
        })
        .with_auth(|auth, _| {
            auth.session::<Users>();
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route
                    .prefix("/krusta")
                    .middleware(Authenticate)
                    .group(routes::<User>);
                route.prefix("/open").group(routes::<User>);
            });
            routing.api(|route| {
                route
                    .prefix("/krusta")
                    .middleware(Authenticate::via::<Tokens>())
                    .group(routes::<User>);
            });
            routing.routes(|route| {
                route.prefix("/admin").group(routes::<Admin>);
                route.prefix("/misnamed").group(routes::<Misnamed>);
                route.prefix("/robots").group(routes::<Robot>);
                route.prefix("/teams").group(routes::<Member>);
            });
        })
        .create()
}

fn run_body(text: &str) -> Value {
    json!({
        "messages": [{"role": "user", "content": [{"type": "text", "text": text}]}],
        "thread_id": "thread-1",
        "resource_id": "resource-1",
    })
}

const ANA: User = User { id: 1 };
const BIA: User = User { id: 2 };

/// Starts a run in the `web` mount as `user` and returns its id.
async fn start_run(app: &Application, user: &User) -> String {
    let response = app
        .post("/krusta/v1/agents/echo/runs")
        .header("sec-fetch-site", "same-origin")
        .json(run_body("oi"))
        .acting_as(user)
        .await;
    response.assert_status(200);
    let body = response.json();
    assert_eq!(body["run"]["status"], "completed", "{body}");
    body["run"]["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn a_logged_in_user_runs_an_agent_through_the_web_mount() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));
    let run_id = start_run(&app, &ANA).await;

    let response = app
        .get(format!("/krusta/v1/runs/{run_id}"))
        .acting_as(&ANA)
        .await;
    response.assert_status(200);
    assert_eq!(response.json()["owner"]["user_id"], "user:1");
}

#[tokio::test]
async fn the_api_root_and_queries_are_forwarded() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));
    start_run(&app, &ANA).await;

    app.get("/krusta/v1")
        .acting_as(&ANA)
        .await
        .assert_status(404);
    let response = app.get("/krusta/v1/runs?limit=1").acting_as(&ANA).await;
    response.assert_status(200);
    assert_eq!(response.json()["items"].as_array().map(Vec::len), Some(1));
}

#[tokio::test]
async fn an_encoded_slash_reaches_krusta_encoded() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    // Decoded, the path would be `/v1/threads/a/b/messages`, which Krusta does not route
    // (`route_not_found`). Encoded, `a/b` is one segment, rejected as a thread id.
    let response = app
        .get("/krusta/v1/threads/a%2Fb/messages")
        .acting_as(&ANA)
        .await;
    response.assert_status(400);
    let body = response.json();
    assert_eq!(body["error"]["code"], "invalid_input", "{body}");
    assert!(
        body["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("'/'")),
        "{body}"
    );
}

#[tokio::test]
async fn guests_are_redirected_or_rejected_by_authenticate() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    app.get("/krusta/v1/runs")
        .header("accept", "application/json")
        .await
        .assert_status(401);
}

#[tokio::test]
async fn a_mount_without_authenticate_answers_401() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    let response = app.get("/open/v1/runs").await;
    response.assert_status(401);
    assert_eq!(response.json()["error"]["code"], "unauthorized");
}

#[tokio::test]
async fn a_client_sent_header_cannot_set_the_caller() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    let response = app
        .get("/open/v1/runs")
        .header("authorization", "Bearer user-1")
        .header("x-krusta-user", "user:1")
        .await;
    response.assert_status(401);
}

#[tokio::test]
async fn writes_in_the_web_group_need_the_csrf_token() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    app.post("/krusta/v1/agents/echo/runs")
        .header("sec-fetch-site", "cross-site")
        .json(run_body("oi"))
        .acting_as(&ANA)
        .await
        .assert_status(419);
}

#[tokio::test]
async fn other_methods_on_the_run_routes_get_laravels_405() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    app.get("/krusta/v1/agents/echo/runs")
        .acting_as(&ANA)
        .await
        .assert_status(405);
}

#[tokio::test]
async fn users_see_only_their_own_runs_and_threads() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));
    let run_id = start_run(&app, &ANA).await;

    for path in [
        format!("/krusta/v1/runs/{run_id}"),
        format!("/krusta/v1/runs/{run_id}/events"),
        "/krusta/v1/threads/thread-1".to_owned(),
        "/krusta/v1/threads/thread-1/messages".to_owned(),
    ] {
        app.get(&path).acting_as(&ANA).await.assert_successful();
        app.get(&path).acting_as(&BIA).await.assert_status(404);
    }
    let listed = |user: User| {
        let app = app.clone();
        async move {
            let runs = app.get("/krusta/v1/runs").acting_as(&user).await.json();
            let threads = app
                .get("/krusta/v1/threads?resource_id=resource-1")
                .acting_as(&user)
                .await
                .json();
            (
                runs["items"].as_array().map(Vec::len),
                threads["items"].as_array().map(Vec::len),
            )
        }
    };
    assert_eq!(listed(ANA).await, (Some(1), Some(1)));
    assert_eq!(listed(BIA).await, (Some(0), Some(0)));

    let cancel = app
        .post(format!("/krusta/v1/runs/{run_id}/cancel"))
        .header("sec-fetch-site", "same-origin")
        .acting_as(&BIA)
        .await;
    cancel.assert_status(404);
    let resume = app
        .post(format!("/krusta/v1/runs/{run_id}/resume"))
        .header("sec-fetch-site", "same-origin")
        .json(json!({"payload": {"approved": true}}))
        .acting_as(&BIA)
        .await;
    resume.assert_status(404);
    // The owner reaches the run, which is not waiting: BIA's 404 is the ownership check.
    app.post(format!("/krusta/v1/runs/{run_id}/resume"))
        .header("sec-fetch-site", "same-origin")
        .json(json!({"payload": {"approved": true}}))
        .acting_as(&ANA)
        .await
        .assert_status(409);
}

#[tokio::test]
async fn users_see_only_traces_of_their_own_runs() {
    use krusta_core::connector::TraceExporter;
    use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};

    let traces = Arc::new(krusta_core::memory::MemoryTraceStore::new(10).unwrap());
    let builder = Server::builder()
        .agent(FakeAgent::with(Script::Events(hello())))
        .store(Arc::new(MemoryStore::default()))
        .trace_store(traces.clone());
    let app = app(&Krusta::new(builder).unwrap());
    let run_id = start_run(&app, &ANA).await;

    let trace_id = "a".repeat(32);
    let mut attributes = serde_json::Map::new();
    attributes.insert(attr::KRUSTA_RUN_ID.into(), run_id.clone().into());
    krusta_core::connector::StoreExporter::new(traces.clone())
        .export(&[SpanRecord {
            trace_id: TraceId::try_from(trace_id.as_str()).unwrap(),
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

    let listed = |user: User| {
        let app = app.clone();
        async move {
            let traces = app.get("/krusta/v1/traces").acting_as(&user).await.json();
            traces["items"].as_array().map(Vec::len)
        }
    };
    assert_eq!(listed(ANA).await, Some(1));
    assert_eq!(listed(BIA).await, Some(0));
    let path = format!("/krusta/v1/traces/{trace_id}");
    app.get(&path).acting_as(&ANA).await.assert_status(200);
    app.get(&path).acting_as(&BIA).await.assert_status(404);
}

#[tokio::test]
async fn a_body_read_by_the_csrf_check_still_reaches_krusta() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    // With a token (and no `Sec-Fetch-Site`), the CSRF middleware reads the JSON body to look
    // for `_token`, so `forward` must replay it.
    let response = app
        .post("/krusta/v1/agents/echo/runs")
        .with_session(json!({"_token": "csrf-token"}))
        .header("x-csrf-token", "csrf-token")
        .json(run_body("oi"))
        .acting_as(&ANA)
        .await;
    response.assert_status(200);
    assert_eq!(response.json()["run"]["status"], "completed");
}

#[tokio::test]
async fn user_types_with_the_same_id_are_different_callers() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));
    let run_id = start_run(&app, &ANA).await;

    let admin = Admin { id: ANA.id };
    app.get(format!("/admin/v1/runs/{run_id}"))
        .acting_as(&admin)
        .await
        .assert_status(404);
    app.get("/admin/v1/threads/thread-1")
        .acting_as(&admin)
        .await
        .assert_status(404);
}

#[tokio::test]
async fn a_user_type_with_an_invalid_kind_answers_500() {
    // Outside debug mode Laravel hides the message of a `500`.
    let app = app_with_envs(
        &krusta(FakeAgent::with(Script::Events(hello()))),
        [("APP_DEBUG", "false")],
    );

    let response = app
        .get("/misnamed/v1/runs")
        .header("accept", "application/json")
        .acting_as(&Misnamed { id: 1 })
        .await;
    response.assert_status(500);
    let body = response.text();
    assert!(!body.contains("KrustaUser::KIND"), "{body}");
}

#[tokio::test]
async fn a_user_id_that_is_not_a_valid_user_id_answers_500() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    app.get("/robots/v1/runs")
        .header("accept", "application/json")
        .acting_as(&Robot {
            id: "r".repeat(1000),
        })
        .await
        .assert_status(500);
    app.get("/robots/v1/runs")
        .acting_as(&Robot { id: "r2".into() })
        .await
        .assert_status(200);
}

#[tokio::test]
async fn krusta_run_is_visible_to_the_same_user_through_the_api() {
    let krusta = krusta(FakeAgent::with(Script::Events(hello())));
    let app = app(&krusta);
    let request: CreateRunRequest = serde_json::from_value(run_body("oi")).unwrap();

    let agent = AgentId::try_from("echo").unwrap();
    let result = krusta
        .run(
            &agent,
            request,
            RequestContext::for_user(krusta_core::id::UserId::from_static("user:1")),
        )
        .await
        .unwrap();
    assert_eq!(result.run.status(), RunStatus::Completed);

    let path = format!("/krusta/v1/runs/{}", result.run.id);
    app.get(&path).acting_as(&ANA).await.assert_status(200);
    app.get(&path).acting_as(&BIA).await.assert_status(404);
}

#[tokio::test]
async fn krusta_run_without_a_user_is_invalid_input() {
    let krusta = krusta(FakeAgent::with(Script::Events(hello())));
    let request: CreateRunRequest = serde_json::from_value(run_body("oi")).unwrap();

    let agent = AgentId::try_from("echo").unwrap();
    let error = krusta
        .run(&agent, request, RequestContext::default())
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::InvalidInput);
}

#[tokio::test]
async fn krusta_run_with_an_unknown_agent_is_not_found() {
    let krusta = krusta(FakeAgent::with(Script::Events(hello())));
    let request: CreateRunRequest = serde_json::from_value(run_body("oi")).unwrap();

    let agent = AgentId::try_from("missing").unwrap();
    let error = krusta
        .run(
            &agent,
            request,
            RequestContext::for_user(krusta_core::id::UserId::from_static("user:1")),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::NotFound);
}

#[tokio::test(start_paused = true)]
async fn a_run_longer_than_laravels_default_timeout_completes() {
    let script = Script::Delayed(Duration::from_secs(45), hello());
    let app = app(&krusta(FakeAgent::with(script)));

    start_run(&app, &ANA).await;
}

/// Through the `api` mount: a raw request needs a guard that reads headers, and the
/// streaming path (`forward` and Krusta's SSE body) is the same in every group.
#[tokio::test]
async fn an_sse_run_streams_event_by_event() {
    let (tx, rx) = mpsc::unbounded_channel();
    let app = app(&krusta(FakeAgent::with(Script::Channel(Mutex::new(Some(
        rx,
    ))))));
    app.boot().await.unwrap();

    let request = axum::http::Request::post("/api/krusta/v1/agents/echo/runs")
        .header("authorization", "Bearer user-1")
        .header("accept", "text/event-stream")
        .header("content-type", "application/json")
        .body(Body::from(run_body("oi").to_string()))
        .unwrap();
    let response = app.into_router().oneshot(request).await.unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.into_body().into_data_stream();

    tx.send(RunEvent::RunStarted).unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), body.next())
        .await
        .expect("the first event arrives before the run ends")
        .unwrap()
        .unwrap();
    let first = String::from_utf8_lossy(&first).into_owned();
    assert!(first.contains("run_started"), "{first}");

    for event in hello().into_iter().skip(1) {
        tx.send(event).unwrap();
    }
    let mut rest = String::new();
    while let Some(chunk) = body.next().await {
        rest.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
    }
    assert!(rest.contains("run_finished"), "{rest}");
}

#[tokio::test]
async fn the_api_mount_rejects_unknown_tokens() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));

    app.get("/api/krusta/v1/runs")
        .header("authorization", "Bearer nobody")
        .header("accept", "application/json")
        .await
        .assert_status(401);
    app.get("/api/krusta/v1/runs")
        .header("authorization", "Bearer user-1")
        .await
        .assert_status(200);
}

/// Starts a run in the `/teams` mount as `member` and returns its id.
async fn start_team_run(app: &Application, member: &Member) -> String {
    let response = app
        .post("/teams/v1/agents/echo/runs")
        .json(run_body("oi"))
        .acting_as(member)
        .await;
    response.assert_status(200);
    let body = response.json();
    body["run"]["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn teams_keep_their_runs_and_threads_apart() {
    let app = app(&krusta_in(
        FakeAgent::with(Script::Events(hello())),
        TenancyMode::Multi,
    ));
    let in_a = Member {
        id: 1,
        team: Some("a"),
    };
    let run_id = start_team_run(&app, &in_a).await;
    // The same user after switching to team b.
    let in_b = Member {
        id: 1,
        team: Some("b"),
    };
    for path in [
        format!("/teams/v1/runs/{run_id}"),
        "/teams/v1/threads/thread-1".to_owned(),
    ] {
        app.get(&path).acting_as(&in_a).await.assert_successful();
        app.get(&path).acting_as(&in_b).await.assert_status(404);
    }
    for (member, count) in [(&in_a, 1), (&in_b, 0)] {
        let runs = app.get("/teams/v1/runs").acting_as(member).await.json();
        assert_eq!(
            runs["items"].as_array().map(Vec::len),
            Some(count),
            "{runs}"
        );
    }
    // Team b gets a thread of the same id; deleting it leaves team a's.
    start_team_run(&app, &in_b).await;
    app.delete("/teams/v1/threads/thread-1")
        .acting_as(&in_b)
        .await
        .assert_successful();
    app.get("/teams/v1/threads/thread-1")
        .acting_as(&in_b)
        .await
        .assert_status(404);
    app.get("/teams/v1/threads/thread-1")
        .acting_as(&in_a)
        .await
        .assert_successful();
}

#[tokio::test]
async fn a_member_without_a_team_is_401_in_multi_tenant_mode() {
    let app = app(&krusta_in(
        FakeAgent::with(Script::Events(hello())),
        TenancyMode::Multi,
    ));
    app.get("/teams/v1/runs")
        .acting_as(&Member { id: 1, team: None })
        .await
        .assert_status(401);
}

#[tokio::test]
async fn a_member_of_a_team_is_401_in_single_tenant_mode() {
    let app = app(&krusta(FakeAgent::with(Script::Events(hello()))));
    app.get("/teams/v1/runs")
        .acting_as(&Member {
            id: 1,
            team: Some("a"),
        })
        .await
        .assert_status(401);
}

/// The tenant is the app's side, like `KIND`: a bad one is the server's `500`.
#[tokio::test]
async fn a_tenant_that_is_not_valid_is_500() {
    let app = app(&krusta_in(
        FakeAgent::with(Script::Events(hello())),
        TenancyMode::Multi,
    ));
    app.get("/teams/v1/runs")
        .acting_as(&Member {
            id: 1,
            team: Some("a b"),
        })
        .await
        .assert_status(500);
}

#[tokio::test]
async fn krusta_run_in_a_team_is_visible_to_that_team_through_the_api() {
    let krusta = krusta_in(FakeAgent::with(Script::Events(hello())), TenancyMode::Multi);
    let app = app(&krusta);
    let request: CreateRunRequest = serde_json::from_value(run_body("oi")).unwrap();
    let caller = RequestContext::new(krusta_core::principal::Caller::new(
        Some(krusta_core::principal::Principal::User {
            user_id: krusta_core::id::UserId::from_static("member:1"),
        }),
        krusta_core::scope::Scope::tenant(krusta_core::id::TenantId::try_from("team:a").unwrap()),
    ));
    let agent = AgentId::try_from("echo").unwrap();
    let result = krusta.run(&agent, request, caller).await.unwrap();

    let path = format!("/teams/v1/runs/{}", result.run.id);
    let member = |team| Member {
        id: 1,
        team: Some(team),
    };
    app.get(&path)
        .acting_as(&member("a"))
        .await
        .assert_status(200);
    app.get(&path)
        .acting_as(&member("b"))
        .await
        .assert_status(404);
}
