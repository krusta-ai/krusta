//! Streamable HTTP transport against an in-process rmcp server on 127.0.0.1.

#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use common::{TestServer, ctx, eventually};
use krusta_core::ErrorCode;
use krusta_mcp::McpClient;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::json;

/// How the gate turns away a request without the required `Authorization` header.
#[derive(Clone, Copy, Default)]
enum Rejection {
    /// 401 with `WWW-Authenticate: Bearer`.
    #[default]
    Challenge,
    /// This status, without `WWW-Authenticate`.
    Bare(StatusCode),
}

/// Path and `Authorization` header of one request.
type Seen = (String, Option<String>);

/// What the server saw and what it requires.
#[derive(Clone, Default)]
struct Gate {
    /// Path and `Authorization` header of every request.
    seen: Arc<Mutex<Vec<Seen>>>,
    /// When set, requests without exactly this header are rejected.
    required: Option<&'static str>,
    rejection: Rejection,
}

impl Gate {
    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

async fn gate(State(gate): State<Gate>, request: Request, next: Next) -> Response {
    let auth = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    gate.seen
        .lock()
        .unwrap()
        .push((request.uri().path().to_owned(), auth.clone()));
    if let Some(required) = gate.required
        && auth.as_deref() != Some(required)
    {
        return match gate.rejection {
            Rejection::Challenge => {
                let mut response = StatusCode::UNAUTHORIZED.into_response();
                response
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
                response
            }
            Rejection::Bare(status) => (status, "go away").into_response(),
        };
    }
    next.run(request).await
}

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}")
}

/// The test MCP server as an axum service.
fn mcp_service(server: TestServer) -> StreamableHttpService<TestServer, LocalSessionManager> {
    StreamableHttpService::new(
        move || Ok(server.clone()),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    )
}

/// Starts `server` at `/mcp` behind `gate`; returns its URL.
async fn start_server(gate_state: Gate, server: TestServer) -> String {
    let router = Router::new()
        .nest_service("/mcp", mcp_service(server))
        .layer(from_fn_with_state(gate_state, gate));
    format!("{}/mcp", serve(router).await)
}

/// Starts the test MCP server behind `gate`; returns its URL.
async fn start(gate_state: Gate) -> String {
    start_server(gate_state, TestServer::default()).await
}

fn tool(client: &McpClient, name: &str) -> Arc<dyn krusta_core::tool::Tool> {
    client
        .tools()
        .into_iter()
        .find(|tool| tool.spec().name.as_str() == name)
        .unwrap()
}

fn auths(seen: &[Seen]) -> Vec<Option<&str>> {
    seen.iter().map(|(_, auth)| auth.as_deref()).collect()
}

#[tokio::test]
async fn lists_and_calls_over_http_with_bearer() {
    let gate_state = Gate {
        required: Some("Bearer t0ken"),
        ..Gate::default()
    };
    let url = start(gate_state.clone()).await;
    let client = McpClient::builder("remote")
        .http(&url)
        .bearer("t0ken")
        .connect()
        .await
        .unwrap();

    let add = tool(&client, "remote_add");
    assert_eq!(add.spec().input_schema, common::add_input_schema());
    assert_eq!(
        add.call(&ctx(), json!({"a": 20, "b": 22})).await.unwrap(),
        json!({"sum": 42})
    );
    // Before approval: an object or `null` passes, like `call`; anything else is refused.
    assert!(add.check_input(&json!({"a": 1})).is_ok());
    assert!(add.check_input(&json!(null)).is_ok());
    assert_eq!(
        add.check_input(&json!("x")).unwrap_err().code(),
        ErrorCode::InvalidInput
    );
    let err = tool(&client, "remote_fail")
        .call(&ctx(), json!({}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.message().contains("boom"), "{err}");
    assert_eq!(client.skipped_tools()[0].name, "bad.name");

    let seen = gate_state.seen();
    assert_ne!(seen.len(), 0);
    assert!(
        auths(&seen)
            .iter()
            .all(|auth| *auth == Some("Bearer t0ken")),
        "{seen:?}"
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn timeout_over_http_cancels_on_the_server() {
    let server = TestServer::default();
    let url = start_server(Gate::default(), server.clone()).await;
    let client = McpClient::builder("remote")
        .http(&url)
        .call_timeout(Duration::from_millis(300))
        .connect()
        .await
        .unwrap();
    let err = tool(&client, "remote_slow")
        .call(&ctx(), json!({}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Timeout, "{err}");
    assert!(
        eventually(|| server.cancellations() == 1).await,
        "the server never saw the cancellation"
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn wrong_token_is_unauthorized() {
    let url = start(Gate {
        required: Some("Bearer right"),
        ..Gate::default()
    })
    .await;
    let err = McpClient::builder("remote")
        .http(&url)
        .bearer("wrong")
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Unauthorized, "{err}");
    assert!(!err.to_string().contains("wrong"), "{err}");
}

#[tokio::test]
async fn bare_401_and_403_are_unauthorized() {
    for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
        let url = start(Gate {
            required: Some("Bearer right"),
            rejection: Rejection::Bare(status),
            ..Gate::default()
        })
        .await;
        let err = McpClient::builder("remote")
            .http(&url)
            .bearer("wrong")
            .connect()
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Unauthorized, "{status}: {err}");
    }
}

#[tokio::test]
async fn token_is_not_sent_across_origins_on_redirect() {
    // The target is a real MCP server on another port (another origin).
    let target_gate = Gate::default();
    let target = start(target_gate.clone()).await;
    let redirect_gate = Gate::default();
    let redirect = Router::new()
        .fallback(move || {
            let target = target.clone();
            async move { (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, target)]) }
        })
        .layer(from_fn_with_state(redirect_gate.clone(), gate));
    let url = format!("{}/mcp", serve(redirect).await);

    let err = McpClient::builder("remote")
        .http(&url)
        .bearer("t0ken")
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    // The token was in play: the first server got it...
    let redirected = redirect_gate.seen();
    assert!(
        auths(&redirected).contains(&Some("Bearer t0ken")),
        "{redirected:?}"
    );
    // ...and the cross-origin redirect was refused before any request reached the
    // other origin, so the token could not leak there.
    let seen = target_gate.seen();
    assert!(seen.is_empty(), "request sent to another origin: {seen:?}");
}

#[tokio::test]
async fn same_origin_redirect_is_followed_with_the_token() {
    let gate_state = Gate {
        required: Some("Bearer t0ken"),
        ..Gate::default()
    };
    let router = Router::new()
        .route(
            "/old",
            axum::routing::any(|| async {
                (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, "/mcp")])
            }),
        )
        .nest_service("/mcp", mcp_service(TestServer::default()))
        .layer(from_fn_with_state(gate_state.clone(), gate));
    let url = format!("{}/old", serve(router).await);

    let client = McpClient::builder("remote")
        .http(&url)
        .bearer("t0ken")
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap();
    assert_eq!(
        tool(&client, "remote_add")
            .call(&ctx(), json!({"a": 1, "b": 2}))
            .await
            .unwrap(),
        json!({"sum": 3})
    );
    let seen = gate_state.seen();
    assert!(seen.iter().any(|(path, _)| path == "/old"), "{seen:?}");
    assert!(seen.iter().any(|(path, _)| path == "/mcp"), "{seen:?}");
    assert!(
        auths(&seen)
            .iter()
            .all(|auth| *auth == Some("Bearer t0ken")),
        "{seen:?}"
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn unreachable_server_is_backend() {
    // Bind then drop to get a port nobody listens on.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let err = McpClient::builder("remote")
        .http(format!("http://{addr}/mcp?api_key=s3cret"))
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Backend, "{err}");
    // Transport errors quote the URL: its query is redacted.
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains("s3cret"), "{text}");
    }
}
