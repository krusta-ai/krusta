//! Streamable HTTP transport against an in-process rmcp server on 127.0.0.1.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use common::{TestServer, ctx};
use krusta_core::ErrorCode;
use krusta_mcp::McpClient;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use serde_json::json;

/// What the server saw and what it requires.
#[derive(Clone, Default)]
struct Gate {
    /// `Authorization` header of every request.
    seen: Arc<Mutex<Vec<Option<String>>>>,
    /// When set, requests without exactly this header get a 401.
    required: Option<&'static str>,
}

async fn gate(State(gate): State<Gate>, request: Request, next: Next) -> Response {
    let auth = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    gate.seen.lock().unwrap().push(auth.clone());
    if let Some(required) = gate.required
        && auth.as_deref() != Some(required)
    {
        let mut response = StatusCode::UNAUTHORIZED.into_response();
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        return response;
    }
    next.run(request).await
}

async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    format!("http://{addr}/mcp")
}

/// Starts the test MCP server behind `gate`; returns its URL.
async fn start(gate_state: Gate) -> String {
    let mcp = StreamableHttpService::new(
        || Ok(TestServer),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default(),
    );
    let router = Router::new()
        .nest_service("/mcp", mcp)
        .layer(from_fn_with_state(gate_state, gate));
    serve(router).await
}

fn tool(client: &McpClient, name: &str) -> Arc<dyn krusta_core::tool::Tool> {
    client
        .tools()
        .into_iter()
        .find(|tool| tool.spec().name.as_str() == name)
        .unwrap()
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
    let err = tool(&client, "remote_fail")
        .call(&ctx(), json!({}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.message().contains("boom"), "{err}");
    assert_eq!(client.skipped_tools()[0].name, "bad.name");

    let seen = gate_state.seen.lock().unwrap().clone();
    assert_ne!(seen.len(), 0);
    assert!(
        seen.iter()
            .all(|auth| auth.as_deref() == Some("Bearer t0ken")),
        "{seen:?}"
    );
    client.close().await.unwrap();
}

#[tokio::test]
async fn timeout_over_http() {
    let url = start(Gate::default()).await;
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
async fn token_is_not_sent_across_origins_on_redirect() {
    // The target is a real MCP server on another port (another origin).
    let target_gate = Gate::default();
    let target = start(target_gate.clone()).await;
    let redirect = Router::new().fallback(move || {
        let target = target.clone();
        async move { (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, target)]) }
    });
    let url = serve(redirect).await;

    let err = McpClient::builder("remote")
        .http(&url)
        .bearer("t0ken")
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap_err();
    assert_ne!(err.code(), ErrorCode::InvalidInput, "{err}");
    let seen = target_gate.seen.lock().unwrap().clone();
    assert!(
        seen.iter()
            .all(|auth| auth.as_deref() != Some("Bearer t0ken")),
        "token leaked to another origin: {seen:?}"
    );
}

#[tokio::test]
async fn unreachable_server_is_backend() {
    // Bind then drop to get a port nobody listens on.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let err = McpClient::builder("remote")
        .http(format!("http://{addr}/mcp"))
        .connect_timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap_err();
    assert!(
        matches!(err.code(), ErrorCode::Backend | ErrorCode::Timeout),
        "{err}"
    );
}
