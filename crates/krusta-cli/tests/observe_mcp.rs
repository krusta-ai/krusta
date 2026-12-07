//! `krusta observe mcp` end to end: an MCP client (`krusta-mcp`) starts the real binary
//! over stdio and calls its tools, which read a real `krusta_server::Server` keeping
//! traces in memory (RFC 0013, "MCP").
#![expect(clippy::unwrap_used, reason = "tests fail loudly on errors")]

use std::collections::HashMap;
use std::sync::Arc;

use krusta_core::ErrorCode;
use krusta_core::connector::{StoreExporter, TraceExporter};
use krusta_core::id::{RunId, ToolCallId};
use krusta_core::memory::MemoryTraceStore;
use krusta_core::tool::{Tool, ToolContext};
use krusta_core::trace::{SpanId, SpanKind, SpanRecord, SpanStatus, TraceId, UnixNanos, attr};
use krusta_mcp::McpClient;
use krusta_server::{Server, SimpleAuth, axum};
use serde_json::{Value, json};

const KRUSTA: &str = env!("CARGO_BIN_EXE_krusta");

/// A span of trace `trace` by agent `agent`; span 1 is the root. No `krusta.run.id`, so
/// every caller owns these traces (RFC 0006, "Traces").
fn span(trace: u128, id: u64, kind: SpanKind, start: u64, agent: &str) -> SpanRecord {
    let mut attributes = serde_json::Map::new();
    attributes.insert(attr::GEN_AI_AGENT_NAME.into(), agent.into());
    SpanRecord {
        trace_id: TraceId::from_u128(trace),
        span_id: SpanId::from_u64(id),
        parent_span_id: (id > 1).then(|| SpanId::from_u64(1)),
        name: format!("{}-{id}", kind.as_str()),
        kind,
        start_time_unix_nano: UnixNanos(start),
        end_time_unix_nano: UnixNanos(start + 1_000),
        status: SpanStatus::Ok,
        attributes,
    }
}

/// Serves two traces, with `token` required when set and its caller a member of the
/// tenant (no role, so the owner-only routes refuse it): agent `greeter` succeeded; for agent
/// `refunder` the tool span and the root failed. Returns the base URL.
async fn serve(token: Option<&str>) -> String {
    let store = Arc::new(MemoryTraceStore::default());
    let mut root = span(2, 1, SpanKind::Agent, 20, "refunder");
    root.status = SpanStatus::Error {
        message: "tool failed".into(),
    };
    let mut tool = span(2, 2, SpanKind::Tool, 22, "refunder");
    tool.status = SpanStatus::Error {
        message: "refund service answered 500".into(),
    };
    StoreExporter::new(Arc::clone(&store))
        .export(&[
            span(1, 1, SpanKind::Agent, 10, "greeter"),
            span(1, 2, SpanKind::Model, 12, "greeter"),
            root,
            tool,
        ])
        .await
        .unwrap();
    let mut builder = Server::builder().trace_store(store);
    if let Some(token) = token {
        builder = builder.auth(Arc::new(SimpleAuth::new().token(token, "ana").unwrap()));
    }
    let server = builder.build().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, server.router()).await.unwrap() });
    format!("http://{addr}")
}

/// The tools of `krusta observe mcp` reading `server`, by name, with `token` in
/// `KRUSTA_API_KEY` when set.
async fn tools(server: &str, token: Option<&str>) -> (McpClient, HashMap<String, Arc<dyn Tool>>) {
    let mut builder = McpClient::builder("observe")
        .stdio(KRUSTA, ["observe", "mcp", "--server", server])
        .no_prefix();
    if let Some(token) = token {
        builder = builder.env("KRUSTA_API_KEY", token);
    }
    let client = builder.connect().await.unwrap();
    let tools = client
        .tools()
        .into_iter()
        .map(|tool| (tool.spec().name.to_string(), tool))
        .collect();
    (client, tools)
}

fn ctx() -> ToolContext {
    ToolContext::new(RunId::generate(), ToolCallId::generate())
}

fn trace_ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["trace_id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_coding_agent_finds_the_failing_trace_of_a_run() {
    let server = serve(None).await;
    let (client, tools) = tools(&server, None).await;
    let mut names: Vec<&str> = tools.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        ["aggregate", "get_trace", "list_errors", "search_traces"]
    );
    let failed = TraceId::from_u128(2).to_string();

    // The failed trace of agent `refunder`, through the listing route.
    let page = tools["search_traces"]
        .call(
            &ctx(),
            json!({"filter": {"root": {"agent_id": "refunder", "status": "error"}}}),
        )
        .await
        .unwrap();
    assert_eq!(trace_ids(&page), std::slice::from_ref(&failed));
    // A condition on another span goes through the query route.
    let page = tools["search_traces"]
        .call(&ctx(), json!({"filter": {"has_span": {"kinds": ["tool"]}}}))
        .await
        .unwrap();
    assert_eq!(trace_ids(&page), std::slice::from_ref(&failed));

    // Its spans say what went wrong.
    let trace = tools["get_trace"]
        .call(&ctx(), json!({"trace_id": failed}))
        .await
        .unwrap();
    let messages: Vec<&str> = trace["spans"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["status"]["message"].as_str())
        .collect();
    assert!(messages.contains(&"refund service answered 500"), "{trace}");

    // `limit` and `cursor` page the listing: one trace, then the other.
    let first = tools["search_traces"]
        .call(&ctx(), json!({"limit": 1}))
        .await
        .unwrap();
    // Newest first, as the tool's description promises.
    assert_eq!(trace_ids(&first), std::slice::from_ref(&failed), "{first}");
    let cursor = first["next_cursor"].as_str().unwrap();
    let second = tools["search_traces"]
        .call(&ctx(), json!({"limit": 1, "cursor": cursor}))
        .await
        .unwrap();
    let mut paged = trace_ids(&first);
    paged.extend(trace_ids(&second));
    paged.sort_unstable();
    assert_eq!(
        paged,
        [TraceId::from_u128(1).to_string(), failed.clone()],
        "{second}"
    );

    let errors = tools["list_errors"].call(&ctx(), json!({})).await.unwrap();
    assert_eq!(errors["items"].as_array().unwrap().len(), 2, "{errors}");

    let counts = tools["aggregate"]
        .call(
            &ctx(),
            json!({
                "time": {"start_unix_nano": "0", "end_unix_nano": "100"},
                "measures": [{"type": "count"}, {"type": "error_count"}],
            }),
        )
        .await
        .unwrap();
    assert_eq!(counts["rows"][0]["values"], json!([4.0, 2.0]), "{counts}");

    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn mistakes_and_server_errors_reach_the_agent() {
    let server = serve(None).await;
    let (client, tools) = tools(&server, None).await;
    // Bad arguments are refused before any request.
    let err = tools["get_trace"]
        .call(&ctx(), json!({"trace_id": "nope"}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    let err = tools["search_traces"]
        .call(&ctx(), json!({"filters": {}}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    // What the server answers is a tool error the model can read.
    let missing = TraceId::from_u128(9).to_string();
    let err = tools["get_trace"]
        .call(&ctx(), json!({"trace_id": missing}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.to_string().contains("not_found"), "{err}");
    let err = tools["aggregate"]
        .call(&ctx(), json!({"time": {}, "measures": [{"type": "count"}]}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::InvalidInput);
    client.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_caller_without_the_owner_role_can_still_search_by_root() {
    // `SimpleAuth` callers carry no role (issue #784), so only the routes open to every
    // caller answer. Which route a search took is then visible in its answer.
    let server = serve(Some("secret")).await;
    let (client, member) = tools(&server, Some("secret")).await;

    // Root conditions go to `GET /v1/traces`, which serves any caller: the page comes
    // back, empty because these traces name no run the caller owns (RFC 0006, "Traces").
    let page = member["search_traces"]
        .call(&ctx(), json!({"filter": {"root": {"status": "error"}}}))
        .await
        .unwrap();
    assert_eq!(trace_ids(&page), [] as [String; 0], "{page}");

    // Anything else goes to a route only the tenant's owner may call, and says so.
    for (tool, arguments) in [
        (
            "search_traces",
            json!({"filter": {"has_span": {"kinds": ["tool"]}}}),
        ),
        ("list_errors", json!({})),
        (
            "aggregate",
            json!({
                "time": {"start_unix_nano": "0", "end_unix_nano": "100"},
                "measures": [{"type": "count"}],
            }),
        ),
    ] {
        let err = member[tool].call(&ctx(), arguments).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Tool, "{tool}");
        assert!(err.to_string().contains("policy_denied"), "{tool}: {err}");
    }

    // Without the token nothing answers.
    let (anonymous, anonymous_member) = tools(&server, None).await;
    let err = anonymous_member["search_traces"]
        .call(&ctx(), json!({}))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::Tool);
    assert!(err.to_string().contains("unauthorized"), "{err}");
    // The token never reaches the tool's answer.
    assert!(!err.to_string().contains("secret"), "{err}");

    client.close().await.unwrap();
    anonymous.close().await.unwrap();
}
