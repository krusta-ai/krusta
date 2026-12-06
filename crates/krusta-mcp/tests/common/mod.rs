//! A small MCP server used by the integration tests (stdio and HTTP).

#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "shared helpers; each test uses a subset; tests fail loudly on errors"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use krusta_core::id::{RunId, ToolCallId};
use krusta_core::tool::ToolContext;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, JsonObject,
    ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::{Value, json};

/// Environment variable naming a file the stdio test server appends a line to when a
/// `slow` call is cancelled by the client.
pub const CANCEL_FILE_ENV: &str = "KRUSTA_MCP_TEST_CANCEL_FILE";

/// Exposes `add`, `echo`, `fail`, `slow`, `env` and `bad.name`.
///
/// `slow` waits 10 seconds or until the client cancels the request; a cancellation is
/// counted in [`cancelled`](Self::cancelled) and, when set, appended to `cancel_file`.
#[derive(Debug, Clone, Default)]
pub struct TestServer {
    pub cancelled: Arc<AtomicUsize>,
    pub cancel_file: Option<PathBuf>,
}

impl TestServer {
    /// Number of `slow` calls cancelled by the client so far.
    pub fn cancellations(&self) -> usize {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn record_cancellation(&self) {
        self.cancelled.fetch_add(1, Ordering::SeqCst);
        if let Some(path) = &self.cancel_file {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap();
            writeln!(file, "cancelled").unwrap();
        }
    }
}

/// Waits up to 5 seconds for `check` to hold.
pub async fn eventually(mut check: impl FnMut() -> bool) -> bool {
    for _ in 0..100 {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    check()
}

fn object(value: Value) -> Arc<JsonObject> {
    match value {
        Value::Object(map) => Arc::new(map),
        _ => unreachable!("schemas are objects"),
    }
}

fn number_schema() -> Arc<JsonObject> {
    object(json!({
        "type": "object",
        "properties": {"a": {"type": "integer"}, "b": {"type": "integer"}},
        "required": ["a", "b"]
    }))
}

fn empty_schema() -> Arc<JsonObject> {
    object(json!({"type": "object", "properties": {}}))
}

pub fn add_input_schema() -> Value {
    Value::Object((*number_schema()).clone())
}

fn tools() -> Vec<Tool> {
    vec![
        Tool::new("add", "Adds two integers.", number_schema()).with_raw_output_schema(object(
            json!({"type": "object", "properties": {"sum": {"type": "integer"}}}),
        )),
        Tool::new(
            "echo",
            "Echoes `text`.",
            object(json!({"type": "object", "properties": {"text": {"type": "string"}}})),
        ),
        Tool::new("fail", "Always fails.", empty_schema()),
        Tool::new(
            "slow",
            "Sleeps for 10 seconds unless cancelled.",
            empty_schema(),
        ),
        Tool::new(
            "env",
            "Returns the environment variable `key`.",
            object(json!({"type": "object", "properties": {"key": {"type": "string"}}})),
        ),
        Tool::new("bad.name", "Has a dot in its name.", empty_schema()),
    ]
}

fn arg<'a>(request: &'a CallToolRequestParams, key: &str) -> Option<&'a Value> {
    request.arguments.as_ref().and_then(|args| args.get(key))
}

impl ServerHandler for TestServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, ErrorData>> + Send + '_ {
        std::future::ready(Ok(ListToolsResult::with_all_items(tools())))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let result = match request.name.as_ref() {
            "add" => {
                let (Some(a), Some(b)) = (
                    arg(&request, "a").and_then(Value::as_i64),
                    arg(&request, "b").and_then(Value::as_i64),
                ) else {
                    return Err(ErrorData::invalid_params(
                        "`a` and `b` must be integers",
                        None,
                    ));
                };
                let mut result =
                    CallToolResult::success(vec![ContentBlock::text((a + b).to_string())]);
                result.structured_content = Some(json!({"sum": a + b}));
                result
            }
            "echo" => {
                let text = arg(&request, "text").and_then(Value::as_str).unwrap_or("");
                CallToolResult::success(vec![ContentBlock::text(text)])
            }
            "fail" => CallToolResult::error(vec![ContentBlock::text("boom: disk is full")]),
            "slow" => {
                tokio::select! {
                    () = tokio::time::sleep(Duration::from_secs(10)) => {
                        CallToolResult::success(vec![ContentBlock::text("done")])
                    }
                    () = context.ct.cancelled() => {
                        self.record_cancellation();
                        CallToolResult::error(vec![ContentBlock::text("cancelled")])
                    }
                }
            }
            "env" => {
                let key = arg(&request, "key").and_then(Value::as_str).unwrap_or("");
                let value = std::env::var(key).unwrap_or_else(|_| "<unset>".to_owned());
                CallToolResult::success(vec![ContentBlock::text(value)])
            }
            other => {
                return Err(ErrorData::invalid_params(
                    format!("unknown tool {other}"),
                    None,
                ));
            }
        };
        Ok(result.into())
    }
}

pub fn ctx() -> ToolContext {
    ToolContext::new(RunId::generate(), ToolCallId::generate())
}
