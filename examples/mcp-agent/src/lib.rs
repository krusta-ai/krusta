//! An agent that uses the tools of an MCP server, built with Krusta.
//!
//! [`krusta::mcp::McpClient`] connects to a [Model Context Protocol](https://modelcontextprotocol.io)
//! server and turns each of its tools into an `Arc<dyn Tool>`; [`notes_agent`] gives
//! them to an agent next to any tools of its own.
//!
//! So that the example runs with nothing installed, it ships a small MCP server,
//! [`NotesServer`] (tools `add_note` and `list_notes`), served over streamable HTTP on
//! `127.0.0.1` by [`start_notes_server`]. Point the example at any other server with
//! `MCP_SERVER_URL` (see `src/main.rs`).

use std::sync::{Arc, Mutex, PoisonError};

use krusta::mcp::McpClient;
use krusta::prelude::*;
use krusta::serde_json::{Map, Value, json};
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
    PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool as McpTool,
};
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use tokio::sync::oneshot;

/// The agent's id.
pub const AGENT_ID: &str = "notes-agent";

/// The name of the MCP client, which prefixes the model-facing tool names:
/// `notes_add_note`, `notes_list_notes`.
pub const MCP_CLIENT: &str = "notes";

/// What the agent is told before every conversation.
pub const INSTRUCTIONS: &str = "You keep the user's notes with the notes tools. \
Save what the user asks you to remember, and list the notes before you answer a question \
about them. Answer briefly.";

/// An agent that uses `tools`, typically [`McpClient::tools`].
///
/// Fails with `invalid_input` when two tools share a name.
pub fn notes_agent(model: Arc<dyn ModelProvider>, tools: Vec<Arc<dyn Tool>>) -> Result<Agent> {
    Agent::builder(AGENT_ID)
        .description("Keeps notes in an MCP server.")
        .model_arc(model)
        .instructions(INSTRUCTIONS)
        .tools(tools)
        .build()
}

/// Connects to the MCP server at `url` (streamable HTTP), with an optional bearer token.
///
/// Fails like [`McpClientBuilder::connect`](krusta::mcp::McpClientBuilder::connect):
/// `invalid_input` for a bad URL, `unauthorized` for a rejected token, `backend` or
/// `timeout` when the server cannot be reached.
pub async fn connect(url: &str, token: Option<String>) -> Result<McpClient> {
    let mut builder = McpClient::builder(MCP_CLIENT).http(url);
    if let Some(token) = token {
        builder = builder.bearer(token);
    }
    builder.connect().await
}

/// Most notes a [`NotesServer`] keeps; `add_note` fails past it.
pub const MAX_NOTES: usize = 100;

/// A small MCP server that keeps notes in memory. Clones share the same notes.
///
/// It implements [`rmcp::ServerHandler`] by hand to keep the protocol visible; `rmcp`
/// also has macros that derive the tool list from Rust functions.
#[derive(Debug, Clone, Default)]
pub struct NotesServer {
    notes: Arc<Mutex<Vec<String>>>,
}

impl NotesServer {
    /// A server without notes.
    pub fn new() -> Self {
        Self::default()
    }

    /// The notes saved so far, oldest first.
    ///
    /// A lock poisoned by a panicking thread is recovered: every push leaves the list
    /// valid, so there is nothing to report.
    pub fn notes(&self) -> Vec<String> {
        self.notes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Saves `text`; returns how many notes there are, or why the note was refused.
    fn add(&self, text: &str) -> Result<usize, String> {
        let text = text.trim();
        if text.is_empty() {
            return Err("the note is empty".to_owned());
        }
        let mut notes = self.notes.lock().unwrap_or_else(PoisonError::into_inner);
        if notes.len() >= MAX_NOTES {
            return Err(format!("the server keeps at most {MAX_NOTES} notes"));
        }
        notes.push(text.to_owned());
        Ok(notes.len())
    }
}

/// A JSON Schema object, as `rmcp` wants it.
fn schema(value: Value) -> Arc<Map<String, Value>> {
    match value {
        Value::Object(map) => Arc::new(map),
        _ => Arc::new(Map::new()),
    }
}

fn tools() -> Vec<McpTool> {
    vec![
        McpTool::new(
            "add_note",
            "Saves a note.",
            schema(json!({
                "type": "object",
                "properties": {"text": {"type": "string", "description": "The note."}},
                "required": ["text"]
            })),
        ),
        McpTool::new(
            "list_notes",
            "Lists every saved note, oldest first.",
            schema(json!({"type": "object", "properties": {}})),
        ),
    ]
}

impl NotesServer {
    /// Runs one tool call. Synchronous: the notes live in memory.
    ///
    /// A note the tool refuses is a tool result with `isError: true`, as the MCP spec
    /// asks, so the model reads why and can try again. Only an unknown tool or arguments
    /// that do not match the schema are protocol errors.
    fn call(&self, request: &CallToolRequestParams) -> Result<CallToolResponse, ErrorData> {
        let structured = match request.name.as_ref() {
            "add_note" => {
                let text = request
                    .arguments
                    .as_ref()
                    .and_then(|arguments| arguments.get("text"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| ErrorData::invalid_params("`text` must be a string", None))?;
                match self.add(text) {
                    Ok(count) => json!({"count": count}),
                    Err(reason) => {
                        return Ok(CallToolResult::error(vec![ContentBlock::text(reason)]).into());
                    }
                }
            }
            "list_notes" => json!({"notes": self.notes()}),
            other => {
                return Err(ErrorData::invalid_params(
                    format!("unknown tool `{other}`"),
                    None,
                ));
            }
        };
        // Clients that read only text content get the same JSON as text.
        let mut result = CallToolResult::success(vec![ContentBlock::text(structured.to_string())]);
        result.structured_content = Some(structured);
        Ok(result.into())
    }
}

impl ServerHandler for NotesServer {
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

    fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<CallToolResponse, ErrorData>> + Send + '_ {
        std::future::ready(self.call(&request))
    }
}

/// A [`NotesServer`] served over streamable HTTP. Dropping it stops the server: it
/// stops accepting connections, ends the open MCP sessions and closes their connections.
#[derive(Debug)]
pub struct RunningNotesServer {
    url: String,
    notes: NotesServer,
    /// Dropping the sender wakes the server's shutdown.
    _stop: oneshot::Sender<()>,
}

impl RunningNotesServer {
    /// The MCP endpoint, for example `http://127.0.0.1:41234/mcp`.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The server's notes.
    pub fn notes(&self) -> &NotesServer {
        &self.notes
    }
}

/// Serves `notes` at `/mcp` on a free port of `127.0.0.1`.
///
/// Fails with `backend` when no port can be bound.
pub async fn start_notes_server(notes: NotesServer) -> Result<RunningNotesServer> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(Error::backend)?;
    let addr = listener.local_addr().map_err(Error::backend)?;
    let config = StreamableHttpServerConfig::default();
    // Cancelling this token ends every MCP session, and with them their open streams.
    let sessions = config.cancellation_token.clone();
    let shared = notes.clone();
    let service = StreamableHttpService::new(
        move || Ok(shared.clone()),
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let router = axum::Router::new().nest_service("/mcp", service);
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let shutdown = async move {
            // Resolves when `RunningNotesServer` is dropped (the sender goes away).
            let _ = stopped.await;
            sessions.cancel();
        };
        // `serve` only returns on an accept error; the example has no one to tell.
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(shutdown)
            .await;
    });
    Ok(RunningNotesServer {
        url: format!("http://{addr}/mcp"),
        notes,
        _stop: stop,
    })
}
