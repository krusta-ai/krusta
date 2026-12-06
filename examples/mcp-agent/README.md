# MCP agent

An agent that keeps notes through the tools of an MCP server.

```sh
cargo run -p krusta-example-mcp-agent
KRUSTA_MODEL=anthropic/claude-sonnet-5-5 ANTHROPIC_API_KEY=... \
    cargo run -p krusta-example-mcp-agent -- "Remember the demo on Friday" "What are my notes?"
```

Without `MCP_SERVER_URL`, the example starts its own MCP server (`NotesServer`, tools
`add_note` and `list_notes`) on `127.0.0.1` and connects to it. Set `MCP_SERVER_URL` to
use another server over streamable HTTP, and `MCP_SERVER_TOKEN` for a bearer token.

## What it shows

- **`McpClient`**: `McpClient::builder("notes").http(url).connect()` lists the server's
  tools; `client.tools()` returns them as `Arc<dyn Tool>`, ready for
  `Agent::builder(...).tools(...)`.
- **Prefixed names**: the model sees `notes_add_note` and `notes_list_notes`, so tools of
  several servers never clash.
- **Errors**: a server error (an empty note) reaches the model as a tool error; a server
  that is gone fails `connect` with `backend`.
- **Cleanup**: `client.close()` ends the MCP session, even when a run failed.
- **A server in Rust**: `NotesServer` implements `rmcp::ServerHandler`, the server side
  of the official MCP SDK, served by axum.

For a local server started as a child process instead, use `.stdio(program, args)`; see
the `krusta::mcp` docs.

Tests: `tests/mcp_agent.rs` (real MCP over HTTP on `127.0.0.1`, scripted model).
