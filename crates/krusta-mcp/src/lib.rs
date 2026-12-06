//! MCP client for Krusta: the tools of [Model Context Protocol](https://modelcontextprotocol.io)
//! servers as agent tools.
//!
//! [`McpClient`] connects to one MCP server, either a child process speaking over stdio or
//! a streamable HTTP endpoint, lists its tools and exposes each one as an
//! `Arc<dyn` [`Tool`](krusta_core::tool::Tool)`>` that an agent can hold next to its own
//! tools.
//!
//! # Example
//!
//! ```no_run
//! use std::time::Duration;
//! use krusta_mcp::McpClient;
//!
//! # async fn run() -> krusta_core::Result<()> {
//! // A local server started as a child process (no shell involved).
//! let files = McpClient::builder("files")
//!     .stdio("npx", ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"])
//!     .env_from_parent("PATH")
//!     .env_from_parent("HOME")
//!     .connect()
//!     .await?;
//!
//! // A remote server over streamable HTTP with a bearer token.
//! let tickets = McpClient::builder("tickets")
//!     .http("https://mcp.example.com/mcp")
//!     .bearer(std::env::var("TICKETS_TOKEN")?)
//!     .call_timeout(Duration::from_secs(20))
//!     .connect()
//!     .await?;
//!
//! // Model-facing names are prefixed: `files_read_file`, `tickets_create_ticket`, ...
//! let mut tools = files.tools();
//! tools.extend(tickets.tools());
//! for tool in &tools {
//!     println!("{}", tool.spec().name);
//! }
//!
//! files.close().await?;
//! tickets.close().await?;
//! # Ok(())
//! # }
//! ```
//!
//! # How calls map to Krusta
//!
//! - **Arguments**: the JSON object is sent as the MCP `arguments`; `null` sends none; any
//!   other value is [`InvalidInput`](krusta_core::ErrorCode::InvalidInput) and nothing is
//!   sent.
//! - **Result**: `structuredContent` when the server sends it; otherwise the text content
//!   blocks joined with newlines, as a JSON string; when there are non-text blocks
//!   (images, resources), the content blocks themselves as a JSON array.
//! - **`isError: true`**: [`ErrorCode::Tool`](krusta_core::ErrorCode::Tool) carrying the
//!   text the tool returned.
//! - **Deadline** ([`McpClientBuilder::call_timeout`], default 60 s):
//!   [`ErrorCode::Timeout`](krusta_core::ErrorCode::Timeout); the request is cancelled on
//!   the server.
//! - **JSON-RPC errors** from the server: `invalid params` is
//!   [`InvalidInput`](krusta_core::ErrorCode::InvalidInput), anything else
//!   [`Tool`](krusta_core::ErrorCode::Tool).
//! - **HTTP 401/403**, with or without a `WWW-Authenticate` challenge:
//!   [`Unauthorized`](krusta_core::ErrorCode::Unauthorized).
//! - **Transport failures** (process exited, connection lost, closed client):
//!   [`Backend`](krusta_core::ErrorCode::Backend).
//!
//! # Security
//!
//! - Stdio servers run `program` + `args` directly, never through a shell, with an empty
//!   environment plus the variables given explicitly.
//! - The bearer token and environment values never appear in `Debug` output or error
//!   messages, and the token is not sent on redirects to another origin.
//! - A bearer token is only accepted with `https://`, or with `http://` to a loopback
//!   host (`localhost`, `127.0.0.0/8`, `::1`); anything else is
//!   [`InvalidInput`](krusta_core::ErrorCode::InvalidInput), so the token never crosses
//!   the network in clear text. That rule covers only the token: a secret in the query
//!   of a plain `http://` URL is sent in clear text, at the caller's choice.
//! - A server URL with a user name or password is
//!   [`InvalidInput`](krusta_core::ErrorCode::InvalidInput): it would be sent as HTTP
//!   Basic auth, in clear text over `http://`. Use the bearer token instead.
//! - The query and fragment of the server URL are redacted in `Debug` output and error
//!   messages; when the URL has either, transport errors are reported without their
//!   source chain, which quotes the full URL. After a same-origin redirect, errors may
//!   quote the URL chosen by the server, which is not redacted.
//! - The stdio child's stderr is inherited: whatever the server logs there shows up in
//!   this process's stderr.
//! - `rmcp` logs through `tracing`; at `trace` level it may log full protocol messages
//!   (tool arguments and results). Keep that level off for `rmcp` in production.
//!   At `error` and `warn` level it logs some HTTP transport errors as reqwest prints
//!   them, with the full request URL: a secret in the URL query can show up there,
//!   out of Krusta's reach. Prefer `bearer` to query secrets, or filter the `rmcp`
//!   `tracing` target.
//! - Tool descriptions and results come from the server: treat them as untrusted input
//!   to the model, like any tool output.
//!
//! # Why `rmcp`
//!
//! The client is built on [`rmcp`](https://crates.io/crates/rmcp), the official Rust SDK
//! of the Model Context Protocol (Apache-2.0, maintained under the
//! `modelcontextprotocol` organization). The protocol has many moving parts (version
//! negotiation, sessions, SSE resumption, cancellation, pagination, new revisions every
//! few months); following the reference SDK keeps that churn out of Krusta, the same way
//! `rig-core` sits behind `ModelProvider`. Only client features are compiled in; HTTP
//! goes through `reqwest` with `rustls` (no OpenSSL). `rmcp` types do not appear in this
//! crate's public API, so it can be replaced without breaking users.

mod client;
mod config;
mod tool;

pub use client::{McpClient, SkipReason, SkippedTool};
pub use config::{DEFAULT_CALL_TIMEOUT, DEFAULT_CONNECT_TIMEOUT, McpClientBuilder};
