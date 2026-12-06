//! # Krusta
//!
//! A Rust-first framework for AI agents, durable workflows and observability.
//!
//! This is the crate applications depend on. It re-exports the stable surface of the
//! internal crates, so the internal layout can change without breaking users.
//!
//! **Status: phase 1 in progress.** The core contracts exist (types, errors, connector
//! traits, in-memory backends), the agent runtime (feature `agent`, on by default),
//! pluggable backends behind features: `postgres`, `redis`, `sqlite`, `cloudflare`,
//! `daytona`, `mcp` and `otlp` (traces to any OpenTelemetry backend), message history
//! memory for agents ([`history`]), agent tools for code execution and workspace files on
//! any sandbox behind `sandbox`, built-in tools (`http_fetch`, `ask_user`) behind `tools`,
//! and the Studio web UI behind `studio`, the HTTP API v1 server behind `server` and its
//! Rust client behind `client`. The CLI is the `krusta-cli` crate.
//!
//! ```
//! use krusta::prelude::*;
//!
//! let msg = Message::user("Olá, Krusta!");
//! assert_eq!(msg.role, Role::User);
//! ```
//!
//! # Serde and schemars
//!
//! Tool inputs and outputs derive `serde` and `schemars` traits. Krusta re-exports both
//! crates, and `serde_json`, as [`krusta::serde`](mod@serde), [`krusta::schemars`](schemars)
//! and [`krusta::serde_json`](serde_json), so an application can use them without adding
//! them to its `Cargo.toml` and always gets the versions Krusta was built with. The
//! derives look for their crate by name, so point them at the re-export with
//! `#[serde(crate = "...")]` and `#[schemars(crate = "...")]`:
//!
//! ```
//! use krusta::prelude::*;
//! use krusta::schemars::JsonSchema;
//! use krusta::serde::{Deserialize, Serialize};
//!
//! /// Input of a `search` tool.
//! #[derive(Debug, Deserialize, JsonSchema)]
//! #[serde(crate = "krusta::serde")]
//! #[schemars(crate = "krusta::schemars")]
//! struct SearchInput {
//!     /// What to look for.
//!     query: String,
//!     /// Maximum number of hits.
//!     #[serde(default)]
//!     limit: Option<u32>,
//! }
//!
//! #[derive(Serialize, JsonSchema)]
//! #[serde(crate = "krusta::serde")]
//! #[schemars(crate = "krusta::schemars")]
//! struct SearchOutput {
//!     hits: Vec<String>,
//! }
//!
//! struct Search;
//!
//! #[async_trait]
//! impl TypedTool for Search {
//!     type Input = SearchInput;
//!     type Output = SearchOutput;
//!     const NAME: ToolName = ToolName::from_static("search");
//!     const DESCRIPTION: &'static str = "Searches the documents.";
//!
//!     async fn run(&self, _ctx: &ToolContext, input: SearchInput) -> Result<SearchOutput> {
//!         Ok(SearchOutput { hits: vec![input.query] })
//!     }
//! }
//!
//! let spec = Search.spec();
//! assert_eq!(spec.input_schema["properties"]["query"]["type"], "string");
//! let input: SearchInput =
//!     krusta::serde_json::from_value(krusta::serde_json::json!({"query": "rust"}))?;
//! assert_eq!(input.limit, None);
//! # Ok::<(), Error>(())
//! ```
//!
//! An application that depends on `serde` and `schemars` itself can keep the plain
//! derives; it must then use the same major versions as Krusta (`serde` 1, `schemars` 1).

#![cfg_attr(docsrs, feature(doc_cfg))]

pub use krusta_core::{Error, ErrorBody, ErrorCode, Result, WIRE_VERSION, async_trait};
/// Every public module of `krusta-core`, so a user never needs it as a direct dependency.
///
/// ```
/// use krusta::cancel::CancellationToken;
/// use krusta::factory::BudgetLimit;
/// use krusta::journal::StepKind;
/// use krusta::limits::RateLimiter;
/// use krusta::policy::{ToolDecision, ToolPolicy};
///
/// let token = CancellationToken::new();
/// token.cancel();
/// assert!(matches!(BudgetLimit::Tokens, BudgetLimit::Tokens));
/// assert_eq!(ToolDecision::Allow, ToolDecision::Allow);
/// fn _named(_: &dyn ToolPolicy, _: &dyn RateLimiter, _: StepKind) {}
/// ```
pub use krusta_core::{
    api, app, cancel, connector, event, factory, id, journal, limits, message, page, policy,
    principal, run, runner, scope, time, tool, trace,
};

/// The `schemars` crate (1.x) Krusta derives JSON Schemas with. See
/// [Serde and schemars](crate#serde-and-schemars) for the `#[schemars(crate = ...)]`
/// attribute.
pub use schemars;
/// The `serde` crate (1.x, with the `derive` feature). See
/// [Serde and schemars](crate#serde-and-schemars) for the `#[serde(crate = ...)]`
/// attribute.
pub use serde;
/// The `serde_json` crate (1.x): tool arguments and results are `serde_json::Value`s.
pub use serde_json;

#[cfg(feature = "memory")]
#[cfg_attr(docsrs, doc(cfg(feature = "memory")))]
pub use krusta_core::memory;

/// The agent runtime: `Agent`, the tool loop, streaming and structured output. Feature
/// `agent` (default).
#[cfg(feature = "agent")]
#[cfg_attr(docsrs, doc(cfg(feature = "agent")))]
pub use krusta_agent as agent;

/// Turns an `async fn` into a [`TypedTool`](tool::TypedTool) (feature `macros`, on by
/// default). The attribute lives in the macro namespace, so it does not clash with the
/// [`tool`](mod@tool) module.
///
/// ```
/// use krusta::prelude::*;
/// use schemars::JsonSchema;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Deserialize, JsonSchema)]
/// struct AddInput {
///     a: i64,
///     b: i64,
/// }
///
/// #[derive(Serialize, JsonSchema)]
/// struct AddOutput {
///     sum: i64,
/// }
///
/// /// Adds two integers.
/// #[tool]
/// async fn add(_ctx: &ToolContext, input: AddInput) -> Result<AddOutput> {
///     let sum = input
///         .a
///         .checked_add(input.b)
///         .ok_or_else(|| Error::invalid_input("overflow"))?;
///     Ok(AddOutput { sum })
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<()> {
/// let spec = Add.spec();
/// assert_eq!(spec.name.as_str(), "add");
/// assert_eq!(spec.description, "Adds two integers.");
///
/// // Agents hold tools as `Arc<dyn Tool>`.
/// let tool: std::sync::Arc<dyn Tool> = std::sync::Arc::new(Add);
/// let ctx = ToolContext::new(RunId::generate(), krusta::id::ToolCallId::generate());
/// let out = tool.call(&ctx, serde_json::json!({"a": 2, "b": 3})).await?;
/// assert_eq!(out, serde_json::json!({"sum": 5}));
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "macros")]
#[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
pub use krusta_macros::tool;

/// Message history memory: the last messages of a thread, recalled into an agent's
/// context and saved after each run ([`history::Memory`]). Always available.
///
/// Not to be confused with `krusta::memory` (feature `memory`), which holds the
/// in-process *backends* such as `memory::MemoryStore`. `history::Memory` works over any
/// `ThreadStore`, including `memory::MemoryStore`, Postgres or Redis.
pub use krusta_memory as history;

/// Model providers over `rig-core` (feature `rig`): Anthropic, OpenAI, Gemini, Ollama,
/// Microsoft Foundry, Cloudflare AI Gateway and Workers AI.
#[cfg(feature = "rig")]
#[cfg_attr(docsrs, doc(cfg(feature = "rig")))]
pub use krusta_model_rig as models;

/// HTTP API v1 server (`krusta-server`). Feature `server`.
#[cfg(feature = "server")]
#[cfg_attr(docsrs, doc(cfg(feature = "server")))]
pub use krusta_server as server;

/// Rust client of the HTTP API v1 (`krusta-client`), with SSE run streams that resume
/// after a dropped connection. Feature `client`.
#[cfg(feature = "client")]
#[cfg_attr(docsrs, doc(cfg(feature = "client")))]
pub use krusta_client as client;

/// `PostgreSQL` backends: `Store`, `VectorStore` (pgvector) and `Queue`. Feature `postgres`.
#[cfg(feature = "postgres")]
#[cfg_attr(docsrs, doc(cfg(feature = "postgres")))]
pub use krusta_postgres as postgres;

/// Redis backends: `Cache`, `Store` and `Queue`. Feature `redis`.
#[cfg(feature = "redis")]
#[cfg_attr(docsrs, doc(cfg(feature = "redis")))]
pub use krusta_redis as redis;

/// `SQLite` `Store`, in a local file or in memory. Feature `sqlite`.
#[cfg(feature = "sqlite")]
#[cfg_attr(docsrs, doc(cfg(feature = "sqlite")))]
pub use krusta_sqlite as sqlite;

/// Cloudflare backends over the public APIs: D1 `Store`, R2 `BlobStore`, Vectorize
/// `VectorStore`. Feature `cloudflare`.
#[cfg(feature = "cloudflare")]
#[cfg_attr(docsrs, doc(cfg(feature = "cloudflare")))]
pub use krusta_cloudflare as cloudflare;

/// Daytona `SandboxProvider`. Feature `daytona`.
#[cfg(feature = "daytona")]
#[cfg_attr(docsrs, doc(cfg(feature = "daytona")))]
pub use krusta_daytona as daytona;

/// MCP client: the tools of MCP servers (stdio or streamable HTTP) as `Arc<dyn Tool>`.
/// Feature `mcp`.
#[cfg(feature = "mcp")]
#[cfg_attr(docsrs, doc(cfg(feature = "mcp")))]
pub use krusta_mcp as mcp;

/// OTLP trace exporter: sends agent spans to any OpenTelemetry backend over OTLP/HTTP.
/// Feature `otlp`.
#[cfg(feature = "otlp")]
#[cfg_attr(docsrs, doc(cfg(feature = "otlp")))]
pub use krusta_otlp as otlp;

/// Krusta inside a Laravel Rust app: service provider, callers from the app's auth and
/// Laravel errors (RFC 0007). Feature `laravel` (Rust 1.99+).
#[cfg(feature = "laravel")]
#[cfg_attr(docsrs, doc(cfg(feature = "laravel")))]
pub use krusta_laravel as laravel;

/// Code execution and workspace file tools (`execute_code`, `read_file`, `write_file`,
/// `list_dir`, `search`) over any `SandboxProvider`. Feature `sandbox`.
#[cfg(feature = "sandbox")]
#[cfg_attr(docsrs, doc(cfg(feature = "sandbox")))]
pub use krusta_sandbox as sandbox;

/// Built-in agent tools: `http_fetch`, a `GET` of public URLs with SSRF protection, and
/// `ask_user`, a question to a person answered through tool approval. Feature `tools`.
#[cfg(feature = "tools")]
#[cfg_attr(docsrs, doc(cfg(feature = "tools")))]
pub use krusta_tools as tools;

/// Krusta Studio, the web UI, as an axum `Router` under `/studio`. Feature `studio`.
#[cfg(feature = "studio")]
#[cfg_attr(docsrs, doc(cfg(feature = "studio")))]
pub use krusta_studio as studio;

/// The types most applications need, in one `use krusta::prelude::*;`.
pub mod prelude {
    #[cfg(feature = "agent")]
    #[cfg_attr(docsrs, doc(cfg(feature = "agent")))]
    pub use krusta_agent::{Agent, GenerateOptions};
    pub use krusta_core::connector::{Cache, CacheExt, ModelProvider, Store};
    pub use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId, ToolName};
    pub use krusta_core::message::{ContentPart, Message, Role};
    pub use krusta_core::tool::{Tool, ToolContext, ToolEffect, TypedTool};
    pub use krusta_core::{Error, ErrorCode, Result, async_trait};
    #[cfg(feature = "macros")]
    #[cfg_attr(docsrs, doc(cfg(feature = "macros")))]
    pub use krusta_macros::tool;
}
