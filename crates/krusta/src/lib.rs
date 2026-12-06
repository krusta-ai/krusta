//! # Krusta
//!
//! A Rust-first framework for AI agents, durable workflows and observability.
//!
//! This is the crate applications depend on. It re-exports the stable surface of the
//! internal crates, so the internal layout can change without breaking users.
//!
//! **Status: phase 1 in progress.** The core contracts exist (types, errors, connector
//! traits, in-memory backends), the agent runtime (feature `agent`, on by default) and
//! pluggable backends behind features: `postgres`, `redis`, `cloudflare` and `daytona`.
//! The HTTP server and the CLI come next.
//!
//! ```
//! use krusta::prelude::*;
//!
//! let msg = Message::user("Olá, Krusta!");
//! assert_eq!(msg.role, Role::User);
//! ```

pub use krusta_core::{Error, ErrorBody, ErrorCode, Result, WIRE_VERSION, async_trait};
pub use krusta_core::{app, connector, event, id, message, page, run, time, tool, trace};

#[cfg(feature = "memory")]
pub use krusta_core::memory;

/// The agent runtime: `Agent`, the tool loop, streaming and structured output. Feature
/// `agent` (default).
#[cfg(feature = "agent")]
pub use krusta_agent as agent;

/// Model providers over `rig-core` (feature `rig`): Anthropic, OpenAI, Gemini, Ollama,
/// Microsoft Foundry, Cloudflare AI Gateway and Workers AI.
#[cfg(feature = "rig")]
pub use krusta_model_rig as models;

/// `PostgreSQL` backends: `Store`, `VectorStore` (pgvector) and `Queue`. Feature `postgres`.
#[cfg(feature = "postgres")]
pub use krusta_postgres as postgres;

/// Redis backends: `Cache`, `Store` and `Queue`. Feature `redis`.
#[cfg(feature = "redis")]
pub use krusta_redis as redis;

/// Cloudflare backends over the public APIs: D1 `Store`, R2 `BlobStore`, Vectorize
/// `VectorStore`. Feature `cloudflare`.
#[cfg(feature = "cloudflare")]
pub use krusta_cloudflare as cloudflare;

/// Daytona `SandboxProvider`. Feature `daytona`.
#[cfg(feature = "daytona")]
pub use krusta_daytona as daytona;

/// The types most applications need, in one `use krusta::prelude::*;`.
pub mod prelude {
    #[cfg(feature = "agent")]
    pub use krusta_agent::{Agent, GenerateOptions};
    pub use krusta_core::connector::{Cache, CacheExt, ModelProvider, Store};
    pub use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId, ToolName};
    pub use krusta_core::message::{ContentPart, Message, Role};
    pub use krusta_core::tool::{Tool, ToolContext, TypedTool};
    pub use krusta_core::{Error, ErrorCode, Result, async_trait};
}
