//! # Krusta
//!
//! A Rust-first framework for AI agents, durable workflows and observability.
//!
//! This is the crate applications depend on. It re-exports the stable surface of the
//! internal crates, so the internal layout can change without breaking users.
//!
//! **Status: phase 0.** Only the core contracts exist (types, errors, connector traits and
//! in-memory backends). Agents, the HTTP server and the CLI arrive in phase 1.
//!
//! ```
//! use krusta::prelude::*;
//!
//! let msg = Message::user("Olá, Krusta!");
//! assert_eq!(msg.role, Role::User);
//! ```

pub use krusta_core::{Error, ErrorBody, ErrorCode, Result, WIRE_VERSION, async_trait};
pub use krusta_core::{connector, event, id, message, page, run, time, tool, trace};

#[cfg(feature = "memory")]
pub use krusta_core::memory;

/// Model providers over `rig-core` (feature `rig`): Anthropic, OpenAI, Gemini, Ollama,
/// Microsoft Foundry, Cloudflare AI Gateway and Workers AI.
#[cfg(feature = "rig")]
pub use krusta_model_rig as models;

/// The types most applications need, in one `use krusta::prelude::*;`.
pub mod prelude {
    pub use krusta_core::connector::{Cache, CacheExt, ModelProvider, Store};
    pub use krusta_core::id::{AgentId, ResourceId, RunId, ThreadId, ToolName};
    pub use krusta_core::message::{ContentPart, Message, Role};
    pub use krusta_core::tool::{Tool, ToolContext, TypedTool};
    pub use krusta_core::{Error, ErrorCode, Result, async_trait};
}
