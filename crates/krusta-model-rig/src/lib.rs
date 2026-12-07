//! [`ModelProvider`](krusta_core::connector::ModelProvider) and
//! [`EmbeddingModel`](krusta_core::connector::EmbeddingModel) adapters over
//! [`rig-core`](https://docs.rs/rig-core).
//!
//! Rig is 0.x and changes often. This crate is the only place that names Rig types, so
//! a Rig upgrade touches this crate and nothing else (RFC 0003).
//!
//! | Module | Provider |
//! |---|---|
//! | [`model`] | [`RigModel`]: any Rig completion model as a `ModelProvider` |
//! | [`embedding`] | [`RigEmbedding`]: any Rig embedding model as an `EmbeddingModel` |
//! | [`providers`] | constructors for Anthropic, OpenAI, Gemini, Ollama |
//! | [`foundry`] | Microsoft Foundry (API key or Entra ID) |
//! | [`cloudflare`] | Cloudflare AI Gateway and Workers AI |
//! | [`transport`] | the HTTP client every provider sends through, and its limits |

pub mod cloudflare;
mod convert;
pub mod embedding;
pub mod foundry;
pub mod model;
pub mod providers;
pub mod transport;

pub use embedding::RigEmbedding;
pub use model::RigModel;
