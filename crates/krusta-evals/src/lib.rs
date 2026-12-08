//! Scorers and evals for [Krusta](https://krusta.ai) agents (RFC 0016).
//!
//! A scorer grades one agent run and returns a score from 0 to 1 with a reason. The
//! [`Scorer`](krusta_core::score::Scorer) trait and the score types live in
//! `krusta_core::score`; this crate builds scorers on top of them:
//!
//! - [`judge`]: how a scorer asks a language model for a verdict, with typed and checked
//!   answers, retries and timeouts.
//! - [`pipeline`]: scorers made of steps (`preprocess`, `analyze`, `generate_score`,
//!   `generate_reason`), each a Rust function or a judge prompt.
//! - [`prepare`]: narrowing a run before a scorer sees it.
//! - [`checks`]: zero-model checks that return 0 or 1 with a reason (`includes`,
//!   `called_tool`, `tool_order`, ...).
//! - [`judges`]: built-in LLM-judge scorers (relevancy, faithfulness, hallucination,
//!   toxicity, rubric, tool use) and their deterministic tool siblings.
//! - [`text`]: deterministic text scorers (content similarity, textual difference,
//!   keyword coverage, tone consistency).
//! - [`eval`]: evals that run an agent on cases, score every run and give a verdict, in
//!   `cargo test`.
//! - [`experiment`]: experiments (RFC 0017) that run a target on every item of a dataset
//!   version and score each output.

pub mod checks;
mod distance;
pub mod eval;
pub mod experiment;
pub mod judge;
pub mod judges;
pub mod online;
pub mod pipeline;
pub mod prepare;
pub mod text;
mod unwind;
