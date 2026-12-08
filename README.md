# Krusta

**A Rust-first framework for AI agents, durable workflows and observability.**

> Status: **0.1.0-alpha.1**, the pre-release that closes phase 1 (agents, tools, MCP,
> storage backends, the HTTP server, the CLI and Studio). It also previews later phases
> (trace store and queries, run journal and recovery, audit, datasets, experiments, scorers
> and evals, annotation queues); their API will change. Pre-releases may break anything:
> pin the exact version, `krusta = "=0.1.0-alpha.1"`. See [`CHANGELOG.md`](CHANGELOG.md).

## Quick start

```sh
cargo add krusta@=0.1.0-alpha.1
cargo add tokio --features macros,rt-multi-thread
```

An agent with one tool. A scripted model stands in for a real provider, so this runs
without network or API keys; the `rig` feature (`krusta::models`) has Anthropic, OpenAI,
Gemini, Ollama, Microsoft Foundry and Cloudflare.

```rust
use krusta::connector::{FinishReason, ModelInfo, ModelRequest, ModelResponse};
use krusta::id::ToolCallId;
use krusta::prelude::*;
use krusta::run::Usage;
use krusta::schemars::JsonSchema;
use krusta::serde::{Deserialize, Serialize};
use krusta::serde_json::json;

#[derive(Deserialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
struct WeatherInput {
    city: String,
}

#[derive(Serialize, JsonSchema)]
#[serde(crate = "krusta::serde")]
#[schemars(crate = "krusta::schemars")]
struct WeatherOutput {
    celsius: f64,
}

/// Current temperature in a city.
#[tool]
async fn get_weather(_ctx: &ToolContext, input: WeatherInput) -> Result<WeatherOutput> {
    Ok(WeatherOutput { celsius: if input.city == "Recife" { 29.0 } else { 20.0 } })
}

/// A scripted model that stands in for a real provider (feature `rig`): it asks for
/// `get_weather`, then answers with the tool's result.
struct Scripted;

#[async_trait]
impl ModelProvider for Scripted {
    fn info(&self) -> ModelInfo {
        ModelInfo { provider: "fake".into(), model: "scripted".into() }
    }

    async fn generate(&self, request: &ModelRequest) -> Result<ModelResponse> {
        let last = request.messages.last().ok_or_else(|| Error::invalid_input("no messages"))?;
        let (content, finish_reason) = match last.content.first() {
            Some(ContentPart::ToolResult { output, .. }) => (
                vec![ContentPart::text(format!("It is {}°C in Recife.", output["celsius"]))],
                FinishReason::Stop,
            ),
            _ => (
                vec![ContentPart::ToolCall {
                    call_id: ToolCallId::try_from("call_1")?,
                    name: ToolName::from_static("get_weather"),
                    arguments: json!({"city": "Recife"}),
                }],
                FinishReason::ToolCalls,
            ),
        };
        let message = Message::new(Role::Assistant, content);
        Ok(ModelResponse { message, finish_reason, usage: Usage::default() })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let agent = Agent::builder("weather")
        .instructions("You report the weather.")
        .model(Scripted)
        .tool(GetWeather)
        .build()?;

    let output = agent.generate("Weather in Recife?", GenerateOptions::default()).await?;
    println!("{}", output.text); // It is 29.0°C in Recife.
    Ok(())
}
```

More in [`examples/`](examples): a support bot, an MCP agent and a Daytona sandbox.

## What is here

Applications depend on `krusta` and turn on the features they need; the other crates are
published so that features and backends can be built separately.

| Crate | What |
|---|---|
| [`krusta`](crates/krusta) | The crate applications depend on: re-exports the others behind features |
| [`krusta-core`](crates/krusta-core) | Contracts: wire types, errors, connector traits, in-memory backends |
| [`krusta-agent`](crates/krusta-agent) | Agent runtime: tool loop, streaming, structured output, tool approval (feature `agent`, default) |
| [`krusta-macros`](crates/krusta-macros) | The `#[tool]` attribute (feature `macros`, default) |
| [`krusta-memory`](crates/krusta-memory) | Message history memory for agents (`krusta::history`) |
| [`krusta-model-rig`](crates/krusta-model-rig) | Model providers over rig-core: Anthropic, OpenAI, Gemini, Ollama, Microsoft Foundry, Cloudflare (feature `rig`) |
| [`krusta-server`](crates/krusta-server) | HTTP API v1 over Axum, with resumable SSE, auth and tenancy; trace queries, datasets, experiments and scores as previews (feature `server`) |
| [`krusta-client`](crates/krusta-client) | Rust client of the HTTP API v1 (feature `client`) |
| [`krusta-cli`](crates/krusta-cli) | The `krusta` command: `new`, `dev`, `build`, `studio`, `traces` and `observe mcp` |
| [`krusta-studio`](crates/krusta-studio) | Studio, the web UI for agents, runs and traces, under `/studio` (feature `studio`) |
| [`krusta-tools`](crates/krusta-tools) | Built-in tools: `http_fetch` and `ask_user` (feature `tools`) |
| [`krusta-evals`](crates/krusta-evals) | Scorers, LLM judges and evals under `cargo test` (feature `evals`, RFC 0016) |
| [`krusta-mcp`](crates/krusta-mcp) | The tools of MCP servers as agent tools (feature `mcp`) |
| [`krusta-sandbox`](crates/krusta-sandbox) | Code execution and workspace file tools on any sandbox (feature `sandbox`) |
| [`krusta-sqlite`](crates/krusta-sqlite), [`krusta-postgres`](crates/krusta-postgres), [`krusta-redis`](crates/krusta-redis), [`krusta-cloudflare`](crates/krusta-cloudflare) | Storage backends: SQLite (feature `sqlite`); Postgres with pgvector (feature `postgres`); Redis (feature `redis`); Cloudflare D1, R2 and Vectorize (feature `cloudflare`) |
| [`krusta-daytona`](crates/krusta-daytona) | Daytona sandboxes (feature `daytona`) |
| [`krusta-otlp`](crates/krusta-otlp) | Trace export over OTLP/HTTP (feature `otlp`) |
| [`krusta-laravel`](crates/krusta-laravel) | Krusta inside a Laravel Rust app (feature `laravel`) |
| [`krusta-testkit`](crates/krusta-testkit) | Conformance suites every backend must pass |

| Path | What |
|---|---|
| [`examples/`](examples) | Runnable examples on the public API |
| [`spec/`](spec) | Language-neutral contract: JSON Schemas and the OpenAPI spec |
| [`docs/rfcs/`](docs/rfcs) | Design decisions |
| [`docs/roadmap.md`](docs/roadmap.md) | What each phase delivers |
| [`CHANGELOG.md`](CHANGELOG.md) | Changes in each release |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | How to contribute: workflow, style, labels |
| [`AGENTS.md`](AGENTS.md) | Rules for contributors and coding agents |

## Development

```sh
cargo test --workspace            # fast loop
cargo xtask quality               # every gate, human-readable
cargo xtask quality --json        # same, machine-readable
cargo xtask schema                # regenerate spec/schemas after changing a wire type
```

Optional tools used by `quality` (skipped locally when missing, required in CI):
`cargo install cargo-deny cargo-machete cargo-hack cargo-semver-checks cargo-dylint dylint-link --locked`.

Minimum supported Rust version: **1.89** (edition 2024). The `rig` feature needs 1.97.1
and the `laravel` feature 1.99, because of their dependencies.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for
inclusion in Krusta by you, as defined in the Apache-2.0 license, shall be dual licensed as
above, without any additional terms or conditions.
