# Krusta

**A Rust-first framework for AI agents, durable workflows and observability.**

> Status: **phases 1 (SDK core) and 2 (Laravel Rust integration) in progress**; see the
> [roadmap](docs/roadmap.md). The core contracts, the agent runtime with `#[tool]`, model
> providers, the storage, sandbox and trace backends, the HTTP API v1 server and its Rust
> client, Studio, the `krusta` CLI and the Laravel integration exist. Nothing is published
> on crates.io yet.

## What is here

| Path | What |
|---|---|
| [`crates/krusta`](crates/krusta) | The crate applications depend on |
| [`crates/krusta-core`](crates/krusta-core) | Contracts: wire types, errors, connector traits, in-memory backends |
| [`crates/krusta-agent`](crates/krusta-agent) | Agent runtime: tool loop, streaming, structured output |
| [`crates/krusta-server`](crates/krusta-server) | HTTP API v1 server over Axum, with SSE |
| [`crates/krusta-cli`](crates/krusta-cli) | The `krusta` command: `new`, `dev`, `build` |
| [`crates/krusta-memory`](crates/krusta-memory) | Message history memory for agents (`krusta::history`) |
| [`crates/krusta-testkit`](crates/krusta-testkit) | Conformance suites every backend must pass |
| [`spec/`](spec) | Language-neutral contract: JSON Schemas and the OpenAPI draft |
| [`docs/rfcs/`](docs/rfcs) | Design decisions |
| [`docs/roadmap.md`](docs/roadmap.md) | What each phase delivers |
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
