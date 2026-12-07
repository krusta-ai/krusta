# RFCs

Design decisions that shape Krusta are written down here before they are coded. An RFC
holds the complete types (structs, enums, traits, errors) and the reasons behind them; code
review checks the code against it.

| RFC | Title | Status |
|---|---|---|
| [0001](0001-architecture-and-contracts.md) | Architecture, crate layout and language-neutral contracts | Proposed |
| [0002](0002-rust-api-style.md) | Rust API style | Proposed |
| [0003](0003-connectors.md) | Connector traits | Proposed |
| [0004](0004-agent.md) | Agent, tool loop and streaming (`krusta-agent`) | Accepted |
| [0005](0005-cli-and-app-manifest.md) | CLI, project file and app manifest | Proposed |
| [0006](0006-http-server.md) | HTTP server v1 (`krusta-server`) | Accepted |
| [0007](0007-laravel-rust.md) | Laravel Rust integration (`krusta-laravel`) | Accepted |
| [0010](0010-dark-factory.md) | Dark Factory architecture | Accepted |
| [0011](0011-tenancy-scopes-identity.md) | Tenancy, scopes and identity | Proposed |
| [0012](0012-run-execution-contract.md) | Run execution contract | Proposed |
| [0013](0013-observe-store.md) | Observe store and trace queries | Proposed |
| [0014](0014-span-model-and-trace-context.md) | Span model, span processors and trace context | Proposed |
| [0015](0015-observe-event-export.md) | Observability event export, OTLP ingestion, logs and metrics | Proposed |
| [0016](0016-scorers-and-evals.md) | Scorers and evals | Proposed |
| [0017](0017-datasets-experiments-feedback.md) | Datasets, experiments, online scoring and feedback | Proposed |
| [0018](0018-studio-api.md) | Studio API for tools, MCP servers, request context and model settings | Proposed |

Process: copy the template below to `NNNN-short-title.md`, open a PR, discuss, merge as
`Accepted`. Changing an accepted RFC needs a new PR that says what changed and why.

```markdown
# RFC NNNN: Title
- Status: Proposed | Accepted | Superseded by NNNN
- Phase: N

## Summary
## Motivation
## Design (complete types)
## Alternatives considered
## Open questions
```
