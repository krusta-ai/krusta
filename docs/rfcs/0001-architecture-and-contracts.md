# RFC 0001: Architecture, crate layout and language-neutral contracts

- Status: Proposed
- Phase: 0

## Summary

Krusta is built **Rust first**: one Cargo workspace with a small core crate that owns every
contract. Every contract that crosses a process boundary (HTTP API, streamed events, stored
records, traces) is **specified in a language-neutral format** (JSON Schema + OpenAPI +
OpenTelemetry), generated from the Rust types and checked in CI. A Go SDK, planned for
later, will be a client of that same protocol, not a port of the Rust internals.

## Motivation

We want Go support eventually. There are two ways to get there:

1. Build Rust and Go SDKs in parallel from day one.
2. Build Rust first, and design so Go can be added later without reworking anything.

We choose **2**:

- A team of 1 to 2 people building two full SDKs (agents, tools, workflows, memory, every
  connector) halves the speed of both, before we know if anyone wants either.
- Most of the value is in the server side (runtime, durable workflows, Observe, Cloud).
  If that side speaks a documented protocol, every language gets it for free.
- What makes a later Go SDK expensive is **implicit contracts**: wire formats that only
  exist as Rust structs, behaviour that only exists in Rust code. Fixing that costs little
  now and a lot later. This RFC fixes it.

## Design

### Repositories

| Repository | Holds | Language |
|---|---|---|
| `krusta` | SDK, server, CLI, Observe, connectors, `spec/` | Rust (+ TypeScript UI for Observe) |
| `krusta-platform` | Krusta Cloud (control plane, builder, runtime) | Rust / TypeScript on Cloudflare |
| `krusta-site` | Docs (Fumadocs) and landing | TypeScript |

### Workspace layout (`krusta`)

```text
krusta/
├── Cargo.toml              workspace: shared versions, lints, MSRV
├── crates/
│   ├── krusta/             facade: what users depend on (re-exports + prelude)
│   ├── krusta-core/        contracts: wire types, errors, connector traits, memory backends
│   ├── krusta-testkit/     conformance suites every backend must pass
│   │   (phase 1+)
│   ├── krusta-agent/       Agent, tool loop, structured output, streaming
│   ├── krusta-macros/      #[tool] and friends (optional sugar)
│   ├── krusta-model-rig/   ModelProvider adapters over rig-core
│   ├── krusta-server/      Axum HTTP API v1, SSE
│   ├── krusta-cli/         krusta new | dev | build
│   ├── krusta-observe/     traces, evals, UI
│   └── krusta-<backend>/   krusta-store-postgres, krusta-cloudflare, krusta-daytona, ...
├── spec/                   language-neutral contract
│   ├── schemas/            JSON Schema, generated from krusta-core
│   └── openapi/v1.yaml     HTTP API
├── xtask/                  cargo xtask quality | schema
└── docs/rfcs/              this file
```

Dependency rule: **everything depends on `krusta-core`; `krusta-core` depends on nothing
from Krusta** and only on small, stable crates (`serde`, `serde_json`, `schemars`,
`thiserror`, `async-trait`, `futures-core`). Backends never depend on each other. Users
depend on `krusta` and turn on backends with Cargo features.

```text
            krusta (facade)
           /     |        \
  krusta-agent  krusta-server  krusta-store-postgres ...
           \     |        /
            krusta-core   <── krusta-testkit (tests only)
```

### Contracts and where they live

| Contract | Format | Source of truth | Consumers |
|---|---|---|---|
| Wire types (Message, Run, RunEvent, ErrorBody, ...) | JSON Schema 2020-12 | Rust types in `krusta-core`, exported by `cargo xtask schema` | Server, TS client, Go client, Cloud |
| HTTP API | OpenAPI 3.1 (`spec/openapi/v1.yaml`) | The YAML (draft); from phase 1 generated from `krusta-server` and diffed in CI | Generated clients |
| Streaming | SSE; each `data:` is one `EventEnvelope`, `id:` is its `seq` | `RunEvent` / `EventEnvelope` | All clients |
| Errors | `ErrorBody { code, message }`, `code` a stable `snake_case` enum, fixed HTTP status per code | `ErrorCode` | All clients |
| Traces | OTLP with OpenTelemetry GenAI conventions + `krusta.*` attributes | `trace::attr` | Observe, any OTel backend |
| Stored records | Same JSON as the wire types | Wire types | Backends in any language, Cloud |
| App manifest (phase 1) | JSON Schema | Rust type in `krusta-core` | `krusta build`, Cloud |

Rules that keep these contracts neutral:

1. **No Rust-only shapes on the wire.** No externally tagged enums (`{"Text": {...}}`); tagged
   unions always carry a `type` field. No `u128`, no `Duration` structs, no Rust paths.
   Integers that can exceed 2^53 (trace nanoseconds) travel as decimal strings.
2. **Generated, never hand-copied.** `spec/schemas/` is generated and CI fails on drift.
3. **Behaviour is specified as tests, not only code.** Each connector contract is a
   conformance suite (`krusta-testkit`) with the rules written in the trait docs. A Go
   backend or client reimplements those rules from the docs and can be checked against the
   same scenarios through the HTTP API.
4. **Versioned.** `WIRE_VERSION = "v1"` is independent from crate versions. Within `v1`:
   additive only (new optional fields, new variants of open enums). Clients ignore unknown
   fields and map unknown variants of open enums to their fallback (`unknown`, `other`,
   `custom`). `spec/README.md` lists which enums are open.
   Servers ignore unknown fields in request bodies too, except in query requests: the
   filter, query and aggregation types of RFC 0013 refuse a field they do not know with
   `invalid_input` naming it, because a condition the server drops widens the answer
   instead of failing (a misspelled `agant_id` would match every trace). Those types say
   so in their JSON Schema (`additionalProperties: false`). A client that sends a filter
   field added in a later `v1` server gets `invalid_input` from an older one, which is the
   answer it needs: the older server cannot apply that condition.
   One exception to the additive rule was made before v1 was first published: RFC 0011
   replaced the untagged `Owner` object (`{user_id, tenant_id}`) of `Run.owner` and
   `Thread.owner` with `Principal`, a tagged union, and added `tenant_id` to both records
   (read as `default` when absent). Stores still read owners of the earlier shape.
   A second exception to the additive rule, also before v1 was first published: the query
   requests of RFC 0013 were closed to unknown fields (above), so a body they accepted
   with a misspelled field now answers `invalid_input`.

### How Go fits later (no rework needed)

| Go piece | How it is built | Depends on |
|---|---|---|
| Go client (call agents, stream events, manage threads) | Generated from `spec/openapi/v1.yaml` + schemas, plus a thin SSE helper | Only `spec/` |
| Go tools called by Rust agents | A tool server over HTTP or MCP; the agent sees it as a `dyn Tool` | MCP (phase 1) |
| Go agents traced in Observe | OTLP with the same GenAI attributes | `trace::attr` conventions |
| Go backends (for example a Store in a Go service) | Implement the documented contract; verified by the HTTP-level conformance scenarios | Trait docs + `spec/` |
| A full native Go SDK (agents, workflows in Go) | Only if demand is proven. It would run its own engine but speak the same wire, store the same records and emit the same traces, so Observe and Cloud work unchanged | All of the above |

The trigger to start Go work is external demand (issues, users), measured after phase 1.

## Alternatives considered

- **Rust and Go in parallel now.** Rejected: halves velocity, doubles every RFC, and the
  protocol-first design already gives Go users a client.
- **Core in Rust exposed to Go via FFI (cgo).** Rejected for now: cgo complicates builds and
  cross-compilation for Go users, and async Rust across FFI is hard. Revisit only for
  CPU-heavy pieces.
- **Protobuf/gRPC as the contract.** Rejected for v1: the ecosystem we integrate with (MCP,
  OpenAI-compatible APIs, browsers, SSE) is JSON; OpenAPI + JSON Schema generate clients in
  every language. gRPC can be added later as a second transport for the same types.
- **Hand-written schemas as source of truth.** Rejected: two sources drift. Rust types are
  the source; schemas are generated and checked.

## Open questions

- Generate `openapi/v1.yaml` from `krusta-server` routes (`utoipa` or `aide`) in phase 1, or
  keep it hand-written with a CI test that validates server responses against it?
- Do we publish `spec/` as its own versioned package (npm, Go module) so clients can pin it?
