# Krusta wire contract (`v1`)

Everything a program needs to talk to a Krusta server, in a language-neutral form. This is
the contract that keeps the Rust SDK, the TypeScript client, Krusta Cloud and a future Go
SDK compatible. See [RFC 0001](../docs/rfcs/0001-architecture-and-contracts.md).

| Path | What | Source of truth |
|---|---|---|
| `schemas/*.schema.json` | JSON Schema (2020-12) of every wire type | Generated from `krusta-core` by `cargo xtask schema` |
| `openapi/v1.yaml` | HTTP API (OpenAPI 3.1), references the schemas | Hand-written, status: **draft** |

Rules:

- Never edit `schemas/` by hand. Change the Rust type, run `cargo xtask schema`, commit both.
  CI (`cargo xtask quality`) fails if they differ.
- Field names are `snake_case`. Enums are `snake_case` strings. Tagged unions use a `type`
  field (`kind` or `op` where `type` would be ambiguous).
- Timestamps are integers: milliseconds since the Unix epoch, UTC. Trace times are
  nanoseconds, as in OpenTelemetry.
- Adding an optional field or an enum variant is a minor change. Clients must ignore unknown
  fields and handle unknown variants. Removing or renaming anything requires `v2`.
