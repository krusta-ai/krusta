# Krusta wire contract (`v1`)

Everything a program needs to talk to a Krusta server, in a language-neutral form. This is
the contract that keeps the Rust SDK, the TypeScript client, Krusta Cloud and a future Go
SDK compatible. See [RFC 0001](../docs/rfcs/0001-architecture-and-contracts.md).

| Path | What | Source of truth |
|---|---|---|
| `schemas/*.schema.json` | JSON Schema (2020-12) of every wire type | Generated from `krusta-core` by `cargo xtask schema` |
| `openapi/v1.yaml` | HTTP API (OpenAPI 3.1), references the schemas | Hand-written (RFC 0006, Accepted), linted by Redocly (`cargo xtask quality`, check `openapi`) |

Rules:

- Never edit `schemas/` by hand. Change the Rust type, run `cargo xtask schema`, commit both.
  CI (`cargo xtask quality`) fails if they differ.
- Field names are `snake_case`. Enums are `snake_case` strings. Tagged unions use a `type`
  field. The one exception is the vector `Filter`, tagged by `op`, because it is an
  expression tree, not a record.
- Timestamps are integers: milliseconds since the Unix epoch, UTC. Trace times are
  nanoseconds, as in OpenTelemetry, sent as **decimal strings** (`"1733000000000000001"`),
  because they exceed 2^53 and a JSON number would lose precision in JavaScript. OTLP/JSON
  does the same.
- Adding an optional field, or a variant to an *open* enum, is a minor change. Open enums
  are `ErrorCode`, `FinishReason`, `SpanKind`, `ContentPart`, `RunEvent`, `RunTarget`,
  `HealthStatus`, `Principal`, `AuditAction`, `AuditTarget` and `AccessDecision`: each has
  a fallback (`unknown`, `other` or `custom`), and clients must map any value they do not
  know to it instead of failing. The schemas list the values known to this version.
  Other enums (`RunStatus`, `Role`, `MediaSource`, ...) are closed: a new value there,
  like removing or renaming anything, requires `v2`.
- Clients must ignore unknown fields. Servers ignore unknown fields in request bodies,
  except in the trace and span query requests (`TraceQueryRequest`, `SpanQueryRequest`,
  `AggregateQuery` and the filters inside them), which answer `invalid_input` naming the
  field: a condition the server dropped would widen the answer. Their schemas say
  `additionalProperties: false`. `GET /v1/traces` refuses unknown query parameters too.
