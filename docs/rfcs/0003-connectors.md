# RFC 0003: Connector traits

- Status: Proposed
- Phase: 0 (traits), 1+ (backends)

## Summary

Every kind of persistence or external capability sits behind one trait in
`krusta_core::connector`. Backends live in their own crates, are selected by Cargo
features and code (not config files), and must pass the trait's conformance suite in
`krusta-testkit`. The in-memory backends in `krusta_core::memory` are the reference.

## Traits

| Trait | Holds or does | Key rules |
|---|---|---|
| `ThreadStore` | threads and messages | works in one tenant (RFC 0011): `create_thread` in the thread's `tenant_id`, every other method in its `tenant` argument, and nothing crosses tenants, even with the same id; `get` returns `Option`; every field, `owner` and `tenant_id` included, reads back unchanged; `list_threads(tenant, resource, page)` newest first per resource, its `next_cursor` following the last thread returned (`Page::next_cursor`); `append_messages` atomic, `not_found` for missing thread; `delete_thread` idempotent and cascades; provided (default `unsupported`): `put_resource` and `get_resource(tenant, owner, id)` keep resources keyed by `(tenant, owner key, id)`, an empty owner key for no owner |
| `RunStore` | runs and checkpoints | works in one tenant like `ThreadStore`: `put_run` in the run's `tenant_id`, every other method in its `tenant` argument, checkpoints numbered per tenant and run; `put_run` upserts; `put_checkpoint` only accepts `seq = latest + 1` (0 first), else `conflict`; provided (default `unsupported`): `transition_run(tenant, id, from, to)` replaces atomically only from status `from` and returns whether it did, and `put`/`get`/`delete_queued_run(tenant, id, ..)` keep a store-only `QueuedRun` record (request and full `RequestContext`) per run, `delete` idempotent (RFC 0007); a `to` run or record whose tenant is not the `tenant` argument is `internal`, and nothing changes |
| `Store` | `ThreadStore + RunStore` | blanket impl; never implemented by hand |
| `Cache` | short-lived bytes with TTL | `CacheExt` adds typed JSON helpers; `TenantCache` prefixes every key with the tenant (`tenant/key`, RFC 0011) |
| `VectorStore` | embeddings | every method takes the tenant first, and an index name is unique per tenant (RFC 0011); `Filter` subset: right matches or `unsupported`, never different matches; `Eq`, `In`, `And` supported everywhere (a backend may reject forms it cannot express), `Or`/`Not` may be `unsupported`; higher score = more similar for every metric; a write may show in `query` only after a delay on an eventually consistent backend (Vectorize), which documents the delay |
| `BlobStore` | files | every method takes the tenant first, and a key is unique per tenant (`BlobMeta::key` is returned without it); keys are `BlobKey`s (validated `/` paths, RFC 0012); `list` by prefix in key order |
| `Queue` | background jobs | at-least-once; leases with visibility timeout, matched on job id, token and queue; handlers must be idempotent; `TenantQueue` prefixes every queue name with the tenant and returns jobs with the name as given |
| `SandboxProvider` / `Sandbox` | isolated code execution | commands are argv, never a shell string; `destroy` idempotent |
| `ModelProvider` / `EmbeddingModel` | models | Krusta-owned types in front of `rig-core`; a stream ends with one `Finish`, or with one `Err` item and no `Finish` when it fails part-way; `embed` returns one vector per input, in input order; default `stream` replays `generate` |
| `TraceExporter` | sending spans | one batch per run, bounded time, no endless retries |
| `EventExporter` | sending observability events (RFC 0015) | one attempt per call, the pipeline retries what `Error::is_retryable` allows; accepts `span_ended` without a start and skips unknown events; `shutdown` twice succeeds and `export` after it is `conflict`; `TraceExporterAdapter` turns any `TraceExporter` into one |
| `AuditSink` | the audit log (RFC 0011) | `record` only appends (recording twice keeps both) and refuses events with an `unknown` value (`invalid_input`); `list(tenant, page)` returns only that tenant's events, oldest first in record order, a cursor that does not decode is `invalid_input` and no cursor reaches another tenant's events; a write-only sink answers `list` with `unsupported` |

The complete signatures are in `crates/krusta-core/src/connector/`; the rustdoc of each
trait is normative.

## Why these shapes

- **Small traits, composed.** `Store = ThreadStore + RunStore` lets a backend that only
  stores runs (for example a queue-backed workflow engine) implement half, and lets apps
  mix backends.
- **Optimistic concurrency on checkpoints.** The `seq = latest + 1` rule is what makes
  durable workflows safe with several workers: two workers resuming the same run cannot
  both write step N+1. Postgres implements it with a unique key on `(run_id, seq)`; D1 and
  DynamoDB with conditional writes.
- **Bytes at the bottom, types on top.** `Cache` and `BlobStore` move bytes so any backend
  fits; typed helpers are extension traits.
- **Model provider owned by Krusta.** `rig-core` is 0.x and changes often; our trait keeps
  that churn out of user code.

## Conformance

`krusta-testkit` exposes one module per trait with `run_all(factory)` plus each check as its
own function. Backend crates call it from their tests:

```rust
#[tokio::test]
async fn postgres_store_conforms() {
    krusta_testkit::store::run_all(|| test_postgres_store()).await;
}
```

Phase 0 ships suites for `Store` and `Cache`, checked against the memory backends. Suites
for the other traits arrive with their first real backend.
The `Store` suite includes `tenant_isolation_checks`: the same thread and run ids written
into two tenants never cross, and a write whose record carries another tenant than its
`tenant` argument is `internal`. A backend that cannot keep the tenant yet answers writes
in any tenant but `default` with `unsupported` (`krusta_core::connector::ensure_local_tenant`)
and reads there as empty; the checks then pass without checking more (RFC 0011, order of
work, step 4).
`krusta_testkit::model` and `krusta_testkit::embedding` check `ModelProvider` and
`EmbeddingModel`; `krusta-model-rig` runs them over a faked HTTP transport.
`krusta_testkit::trace` checks `TraceExporter` (an exporter is write-only, so the suite
checks what every exporter must accept: empty batches, every span kind and status, one
trace split over two batches, `shutdown` twice); `krusta-otlp` runs it against a fake OTLP
collector and checks the requests it received itself, and `krusta-core` runs it against
`StoreExporter` over `MemoryTraceStore` (RFC 0013).
`krusta_testkit::observe` checks `EventExporter` the same way (span events of a run, an
end or an update without a start, unknown events, `flush`, `shutdown` then `conflict`);
`krusta-testkit` runs it against `TraceExporterAdapter`.
`krusta_testkit::audit` checks `AuditSink` (append only, unknown values refused, tenants
never cross on any page, record order over pages, broken cursors) against
`MemoryAuditSink`; for a write-only sink it checks `record`, and that `list` stays `unsupported`.

### OTLP exporter (`krusta-otlp`)

`krusta-otlp` (feature `otlp` of `krusta`) implements `TraceExporter` over OTLP/HTTP with
JSON bodies, so any OpenTelemetry Collector or OTLP backend receives Krusta's spans:

- **Encoding.** One `ExportTraceServiceRequest` per `export` call, every span under one
  resource (`service.name`, user resource attributes, `telemetry.sdk.*`) and one scope
  (`krusta`). Ids are hex strings and timestamps decimal strings, as the OTLP/JSON mapping
  asks. `SpanKind::Model` becomes `CLIENT` (a call to a remote provider, as in the GenAI
  semantic conventions); every other kind is `INTERNAL`. Attributes keep their JSON type
  (`stringValue`, `boolValue`, `intValue`, `doubleValue`, `arrayValue`, `kvlistValue`);
  `null` has no OTLP value and is left out.
- **Configuration.** A builder (endpoint, headers, timeout, connect timeout, service name,
  resource attributes; `build()` returns `invalid_input` for invalid settings) or the
  standard variables `OTEL_EXPORTER_OTLP_(TRACES_)ENDPOINT`, `_HEADERS`, `_TIMEOUT`,
  `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES`. A `_PROTOCOL` other than `http/json`
  or a `_COMPRESSION` other than `none` is `unsupported`, never silently ignored.
- **Limits.** Request timeout 10 s and connect timeout 2 s by default; at most 64 KiB of
  the response body is read, then discarded; redirects are not followed. Header values are
  marked sensitive and never appear in `Debug` output or errors.
- **Deliberate differences from the OpenTelemetry specification.** No retries: the agent
  awaits the export at the end of each run (RFC 0004), so retrying with backoff would delay
  runs while the collector is down; a background batching exporter that retries can wrap
  this one. An invalid variable is an error instead of being warned about and ignored, and
  a timeout of `0` is rejected instead of meaning "no limit" (rules 30 and 32).
- **No new dependency.** It uses `reqwest` (already in the workspace) and serde; the
  `opentelemetry` crates would add a second span model and an SDK pipeline for what is one
  JSON request.

Open: a 2xx response with `partialSuccess.rejectedSpans` counts as success today;
protobuf and gRPC transports, gzip, TLS client certificates
(`OTEL_EXPORTER_OTLP_CERTIFICATE` and friends) and vendor presets can be added to the
builder without changing the trait.

## Open questions

- Transactions across `ThreadStore` and `RunStore` (append messages + update run
  atomically): needed for phase 4 durability, or is the checkpoint rule enough?
- Should `Queue` expose scheduled jobs (`run_at`) as a capability flag, since not every
  backend supports delays natively?
