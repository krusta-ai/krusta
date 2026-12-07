# RFC 0013: Observe store and trace queries

- Status: Proposed
- Phase: 3
- Issues: #54, #440, #57, #61, #60

## Summary

Krusta Observe keeps traces in a durable, tenant-scoped store and answers three kinds of
questions about them: "show me this trace", "which traces or spans match these
conditions" and "how many, how slow, how many tokens, grouped by what, over time".

- **`TraceStore`** is a new connector trait in `krusta-core`. It writes spans keyed by
  `(tenant_id, trace_id, span_id)`, keeps one summary row per trace, reads a trace,
  queries traces and spans with typed filters and cursor paging, aggregates spans into
  measures grouped by dimensions and time buckets, and prunes old traces.
- **`MemoryTraceStore`** (in `krusta-core`, replacing `krusta_server::MemoryTraces`),
  **SQLite** and **Postgres** implement it, checked by `krusta_testkit::trace_store`.
  ClickHouse (#60) follows in its own crate with the same suite.
- **`StoreExporter`** turns any `TraceStore` into a `TraceExporter`, so agents write to
  the store the way they write to OTLP today.
- **HTTP, client, CLI and MCP** read through the same types: `POST /v1/traces/query`,
  `POST /v1/spans/query`, `POST /v1/traces/aggregate`, the matching `krusta-client`
  methods, `krusta traces` in the CLI and the Observe MCP tools.
- Logs, metrics, scores, feedback and datasets get their own traits in their own RFCs
  (0015, 0016, 0017). They follow the conventions of this RFC (tenant argument, filters,
  `Page`, retention) and reuse its shared types (`TimeRange`, `AttributeFilter`,
  `Aggregation`, `RetentionPolicy`).

## Motivation

- Traces live only in memory today (`MemoryTraces`, a ring buffer of 1000 traces in
  `krusta-server`). A restart loses them, and a production server cannot keep enough of
  them to be useful.
- `TraceQuery` lists by agent only. Users need to find "the failed runs of agent X with
  model Y in the last hour" (#440), dashboards need cost, error rate and latency by agent
  and model (#57), and coding agents need the failing trace of a run (#61).
- `TraceQuery` takes no tenant: the server filters each trace on `krusta.tenant.id` after
  reading it (RFC 0006, "Traces"). With a durable store shared by many tenants, the
  tenant has to be part of the key, as for every other store (RFC 0011).
- Listing a page of traces calls `get_trace` once per trace to learn its run ids for the
  ownership check (RFC 0006 open question). A summary that carries the run ids removes
  those reads.

## Design (complete types)

### Where things live

| Item | Crate |
|---|---|
| `TraceStore`, `StoreExporter`, query and aggregation types | `krusta-core` (`connector::trace`, `observe`) |
| `MemoryTraceStore` | `krusta-core` (`memory`) |
| SQLite and Postgres implementations | `krusta-sqlite`, `krusta-postgres` (existing features) |
| Conformance suite | `krusta-testkit::trace_store` |
| Routes | `krusta-server` (`traces.rs`) |
| Client methods | `krusta-client` |
| `krusta traces` | `krusta-cli` |
| Observe MCP tools | `krusta-server` (behind the existing `mcp` support), see "MCP" |
| ClickHouse | `krusta-clickhouse` (#60, new crate, dependency needs approval) |

All wire types below derive `Serialize`, `Deserialize`, `JsonSchema`, `Debug`, `Clone`,
and live in `krusta_core::observe`, re-exported by the facade.

### Shared types

```rust
/// A half-open time range `[start, end)` on span start times.
///
/// Both ends are required on aggregations (an unbounded aggregation would scan the whole
/// store) and optional on queries.
pub struct TimeRange {
    /// Inclusive start.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_unix_nano: Option<UnixNanos>,
    /// Exclusive end.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_unix_nano: Option<UnixNanos>,
}

/// An attribute key: 1 to 256 bytes of `[A-Za-z0-9_.-]`. Built with `TryFrom<&str>` /
/// `TryFrom<String>`. Keys are flat (`gen_ai.usage.input_tokens` is one key, not a path):
/// SQL backends bind the key as a parameter and read it with the quoted form
/// (`json_extract(attributes, '$."' || ?1 || '"')` in SQLite, `attributes -> $1` in
/// Postgres), never interpolated into the query text.
pub struct AttributeKey(String);

/// A condition on one span attribute.
pub struct AttributeFilter {
    /// The attribute.
    pub key: AttributeKey,
    /// The condition.
    pub op: FilterOp,
}

/// A condition on a value. Tagged with `type`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FilterOp {
    /// The attribute is present.
    Exists,
    /// The attribute is absent.
    Missing,
    /// Equal to a string, number or boolean.
    Eq { value: ScalarValue },
    /// Present and not equal.
    Ne { value: ScalarValue },
    /// Equal to one of 1 to 100 values.
    In { values: Vec<ScalarValue> },
    /// Numeric comparisons; the attribute must be a number.
    Gt { value: f64 },
    Gte { value: f64 },
    Lt { value: f64 },
    Lte { value: f64 },
    /// The string attribute contains the text (case-sensitive, 1 to 256 bytes; `instr` in
    /// SQLite and `strpos` in Postgres, not `LIKE`, so `%` and `_` are plain characters).
    Contains { text: String },
}

/// A span duration in nanoseconds, a decimal string on the wire like [`UnixNanos`] (a
/// `u64` does not fit a JSON number in JavaScript), with the same hand-written
/// `Serialize`, `Deserialize` and `JsonSchema`. A new type, so a duration is never
/// passed where a point in time is expected.
pub struct DurationNanos(pub u64);

/// A JSON scalar: the values an attribute filter can compare with. In filters a string
/// holds 1 to 256 bytes, checked when the filter is built; values in results
/// (`AggregateRow.group`) are not capped. Numbers compare as `f64` in every backend, so
/// `1` equals `1.0`.
#[serde(untagged)]
pub enum ScalarValue {
    Bool(bool),
    Number(serde_json::Number),
    String(String),
}
```

Comparisons are type-strict: `Eq { value: "1" }` does not match the number `1`, and
`"true"` does not match the boolean (Postgres compares `jsonb` values with `->`, SQLite
checks `json_type` first). Numeric comparisons skip spans whose attribute is not a number.

The request-only enums of this RFC (`FilterOp`, `StatusFilter`, `Dimension`, `Measure`,
`NumericAgg`) have no `#[serde(other)]` fallback, on purpose: they are only read by the
server, and a variant the server does not know must fail with `invalid_input`, not match
everything or measure nothing. Enums the server sends back grow with a fallback as usual.

### Trace and span filters

```rust
/// Status of a span, as a filter value.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StatusFilter { Unset, Ok, Error }

/// Conditions on spans. Every set field must hold (AND). Empty matches every span.
pub struct SpanFilter {
    #[serde(default)]
    pub time: TimeRange,
    /// Any of up to 16 kinds; empty means any kind. A kind name the server does not
    /// know is rejected with `invalid_input` while the filter is read; `custom` itself is
    /// accepted. `SpanKind` reads unknown names as `Custom`, so the field is read with a
    /// `deserialize_with` function that reads each name through serde and refuses one
    /// that comes back as a different kind; the JSON Schema lists the known kinds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<SpanKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<StatusFilter>,
    /// Exact span name, 1 to 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    /// Shortcuts for `gen_ai.agent.name`, `gen_ai.request.model`, `gen_ai.provider.name`,
    /// `gen_ai.tool.name`, `krusta.run.id` and `gen_ai.conversation.id`; stored as
    /// columns. `model` and `provider` are plain strings because Krusta has no model or
    /// provider newtype (model names are free-form, chosen by the provider); they are
    /// limited to 256 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<AgentId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<ToolName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Minimum duration in nanoseconds (decimal string, as span times).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_duration_nano: Option<DurationNanos>,
    /// At most 20 attribute conditions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attributes: Vec<AttributeFilter>,
}

/// Conditions on traces. A trace matches when its root span matches `root` and, when
/// `has_span` is set, at least one of its spans matches it.
pub struct TraceFilter {
    /// Conditions on the root span: the span named by `krusta_traces.root_span_id`. Every
    /// field of `SpanFilter` applies to that one span; backends join `krusta_spans` on
    /// `(tenant_id, trace_id, root_span_id)` for the fields the summary does not hold.
    /// `root.run_id` matches the root span's own run, not other runs in the trace (use
    /// `has_span` for "any span of run X").
    #[serde(default)]
    pub root: SpanFilter,
    /// A condition some span of the trace must meet, for "traces where a tool failed".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_span: Option<SpanFilter>,
}
```

Filters validate once, in `TryFrom` of their wire form (rule 32), through small
validated types: `FilterText` (1 to 256 bytes) for every string in a filter,
`BoundedVec<T, MIN, MAX>` for every list with a length limit, `Percentile` (1 to 99),
`TimeRange::new` for the order of its ends, and `AggregateQuery` (private fields, built
with `new` and `with_*` setters or read from JSON) for the limits that span fields: too many attribute
conditions, an empty `In`, an inverted time range or an unknown key format answer
`invalid_input` before the store is called.

Every request type of this RFC is closed to unknown fields: `SpanFilter`, `TraceFilter`,
`TimeRange`, `AttributeFilter`, `FilterOp`, `NumericAgg`, `Dimension`, `Measure`,
`AggregateQuery`, `TraceQueryRequest` and `SpanQueryRequest` refuse a key they do not
know with `invalid_input` naming it (``unknown field `agant_id` ``), at any depth, in one
place for the server, the client and the MCP tools (rule 32). An ignored condition would
widen the query instead of failing: `{"root": {"agant_id": "support"}}` would match
every trace. Structs carry `#[serde(deny_unknown_fields)]` (on the wire form for
`TimeRange` and `AggregateQuery`, which are read through it). Serde does not apply it to
the unit variants of an internally tagged enum (`{"type": "exists", "value": 1}` reads as
`Exists`), so the four tagged enums are read through a function that writes the value
back and refuses a key it does not hold. No request type uses `#[serde(flatten)]`, which
`deny_unknown_fields` does not support. The JSON Schemas say `additionalProperties:
false` for each of these objects. Result types (`TraceSummary`, `AggregateResult`, ...)
stay open: clients ignore fields they do not know (RFC 0001). `GET /v1/traces` refuses an
unknown query parameter (`?agant_id=support`) the same way.

RFC 0014 adds `tags`, `metadata`, `outcome` and `stop_reason` to `SpanRecord`. When it
lands they become `SpanFilter` fields (`tags`: all of these tags; `outcome`: any of these;
`metadata`: a list of `AttributeFilter` whose keys name metadata entries) and `Dimension`
variants (`Outcome`, `StopReason`, `Metadata { key }`), additive within `v1`. The store
keeps `tags` and `metadata` as JSON columns beside `attributes`, and `outcome` and
`stop_reason` as indexed columns.

### Trace summary

`TraceSummary` (RFC 0006) gains optional fields, additive within `v1`:

```rust
pub struct TraceSummary {
    // existing: trace_id, name, start/end_time_unix_nano, status, span_count, agent_id, run_id
    /// Every run named by a `krusta.run.id` attribute in the trace, root run first, at
    /// most 64. Lets the server check ownership without reading the spans.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_ids: Vec<RunId>,
    /// `false` when `run_ids` is not the full list: more than 64 runs, or a
    /// `krusta.run.id` value that is not a valid `RunId`. The server then falls back to
    /// reading the trace (`get_trace`) and applies the RFC 0006 rule to every span, so
    /// a partial list never grants access. Absent on the wire means `true`.
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    pub run_ids_complete: bool,
    /// Thread of the root span (`gen_ai.conversation.id`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    /// Spans with status `error`.
    #[serde(default)]
    pub error_count: u32,
    /// Sums over the `model` spans only: agent spans repeat their run's total.
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
}
```

The root is chosen as `MemoryTraces` does today: the earliest span without a parent, or
the earliest span when every span has one; on a tie the first span written stays.

### `TraceStore`

```rust
/// Durable trace storage: writes spans, reads and queries them, aggregates and prunes.
///
/// # Contract (checked by `krusta_testkit::trace_store::run_all`)
///
/// - Every read takes a tenant and never returns a span of another tenant, even with the
///   same trace id. The suite writes the same ids into two tenants.
/// - `write_spans` fails with `internal` and writes nothing when a span carries a
///   `krusta.tenant.id` attribute that differs from `tenant`, is not a string or is not a
///   valid `TenantId`, as every tenant mismatch on a write in RFC 0011: the callers are
///   Krusta's own code (`StoreExporter`, the ingestion route, which sets the attribute
///   from the authenticated caller first). A span without it is stored under `tenant`.
/// - `write_spans` takes at most 10 000 spans per call (`invalid_input` above).
/// - Writing a span whose `(tenant, trace_id, span_id)` exists replaces it (retries and
///   late updates are idempotent), and the trace summary reflects the new span.
/// - One trace may arrive over several writes; the summary always reflects every span
///   written so far.
/// - `get_trace` returns `Ok(None)` for unknown ids and spans ordered by start time, then
///   span id.
/// - `query_traces` orders by root start time, newest first, then trace id; `query_spans`
///   by start time, newest first, then trace id and span id. Cursors are opaque, survive
///   writes between two pages, and a malformed cursor or one of the wrong kind answers
///   `invalid_input`.
/// - `aggregate` requires both ends of `query.time`; answers `unsupported` by default.
/// - `prune` deletes whole traces whose root started before `before`, at most `limit`
///   per call, and returns how many it deleted.
#[async_trait]
pub trait TraceStore: Send + Sync {
    /// Writes a batch of spans of one tenant.
    async fn write_spans(&self, tenant: &TenantId, spans: &[SpanRecord]) -> Result<()>;

    /// Reads every span of a trace.
    async fn get_trace(&self, tenant: &TenantId, trace_id: &TraceId)
        -> Result<Option<TraceDetail>>;

    /// Lists trace summaries that match `filter`.
    async fn query_traces(
        &self,
        tenant: &TenantId,
        filter: &TraceFilter,
        page: &PageRequest,
    ) -> Result<Page<TraceSummary>>;

    /// Lists spans that match `filter`, across traces.
    async fn query_spans(
        &self,
        tenant: &TenantId,
        filter: &SpanFilter,
        page: &PageRequest,
    ) -> Result<Page<SpanRecord>>;

    /// Aggregates spans. Stores that cannot aggregate keep the default.
    async fn aggregate(&self, tenant: &TenantId, query: &AggregateQuery)
        -> Result<AggregateResult> {
        let _ = (tenant, query);
        Err(Error::unsupported("this trace store cannot aggregate"))
    }

    /// Deletes up to `limit` traces of any tenant whose root started before `before`.
    async fn prune(&self, before: UnixNanos, limit: u32) -> Result<u64>;
}
```

The tenant is an argument, not read from the spans, because spans from outside the
process (OTLP ingestion, #55) must be stored under the authenticated caller's tenant
whatever their attributes say. The ingestion route therefore removes or overwrites
`krusta.tenant.id` before writing.

Size limits (rule 30, data written by our own agent or by an authenticated caller):
backends write in chunks of at most 500 spans per statement; `query_spans` and
`query_traces` return at most `MAX_PAGE_SIZE` items; `get_trace` returns at most 10 000
spans (the same cap `MemoryTraces` has) and sets `TraceDetail.truncated` (new optional
field, default `false`) when it cut the trace.

### Cursors

The trace cursor (`<root start ns>:<trace id>`) and the span cursor
(`<start ns>:<trace id>:<span id>`) are keyset cursors, defined once in
`krusta_core::page` beside `ThreadCursor` and used by every backend (rule 34). A
malformed cursor, or one of the wrong kind (a trace cursor given to `query_spans`),
answers `invalid_input`. Cursors do not record the filter: a cursor reused with another
filter pages that filter from the cursor's position, which is harmless.

A trace's root can change when an earlier span without a parent arrives late, which
moves the trace's sort key. Paging during such a write may then repeat or skip that
trace once; listings are not snapshots, as for threads.

### Shared semantics

The meaning of every filter, the summary and every aggregation is written once, in Rust,
in `krusta_core::observe` (rule 34): `SpanFilter::matches`, `TraceFilter::matches`,
`trace_root`, `summarize`, `aggregate` and `check_write`. `MemoryTraceStore` calls them;
SQL backends compute the same in SQL, and `krusta_testkit::trace_store` compares their
aggregations with `aggregate` over the same spans.

The summary takes `agent_id` and `run_id` from the root, or when the root has none from
the earliest span (by start time, then span id) that has one; `thread_id` from the root
only. `run_ids` lists the root's run first, then the others by start time.

`MemoryTraceStore` keeps the latest 1000 traces by default (`MemoryTraceStore::new(n)`
for another bound) across all tenants, and at most 10 000 spans per trace; a span beyond
that is dropped and the trace is returned with `truncated`.

### `StoreExporter`

```rust
/// A [`TraceExporter`] that writes to a [`TraceStore`]: groups each batch by the
/// `krusta.tenant.id` attribute of its spans (`default` when absent) and writes each
/// group under its tenant. A span whose attribute is not a string or not a valid
/// `TenantId` fails the export with `backend` (the agent wrote it, so the data is bad,
/// not the caller's input) and nothing of the batch is written.
/// `Debug` is written by hand (it prints the type name only), because `dyn TraceStore`
/// is not `Debug`.
pub struct StoreExporter<S: ?Sized> { store: Arc<S> }

impl<S: TraceStore + ?Sized> StoreExporter<S> {
    pub fn new(store: Arc<S>) -> Self;
}
```

Agents export one batch per run, so a batch is one tenant in practice; grouping keeps
the contract simple for any caller.

### Aggregation

```rust
/// What to aggregate: spans matching `filter` in `time`, grouped by `group_by`, measured
/// by `measures`, optionally split into time buckets.
pub struct AggregateQuery {
    /// Required on both ends; at most 400 days long. `filter.time` must be empty
    /// (`invalid_input` otherwise), so there is one range to reason about.
    pub time: TimeRange,
    #[serde(default)]
    pub filter: SpanFilter,
    /// 0 to 3 dimensions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<Dimension>,
    /// 1 to 10 measures.
    pub measures: Vec<Measure>,
    /// Bucket width in milliseconds (1 second to 31 days). Absent: one bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_ms: Option<u64>,
    /// Groups returned at most, by the first measure descending (1 to 1000, default 100).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// A grouping key. Tagged with `type`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Dimension {
    Agent,
    Model,
    Provider,
    Tool,
    Kind,
    Status,
    Name,
    /// Any string, number or boolean attribute; other values group as `null`.
    Attribute { key: AttributeKey },
}

/// A number computed over the spans of a group. Tagged with `type`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Measure {
    /// Spans in the group.
    Count,
    /// Spans with status `error`.
    ErrorCount,
    /// Span duration in nanoseconds.
    Duration { agg: NumericAgg },
    /// `gen_ai.usage.input_tokens` and `.output_tokens` over `model` spans only.
    InputTokens { agg: NumericAgg },
    OutputTokens { agg: NumericAgg },
    /// Any numeric attribute (cost, time to first token, ...); spans without it are
    /// left out of this measure.
    Attribute { key: AttributeKey, agg: NumericAgg },
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum NumericAgg {
    Sum,
    Avg,
    Min,
    Max,
    /// Nearest-rank percentile, 1 to 99.
    Percentile { p: u8 },
}

pub struct AggregateResult {
    /// One row per group and bucket, ordered by bucket start, then by the first measure
    /// descending.
    pub rows: Vec<AggregateRow>,
    /// `true` when groups beyond `limit` were left out.
    #[serde(default)]
    pub truncated: bool,
}

pub struct AggregateRow {
    /// Bucket start in milliseconds; absent without `bucket_ms`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_start_ms: Option<i64>,
    /// One value per `group_by` entry, in order; `null` when the span has no value.
    /// `GroupValue` is `ScalarValue` without the 256-byte cap of filter strings.
    pub group: Vec<Option<GroupValue>>,
    /// One value per measure, in order; `null` when no span had a value.
    pub values: Vec<Option<f64>>,
}
```

Buckets are aligned at multiples of `bucket_ms` since the Unix epoch (UTC), not at
`time.start`, so the same span lands in the same bucket whatever range is asked;
`bucket_start_ms` is that multiple. The first and last buckets may be partial.

Buckets and groups multiply: a query that could produce more than 10 000 rows (buckets
times `limit`) answers `invalid_input` before running.

Groups are formed by value: numbers that are equal as `f64` (`1` and `1.0`) are one
group, while a number and a string (`1` and `"1"`) are two. A number group is written as
an integer when it is integral and below 9e15 in magnitude, and as its `f64` otherwise
(`GroupValue::number`, which every backend uses). Among groups tied on the
first measure the order is up to the backend, including which tied groups make the
`limit`; the conformance suite compares tied rows without regard to their order.

`limit` picks the top groups over the whole time range (by the first measure), then
splits those groups into buckets, so a group is either in every bucket or in none. SQL
backends do it in two passes: the top groups first, then the bucketed query restricted
to them. `krusta_core::observe::sql` runs the passes, reads the group keys back and
orders the rows, so each backend only writes the query.

Percentiles are nearest rank in every backend, never computed by loading spans into
Rust: Postgres and SQLite rank inside the query with `ROW_NUMBER()` and
`COUNT(*) OVER (PARTITION BY group, bucket)` and take the value at the integer rank
`(p * n + 99) / 100` (SQLite 3.25 or later, which the bundled library is). Postgres does
not use `percentile_disc`: its fraction is a `float8`, so `0.07 * 100` is just above 7
and picks the 8th value of 100. `MemoryTraceStore` holds a bounded number of spans by
construction (its capacity), so sorting them in memory is bounded too. The suite checks
that the three backends give the same numbers on the same fixture.

Cost (#57) is a measure over an attribute: the model span gets a
`krusta.usage.cost_usd` attribute, estimated when the span is recorded from a documented
`PriceTable` (provider, model, price per million input, output, cache read and cache
write tokens) given to the agent or the server. A model missing from the table records
no cost, never zero. `PriceTable` and its defaults belong to the implementation PR of #57
and are added to this RFC there (rule 36).

### Retention

```rust
/// How long traces are kept. A configuration type, not a wire type, so it holds a
/// `std::time::Duration`; if it ever goes on the wire it does as `max_age_ms: u64`.
/// Built with `RetentionPolicy::new(max_age)`, which answers `invalid_input` for zero.
pub struct RetentionPolicy {
    max_age: Duration,
}
```

The server runs `prune` in a background task every 10 minutes when a policy is set,
`limit` 1000 per call, until a call deletes fewer than `limit`. Each call waits at most
the trace query timeout; a failed round is logged and retried next round. The task runs
while `Server::serve` (or `serve_with_shutdown`) runs and stops when the shutdown starts;
an app that only embeds `Server::router` calls `prune` itself. Retention applies to all
tenants alike in this phase; per-tenant retention waits for tenant quotas (RFC 0011,
Phase 4).

### Storage layout (SQLite and Postgres)

Two tables, created by a new migration in each backend, `tenant_id` first in every key:

- `krusta_spans(tenant_id, trace_id, span_id, seq, parent_span_id, name, kind, status,
  start_ns, end_ns, duration_ns, agent_id, model, provider, tool, run_id, thread_id,
  project_id, input_tokens, output_tokens, attributes, record)`, primary key
  `(tenant_id, trace_id, span_id)`, indexes on `(tenant_id, start_ns DESC, trace_id,
  span_id)`, `(tenant_id, agent_id, start_ns)`, `(tenant_id, model, start_ns)` and
  `(tenant_id, run_id)`. `record` is the whole `SpanRecord` as JSON and is what reads
  return; the other columns copy its fields for filters, sorts and aggregation. `seq`
  numbers the spans of a trace in the order they were first written (a rewrite keeps it),
  which the root tie rule needs. `attributes` is `jsonb` in Postgres and JSON text in
  SQLite; attribute filters read values with `->` (type-strict `jsonb`) in Postgres and
  `json_extract` plus `json_type` in SQLite, as in "Shared types".
- `krusta_traces(tenant_id, trace_id, root_span_id, start_ns, summary, truncated)`,
  primary key `(tenant_id, trace_id)`, indexes on `(tenant_id, start_ns DESC, trace_id)`
  and on `(start_ns, tenant_id, trace_id)` for `prune`, which crosses tenants. `summary` is the
  `TraceSummary` as JSON, computed with `krusta_core::observe::summarize` over the
  trace's spans in `seq` order, so every backend applies the same summary rules;
  `start_ns` is the root's start (the sort and cursor key). `truncated` is set once a new
  span was dropped because the trace already held `MAX_TRACE_SPANS`, and never cleared.

In Postgres the two tables are their own schema component (`trace`, versioned in
`krusta_schema_versions` apart from `store`), migrated by `PostgresStore::migrate` after
the store tables and published as `krusta_postgres::schema::TRACE`. `record` is `json`
(read back exactly as written; `jsonb` would rewrite numbers), `attributes` and `summary`
are `jsonb`, and the id columns use `COLLATE "C"` so ties sort byte by byte, as in Rust,
whatever the database's default collation. A write first creates or locks each trace's
`krusta_traces` row, in trace id order, before it reads `seq` and recomputes the summary:
writers of one trace are serialized and never deadlock, `prune` skips traces being
written (`FOR UPDATE SKIP LOCKED`), and no lock is taken in the shared lock table. Spans
are upserted in statements of at most 500 rows. Postgres cannot store a NUL character in
text or `jsonb`: a span holding one answers `unsupported`, and a filter value holding
one matches nothing.

`write_spans` upserts the spans and recomputes the summary of each touched trace in the
same transaction. Times are stored as signed 64-bit integers (Postgres has no unsigned);
a span time above `i64::MAX` nanoseconds (year 2262) answers `invalid_input`, and
`TimeRange` and `DurationNanos` refuse values above it, so queries agree on every backend.

A `has_span` filter is an `EXISTS` subquery on `krusta_spans` for the same tenant and
trace.

### HTTP routes

Additive within `v1`, described in the OpenAPI spec:

| Route | Body | Answer |
|---|---|---|
| `GET /v1/traces` | query: `agent_id`, `status`, `run_id`, `thread_id`, `start`, `end`, `limit`, `cursor` | `Page<TraceSummary>` |
| `POST /v1/traces/query` | `TraceQueryRequest`: `{ "filter": TraceFilter, "limit", "cursor" }` | `Page<TraceSummary>` |
| `GET /v1/traces/{trace_id}` | | `TraceDetail` |
| `POST /v1/spans/query` | `SpanQueryRequest`: `{ "filter": SpanFilter, "limit", "cursor" }` | `Page<SpanRecord>` |
| `POST /v1/traces/aggregate` | `AggregateQuery` | `AggregateResult` |

On `GET /v1/traces`, every parameter is a condition on the root span (`TraceFilter.root`):
`start` and `end` are root start times in nanoseconds since the
epoch (decimal, as `TimeRange`), `status` is `unset`, `ok` or `error`, and the other
parameters take the ids' usual forms; an unknown value answers `400 invalid_input`.

Units are deliberate: span times and durations are nanoseconds (decimal strings, as
`SpanRecord`), while bucket widths and bucket starts are milliseconds (integers, as
every other Krusta timestamp, rule 19), because a bucket narrower than a millisecond is
never useful.

In the query bodies `limit` is 1 to 1000 and 50 when absent; the request types live in
`krusta_core::observe` beside the filters. Queries use `POST` because filters are nested and do not fit a query string. Each route
runs the store call under a 10 second timeout (`timeout` error code), configurable on
`ServerBuilder`. The ownership rules of RFC 0006 ("Traces") still apply to listings and
reads, using `TraceSummary.run_ids` instead of reading each trace when `run_ids_complete`
is `true`, and reading the trace otherwise. When that read comes back `truncated`, the
trace is refused: runs beyond the 10 000th span would never be checked. Trace queries
(`POST /v1/traces/query`), span queries and aggregations look inside traces the caller
may not own (a `has_span` or attribute condition matches on any span, and whether a
page continues says whether some trace matched), so with authentication on they need
a caller with `ProjectRole::Owner` at the tenant level (`scope.project_id` is `None`, so
the role covers every project of the tenant; RFC 0011) and answer `policy_denied` (HTTP 403)
otherwise. An owner of one project cannot aggregate another project's spans. The spans
table keeps `project_id` (from `krusta.project.id`) as a column, so a later change can
open these routes to project owners with a project filter. Finer permissions wait for roles and `resource:action` permissions (#161,
RFC 0011 Phase 6). With authentication off they answer as the other routes do.

### Client and CLI

`krusta-client` gets `query_traces`, `query_spans`, `aggregate_traces`, taking the same
types, and `list_traces` takes the root conditions as a `SpanFilter` (any condition
`GET /v1/traces` does not take is `invalid_input` before sending). The TypeScript client
gets `queryTraces`, `querySpans`, `aggregateTraces` and the same `listTraces` filters.
`krusta traces` gets `list`, `get <id>`, `query --filter <json|@file>`,
`aggregate --query <json|@file>`, each with `--format table|json` (default table on a
terminal).

### MCP

The Observe MCP server (#61) exposes read-only tools: `search_traces` (a `TraceFilter`),
`get_trace`, `list_errors` (spans with status `error` in a time range, newest first) and
`aggregate`. Scores (`get_scores`) are added when the score store of RFC 0017 lands.

It runs as `krusta observe mcp` over stdio, which is what a coding agent starts, and
reads a running server over the HTTP API above with `krusta-client` (`--server`, else
`KRUSTA_URL`, else `http://127.0.0.1:4111`, with `KRUSTA_API_KEY` as the bearer token),
so the rules are the server's and none are repeated: `search_traces` and `get_trace`
filter by ownership, and `list_errors` and `aggregate` need a tenant-level `Owner` when
authentication is on. `search_traces` calls `GET /v1/traces` when the filter holds only
root conditions that route takes, so a caller who is not the tenant's owner can still
search; any other filter goes to `POST /v1/traces/query`. Input schemas are the JSON
Schemas of the wire types, with the Rust examples and paths dropped from their
descriptions (rule 19) and every object closed to unknown keys, which is what the tools
accept (the wire types refuse them too; see "Trace and span filters"), and each tool
is annotated read-only, non-destructive, idempotent and closed-world. An answer is the
route's JSON, as `structuredContent` and as compact text, which costs a model fewer
tokens than an indented copy; a page holds 20 items unless the call sets `limit`.
Arguments the tools cannot read are a JSON-RPC `invalid params` error, while anything
the server answered (403, 404, timeout) is a tool error carrying its `ErrorCode`, so the
model can read it and act. Mounting the same tools on the server (`/v1/mcp`) waits for a
request.

### Changes to RFC 0006

RFC 0006 is Accepted, so its "Traces" section changes in its own PR before any server
code (rule 1, rule 36):

- `ServerBuilder::traces(Arc<dyn TraceQuery>)` becomes `trace_store(Arc<dyn TraceStore>)`;
  `TraceQuery` and `MemoryTraces` are removed (Krusta is 0.x; the release notes say so).
- The tenant filter moves into the store; the ownership filter stays in the server and
  reads `run_ids` from the summary.
- The new routes above.

## Alternatives considered

- **Keep `TraceQuery` and add methods.** It takes no tenant, so every durable backend
  would read other tenants' spans and filter afterwards. The tenant belongs in the key.
- **One generic `ObserveStore` for traces, logs, metrics, scores and datasets.** One
  trait that grows with every new record type forces every backend to implement all of
  them at once. Separate traits let a backend implement traces first; `krusta-sqlite`
  and `krusta-postgres` implement all of them in the end.
- **Store only OTLP protobuf blobs.** Simple to write, but every query would decode
  every span. Columns for the fields people filter on, plus JSON for the rest, keep
  queries in SQL.
- **A query language (SQL-like or PromQL-like) on the wire.** Typed filters validate
  early, work the same on every backend and are easy to build from Studio, the CLI and
  an MCP tool. A language can come later on top of the same types.
- **Compute percentiles approximately (t-digest).** Exact nearest-rank is enough at
  SQLite and Postgres volumes and gives the same answer on every backend; ClickHouse may
  use `quantileExact` to stay consistent.

## Open questions

- ClickHouse (#60) needs the `clickhouse` crate, a new dependency (rule 5). Approval is
  asked in its PR, with the load test of 10 million spans.
- Should `query_spans` support full-text search over span input and output? Left out:
  RFC 0014 decides how input and output are recorded and redacted first.
- Per-tenant retention and quotas on stored spans wait for tenant quotas (RFC 0011).
- Limiting span queries and aggregation to `ProjectRole::Owner` is a stopgap until
  `resource:action` permissions (#161, RFC 0011 Phase 6).
