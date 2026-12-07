# RFC 0014: Span model, span processors and trace context

- Status: Proposed
- Phase: 3
- Issues: #436, #434, #435, #437, #492

## Summary

Krusta Observe (RFC 0013) stores and queries `SpanRecord`s, and the evals of Phase 3 read
them. Today a span says only `ok` or `error`, carries no user tags or metadata, cannot
carry inputs and outputs, starts a new trace even when the caller has one, and is exported
exactly as recorded. This RFC extends the span model and the way spans are made:

- **Outcome and stop reason.** A span gets an `outcome` (success, error, abort,
  interrupted, suspend, limit, blocked) and, where a decision stopped the work, a
  machine-readable `stop_reason` with a small bounded context. `status` keeps its
  OpenTelemetry meaning.
- **New span kinds** for model steps, memory operations, processor runs, MCP, client and
  provider tool calls, and the workflow loop, parallel, sleep and wait-for-event spans.
- **Tags, metadata and trace names**, set on the agent builder and per run, with
  selected `RequestContext` values copied into metadata.
- **Custom child spans** opened by tools through `ToolContext`.
- **Optional inputs and outputs** on spans, off by default, hidden per run with
  `hide_input` / `hide_output`.
- **`SpanProcessor`**: a chain that redacts, drops and limits spans before anything else
  sees them. A sensitive-data filter and size limits are on by default.
- **W3C trace context**: a run joins an existing trace (`traceparent` from the server's
  request, run options, a parent tool call, or the active OpenTelemetry context through a
  `tracing` bridge), and outgoing MCP calls carry it.
- **`tracing` spans on public async operations**, with fixed names and fields, enforced by
  a Krusta lint.

Every wire change is additive in `v1` (rule 20). One Rust change is breaking:
`SpanRecord` becomes `#[non_exhaustive]` and is built with a constructor.

## Motivation

- Observe must tell a cancelled run from a step-limit stop or a guardrail block (#436).
  Today all three are `error` or `ok` with a free-text message.
- Users slice traces by tenant, environment and feature, and evals build datasets from
  traces (#66). Both need tags, metadata, names and, when the user allows it, the inputs
  and outputs of each span (#434).
- Spans can hold secrets, personal data and very large payloads. Redaction and limits
  must happen once, before every exporter, not in each exporter (#435).
- A Krusta run inside an instrumented HTTP service shows up as a separate trace. It
  should nest under the request, and the MCP servers it calls should nest under it (#437).
- Public async operations (runs, tool calls, storage and connector calls) open no
  `tracing` span, so the application's own telemetry misses them (#492).

## Design (complete types)

All types below live in `krusta_core::trace` unless another module is named. Wire types
derive `Serialize`, `Deserialize` and `JsonSchema` (rule 17); enums that will grow have a
`#[serde(other)]` fallback (rule 19).

### `SpanRecord`

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanRecord {
    // Unchanged fields:
    pub trace_id: TraceId,
    pub span_id: SpanId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<SpanId>,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: UnixNanos,
    pub end_time_unix_nano: UnixNanos,
    pub status: SpanStatus,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,

    // New, all optional on the wire:
    /// `true` when `parent_span_id` names a span of another process (a `traceparent`),
    /// so this span is the local root of its trace.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote_parent: bool,
    /// How the work ended. `None` from writers older than this RFC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<SpanOutcome>,
    /// Why the work stopped, on the span where the decision was made.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<StopReason>,
    /// Bounded details of the stop reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason_context: Option<StopReasonContext>,
    /// User tags, for filtering.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<SpanTag>,
    /// User metadata. Keys follow `AttributeKey` (RFC 0013): 1 to 256 bytes of
    /// `[A-Za-z0-9_.-]`.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    /// What the span received, when content capture is on (see "Inputs and outputs").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// What the span produced, when content capture is on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
}

impl SpanRecord {
    /// A span with the required fields; every new field empty. `status` is `Unset`.
    pub fn new(
        trace_id: TraceId,
        span_id: SpanId,
        name: impl Into<String>,
        kind: SpanKind,
        start: UnixNanos,
        end: UnixNanos,
    ) -> Self;
    /// Builder-style setters for the optional fields: `with_parent`, `with_status`,
    /// `with_attributes`, `with_outcome`, `with_stop_reason`, `with_tags`,
    /// `with_metadata`, `with_input`, `with_output`.
}
```

Fields stay `pub`, so processors and exporters read and change them in place.
`#[non_exhaustive]` stops struct literals outside `krusta-core`, so later fields are not
breaking. This is the only breaking change of the RFC (`semver:breaking`); no `vX.Y.Z`
tag exists yet, and the callers in the workspace (testkit, OTLP, server tests) move to
`SpanRecord::new`.

`metadata` and `attributes` stay separate: `attributes` hold the keys Krusta and the
OpenTelemetry conventions define (`gen_ai.*`, `krusta.*`); `metadata` holds only what the
user set. Processors can treat them differently, and the store indexes them differently
(RFC 0013).

### `SpanStart`

The part of a span known when it starts. RFC 0015 sends it as its `SpanStarted` event;
processors see it (see "Span processors").

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct SpanStart {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_span_id: Option<SpanId>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote_parent: bool,
    pub name: String,
    pub kind: SpanKind,
    pub start_time_unix_nano: UnixNanos,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub attributes: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<SpanTag>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
}
```

`end_time_unix_nano`, `status`, `outcome`, `stop_reason`, `stop_reason_context` and
`output` are known only at the end. Attributes added later (usage, for example) arrive in
the final `SpanRecord`.

### `SpanKind`

New variants, wire names in `snake_case`. Readers that do not know a kind keep mapping it
to `custom` (the existing fallback).

| Variant | Wire | Span | Emitted by |
|---|---|---|---|
| `ModelStep` | `model_step` | `step <n>`: one model call and the tool calls it asked for | agent |
| `Memory` | `memory` | `memory <operation>`: history load, message save, recall | agent |
| `Processor` | `processor` | `process <name>`: one input or output processor (guardrail) run | agent, once processors run in the loop |
| `McpTool` | `mcp_tool` | `tools/call <tool>`: the MCP request inside an `execute_tool` span | `krusta-mcp` |
| `ClientTool` | `client_tool` | a tool the caller runs (a frontend tool) | agent, once client tools exist |
| `ProviderTool` | `provider_tool` | a tool the model provider runs (provider web search) | agent, once provider tools are reported |
| `WorkflowLoop` | `workflow_loop` | one loop of a workflow | workflows (Phase 4) |
| `WorkflowParallel` | `workflow_parallel` | a parallel branch group | workflows |
| `WorkflowSleep` | `workflow_sleep` | a durable sleep | workflows |
| `WorkflowWaitEvent` | `workflow_wait_event` | a wait for an external event | workflows |

Kinds whose emitter does not exist yet are defined now so that Observe, the Studio and
other languages get one closed list. The agent's tree becomes:

```text
invoke_agent <agent>            agent
├─ memory load_history          memory
├─ step 1                       model_step
│  ├─ chat <model>              model
│  ├─ execute_tool <tool>       tool
│  │  └─ tools/call <tool>      mcp_tool   (an MCP tool)
│  └─ execute_tool <tool>       tool
├─ step 2                       model_step
│  └─ chat <model>              model
├─ chat <model>                 model      (generate_as structuring call)
└─ memory save_messages         memory
```

Streamed chunks get no span each (see "Alternatives"). A streamed `chat` span records
`krusta.stream.first_chunk_unix_nano` (decimal string) and `krusta.stream.chunks` (count).

### Outcome and stop reason

```rust
/// How the work of a span ended. Finer than `SpanStatus`, which keeps its
/// OpenTelemetry meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SpanOutcome {
    /// Finished its work.
    Success,
    /// Failed with an error.
    Error,
    /// A caller stopped it (cancel request, dropped future or stream).
    Abort,
    /// The process or worker stopped under it; the run may be recovered (RFC 0012).
    Interrupted,
    /// Paused, to be resumed (approval, sleep, flow control).
    Suspend,
    /// A configured limit stopped it (max steps, deadline).
    Limit,
    /// A guardrail or processor refused it.
    Blocked,
    /// An outcome added by a newer version. Never written by this version.
    #[serde(other)]
    Unknown,
}

/// Why the work stopped, machine-readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StopReason {
    /// The run used its `max_steps` model calls.
    MaxSteps,
    /// A deadline of the run or wait passed (not a single call's timeout, which is an
    /// error with code `timeout`).
    Timeout,
    /// A guardrail or processor blocked the input or output.
    Guardrail,
    /// A caller cancelled the run or dropped it.
    CallerCancelled,
    /// A tool call waits for a person's approval.
    ApprovalRequired,
    /// A budget limit would be crossed (RFC 0012 `RunPause::BudgetExceeded`).
    BudgetExceeded,
    /// A flow limit paused the run (RFC 0012 `RunPause::RateLimited`).
    RateLimited,
    /// The worker shut down or lost the run's lease.
    Shutdown,
    /// A reason added by a newer version.
    #[serde(other)]
    Other,
}

/// Bounded details of a stop reason: a few scalars, never content.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct StopReasonContext {
    /// The configured limit (max steps, deadline in milliseconds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    /// The value reached (steps used, milliseconds elapsed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed: Option<u64>,
    /// What decided: a guardrail, processor or policy name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<StopSource>,
}

/// A guardrail, processor or policy name: 1 to 128 bytes of `[A-Za-z0-9_.:-]`.
/// Built with `TryFrom<&str>` / `TryFrom<String>`; anything else is `invalid_input`.
pub struct StopSource(String);
```

`StopReason` here is a wire type for spans. `krusta_agent::StopReason` (finished, max
steps, suspended) stays the Rust result of a run; the agent maps it onto these values.
`StopSource` rejects long or odd values instead of cutting them (rule 32): names come from
code, not from users.

Rules:

- `status` follows `outcome`: `success`, `suspend` and `limit` are `ok`; `error`, `abort`,
  `interrupted` and `blocked` are `error`. `status` keeps today's fixed messages (built in
  `span_error_status`, codes only), plus `blocked` and `interrupted`.
- `stop_reason` is set only on the span where the decision was made: the root for run
  limits, cancellation and suspension; a `processor` span for a guardrail block (and the
  root, which ends `blocked` with the same reason). Spans closed because their parent
  stopped get the outcome (`abort`, `interrupted`) without a reason.
- The agent sets them on these paths (tests for each, #436):

| Path | Root outcome | Stop reason | Context |
|---|---|---|---|
| Model answered without tools | `success` | none | none |
| `max_steps` reached | `limit` | `max_steps` | `limit`, `observed` |
| Approval needed | `suspend` | `approval_required` | none |
| Run failed | `error` | none | none |
| Dropped future or stream, `AgentRunner` cancel | `abort` | `caller_cancelled` | none |
| Guardrail blocked (once processors exist) | `blocked` | `guardrail` | `source` |
| Flow control or budget pause (RFC 0012 engine) | `suspend` | `rate_limited` / `budget_exceeded` | `limit` |
| Worker stopped or lease lost (RFC 0012 engine) | `interrupted` | `shutdown` | none |
| Run deadline (when one exists) | `limit` | `timeout` | `limit`, `observed` |

### Tags, metadata and trace names

```rust
/// A tag: 1 to 200 bytes, no control characters, no leading or trailing whitespace.
/// Built with `TryFrom`.
pub struct SpanTag(String);

/// A path into `RequestContext::values`: dot-separated keys (`plan`, `org.region`),
/// 1 to 8 segments, each 1 to 64 bytes of `[A-Za-z0-9_-]`. Built with `TryFrom`.
pub struct ContextKeyPath { /* segments */ }
```

On the agent (`krusta-agent`):

```rust
impl AgentBuilder {
    /// Name of every run's trace (`krusta.trace.name` on the root span). Default: none.
    pub fn trace_name(self, name: impl Into<String>) -> Self;
    /// Tags on every run's root span. At most 32 (`build` fails with `invalid_input`).
    pub fn trace_tags(self, tags: impl IntoIterator<Item = SpanTag>) -> Self;
    /// Metadata on every run's root span.
    pub fn trace_metadata(self, metadata: Map<String, Value>) -> Self;
    /// `deployment.environment.name` on every root span (`production`, `staging`, ...).
    pub fn environment(self, environment: impl Into<String>) -> Self;
    /// `RequestContext::values` paths copied into every run's root metadata.
    pub fn request_context_keys(self, keys: impl IntoIterator<Item = ContextKeyPath>) -> Self;
}

impl GenerateOptions {
    /// Replaces the builder's trace name for this run.
    pub fn with_trace_name(self, name: impl Into<String>) -> Self;
    /// Adds tags to the builder's for this run (the total limit still applies).
    pub fn with_trace_tags(self, tags: impl IntoIterator<Item = SpanTag>) -> Self;
    /// Merged over the builder's metadata; this run's value wins per key.
    pub fn with_trace_metadata(self, metadata: Map<String, Value>) -> Self;
    /// Replaces the builder's request-context keys for this run.
    pub fn with_request_context_keys(self, keys: impl IntoIterator<Item = ContextKeyPath>) -> Self;
}
```

- Run tags and metadata go on the root span. Observe treats a trace's tags and metadata as
  its root's; child spans carry their own only when a custom span sets them.
- A context key path copies the value found at that path (any JSON value) to the metadata
  key of the same dotted name (`org.region`). A missing path is skipped, not an error.
  Explicit metadata wins over a copied value with the same key.
- Metadata values pass through the processors like any other value, so the sensitive-data
  filter applies to them.
- Invalid metadata keys fail the builder or the run with `invalid_input` before the run
  starts (rule 15).

### Custom child spans

A tool opens spans nested under its own `execute_tool` span:

```rust
impl ToolContext {
    /// The span of this tool call, when the run is traced.
    pub fn span_context(&self) -> Option<&SpanContext>;
    /// Opens a child of this tool call's span. A no-op span when the run is not traced.
    pub fn start_span(&self, name: impl Into<String>, kind: SpanKind) -> ActiveSpan;
}

/// A span that is open. Ends with `end`; dropped without it, it ends with outcome
/// `abort` and status `cancelled`, like a dropped run.
pub struct ActiveSpan { /* sink, span start, hide flags */ }

impl ActiveSpan {
    pub fn context(&self) -> Option<&SpanContext>;
    pub fn set_attribute(&mut self, key: impl Into<String>, value: impl Into<Value>);
    pub fn set_metadata(&mut self, key: impl Into<String>, value: impl Into<Value>);
    pub fn add_tag(&mut self, tag: SpanTag);
    /// Ignored when content capture is off or the run hides inputs.
    pub fn set_input(&mut self, input: impl Serialize);
    /// Ignored when content capture is off or the run hides outputs.
    pub fn set_output(&mut self, output: impl Serialize);
    pub fn child(&self, name: impl Into<String>, kind: SpanKind) -> ActiveSpan;
    pub fn end(self, outcome: SpanOutcome);
    pub fn end_with_error(self, error: &crate::Error);
}

/// Where an `ActiveSpan` goes when it ends. The agent's tracer implements it.
pub trait SpanSink: Send + Sync + fmt::Debug {
    fn started(&self, span: &SpanStart);
    fn ended(&self, span: SpanRecord);
    /// Content capture and the run's hide flags.
    fn content(&self) -> ContentPolicy;
}
```

`end_with_error` uses the same code-only message rule as the agent. `ToolContext` gets a
private field holding `Option<Arc<dyn SpanSink>>` and the call's `SpanContext`; it is
already `#[non_exhaustive]`. Span ids move from `krusta-agent` to `SpanId::generate` and
`TraceId::generate` in `krusta-core`, so every crate makes them the same way (rule 34).

### Inputs and outputs

```rust
/// Whether spans carry inputs and outputs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceContent {
    /// Never (the default): spans keep carrying ids, names, usage and error codes only.
    #[default]
    Off,
    /// Model, tool, root and custom spans carry `input` and `output`.
    Full,
}

/// What a sink may record for one run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContentPolicy {
    pub content: TraceContent,
    pub hide_input: bool,
    pub hide_output: bool,
}
```

- `AgentBuilder::trace_content(TraceContent)`, `AgentBuilder::hide_input(bool)` /
  `hide_output(bool)`, and `GenerateOptions::with_hide_input(bool)` /
  `with_hide_output(bool)` (the run's value wins). Hide flags apply to every span of the
  run, custom child spans included, and are applied when a span is recorded, so hidden
  content never reaches processors or exporters. A hidden field is `None`, with
  `krusta.input.hidden=true` or `krusta.output.hidden=true`.
- With `Full`: the root's input is the run's input messages and its output the final
  answer (text or structured value); a `chat` span's input is the request's messages and
  its output the assistant message; a tool span's input is the arguments and its output
  the result.
- Off by default keeps the promise of RFC 0004 that spans carry no model output unless the
  application asks.

### Span processors

```rust
/// What a processor decides for a span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SpanAction {
    /// Keep the span (possibly changed).
    Keep,
    /// Drop it.
    Drop,
}

/// Changes or drops spans before they are sampled or exported.
///
/// Processors run synchronously on the recording path: they must be fast, do no I/O and
/// never block (rule 13). They see every span of every run, so they must not panic.
pub trait SpanProcessor: Send + Sync + fmt::Debug {
    /// Name used in errors and in the Studio's processor page.
    fn name(&self) -> &str;
    /// A span that ends. Required.
    fn on_end(&self, span: &mut SpanRecord) -> SpanAction;
    /// A span that starts (RFC 0015 events). Default: `Keep`, unchanged.
    fn on_start(&self, span: &mut SpanStart) -> SpanAction {
        let _ = span;
        SpanAction::Keep
    }
}

/// An ordered chain of processors, cheap to clone.
#[derive(Debug, Clone)]
pub struct SpanProcessors { /* Arc<[Arc<dyn SpanProcessor>]>, SpanLimits */ }

impl Default for SpanProcessors {
    /// `SensitiveDataFilter::default()`, then `SpanLimits::default()`.
    fn default() -> Self;
}

impl SpanProcessors {
    /// A chain with no processor but the default limits.
    pub fn none() -> Self;
    /// Adds a processor after the previous ones.
    pub fn with(self, processor: impl SpanProcessor + 'static) -> Self;
    /// Replaces the limits, which always run last.
    pub fn limits(self, limits: SpanLimits) -> Self;
    /// Runs the chain over a batch (see the rules below).
    pub fn process(&self, spans: Vec<SpanRecord>) -> Vec<SpanRecord>;
    /// Runs the chain over one starting span.
    pub fn process_start(&self, span: SpanStart) -> Option<SpanStart>;
}
```

Order, documented on the trait:

1. The agent applies the run's content policy while recording (hidden content never
   exists in the record).
2. Processors run in the order they were added.
3. `SpanLimits` runs last, always, so no processor can produce an oversized span.
4. Then the sampler (`SampledExporter`), then exporters. RFC 0015 places its event
   exporters after the same chain.

Dropping:

- A dropped span's children in the same batch are re-parented to the dropped span's
  parent, so the tree stays connected.
- Dropping a local root (no parent, or `remote_parent`) drops every span of that trace in
  the batch: a processor that drops a run's root asks to drop the run, as a sampler would.

The agent takes `AgentBuilder::span_processors(SpanProcessors)` (default:
`SpanProcessors::default()`) and runs the chain before export.
`connector::ProcessedExporter<E>` wraps any `TraceExporter` with a chain, for spans that do
not come from an agent (OTLP ingestion, RFC 0015).

Built-in processors (no new dependency):

```rust
/// Redacts values whose key matches a field name, at any depth of `attributes`,
/// `metadata`, `input` and `output`.
#[derive(Debug, Clone)]
pub struct SensitiveDataFilter { /* fields, style */ }

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RedactionStyle {
    /// `"[REDACTED]"`. The default.
    Full,
    /// Keeps the first and last `keep` characters of strings at least `4 * keep` long,
    /// `"sk-a…[REDACTED]…9f"`; shorter values and non-strings are redacted in full.
    Partial { keep: NonZeroU8 },
    /// `"[REDACTED:n]"`, the same `n` for the same value within one batch, so equal
    /// secrets can be correlated without being shown.
    Indexed,
}

impl SensitiveDataFilter {
    /// Default field names, compared case-insensitively with `-` and `_` ignored:
    /// password, passwd, secret, token, api_key, apikey, access_token, refresh_token,
    /// id_token, client_secret, authorization, cookie, set_cookie, private_key,
    /// session_id, credential, credentials.
    pub fn new() -> Self;
    pub fn fields(self, fields: impl IntoIterator<Item = impl Into<String>>) -> Self;
    pub fn add_fields(self, fields: impl IntoIterator<Item = impl Into<String>>) -> Self;
    pub fn style(self, style: RedactionStyle) -> Self;
    /// Redacts one JSON value in place (RFC 0015 uses it on log bodies).
    pub fn redact_value(&self, value: &mut Value);
}

/// Drops spans by kind or predicate.
#[derive(Clone)]
pub struct SpanExclusion { /* kinds, predicate */ }

impl SpanExclusion {
    pub fn kinds(kinds: impl IntoIterator<Item = SpanKind>) -> Self;
    pub fn drop_if(predicate: impl Fn(&SpanRecord) -> bool + Send + Sync + 'static) -> Self;
}

/// Size limits applied last. Strings longer than the limit are cut at a character
/// boundary and end with `"…[truncated <n> bytes]"`; deeper values become
/// `"[depth limit]"`; longer arrays and objects keep their first items. A span changed
/// by the limits gets `krusta.span.truncated=true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanLimits { /* validated fields */ }

impl SpanLimits {
    /// Fails with `invalid_input` for a zero limit (rule 32: no silent correction).
    pub fn builder() -> SpanLimitsBuilder;
    /// Limits one JSON value in place (RFC 0015 uses it on logs).
    pub fn limit_value(&self, value: &mut Value);
}
```

Defaults of `SpanLimits`, documented on the builder: strings 16 KiB, depth 16, arrays 256
items, objects 256 keys, 128 attributes, 128 metadata keys, 32 tags. Limits apply to
`attributes`, `metadata`, `input` and `output`; `name` is cut to 1 KiB.

A custom formatter is any `SpanProcessor` (rename attributes, reformat values).

### Trace context

```rust
/// A span's place in a trace.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SpanContext {
    pub trace_id: TraceId,
    pub span_id: SpanId,
}

/// A W3C `traceparent` value: the parent of a run that joins an existing trace.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TraceParent {
    pub trace_id: TraceId,
    pub parent_span_id: SpanId,
    /// The `sampled` flag of the parent.
    pub sampled: bool,
}

impl TraceParent {
    /// A local parent, to nest a run under a span of another run (a tool call).
    pub fn child_of(context: &SpanContext) -> Self;
}

/// Parses a `traceparent` header value. `invalid_input` when:
/// - the version is `ff` or not two lowercase hex characters;
/// - version `00` is not exactly 55 characters `00-<32 hex>-<16 hex>-<2 hex>`;
/// - a later version is shorter than 55 characters or its character 55 is not `-`
///   (its extra fields are ignored, as W3C asks);
/// - the trace id or parent id is all zeros, or any hex is uppercase.
impl FromStr for TraceParent { /* ... */ }

/// Writes `00-<trace>-<parent>-<01|00>`.
impl fmt::Display for TraceParent { /* ... */ }
```

Where a parent comes from, in order of precedence:

1. `GenerateOptions::with_trace_parent(TraceParent)`.
2. `RequestContext::trace_parent: Option<TraceParent>` (a new field; it is serialized, so
   a queued run keeps its parent). `krusta-server` fills it from the `traceparent` header
   of the run-creating routes (`POST /v1/runs` and its streaming form). An invalid header
   is ignored and logged at `debug`, as W3C requires; it never fails the request.
   `tracestate` is not read yet.
3. `AgentBuilder::trace_parent_provider(Arc<dyn Fn() -> Option<TraceParent> + Send + Sync>)`,
   called when a run starts; the `tracing` bridge provides one.
4. None: a new trace, as today.

With a parent, the run's trace id is the parent's, its root span's `parent_span_id` is the
parent id, and `remote_parent` is `true` unless the parent came from `child_of`. The
sampler's root becomes "the span with no parent or a remote parent". Honouring the
parent's `sampled` flag is an open question; Krusta's `Sampler` decides as today.

Nesting under an earlier Krusta run: an agent called from a tool uses
`TraceParent::child_of(ctx.span_context()?)`. `AgentOutput` gets `root_span_id:
Option<SpanId>` next to `trace_id`, so a caller can nest a follow-up run under a finished
one.

Outgoing MCP calls: `krusta-mcp` opens an `mcp_tool` span under the tool call's span and
sends its context as `params._meta.traceparent` on `tools/call` (MCP SEP-414), over every
transport. The flag is `01`, because Krusta samples at export.

**`tracing` bridge.** A new feature `otel-bridge` of `krusta-otlp` provides
`krusta_otlp::bridge::current_trace_parent() -> Option<TraceParent>`, read from the current
`tracing` span's OpenTelemetry context through `tracing-opentelemetry`, and
`bridge::provider()` for `AgentBuilder::trace_parent_provider`. Its test uses the in-memory
exporter of `opentelemetry_sdk`. This needs three new dependencies, which this RFC asks to
approve (rule 5): `opentelemetry` and `tracing-opentelemetry` (optional, behind the
feature) and `opentelemetry_sdk` (dev-dependency). Nothing else can read the
OpenTelemetry context of a `tracing` span.

**Correlation for logs.** The agent enters a `tracing` span around each Krusta span it
records, with the fields `krusta.trace_id` and `krusta.span_id`. RFC 0015's log layer
(#438) reads them from the current `tracing` span; `krusta-core` gets no task-local.

### `tracing` spans on public async operations (#492)

These are diagnostics for the application's own telemetry, not Observe records.

- **Which**: every `pub async fn` (free or inherent) in `crates/*/src`, and every method
  of an `impl` of a `krusta-core` connector trait there. `krusta-testkit` (test code) and
  `xtask` are excluded.
- **How**: `#[tracing::instrument(name = "...", level = "...", skip_all, fields(...))]`.
  `skip_all` is required: arguments can hold content and secrets.
- **Names**: `krusta.<area>.<operation>`, lowercase: `krusta.agent.generate`,
  `krusta.agent.stream`, `krusta.tool.call`, `krusta.store.get_thread`,
  `krusta.vector.query`, `krusta.server.create_run`, `krusta.mcp.call_tool`. The area is
  the trait (`store`, `cache`, `vector`, `blob`, `queue`, `run_store`, `model`, `trace`)
  or the crate (`agent`, `server`, `client`, `mcp`, `sandbox`, `cli`).
- **Fields**: ids only, never content: `tenant_id`, `run_id`, `thread_id`,
  `resource_id`, `agent_id`, `tool`, `backend` (the crate, for connector impls). Empty
  fields are declared and filled when known.
- **Levels**: `info` for agent runs, tool calls and server requests; `debug` for
  connector calls; `trace` for the in-memory backends.
- **Lint**: `async_fn_without_span` in `lints/`, next to the rule 12 and 13 lints. It
  flags a function in scope whose body creates no `tracing::Span` (through `instrument`,
  `*_span!` plus `Instrument`, or `Span::new`). UI tests have a passing and a failing
  example; `cargo xtask quality` runs it; the workspace passes with no `allow`.
- `krusta-core` needs `tracing` (workspace dependency, `default-features = false`,
  `std`) for its memory backends. This RFC asks to approve it (rule 5); it is small,
  already in the workspace, and is how every other crate reports spans.

### OTLP mapping (`krusta-otlp`)

| Field | OTLP |
|---|---|
| `outcome` | attribute `krusta.outcome` |
| `stop_reason` | attribute `krusta.stop_reason` |
| `stop_reason_context` | `krusta.stop_reason.limit`, `.observed`, `.source` |
| `tags` | attribute `krusta.tags` (string array) |
| `metadata` | `krusta.metadata.<key>`: scalars as is, arrays and objects as JSON strings |
| `input` / `output` on `model` spans | `gen_ai.input.messages` / `gen_ai.output.messages` (JSON strings) |
| `input` / `output` on `tool` spans | `gen_ai.tool.call.arguments` / `gen_ai.tool.call.result` |
| `input` / `output` on other spans | `krusta.input` / `krusta.output` (JSON strings) |
| `remote_parent` | span `flags`: has-is-remote and is-remote bits |
| new kinds | OTLP kind `CLIENT` for `mcp_tool` and `provider_tool`, `INTERNAL` for the rest |

RFC 0015's OTLP ingestion uses the same table in reverse.

## Impact on other RFCs and order of work

- **RFC 0004 (Accepted)**: its Tracing section changes (model steps, memory spans,
  outcome, content capture, processors, trace parents). It changes first, in its own PR,
  after this RFC is accepted (rules 1 and 36).
- **RFC 0006 (Accepted)**: the server reads `traceparent`; a short amendment PR.
- **RFC 0013**: stores the new fields; `tags`, `metadata`, `outcome` and `stop_reason` are
  filter fields and aggregation dimensions there. Metadata keys reuse its `AttributeKey`.
  Its query filter is `observe::SpanFilter`, so the exclusion processor here is named
  `SpanExclusion`.
- **RFC 0015**: uses `SpanStart`, runs its event exporters after the processor chain, and
  uses `redact_value` / `limit_value` on logs.
- **RFC 0012**: the engine sets `interrupted`/`shutdown` and the pause reasons.

Pull requests, one concern each:

1. This RFC.
2. RFC 0004 and RFC 0006 amendments.
3. `krusta-core` types: `SpanRecord` constructor and new fields, `SpanStart`, kinds,
   outcome, stop reason, tags, `ContextKeyPath`, `TraceParent`, `SpanContext`, id
   generation; `cargo xtask schema` (types first, rule 2).
4. OTLP mapping.
5. Agent: outcome and stop reason on every path, model step and memory spans (#436).
6. Agent: tags, metadata, names, environment, request-context keys (#434).
7. `ActiveSpan`, `SpanSink`, `ToolContext::start_span` (#434).
8. `SpanProcessor`, built-ins, `ProcessedExporter`, content capture and hide flags (#435).
9. Trace parents in run options and `RequestContext`, server header, MCP `_meta` (#437).
10. `tracing` bridge (after the dependency approval) (#437).
11. `tracing` spans on public async operations, then the lint (#492).

## Alternatives considered

- **One span per streamed chunk.** A long answer has thousands of chunks; a span each
  would dwarf the rest of the trace and the store. The first-chunk time and the count
  answer the questions people ask (time to first token, streaming rate). Chunk events
  can come with span events if RFC 0015 adds them.
- **Replace `status` with `outcome`.** Every OpenTelemetry tool reads `status`; keeping it
  and adding `outcome` loses nothing.
- **Tags and metadata as attributes only.** Mixing user keys with `gen_ai.*` keys makes
  redaction rules and indexes depend on prefixes; separate fields keep them apart on the
  wire and in the store, and OTLP still gets prefixed attributes.
- **Async processors.** Redaction and limits are CPU work on data in memory; an async
  trait would add a boxed future per span and invite I/O on the recording path.
- **Processors only as an exporter wrapper.** Start events (RFC 0015) would leak content
  before the wrapper sees the end; the agent runs the chain itself, and the wrapper exists
  for spans from elsewhere.
- **A task-local "current span" in `krusta-core`.** It needs Tokio in `krusta-core`, and is
  lost in spawned tasks; explicit `ToolContext` plus `tracing` span fields cover tools and
  logs.
- **Truncate a long `StopSource`.** Names come from code; rejecting them finds the bug.

## Open questions

- `tracestate`: pass it through unchanged on outgoing MCP calls?
- Parent-based sampling: should a parent with `sampled=0` drop the run's spans, as the
  OpenTelemetry `parentbased_*` samplers do?
- Request-context keys that contain a dot cannot be addressed by a dotted path; is an
  escape needed?
- When the agent gets client tools and provider tools, which attributes describe them?
