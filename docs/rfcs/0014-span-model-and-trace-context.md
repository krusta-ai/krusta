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

Every wire change is additive in `v1` (rule 20). Two Rust changes are breaking:
`SpanRecord` and `TraceSummary` become `#[non_exhaustive]`, built with constructors.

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
    /// What `parent_span_id` points at. `local` (the default, not written) for a parent
    /// in the same run.
    #[serde(default, skip_serializing_if = "ParentKind::is_local")]
    pub parent_kind: ParentKind,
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

    /// Whether this span is the root of a run: it has no parent, or its `parent_kind`
    /// is not `local`. The sampler, the processor chain and RFC 0013's trace root use
    /// this one rule.
    pub fn is_run_root(&self) -> bool;
}

/// What a span's parent is. Set only by the code that opens the span (the agent's
/// tracer, OTLP ingestion), never through `ActiveSpan`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ParentKind {
    /// A span of the same run (or no parent at all).
    #[default]
    Local,
    /// A span of another Krusta run: this span is the root of a nested run.
    Run,
    /// A span Krusta did not record: a W3C `traceparent` or the application's
    /// OpenTelemetry context.
    External,
    /// A kind added by a newer version; read as a run root.
    #[serde(other)]
    Unknown,
}

impl ParentKind {
    /// `true` for `Local` (used to skip the field when serializing).
    pub const fn is_local(&self) -> bool;
}
```

Fields stay `pub`, so processors and exporters read and change them in place.
`#[non_exhaustive]` stops struct literals outside `krusta-core`, so later fields are not
breaking. This and `TraceSummary` (see "Impact", visibility) are the breaking changes of
the RFC (`semver:breaking`); no `vX.Y.Z` tag exists yet, and the callers in the workspace move to `SpanRecord::new`: the
`krusta-agent` tracer and tests, `krusta-server` (`src/traces.rs`, `examples/dev_server.rs`,
tests), `krusta-laravel` tests, `krusta-otlp`, `krusta-testkit` and the tests of
`connector/trace.rs`. Code that finds roots by "no parent" moves to `is_run_root`: the
`TraceStore` summary computation of RFC 0013 (`MemoryTraceStore` and the SQL backends),
`MemoryTraces` while it exists, and the trace suite in `krusta-testkit/src/trace.rs`. `RequestContextRepr` gets a `#[serde(default)]`
`trace_parent`.

`metadata` and `attributes` stay separate: `attributes` hold the keys Krusta and the
OpenTelemetry conventions define (`gen_ai.*`, `krusta.*`); `metadata` holds only what the
user set. Processors can treat them differently, and the store indexes them differently
(RFC 0013).

### `SpanStart`

`krusta_core::observe::SpanStart` (RFC 0015, with its `tenant_id`) is the part of a span
known when it starts; RFC 0015 sends it as its `SpanStarted` event, and processors see it
(see "Span processors"). As RFC 0015 asks, the types PR of this RFC adds to it, as
optional fields with the same serde attributes as on `SpanRecord`, the new fields known
at the start: `parent_kind`, `tags`, `metadata` and `input`. It also gets
`SpanStart::is_run_root` (the same rule as `SpanRecord::is_run_root`) and the matching
`with_*` setters.

`end_time_unix_nano`, `status`, `outcome`, `stop_reason`, `stop_reason_context` and
`output` are known only at the end, so `SpanRecord::end_time_unix_nano` stays required;
RFC 0015's provisional records (`krusta.span.in_progress`) stay as they are. Attributes
added later (usage, for example) arrive in RFC 0015's `SpanUpdate` and in the final
`SpanRecord`. Span events and links stay attributes (`otel.events`, `otel.links`, as RFC
0015 ingests them); first-class fields are an open question.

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

`ModelStep` is a step of the agent's tool loop; the existing `Step` stays a workflow step.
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
    /// Paused, to be resumed (approval, flow control, an uncertain effect).
    Suspend,
    /// A configured limit stopped it (max steps, run deadline, budget).
    Limit,
    /// A guardrail, processor or policy refused it.
    Blocked,
    /// An outcome added by a newer version. Never written by Krusta's own code;
    /// `ActiveSpan::end(Unknown)` records outcome `error`.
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
    /// A deadline of the run or of a wait passed. A single call that times out is an
    /// error with code `timeout`, not this reason.
    Timeout,
    /// A guardrail or processor blocked the input or output.
    Guardrail,
    /// A tool policy denied a call (on its `execute_tool` span; the model gets an error
    /// result and the run goes on).
    PolicyDenied,
    /// A caller cancelled the run or dropped it.
    CallerCancelled,
    /// A tool call waits for a person's approval.
    ApprovalRequired,
    /// A person declined a tool call (on its `execute_tool` span).
    ApprovalDeclined,
    /// A budget limit stopped or paused the run (`ErrorCode::BudgetExceeded`, RFC 0012
    /// `RunPause::BudgetExceeded`).
    BudgetExceeded,
    /// A flow limit paused the run (RFC 0012 `RunPause::RateLimited`).
    RateLimited,
    /// A non-idempotent call has no recorded outcome (RFC 0012
    /// `RunPause::UncertainEffect`).
    UncertainEffect,
    /// The worker shut down or lost the run's lease.
    Shutdown,
    /// A reason added by a newer version. Never written by this version.
    #[serde(other)]
    Unknown,
}

/// Bounded details of a stop reason: a few scalars, never content.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[non_exhaustive]
pub struct StopReasonContext {
    /// The configured limit (max steps).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u64>,
    /// The value reached (steps used).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed: Option<u64>,
    /// When a paused run continues by itself (`rate_limited`), integer milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<Timestamp>,
    /// What decided: a guardrail, processor or policy name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<StopSource>,
}

impl StopReasonContext {
    /// Setters, as `StopReasonContext::default().with_limit(10).with_observed(10)`:
    /// `with_limit`, `with_observed`, `with_until`, `with_source`.
}

/// A guardrail, processor or policy name: 1 to 128 bytes of `[A-Za-z0-9_.:-]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct StopSource(String);
```

`StopReason` here is a wire type for spans. `krusta_agent::StopReason` (finished, max
steps, suspended) stays the Rust result of a run; the agent maps it onto these values.
`SpanTag` and `StopSource` get hand-written `JsonSchema` impls with their `pattern` and
`maxLength`, like `TraceId` and `SpanId`, so `spec/schemas/` carries the rules.
`StopSource` is built with `TryFrom<&str>` / `TryFrom<String>` and rejects long or odd
values with `invalid_input` instead of cutting them (rule 32): names come from code, not
from users.

Rules:

- `status` is `error` exactly when the work failed: the run (or call) returned an error,
  was cancelled, or was interrupted. Otherwise it is `ok`. `outcome` says which kind of
  ending it was, so `limit` can be `ok` (`max_steps`, the run completes) or `error`
  (`budget_exceeded`, the caller gets an error). `status` keeps today's fixed messages (built in
  `span_error_status`, codes only), plus `interrupted`.
- `stop_reason` is set on the span where the decision was made: the root for run limits,
  cancellation and suspension; the `execute_tool` span for a policy denial (outcome
  `blocked`, context `source`, the root is not affected); a `processor` span for a
  guardrail block. A guardrail block also stops the run, so the root carries the same
  reason. Spans closed because their parent stopped get the outcome (`abort`,
  `interrupted`) without a reason.
- The agent sets them on these paths (a test for each path the agent has today, #436):

| Path | Root outcome | Status | Stop reason | Context |
|---|---|---|---|---|
| Run finished (with or without tool calls) | `success` | `ok` | none | none |
| `max_steps` reached | `limit` | `ok` | `max_steps` | `limit`, `observed` |
| `generate_as` reaches `max_steps` without a final answer (fails with `model`) | `limit` | `error` | `max_steps` | `limit`, `observed` |
| Approval needed | `suspend` | `ok` | `approval_required` | none |
| Dropped future or stream, `AgentRunner` cancel, error `cancelled` | `abort` | `error` | `caller_cancelled` | none |
| Error `budget_exceeded` | `limit` | `error` | `budget_exceeded` | none |
| Any other error, `timeout` from a call included | `error` | `error` | none | none |
| Run deadline passed (no run deadline exists yet) | `limit` | `error` | `timeout` | `limit`, `observed` |
| Guardrail blocked (once processors run in the loop) | `blocked` | `error` | `guardrail` | `source` |
| Flow-control pause (RFC 0012 engine) | `suspend` | `ok` | `rate_limited` | `until` |
| Budget pause (RFC 0012 engine) | `suspend` | `ok` | `budget_exceeded` | none |
| Uncertain effect (RFC 0012 engine) | `suspend` | `ok` | `uncertain_effect` | none |
| Worker stopped or lease lost (RFC 0012 engine) | `interrupted` | `error` | `shutdown` | none |

Error codes map to outcomes in one public function of `krusta_core::trace`,
`SpanOutcome::from_error_code(ErrorCode)`, and the code-only status messages move there
too (`SpanStatus::for_error(SpanErrorKind, &Error)`, with `SpanErrorKind` = model, tool,
run, custom), so the agent and `ActiveSpan::end_with_error` share them (rule 34); the
agent's private `span_error_status` calls them:

| Error code | Outcome |
|---|---|
| `cancelled` (a caller cancelled) | `abort` |
| `budget_exceeded` | `limit` |
| `policy_denied` | `blocked` |
| any other code | `error` |

Two tool-call paths are decided by the agent, not by the code: a call denied by a
`ToolPolicy` (once the agent runs the policy chain, RFC 0012, Phase 4) ends its `execute_tool` span with outcome `blocked`, status
`error` `tool failed: policy_denied`, stop reason `policy_denied`; a call a person
declines (today an error with code `cancelled`) ends `blocked`, status
`error` `tool failed: cancelled`, stop reason `approval_declined` (a variant added to
`StopReason`). `StopReasonContext::source` is left empty for policy denials until
`ToolPolicy` has a name (open question). Other failed `chat` and `execute_tool` spans get
the outcome of their code, without a stop reason.

### Tags, metadata and trace names

```rust
/// A tag: 1 to 200 bytes, no control characters, no leading or trailing whitespace.
/// Built with `TryFrom<&str>` / `TryFrom<String>` (`invalid_input` otherwise).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SpanTag(String);

/// A trace name or environment name: the same rule as `SpanTag`, built with `TryFrom`.
/// Not a wire type (it goes into attributes).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TraceName(String);

/// A path into `RequestContext::values`: dot-separated keys (`plan`, `org.region`),
/// 1 to 8 segments of 1 to 64 bytes of `[A-Za-z0-9_-]`, at most 256 bytes in all, so
/// the dotted path is always a valid `AttributeKey`. Built with `TryFrom`. Not a wire
/// type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ContextKeyPath { /* segments */ }
```

On the agent (`krusta-agent`):

```rust
impl AgentBuilder {
    /// Name of every run's trace (`krusta.trace.name` on the root span). Default: none.
    pub fn trace_name(self, name: TraceName) -> Self;
    /// Tags on every run's root span. More than 32 makes `build` fail with
    /// `invalid_input`.
    pub fn trace_tags(self, tags: impl IntoIterator<Item = SpanTag>) -> Self;
    /// Metadata on every run's root span. More than 128 keys makes `build` fail.
    pub fn trace_metadata(self, metadata: impl IntoIterator<Item = (AttributeKey, Value)>) -> Self;
    /// `deployment.environment.name` on every root span (`production`, `staging`, ...).
    pub fn environment(self, environment: TraceName) -> Self;
    /// `RequestContext::values` paths copied into every run's root metadata.
    pub fn request_context_keys(self, keys: impl IntoIterator<Item = ContextKeyPath>) -> Self;
}

impl GenerateOptions {
    /// Replaces the builder's trace name for this run.
    pub fn with_trace_name(self, name: TraceName) -> Self;
    /// Adds tags to the builder's for this run. More than 32 in all fails the run with
    /// `invalid_input` before it starts.
    pub fn with_trace_tags(self, tags: impl IntoIterator<Item = SpanTag>) -> Self;
    /// Merged over the builder's metadata; this run's value wins per key. More than 128
    /// keys in all fails the run with `invalid_input` before it starts.
    pub fn with_trace_metadata(self, metadata: impl IntoIterator<Item = (AttributeKey, Value)>) -> Self;
    /// Replaces the builder's request-context keys for this run.
    pub fn with_request_context_keys(self, keys: impl IntoIterator<Item = ContextKeyPath>) -> Self;
}
```

- A trace's name in Observe is `krusta.trace.name` when the root has it, otherwise the
  root span's name; RFC 0013's trace summary and name filter use that rule (see "Impact").
- Run tags and metadata go on the root span. Observe treats a trace's tags and metadata as
  its root's; child spans carry their own only when a custom span sets them.
- A context key path copies the value found at that path (any JSON value) to the metadata
  key of the same dotted name (`org.region`). A missing path is skipped, not an error.
  Explicit metadata wins over a copied value with the same key.
- Metadata values pass through the processors like any other value, so the sensitive-data
  filter applies to them.
- Metadata keys are `krusta_core::observe::AttributeKey`s (RFC 0013, already in the
  code): 1 to 256 bytes of `[A-Za-z0-9_.-]`. The 32-tag and 128-key caps here are the same numbers as `SpanLimits`'
  caps, which only guard spans from other sources (OTLP ingestion).

### Custom child spans

A tool opens spans nested under its own `execute_tool` span:

```rust
impl ToolContext {
    /// The span of this tool call, when the run is traced.
    pub fn span_context(&self) -> Option<&SpanContext>;
    /// What a run nested under this call needs: the span context, the run's content
    /// policy and its external parent's `sampled` flag. `None` when not traced.
    pub fn parent_span(&self) -> Option<ParentSpan>;
    /// Opens a child of this tool call's span. A no-op span when the run is not traced.
    pub fn start_span(&self, name: impl Into<String>, kind: SpanKind) -> ActiveSpan;
}

/// A span that is open. Ends with `end`; dropped without it, it ends with outcome
/// `abort` and status `SpanStatus::Error { message: "cancelled" }`, like a dropped run.
/// `Send + Sync + Debug`, with compile-time assertions (rule 35).
pub struct ActiveSpan { /* Weak<dyn SpanSink>, span start, content policy */ }

impl ActiveSpan {
    pub fn context(&self) -> Option<&SpanContext>;
    /// `invalid_input` for keys Krusta sets itself (`krusta.*`, `gen_ai.*`): a tool must
    /// not change a span's tenant, run id or kind.
    pub fn set_attribute(&mut self, key: AttributeKey, value: impl Into<Value>) -> Result<()>;
    pub fn set_metadata(&mut self, key: AttributeKey, value: impl Into<Value>);
    pub fn add_tag(&mut self, tag: SpanTag);
    /// Ignored when content capture is off or the run hides inputs.
    pub fn set_input(&mut self, input: impl Serialize);
    /// Ignored when content capture is off or the run hides outputs.
    pub fn set_output(&mut self, output: impl Serialize);
    pub fn child(&self, name: impl Into<String>, kind: SpanKind) -> ActiveSpan;
    /// Ends the span. Status follows the outcome, with fixed messages: `success`,
    /// `suspend` and `limit` give `ok`; `error` gives `error` `failed`, `abort`
    /// `cancelled`, `blocked` `blocked`, `interrupted` `interrupted`. Use
    /// `end_with_error` to report an error code. `Unknown` is recorded as `error`.
    pub fn end(self, outcome: SpanOutcome);
    pub fn end_with_error(self, error: &crate::Error);
}

/// What a nested run takes from the tool call it runs under.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParentSpan {
    pub context: SpanContext,
    pub content: ContentPolicy,
    /// The parent run's external `sampled` flag, if it has an external parent.
    pub sampled: Option<bool>,
    /// The parent run's top-level run (`krusta.run.top_id`).
    pub top_run_id: RunId,
    /// The parent run's tenant; the nested run must belong to it.
    pub tenant_id: TenantId,
}

/// Where an `ActiveSpan` goes when it ends. The agent's tracer implements it.
pub trait SpanSink: Send + Sync + fmt::Debug {
    fn started(&self, span: &SpanStart);
    fn ended(&self, span: SpanRecord);
    /// Content capture and the run's hide flags.
    fn content(&self) -> ContentPolicy;
}
```

`end_with_error` uses the same code-only message rule as the agent, and the outcome its
code maps to (see "Outcome and stop reason").

Lifecycle: an `ActiveSpan` holds a `Weak` reference to its sink, so it never keeps a run's
tracer alive. It always calls `SpanSink::started` (the tracer must know every open span;
`on_start` processors run only when a start-event consumer exists). Attributes,
metadata and content set afterwards stay in the `ActiveSpan` until it ends. When the run
ends, its tracer closes every span still open, custom spans included, with `abort` (as it
does for model and tool spans today); a custom span closed that way carries only what it
had at start. An `ActiveSpan` that ends after that (held by a spawned task) is ignored:
its span was already closed and exported.

The agent attaches the tracing state to each tool call with a new constructor method,
since `ToolContext` is built in `krusta-agent` and its new field is private:

```rust
/// What a traced tool call carries. Built by the agent.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ToolSpan {
    pub sink: Weak<dyn SpanSink>,
    pub context: SpanContext,
    pub content: ContentPolicy,
    /// The run's external parent's `sampled` flag, if any.
    pub sampled: Option<bool>,
    /// The run's top-level run.
    pub top_run_id: RunId,
    /// The run's tenant.
    pub tenant_id: TenantId,
}

impl ToolSpan {
    pub fn new(
        sink: Weak<dyn SpanSink>,
        context: SpanContext,
        content: ContentPolicy,
        top_run_id: RunId,
        tenant_id: TenantId,
    ) -> Self;
    pub fn with_sampled(self, sampled: bool) -> Self;
}

impl ToolContext {
    /// Attaches the call's span (the agent calls it; tools never need to).
    pub fn with_span(self, span: ToolSpan) -> Self;
}
```

The sink stamps the reserved attributes on every span it records, custom and `mcp_tool`
spans included: `krusta.tenant.id`, `krusta.run.id` and `krusta.run.top_id` from its
run and `krusta.span.kind` from the span's kind, in `started` and again in `ended`, after
the `ActiveSpan`'s own attributes (which cannot hold them anyway). It also sets the
`parent_kind` field. Today `RunTracer::open` adds only `krusta.tenant.id`,
`krusta.span.kind` comes from `base_attributes`, and `krusta.run.id` is on the root alone.
Putting `krusta.run.id` and `krusta.run.top_id` on every span is new: RFC 0013's per-run access checks inside a
shared trace rely on it, and a test checks that a child span carries `krusta.run.id`. A test
records a custom span in a run of a non-default tenant and checks it is stored under
that tenant.

`ToolContext` is already `#[non_exhaustive]`. `Weak`, because tools clone the context
into spawned tasks, and a strong reference would keep the run's tracer alive and delay
the export of a dropped run. Span ids move from `krusta-agent` to `SpanId::generate` and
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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ContentPolicy {
    pub content: TraceContent,
    pub hide_input: bool,
    pub hide_output: bool,
}

impl ContentPolicy {
    pub const fn new(content: TraceContent, hide_input: bool, hide_output: bool) -> Self;
    /// Whether an input may be recorded.
    pub const fn records_input(self) -> bool;
    /// Whether an output may be recorded.
    pub const fn records_output(self) -> bool;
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
- A `chat` span's input repeats the conversation so far, so with `Full` a run's stored
  content grows with the square of its steps. `SpanLimits` bounds each span; recording
  only the messages new since the previous step is an open question.
- A run nested under a tool call or a finished run (see "Trace context") uses the most
  restrictive of its own content policy and the parent's: the lower `TraceContent`, and
  each hide flag set if either sets it. A parent with `Full` never makes a child that is
  `Off` record content, and a hidden input stays hidden below it. The parent's
  processors are not inherited: each agent runs its own chain, so a nested agent built
  with `SpanProcessors::none()` redacts nothing.
- The root's structured output goes to OTLP as one assistant message with a single `text`
  part holding the JSON (see "OTLP mapping").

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
/// Processors are synchronous CPU work: they do no I/O and never block. See "Where the
/// chain runs" for the thread they run on and what a panic does.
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
    /// Attributes added to an open span (RFC 0015 `SpanUpdate`). Default: unchanged.
    /// Cannot drop: a span is dropped at start or at end.
    fn on_update(&self, update: &mut SpanUpdate) {
        let _ = update;
    }
    /// A log record (RFC 0015 `LogRecord`). Default: `Keep`, unchanged.
    /// `SensitiveDataFilter` redacts its attributes by key; the body is free text it
    /// cannot inspect (use a custom processor for that). `SpanLimits` limits both.
    /// `SpanExclusion` does not see logs.
    fn on_log(&self, log: &mut LogRecord) -> SpanAction {
        let _ = log;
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
    /// Runs the chain over a batch (see the rules below). `Err(internal)` when a
    /// processor panicked: the whole batch is dropped.
    pub fn process(&self, spans: Vec<SpanRecord>) -> Result<Vec<SpanRecord>>;
    /// Runs the chain over one starting span; `Ok(None)` when it is dropped.
    pub fn process_start(&self, span: SpanStart) -> Result<Option<SpanStart>>;
    /// Runs `on_update` of each processor, then the limits.
    pub fn process_update(&self, update: SpanUpdate) -> Result<SpanUpdate>;
    /// Runs `on_log` of each processor, then the limits; `Ok(None)` when dropped. RFC
    /// 0015's log pipeline calls it before any exporter.
    pub fn process_log(&self, log: LogRecord) -> Result<Option<LogRecord>>;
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
- Dropping a run root (`SpanRecord::is_run_root`) drops the run's spans in the batch:
  the root's descendants through `local` parents (a nested run's root is not one of
  them; it is a root of its own). This is decided before re-parenting, so the children
  of a dropped root never become roots. A processor that drops a run's root asks to drop
  the run, as a sampler would; `SpanExclusion::kinds([SpanKind::Agent])` drops whole
  runs, and its rustdoc says so. The same rule holds for `ProcessedExporter` batches
  with several runs and traces.
- A run root dropped at start (`SpanStart::is_run_root`, same rule as `SpanRecord`'s)
  drops the whole run: every later start event of that run is suppressed, and the
  tracer drops the run's entire end-of-run batch. Its children are never re-parented.
- Any other span dropped at start stays dropped at end: the tracer keeps the ids dropped
  by `on_start` and drops those spans without calling `on_end`. Children that start after
  it are re-parented at start already (to a `local` parent), so start events and the
  final batch agree. A span
  kept at start may still be dropped at end. If its start event was sent, the tracer
  still sends a minimal `SpanEnded` (ids, parent, name, kind, times, status `unset`,
  the outcome, the reserved attributes and `krusta.span.dropped=true`; no other
  attributes, tags, metadata or content), so RFC 0015's provisional record does not show
  as running forever. The pipeline delivers it only to exporters whose new defaulted
  method `EventExporter::holds_provisional_records()` returns `true` (RFC 0015's
  storage exporter with the `Realtime`, `Batched` or `EventSourced` strategy); the
  default is `false`, so OTLP, `TraceExporterAdapter`, `InsertOnly` stores and users' own
  exporters never see it. A pipeline test in `krusta-observe` checks the routing, and
`StoreExporter`'s tests check, against a `TraceStore`, that the dropped record replaces
its provisional record for each strategy that returns `true`. RFC 0013 hides
  such spans (see "Impact"). A drop at end cannot take back a `SpanStarted` already sent
  to start consumers (with its tags, metadata and input): to keep a span away from them,
  a processor drops it in `on_start`. The same holds for every span of a run dropped
  at end and for a batch dropped after a processor panic.
- Updates (`SpanUpdate`) of a span dropped at start, or of a run whose root was dropped
  at start, are not sent.

Reserved values decide where a record is stored, how it is read and which span roots a
run. Every `SpanProcessors::process*` call takes them out before the first processor and
restores them after the limits (they do not count toward `max_attributes`), so no
processor, redaction rule (`add_fields(["id"])` would match `krusta.tenant.id`) or limit
can change or remove them. Re-parenting after a drop is done by the chain itself, after
the restore.

- Spans (`process`, `process_start`): the attributes `krusta.tenant.id`, `krusta.run.id`,
  `krusta.run.top_id` and `krusta.span.kind` (`attr::RESERVED`), the fields
  `trace_id`, `span_id`, `parent_span_id` and `parent_kind`, and on `SpanStart` also
  `tenant_id`.
- Updates (`process_update`): the fields `tenant_id`, `trace_id` and `span_id`.
- Logs (`process_log`): the trace and span ids, and every `krusta.*` attribute. RFC 0015 drops `krusta.*` fields from
  `tracing` events and strips them on ingestion, so any `krusta.*` key on a log was set
  by Krusta (tenant, run, `krusta.ingest.source`, `krusta.log.truncated`).

`ActiveSpan::set_attribute` refuses every `krusta.*` and `gen_ai.*` key. Tests: a custom
span with 200 attributes and a filter with the field `id` keeps its tenant and run ids;
a processor that rewrites `tenant_id` in `on_start` and `on_update` changes nothing; a
log with 200 attributes keeps its `krusta.*` keys.

Where the chain runs:

- The tracer takes the run's batch out of its `std::sync::Mutex` first; the chain never
  runs under the lock (rule 13).
- With `TraceContent::Off` a batch is a few small maps and the chain runs inline before
  export. With `Full` it walks every message of the run, so the agent runs it in
  `tokio::task::spawn_blocking`, once per batch; `RunTracer::drop` already spawns its
  export task and does the same there.
- `on_start` processors run only when a start-event consumer is configured (RFC 0015).
  Start events of one run are processed one at a time, in the order the spans started:
  the tracer queues them, and with `Full` one task per run drains the queue, running each
  item in `spawn_blocking` and awaiting it before the next. A drop decision is recorded
  before the next start is handled, so a child never starts (or ends) before its
  parent's decision is known, and start events leave in order. Updates go through the
  same queue, after their span's start, so `SpanUpdated` never precedes its
  `SpanStarted` (RFC 0015's ordering); `on_update` also runs only with a start-event
  consumer. The end-of-run batch waits for that queue to drain.
- Logs go through the chain of the `KrustaLogLayer`, set with
  `KrustaLogLayer::processors(SpanProcessors)` (default `SpanProcessors::default()`),
  because the layer is global and does not know which agent a log belongs to. The layer
  calls `process_log` synchronously in `on_event` (one log is small: body at most
  16 KiB, at most 32 fields), under `catch_unwind`; a panic drops the log. While it runs
  `process_log`, the layer ignores events emitted on the same thread (a thread-local
  guard), so a processor that logs, or the chain's own panic report, cannot recurse.
- The server has one chain, `ServerBuilder::span_processors(SpanProcessors)` (default
  `SpanProcessors::default()`). `Server::log_layer()` returns a layer with that chain,
  and RFC 0015's OTLP ingestion route runs `process` and `process_log` over each request
  in `spawn_blocking` before emitting to the pipeline (a request can hold 1000 logs).
- `krusta_otlp::ProcessedExporter::export` always runs the chain in `spawn_blocking`: spans from arbitrary
  `TraceExporter` sources can be of any size.
- Each processor call runs under `std::panic::catch_unwind`. A panic drops the whole
  batch (or start event) and logs an `error` without span content: exporting a batch
  that a redaction step did not finish could leak what it was meant to hide. A panic
  never reaches `Drop`. The call is wrapped in `AssertUnwindSafe` (the span is dropped
  after a panic, so no broken state is observed). The process's panic hook still prints
  the panic message; the rustdoc warns that a processor must not put span content in its
  panic messages.

The agent takes `AgentBuilder::span_processors(SpanProcessors)` (default:
`SpanProcessors::default()`) and runs the chain before export.
`krusta_otlp::ProcessedExporter<E>` wraps any `TraceExporter` with a chain, for spans
that come from other `TraceExporter` sources (the server's ingestion route runs its chain
itself, so it is not wrapped again). It lives in `krusta-otlp`, not
in `krusta-core`, because it runs the chain in `spawn_blocking`: `krusta-core` keeps only
the synchronous chain and gets no Tokio dependency. `krusta-otlp` reaches Tokio today only
through `reqwest`, so it gets `tokio` (feature `rt`) as a direct dependency, which this RFC
asks to approve (rule 5); Tokio is already in the lock file.

Built-in processors (no new dependency):

```rust
/// Redacts values whose key matches a field name, at any depth of `attributes`,
/// `metadata`, `input` and `output`. It checks key names only, never free text: a
/// secret written inside a message is not found (with `TraceContent::Full`, use
/// `hide_input` / `hide_output` or a custom processor for that).
///
/// Matching: a key is normalized by taking its last dot-separated segment, lowercasing
/// it and removing `-` and `_` (`x-api-key` → `xapikey`, `auth.token` → `token`). It
/// matches when the normalized key equals a normalized field name, or ends with one of
/// the suffix names. `gen_ai.usage.input_tokens` (`inputtokens`) matches neither
/// `token` exactly nor as a suffix.
#[derive(Debug, Clone)]
pub struct SensitiveDataFilter { /* fields, suffixes, style */ }

impl Default for SensitiveDataFilter {
    /// The default field and suffix names, `RedactionStyle::Full`.
    fn default() -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RedactionStyle {
    /// `"[REDACTED]"`. The default.
    Full,
    /// Keeps the first `prefix` characters (1 to 4, checked by `TryFrom`) of strings at
    /// least 16 characters long, `"sk-a…[REDACTED]"`; shorter values and non-strings are
    /// redacted in full. A prefix tells keys apart without showing a usable part.
    Partial { prefix: RedactionPrefix },
    /// `"[REDACTED:n]"`, the same `n` for the same value within one call of
    /// `SpanProcessors::process` (one batch: a whole run for the agent) or
    /// `process_start` (one span). Processors keep no state between calls, since one
    /// filter serves concurrent runs, so numbers in start events and in the final batch
    /// are independent.
    Indexed,
}

/// 1 to 4 characters kept by `RedactionStyle::Partial`. Built with `TryFrom<u8>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RedactionPrefix(u8);

impl SensitiveDataFilter {
    /// Default exact names: password, passwd, secret, token, apikey, authorization,
    /// cookie, setcookie, privatekey, sessionid, credential, credentials.
    /// Default suffixes: password, secret, apikey, accesskey, privatekey, token,
    /// authorization (so `auth_token`, `access_token`, `OPENAI_API_KEY`,
    /// `client_secret`, `aws_secret_access_key`, `ssh_private_key` and
    /// `proxy-authorization` match). The setters below fail with `invalid_input` on a
    /// name that normalizes to the empty string, which would match every key.
    pub fn new() -> Self;
    /// Replaces the exact names.
    pub fn fields(self, fields: impl IntoIterator<Item = impl Into<String>>) -> Result<Self>;
    // The three setters validate each name at once, so a filter value is always valid
    // and needs no separate `build()`; RFC 0002's builder rule applies to builders with
    // fields that are checked together, like `SpanLimitsBuilder`.
    /// Adds exact names.
    pub fn add_fields(self, fields: impl IntoIterator<Item = impl Into<String>>) -> Result<Self>;
    /// Replaces the suffix names.
    pub fn suffixes(self, suffixes: impl IntoIterator<Item = impl Into<String>>) -> Result<Self>;
    pub fn style(self, style: RedactionStyle) -> Self;
    /// Redacts one JSON value in place, by key (also used on log attributes through
    /// `process_log`).
    pub fn redact_value(&self, value: &mut Value);
}

/// Drops spans by kind or predicate. A span is dropped when its kind is listed or the
/// predicate returns `true`. Dropping a run root drops the run (see "Dropping"). The
/// kind list also applies in `on_start`, so excluded spans send no start event; the
/// predicate sees only finished spans.
/// `Debug` is written by hand (`predicate: ..`), as for `Sampler`.
#[derive(Clone, Default)]
pub struct SpanExclusion { /* kinds, Option<Arc<dyn Fn(&SpanRecord) -> bool + Send + Sync>> */ }

impl SpanExclusion {
    /// Drops nothing.
    pub fn new() -> Self;
    /// Also drops these kinds.
    pub fn kinds(self, kinds: impl IntoIterator<Item = SpanKind>) -> Self;
    /// Also drops the spans `predicate` returns `true` for (replaces an earlier one).
    pub fn drop_if(self, predicate: impl Fn(&SpanRecord) -> bool + Send + Sync + 'static) -> Self;
}

/// Size limits applied last. Strings longer than the limit are cut at a character
/// boundary and end with `"…[truncated <n> bytes]"`; deeper values become
/// `"[depth limit]"`; longer arrays and objects keep their first items. A span changed
/// by the limits gets `krusta.span.truncated=true`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanLimits { /* validated fields */ }

impl SpanLimits {
    /// A builder starting from the defaults. Its `build()` fails with `invalid_input`
    /// for a zero limit (rule 32: no silent correction).
    pub fn builder() -> SpanLimitsBuilder;
    // SpanLimitsBuilder: `max_string_bytes`, `max_depth`, `max_array_len`,
    // `max_object_keys`, `max_attributes`, `max_metadata_keys`, `max_tags`,
    // `max_field_bytes`, `max_name_bytes` setters, then `build() -> Result<SpanLimits>`.
    /// Limits one JSON value in place (also used on logs through `process_log`).
    pub fn limit_value(&self, value: &mut Value);
}
```

Defaults of `SpanLimits`, documented on the builder: strings 16 KiB, depth 16, arrays 256
items, objects 256 keys, 128 attributes, 128 metadata keys, 32 tags, and 256 KiB for each
of `input`, `output` and `metadata` as a whole (serialized JSON size). Past it, `input`
or `output` becomes the string `"[size limit: <n> bytes]"` (both are `Value`), and
`metadata` keeps its keys in order until the budget is used. A span changed this way gets
`krusta.span.truncated=true`. Limits apply to `attributes`, `metadata`,
`input` and `output`; `name` is cut to 1 KiB.

A custom formatter is any `SpanProcessor` (rename attributes, reformat values).

### Trace context

```rust
/// A span's place in a trace.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SpanContext {
    pub trace_id: TraceId,
    pub span_id: SpanId,
}

/// A W3C `traceparent` value from outside Krusta: the parent of a run that joins an
/// existing trace. Serialized as the header string (it is kept with queued runs inside
/// `RequestContext`), with a hand-written `JsonSchema` carrying the header's pattern.
/// Fields are private so an invalid (all-zero) value cannot be built.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TraceParent { /* trace_id, parent_span_id, sampled */ }

impl TraceParent {
    /// `invalid_input` when either id is all zeros.
    pub fn new(trace_id: TraceId, parent_span_id: SpanId, sampled: bool) -> Result<Self>;
    pub fn trace_id(&self) -> &TraceId;
    pub fn parent_span_id(&self) -> &SpanId;
    /// The `sampled` flag (bit 0 of the flags) of the parent.
    pub fn sampled(&self) -> bool;
}

/// Parses a `traceparent` header value. `invalid_input` when:
/// - the version is `ff` or not two lowercase hex characters;
/// - version `00` is not exactly 55 characters `00-<32 hex>-<16 hex>-<2 hex>`;
/// - a later version is shorter than 55 characters, or longer and its character at
///   index 55 is not `-` (the extra fields are ignored, as W3C asks);
/// - the trace id or parent id is all zeros, or any hex is uppercase.
/// Flag bits other than `sampled` are ignored, not rejected.
impl FromStr for TraceParent { /* ... */ }
impl TryFrom<String> for TraceParent { /* FromStr */ }
impl From<TraceParent> for String { /* Display */ }

/// Writes `00-<trace>-<parent>-<01|00>`.
impl fmt::Display for TraceParent { /* ... */ }

/// Supplies an external parent when a run starts (the `tracing` bridge implements it).
/// Implemented for every `Fn() -> Option<TraceParent> + Send + Sync`.
pub trait TraceParentProvider: Send + Sync {
    fn trace_parent(&self) -> Option<TraceParent>;
}
```

**External parents** (`parent_kind: external` on the run's root), in order of
precedence:

1. `GenerateOptions::with_trace_parent(TraceParent)`.
2. `RequestContext::trace_parent: Option<TraceParent>` (a new field, serialized, so a
   queued run keeps its parent). `krusta-server` fills it from the `traceparent` header
   of `POST /v1/agents/{agent_id}/runs` when `ServerBuilder::accept_trace_context(true)`
   is set. It is **off by default**: a client chooses the trace id, and inside a tenant a
   caller who knows another caller's trace id could add a run to that trace. RFC 0006 and
   RFC 0013 show a trace only to a caller who owns every top-level run in it, so the
   injected run would hide the trace from its owner (it never exposes it). Turn it on when
   the callers are your own services. An invalid header is ignored and logged at
   `debug`, as W3C requires; it never fails the request. `tracestate` is not read yet.
3. `AgentBuilder::trace_parent_provider(impl TraceParentProvider + 'static)`, called when
   a run starts, in the caller's current `tracing` span and before the run's own
   `krusta.agent.run` span exists (see "Correlation for logs"). For the `async fn`s
   (`generate`, `generate_as`, `resume(_with)`, and the `#[async_trait]` methods
   `AgentRunner::start` / `resume`) that is their first poll: an application that spawns
   such a future instruments it itself, as with any `tracing` code (`krusta-server`
   already polls them in the caller's span). For the calls that return a lazy stream
   (`stream`, `stream_as`, `resume_stream(_with)`), it is the call itself, not the first
   poll, where the application's span may no longer be current. The builder's
   `Debug` shows the provider as `..`.
4. None: a new trace, as today.

With an external parent, the run's trace id is the parent's, its root's `parent_span_id`
is the parent id, and its `parent_kind` is `external`.

**Krusta parents.** `GenerateOptions::with_parent_span(ParentSpan)` (from
`ToolContext::parent_span`) nests a run under a tool call of another run (an agent used
as a tool): same trace id, the root's parent is the tool call's span, its `parent_kind` is
`run`, and the content policies merge as in "Inputs and outputs". `AgentOutput` gets
`root_span_id: Option<SpanId>`, `content: ContentPolicy`, `top_run_id: RunId` and
`tenant_id: TenantId` next to `trace_id`, and
`GenerateOptions::with_parent_run(&AgentOutput)` nests a follow-up run under a finished
one the same way, with the same merge. Precedence: a Krusta parent wins over all external
ones.

A nested run belongs to its parent's tenant: `ParentSpan` and `AgentOutput` carry the
parent run's `TenantId`, and a run whose own `RequestContext` names another tenant fails
with `invalid_input` before it starts, so `with_parent_span` never writes one tenant's
content into another tenant's traces. A run whose context leaves the tenant at the
default takes the parent's tenant (the usual agent-as-a-tool code passes no context). A
test covers both cases.

**Resumed runs.** RFC 0004 opens a new trace for each segment of a run resumed after
approval. That stays: the stored `RequestContext::trace_parent` applies to the first
segment only, and the agent clears it when it suspends the run. A resumed segment takes
its parent from the resume call:

- `Agent::resume_with(&RunId, ToolApprovalResponse, ResumeOptions)` and
  `resume_stream_with(..)`, where `ResumeOptions` (`#[non_exhaustive]`, `Default`) has
  `with_trace_parent(TraceParent)`. `resume` and `resume_stream` keep their signatures
  and use `ResumeOptions::default()`.
- `AgentRunner::resume` already takes a `RequestContext`; `krusta-server` fills its
  `trace_parent` from the `traceparent` header of `POST /v1/runs/{run_id}/resume` (with
  `accept_trace_context`).

When neither gives a parent, the `trace_parent_provider` runs as for a new run, and
without any the segment starts a new trace. Whenever a segment's trace differs from the
previous segment's, its root gets `krusta.run.previous_trace_id`, so Observe can link the
segments. `impl AgentRunner for Agent`'s `resume`, whose rustdoc says today that the
context is not used, starts reading `context.trace_parent` (same PR, rule 36).

A nested run (with a Krusta parent) that suspends keeps its merged `ContentPolicy` and
its Krusta parent in its suspended state; the resumed segment uses that policy and nests
under the same parent span unless the resume call brings a parent. Content hidden by the
parent stays hidden after a resume.

The open `step n` span of a run that suspends for approval ends with outcome `suspend`
(status `ok`, no stop reason; the root carries `approval_required`). The resumed segment
opens `step n` again, with the same number, as the parent of the decided calls' tool
spans (a test checks it).

**Sampling.** `SampledExporter` takes as a trace's root the span for which
`is_run_root` is true. Honouring an external parent's `sampled` flag is an open question;
Krusta's `Sampler` decides as today. Nested runs share a trace id but export their own
batches, so they are decided separately: `AlwaysOn`, `AlwaysOff` and `Ratio` (by trace
id) still keep or drop a whole trace, but a `Custom` sampler sees each run's root and can
keep one run of a trace and drop another. A kept run whose parent span was dropped (by a
sampler or a processor) points at a span that does not exist; Observe shows it as a
separate run of the same trace. The rustdoc of `SampledExporter`, `Sampler::Custom` and
`Sampler::from_env` (which says Krusta runs start their own trace) change in the same PR
(rule 36).

**Outgoing MCP calls.** `krusta-mcp` opens an `mcp_tool` span under the tool call's span
(through `ToolContext::start_span`) and sends its context as `params._meta.traceparent`
on `tools/call` (MCP SEP-414), over every transport. The flag is the run's external
parent's `sampled` flag when it has one, otherwise `01`, because Krusta samples at export.
`McpClientBuilder::propagate_trace_context(bool)` (default `true`) turns it off for
third-party servers that should not learn trace ids. If a processor drops the `mcp_tool`
span, the server's spans point at a missing parent, as for nested runs above.

**`tracing` bridge.** A new feature `otel-bridge` of `krusta-otlp` provides
`krusta_otlp::bridge::current_trace_parent() -> Option<TraceParent>`, read from the current
`tracing` span's OpenTelemetry context through `tracing-opentelemetry`, and
`bridge::provider()`, a `TraceParentProvider`. The provider runs when the run starts, in
the caller's current span and before `krusta.agent.run` is created, so the parent is the
application's own span (the request span) whatever per-layer filters the OpenTelemetry
layer uses; the run's Krusta spans appear under it in the application's backend. The bridge returns `None` when the
application uses another `0.x` release line of `opentelemetry` than Krusta (the context
types differ); the rustdoc says which one it needs. Its test uses the in-memory exporter
of `opentelemetry_sdk`. This needs new dependencies, which this RFC asks to approve
(rule 5), all optional behind the feature: `opentelemetry`, `tracing-opentelemetry` and
`opentelemetry_sdk` (a normal dependency of `tracing-opentelemetry`), with
`tracing-opentelemetry`'s default features off. The PR lists every crate they add to the
lock file. Nothing else can read the OpenTelemetry context of a
`tracing` span.

**Correlation for logs.** The agent creates three `tracing` spans of its own, with
`.instrument(..)` (never an entered guard held across `.await`). They use the explicit target `krusta_agent`. They are not #492 spans
(which wrap public functions, and for models and tools live in the callee, where the
agent cannot record into them); they are an explicit addition under the `agent` area:

| Span | Level | Wraps |
|---|---|---|
| `krusta.agent.run` | `info` | one run segment, from every entry point (`generate`, `generate_as`, `resume(_with)`, `stream`, `stream_as`, `resume_stream(_with)`, `AgentRunner::start` / `resume`). It is created right after the trace-parent provider runs, once the run id and tenant are known, and covers the synchronous setup (`RunState::new`), `start`'s history load, and then the run's future or the stream's driver (`.instrument(..)`) |
| `krusta.agent.model_call` | `info` | one model call, inside the run span |
| `krusta.agent.tool_call` | `info` | one tool call (the private `run_tool` future), inside the run span |

Each declares the fields `tenant_id` and `run_id` (the #492 names, set at creation) and
`trace_id` and `span_id` (empty, recorded with `Span::record` when the matching Krusta
span opens; they stay empty when the run has no `TraceExporter`). RFC 0015's log layer
(#438) reads them in `on_new_span` and `on_record` and stores them as a `CurrentSpan`
extension (a type of `krusta-observe`). For each event it uses the nearest enclosing span
whose `tenant_id` and `run_id` are both set, with its trace and span ids when they are;
spans without them (never recorded) are skipped, so they cannot hide a parent's ids or
send a log to the default tenant. `krusta-core` gets no task-local. A log inside a custom
`ActiveSpan` (which is not async and opens no `tracing` span) correlates to its tool
call. A test covers a nested span that was never recorded.

- **Trust.** The layer reads these fields only on the three spans above: target exactly
  `krusta_agent` (set explicitly by the agent, not taken from module paths) and one of
  the three names. It ignores
  the same field names on any other span (the #492 spans of other crates included), so an application span whose field value comes from user input cannot move logs
  to another tenant. Code that sets a `krusta*` target on purpose is the application
  choosing its own logs' tenant, which the layer's configuration already allows.
- **Filters.** These spans exist only where the subscriber enables them (`info`). A filter that disables Krusta's
  targets loses log correlation, and under `RunsOnly::Yes` drops logs inside runs. The
  rustdoc of `KrustaLogLayer` and `Server::log_layer()` says to enable `krusta_agent=info`, and a test shows a log inside a run carrying its trace and span
  ids under such a filter, run with a scoped subscriber. Warning automatically about a
  filtered-out bridge is an open question: a layer cannot reliably ask the filter from
  inside its callbacks under a scoped dispatcher.
- **Side effects.** These three spans appear in `fmt` output and in spans exported by
  `tracing-opentelemetry` like any `info` span; they carry ids only (rule of #492). A
  per-layer filter on the `krusta_agent` target removes them from those layers without
  affecting the log layer or the OpenTelemetry bridge (which reads the caller's span
  before the run span exists).
- The agent needs only `tracing`, no `tracing-subscriber`.

### `tracing` spans on public async operations (#492)

These are diagnostics for the application's own telemetry, not Observe records.

- **Which**: every `async fn` reachable from outside its crate (effective visibility, so
  `pub` items in private modules are out), free or inherent, in `crates/*/src`, and every
  async method of an `impl` there of a public `krusta-core` trait (the connector traits,
  `Tool`, `AgentRunner`, `ToolPolicy`, `RateLimiter`, ...). `krusta-testkit` (test
  code) and `xtask` are excluded; default methods of the traits themselves are out of
  scope.
- **How**: `#[tracing::instrument(name = "...", level = "...", skip_all, fields(...))]`.
  `skip_all` is required: arguments can hold content and secrets. On `#[async_trait]`
  methods the attribute goes below `#[async_trait]`, as `tracing` documents.
- **Names**: `krusta.<area>.<operation>`, lowercase: `krusta.agent.generate`,
  `krusta.agent.stream`, `krusta.tool.call`, `krusta.store.get_thread`,
  `krusta.vector.query`, `krusta.client.create_run`, `krusta.mcp.call_tool`. The area is
  the trait (`store`, `cache`, `vector`, `blob`, `queue`, `run_store`, `model`, `trace`)
  or the crate (`agent`, `server`, `client`, `mcp`, `sandbox`, `cli`).
- **Fields**: ids only, never content: `tenant_id`, `run_id`, `thread_id`,
  `resource_id`, `agent_id`, `tool`, `backend` (the crate, for connector impls). Empty
  fields are declared and filled when known.
- **Levels**: `info` for agent runs, tool calls and server requests; `debug` for
  connector calls; `trace` for the in-memory backends.
- **Lint**: `async_fn_without_span` in `lints/`, next to the rule 12 and 13 lints. It
  runs on the expanded code and flags a function in scope whose whole body (for
  `#[async_trait]` methods, the function the macro produces, where `#[instrument]` puts
  its span around the boxed future) creates no `tracing::Span`, through `instrument`, a `*_span!` macro, or `Span::new`. UI tests have
  a passing and a failing example of each form; `cargo xtask quality` runs it; the
  workspace passes with no `allow`.
- **Dependencies to approve (rule 5).** The workspace `tracing` entry gains the
  `attributes` feature (the `tracing-attributes` proc-macro that `#[instrument]` needs;
  it stays `default-features = false`). `tracing` becomes a dependency of every crate
  under `crates/` that has an async function or impl in scope, which is every crate
  except `krusta` (re-exports), `krusta-macros`, `krusta-testkit` and `krusta-studio`:
  `krusta-core`, `krusta-agent`, `krusta-memory`, `krusta-model-rig`, `krusta-mcp`,
  `krusta-otlp`, `krusta-client`, `krusta-sandbox`, `krusta-daytona`, `krusta-tools`,
  `krusta-cli`, `krusta-laravel`, `krusta-postgres`, `krusta-sqlite`, `krusta-redis`,
  `krusta-cloudflare`; today only `krusta-server` has it. The implementation PR checks
  this list against the code. It is small, already in the lock file, and is how every
  Rust library reports spans.

### OTLP mapping (`krusta-otlp`)

Values use OTLP `AnyValue` as the encoder does today (arrays as `arrayValue`, objects as
`kvlistValue`), so they round-trip without guessing whether a string was JSON.

| Field | OTLP |
|---|---|
| `outcome` | attribute `krusta.outcome` |
| `stop_reason` | attribute `krusta.stop_reason` |
| `stop_reason_context` | `krusta.stop_reason.limit`, `.observed`, `.until`, `.source` |
| `tags` | attribute `krusta.tags` (string array) |
| `metadata` | one attribute per key, `krusta.metadata.<key>` |
| `input` / `output` on `agent` and `model` spans | `gen_ai.input.messages` / `gen_ai.output.messages`, in the GenAI conventions' message shape (`role` and `parts`: `text`, `tool_call`, `tool_call_response`, ...), converted from Krusta's `Message`; a structured output is one assistant message with a `text` part holding the JSON |
| `input` / `output` on `tool` spans | `gen_ai.tool.call.arguments` / `gen_ai.tool.call.result` |
| `input` / `output` on other spans | `krusta.input` / `krusta.output` |
| `parent_kind` | attribute `krusta.parent.kind` (`run`, `external`), written only by the encoder from the field (the record never holds this attribute, so there is one source); span `flags` stay unset, because an external parent from the bridge is in the same process and the record does not say which source an external parent came from |
| new kinds | OTLP kind `CLIENT` for `mcp_tool` and `provider_tool`, `INTERNAL` for the rest |

RFC 0015's OTLP ingestion uses the same table in reverse; message parts Krusta does not
know are kept in `krusta.input` / `krusta.output` as they came.

### Deviations from the issues

- #436, timeout path: the agent has no run deadline, so `timeout` as a stop reason is
  defined but not emitted yet; a call that times out is tested as outcome `error`.
- #436, guardrail path: the agent has no guardrails yet, so that row is tested when
  processors run in the loop.
- #436, new kinds "emitted by the agent": `model_step`, `memory` and `mcp_tool` are
  emitted in this phase. `processor`, `client_tool`, `provider_tool` and the four
  `workflow_*` kinds are defined now (one closed list for readers) and emitted when
  guardrails, client and provider tools, and workflows (Phase 4) exist.
- #436, a span kind for streamed chunks: chunks get attributes on the `chat` span instead
  (see "Alternatives"); the issue's goal (time to first token, streaming visible in
  traces) is met.
- #434, a custom child span "inside a tool or step": tools get `ToolContext::start_span`.
  Workflow steps do not exist yet (Phase 4); they get the same API then. A model step has
  no user code to open a span from.
- #434, tags and metadata "round-trip through OTLP attributes": this RFC ships the
  encoding and its test; decoding OTLP back into `SpanRecord` lands with RFC 0015's
  ingestion, which adds the round-trip test.
- #437: the server reads `traceparent` only behind `accept_trace_context(true)`, for the
  security reason above.
- #492: `krusta-testkit` (conformance suites, test code) is outside the lint, like
  `xtask`.
- #436 / #435: the policy-denied tool span is defined now and emitted once the agent runs
  `ToolPolicy` (Phase 4).
- #492, "every public trait method": default methods of the traits themselves are out of
  scope; their implementations in `crates/*/src` are in scope.

## Impact on other RFCs and order of work

- **RFC 0004 (Accepted)**: its Tracing section changes (model steps, memory spans,
  outcome, content capture, processors, trace parents). It changes first, in its own PR,
  after this RFC is accepted (rules 1 and 36).
- **RFC 0006 (Accepted)**: the server reads `traceparent` when
  `ServerBuilder::accept_trace_context(true)` is set; a short amendment PR.
- **RFC 0013**: stores the new fields; `tags`, `metadata`, `outcome` and `stop_reason` are
  filter fields and aggregation dimensions there. Metadata keys reuse its `AttributeKey`.
  An amendment PR (rule 36, RFC 0013 is Proposed) changes four things there: a trace's
  root is the earliest span for which `SpanRecord::is_run_root` holds, not the earliest
  span without a parent; a trace's summary name is `krusta.trace.name` when its root has
  it, otherwise the root's name; trace visibility counts top-level runs only (see
  below); and spans with `krusta.span.dropped` are hidden: left out of span queries,
  aggregations, the summary (name, counts, `running`, `run_ids`, `top_run_ids`), and a
  trace whose spans are all dropped is not listed.
- **Visibility of traces with nested runs** (RFC 0006 and RFC 0013 amendments). Today a
  trace is visible only to a caller who owns every run named by `krusta.run.id` in it,
  and a run the server cannot read back counts as not owned. A run nested under a Krusta
  parent (an agent used as a tool) is started inside the tool, never stored by the
  server's `RunManager`, so its spans would hide the whole trace. Every span therefore
  also carries the reserved attribute `krusta.run.top_id`: the id of the top-level run
  it belongs to (its own run for a top-level run; for a nested run, the parent run's
  `top_id`, passed in `ParentSpan` and `AgentOutput`). Ownership checks use
  `krusta.run.top_id` (falling back to `krusta.run.id` for spans written before it), so a
  nested run is visible exactly when its top-level run is. A run joined through an
  external parent is a top-level run of its own caller. `TraceSummary::run_ids`, a `v1`
  wire field, keeps its meaning (every `krusta.run.id`); the summary gets a new optional
  field `top_run_ids` (every `krusta.run.top_id`, or `krusta.run.id` for spans without
  it), with the same completeness flag, and the fast ownership check of RFC 0013 moves to
  `top_run_ids` (additive on the wire, rule 20). In Rust, `TraceSummary` has public
  fields and no `#[non_exhaustive]`, so a new field breaks struct literals: it becomes
  `#[non_exhaustive]` with a constructor in the same PR (`semver:breaking`), and its
  builders move to it (`MemoryTraces` in `krusta-server/src/traces.rs`,
  `MemoryTraceStore`, the SQL backends, the testkit). `run_ids_complete` becomes `false`
  when either list is incomplete or holds an invalid id, so an incomplete `top_run_ids`
  never passes the fast check. The RFC 0013 amendment covers this too, with the shared
  `trace_root` and `summarize` functions and the testkit summary test.
  Its query filter is `observe::SpanFilter`, so the exclusion processor here is named
  `SpanExclusion`.
- **RFC 0015**: owns `observe::SpanStart`; this RFC adds `parent_kind`, `tags`,
  `metadata` and `input` to it. Starts, updates and logs go through `process_start`,
  `process_update` and `process_log` before RFC 0015's exporters, which run after the
  chain. The current-span bridge is the three agent spans of "Correlation for logs"
  (target `krusta_agent`, fields `tenant_id`, `run_id`, `trace_id`, `span_id`); the layer
  trusts only them, uses the nearest one with tenant and run set, stores a `CurrentSpan`
  extension, and its rustdoc and `Server::log_layer()`'s ask for `krusta_agent=info`.
  This PR updates RFC 0015's "current Krusta span" paragraph to say so (RFC 0015 is
  Proposed, rule 36).
  Span processors take no context argument, so RFC 0015's mention of a "processor
  context" with `metrics()` is dropped in its metrics PR.
  RFC 0015's exporter contract gains, in an amendment PR, the defaulted method
  `EventExporter::holds_provisional_records()` and the rule that the pipeline sends
  spans with `krusta.span.dropped` only to exporters returning `true`. Its ingestion route and `Server::log_layer()` use the server's chain
  (`ServerBuilder::span_processors`).
- **RFC 0012**: the engine sets `interrupted`/`shutdown` and the pause reasons.

Pull requests, one concern each:

1. This RFC.
2. RFC 0004, RFC 0006, RFC 0013 and RFC 0015 amendments.
3. `krusta-core` types: `SpanRecord` constructor and new fields, the new optional fields
   of `observe::SpanStart` (after RFC 0015's types PR), kinds,
   outcome, stop reason, tags, `ContextKeyPath`, `TraceParent`, `SpanContext`, id
   generation, `TraceSummary` `#[non_exhaustive]` with `top_run_ids` and the wider
   `run_ids_complete`; `cargo xtask schema` (types first, rule 2).
4. OTLP mapping, with tests that tags and metadata survive the local exporter
   (`MemoryTraces`) and OTLP encoding (#434).
5. Agent: outcome and stop reason on every path, model step and memory spans, and the
   current-span bridge (`krusta.agent.run`, `krusta.agent.model_call`,
   `krusta.agent.tool_call` with `tenant_id`, `run_id`, `trace_id`, `span_id`), which RFC
   0015's log layer waits for (#436, #437). It adds
   `tracing` to `krusta-agent`, so it comes after the dependency approval of the #492
   section; PR 12 then covers the remaining public async operations and the lint.
6. Agent: tags, metadata, names, environment, request-context keys (#434).
7. `ActiveSpan`, `SpanSink`, `ToolContext::start_span` (#434).
8. `SpanProcessor`, built-ins, `ProcessedExporter`, content capture and hide flags (#435).
   `on_update`/`process_update` need RFC 0015's `SpanUpdate` (its types PR);
   `on_log`/`process_log` and `KrustaLogLayer::processors` land with RFC 0015's logs PR,
   or after it.
9. Trace visibility by top-level run: the agent stamps `krusta.run.id` and
   `krusta.run.top_id` on every span, and `krusta-server` (`access.rs`, `MemoryTraces`)
   and the trace stores check ownership with `krusta.run.top_id`. It lands before Krusta
   parents, so no trace with a nested run is ever hidden from its owner.
10. Trace parents in run options and `RequestContext`, Krusta parents, the server header
   behind `accept_trace_context`, MCP `_meta` (#437).
11. `tracing` bridge (after the dependency approval) (#437).
12. `tracing` spans on public async operations (after the dependency approval), then the
    lint (#492).

## Alternatives considered

- **One span per streamed chunk.** A long answer has thousands of chunks; a span each
  would dwarf the rest of the trace and the store. The first-chunk time and the count
  answer the questions people ask (time to first token, streaming rate). Chunk events
  can come later if span events become first-class fields (see Open questions).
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
- **Read `traceparent` by default.** Simple, but lets one caller add runs to another
  caller's trace inside a tenant; opt-in costs one builder call for services that want it.
- **Truncate a long `StopSource`.** Names come from code; rejecting them finds the bug.

## Open questions

- Can the log layer warn when a filter disables the bridge spans, given that a layer
  cannot query the filter from its callbacks under a scoped dispatcher?
- Span events and links: first-class fields on `SpanRecord`, or attributes as RFC 0015
  ingests them today?
- `tracestate`: pass it through unchanged on outgoing MCP calls?
- Parent-based sampling: should a parent with `sampled=0` drop the run's spans, as the
  OpenTelemetry `parentbased_*` samplers do?
- Request-context keys that contain a dot cannot be addressed by a dotted path; is an
  escape needed?
- When the agent gets client tools and provider tools, which attributes describe them?
- Should `ToolPolicy` get a `name()`, so a denial's `StopReasonContext::source` says which
  policy denied the call?
- With `TraceContent::Full`, should a `chat` span record only the messages added since
  the previous step, to avoid storing the conversation once per step?
