# RFC 0018: Studio API for tools, MCP servers, request context and model settings

- Status: Proposed
- Phase: 3
- Issues: #447

## Summary

Studio shows agents, the playground, traces and approvals. To test an agent in pieces it
also needs to know where an agent's tools come from, to run one tool alone, to send
request-context values and to try another model or sampling settings in the playground.
This RFC adds that to the HTTP API v1. On the wire every change is additive (RFC 0001);
in Rust two structs gain fields (see "Rust compatibility").

- `AgentInfo` gains optional fields: the model, the tool sources (local or an MCP server,
  with its transport), the processors, the schema of the client context values the agent
  accepts and the run settings it lets a client change. The server only shows them when
  it is told to (`AgentDetails::Shown`; `krusta dev` does).
- `POST /v1/agents/{agent_id}/tools/{tool_name}/calls` runs one tool and answers its output
  or error, with the run and trace it recorded. It is off unless the server turns it on.
- `CreateRunRequest` gains `context` (client values, kept apart from the values the
  server's middleware sets) and `settings` (model and sampling). The agent decides what it
  accepts; by default it refuses both, so an existing deployment does not change.

Several of these touch what Accepted RFC 0006 fixes; "Changes to RFC 0006" lists them, and
RFC 0006 is amended in its own pull request before this one is implemented (AGENTS.md
rules 1 and 36).

## Motivation

- A tool fails in a run and the trace shows only its input and error. Running it again
  with the same input, alone, is the fastest way to find out why.
- MCP tools come from a server the app started (`stdio`) or connects to (`http`). When a
  tool is missing, the first question is which server should have provided it.
- Agents read values from the request context that middleware sets in production (plan,
  locale, feature flags). In the playground there is no middleware, so those code paths
  cannot be tried.
- Comparing two models or temperatures should not need a rebuild.

## Design

### Agent details (`krusta_core::api`, wire types)

```rust
pub struct AgentInfo {
    pub id: AgentId,
    pub description: Option<String>,
    pub tools: Vec<ToolSpec>,
    // New: optional, left out of the JSON when absent or empty.
    /// The agent's model.
    pub model: Option<ModelInfo>,               // existing wire type { provider, model }
    /// Where the tools come from, in the order the agent adds them.
    pub tool_sources: Vec<ToolSource>,
    /// Input and output processors, in the order they run. Display only.
    pub processors: Vec<ProcessorInfo>,
    /// JSON Schema (schemars output, with `$defs`/`$ref`) of the client context values the
    /// agent accepts. Absent: it accepts none.
    pub context_schema: Option<Value>,
    /// Run settings a client may change. Absent: none.
    pub settings: Option<SettingsInfo>,
}

/// A set of tools and where it comes from. Tagged by `type`.
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolSource {
    /// Tools written in Rust and added to the agent directly.
    Local { tools: Vec<ToolName> },
    /// Tools listed by an MCP server.
    Mcp { name: McpServerName, transport: McpTransport, tools: Vec<ToolName> },
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpTransport {
    /// A child process: the program's file name only (no directory, arguments or
    /// environment, which can hold secrets).
    Stdio { command: String },
    /// Streamable HTTP: `scheme://host[:port]` only. Hosted servers put keys in the path.
    Http { origin: String },
    #[serde(other)]
    Unknown,
}

pub struct ProcessorInfo { pub name: String, pub kind: ProcessorKind }

#[serde(rename_all = "snake_case")]
pub enum ProcessorKind { Input, Output, #[serde(other)] Unknown }
```

`McpServerName` moves the rule `krusta-mcp` already checks for a client's name (1 to 64
characters of `A-Za-z0-9_-`) into a `krusta-core` newtype (rule 9), and `McpClientBuilder`
uses it. `McpTransport::Http::origin` is built from the parsed `Url` in `krusta-mcp`, next
to its existing `redact_url`, so there is one normalizer (rule 34).

How the agent knows a tool's source: `Tool` (RFC 0003) gains a provided method,

```rust
/// Where the tool comes from, for display. The default is `None`: a local tool.
fn source(&self) -> Option<ToolOrigin> { None }

pub enum ToolOrigin { Mcp { name: McpServerName, transport: McpTransport } }
```

which the tools of `krusta-mcp` override and wrappers forward. `Agent` groups its tools by
origin, in the order they were added. Processors do not exist in `krusta-agent` yet: the
field stays empty until they land with their own design; this RFC only fixes how they are
shown.

`AgentRunner` gains a provided method, so existing runners compile:

```rust
/// What `GET /v1/agents` shows beyond id, description and tools. Default: all empty.
fn details(&self) -> RunnerDetails { RunnerDetails::default() }

#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct RunnerDetails {
    pub model: Option<ModelInfo>,
    pub tool_sources: Vec<ToolSource>,
    pub processors: Vec<ProcessorInfo>,
    pub context_schema: Option<Value>,
    pub settings: Option<SettingsInfo>,
}
```

Model names and MCP hosts are internal details, so the server does not show them unless
asked:

```rust
pub enum AgentDetails {
    /// `GET /v1/agents` answers id, description and tools only (the default).
    Hidden,
    /// It adds `RunnerDetails` for every caller allowed to see the agent.
    Shown,
}
impl ServerBuilder { pub fn agent_details(self, mode: AgentDetails) -> Self; }
```

### Running one tool

```text
POST /v1/agents/{agent_id}/tools/{tool_name}/calls
{"input": {...}, "context": {...}, "thread_id": "...", "resource_id": "..."}
200 {"output": {...}, "run_id": "...", "trace_id": "..."}
```

```rust
pub struct ToolCallRequest {
    /// Must be a JSON object (or `null` for a tool without arguments), as from a model.
    pub input: Value,
    pub context: Option<Map<String, Value>>,   // client values, as in runs
    pub thread_id: Option<ThreadId>,           // same ownership checks as runs
    pub resource_id: Option<ResourceId>,
}
pub struct ToolCallResult {
    pub output: Value,
    pub run_id: RunId,
    pub trace_id: TraceId,
}
```

The server stores the call as a run (status `completed` or `failed`, no messages), owned by
the caller and tagged with the caller's tenant, before it runs the tool. So the trace it
records (one `tool` span with `krusta.run.id` and `krusta.tenant.id`) follows the existing
visibility rule, and Studio links to it. The call is not added to the thread's history.

`AgentRunner` gains

```rust
/// Runs one tool outside a model turn. The default answers `unsupported`.
async fn call_tool(&self, call: ToolCallInput) -> Result<Value>;

#[non_exhaustive]
pub struct ToolCallInput {
    pub run_id: RunId,
    pub name: ToolName,
    pub input: Value,
    pub thread_id: Option<ThreadId>,
    pub resource_id: Option<ResourceId>,
    pub context: RequestContext,
}
```

and `Agent` implements it with the same `check_input`, timeout and output cap as a call
from the model. A client that disconnects drops the request; the call keeps running to its
end in a spawned task (rule 33), like a run, and its result stays in the stored run and
trace.

Errors: `route_not_found` when the route is off, `not_found` for an unknown agent or tool,
`invalid_input` for a non-object input, and the tool's own error otherwise. The server's
redaction of `tool`, `backend`, `model` and `internal` messages (RFC 0006, "Errors") stays:
Studio shows the code, and the full message from the trace's span, which only the caller
can read.

Calling a tool directly skips the model and, for an approval-gated tool, the person who
would approve it:

```rust
pub enum ToolCalls {
    /// The route does not exist: `route_not_found` (the default).
    Disabled,
    /// Served to callers that may run the agent; a tool whose spec has `requires_approval`
    /// (which includes `AgentBuilder::require_approval`) answers `policy_denied`.
    Enabled,
    /// Served, approval-gated tools included. For `krusta dev` and local test benches.
    /// Once RFC 0011 authorization lands, it also needs `Action::Approve` on the agent.
    EnabledWithApprovalTools,
}
impl ServerBuilder { pub fn tool_calls(self, mode: ToolCalls) -> Self; }
```

The server checks `requires_approval` from `AgentRunner::tools()` before it calls the
runner. The `krusta new` templates set `ToolCalls::EnabledWithApprovalTools` and
`AgentDetails::Shown` in `RunMode::Dev` only, next to the Studio router.

### Client context values

```rust
pub struct CreateRunRequest {
    // existing fields ...
    /// Values for the agent to read (see `context_schema`).
    pub context: Option<Map<String, Value>>,
    /// Run settings (see `settings`).
    pub settings: Option<RunSettings>,
}
```

Values from a client must never pass for values the server set: an agent that reads
`plan` from middleware would otherwise give every caller the plan they ask for. So they go
to a new field:

```rust
pub struct RequestContext {
    pub caller: Caller,
    pub values: Map<String, Value>,
    /// Values the client sent and the agent accepted. Never mixed into `values`; read them
    /// with `client_values_as::<T>()`. Serialized with queued runs (`#[serde(default)]`).
    pub client_values: Map<String, Value>,
    pub extensions: Extensions,
}
```

- The server rejects a `context` over 64 KiB once serialized with `invalid_input`, before
  any runner sees it, so every runner behaves the same.
- It then calls `AgentRunner::accept_context(&self, &Map<String, Value>) -> Result<()>`
  (provided; the default answers `invalid_input` for a non-empty map: "agent `x` accepts no
  context values"). This runs when the run is stored as pending (`RunManager`, rule 15) and
  again when it starts, since a queued run may start on another worker.
- `AgentBuilder::client_context::<T: DeserializeOwned + JsonSchema>()` makes `Agent` accept
  maps that parse as `T`; `T`'s schema is `context_schema`. It is independent of the
  existing `context_values::<T>()`, which checks middleware `values` and stays unchanged.
- `ToolContext` gains `client_values_as::<T>()`, next to `values_as`.

### Run settings

```rust
pub struct RunSettings {
    /// One of `SettingsInfo::models`.
    pub model: Option<ModelInfo>,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
}

pub struct SettingsInfo {
    /// Models a client may pick, the agent's own first. Empty: the model is fixed.
    pub models: Vec<ModelInfo>,
    pub sampling: SamplingAccess,
}

#[serde(rename_all = "snake_case")]
pub enum SamplingAccess { Fixed, Adjustable, #[serde(other)] Unknown }
```

- `ModelSettings` gains `top_p: Option<f32>` (additive). Ranges differ by provider, so each
  provider adapter checks the values it sends and answers `invalid_input` for one out of
  range; a provider without `top_p` answers `unsupported` (rule 22). Nothing is clamped.
- `AgentBuilder::allow_model(model: impl ModelProvider + 'static)` adds a model a client
  may pick, identified by its `ModelProvider::info()`; `build()` fails with
  `invalid_input` on two models with the same `ModelInfo`.
  `AgentBuilder::adjustable_sampling()` allows `temperature` and `top_p`.
- `AgentRunner::accept_settings(&self, &RunSettings) -> Result<()>` (provided; refuses any
  non-empty settings with `invalid_input`) runs where `accept_context` runs. `RunInput`
  gains `settings: RunSettings`, kept with a suspended run for its resume and recorded on
  the model spans (`gen_ai.request.model`, `gen_ai.request.temperature`,
  `gen_ai.request.top_p`).

### Wire contract

`AgentInfo`'s new fields, `ToolSource`, `McpTransport`, `ProcessorInfo`, `ProcessorKind`,
`SettingsInfo`, `SamplingAccess`, `RunSettings`, `ToolCallRequest` and `ToolCallResult`
derive `Serialize`, `Deserialize` and `JsonSchema`; `cargo xtask schema` regenerates
`spec/schemas/`, and `spec/openapi/v1.yaml` gains the route and the fields.

### Rust compatibility

`AgentInfo` and `CreateRunRequest` are built with struct literals (the `krusta-client`
doctest, `krusta-laravel`, tests). Adding fields breaks those in Rust, not on the wire. The
first implementation PR marks both `#[non_exhaustive]`, adds `CreateRunRequest::new(messages)`
with `with_thread`/`with_resource`/`with_context`/`with_settings`, and moves the callers;
it is labelled `semver:breaking`. No release is affected yet (`0.1.0-alpha.N`).

### Studio

- Agent page: model, tool sources (each MCP server with transport and tools, which is the
  "MCP servers" view the issue asks for; a page that lists them across agents is built
  from the same data), processors once they exist.
- Tools page: pick an agent and a tool, edit the input as JSON (prefilled from
  `input_schema`), run, show the output or the error code, and link to the trace. Hidden
  when the route answers `route_not_found` or `unsupported`, never for a `not_found` tool.
- Playground: a request-context panel (a form from `context_schema`, or raw JSON), kept per
  agent and server in local storage and sent with every chat; a settings panel (model,
  temperature, top-p) when the agent allows them.
- Settings: custom headers sent with every API call, kept per server like the token. The
  server's CORS layer mirrors request headers, so no server change is needed.
- Each page gets UI tests for its data logic (`ui/src/lib`), like the existing pages. Server
  URL and API prefix are already in Settings (#716).

## Changes to RFC 0006

Amended in its own pull request first:

- `AgentRunner` gains the provided methods `details`, `call_tool`, `accept_context` and
  `accept_settings`; `RunInput` gains `settings`; `RequestContext` gains `client_values`.
- `ServerBuilder` gains `agent_details` and `tool_calls`.
- The route list gains `POST /v1/agents/{agent_id}/tools/{tool_name}/calls`, and the wire
  types list the new types.
- Ownership: a tool call is stored as a run of the caller, so the trace rule applies
  unchanged.

## Alternatives considered

- **Client values merged into `values`.** Simplest for tools, but turns every value an
  agent trusts into one a caller can set. Rejected.
- **A JSON Schema validator on the server.** Needs a dependency (rule 5) and duplicates what
  `serde` already checks through `T`. Rejected.
- **Tool calls always on, approval-gated tools refused.** A production server would still
  expose every other tool through a second door. Off by default instead.
- **Unredacted tool errors in dev mode.** The trace already holds the message for the caller
  who may read it; a second path for error text is not worth a mode.
- **A `"provider/name"` string for models.** Model ids contain `/`; `ModelInfo` is already
  a wire type.

## Open questions

- Workspace file browser (read-only and writable sandboxes, also in #447): workspaces are
  per thread and live in `krusta-sandbox`; listing and editing their files needs its own
  routes and ownership rules. Separate issue and RFC.
- The input and output processor trait (the `processors` field is display only).
