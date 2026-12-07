# RFC 0018: Studio API for tools, MCP servers, request context and model settings

- Status: Proposed
- Phase: 3
- Issues: #447

## Summary

Studio shows agents, the playground, traces and approvals. To test an agent in pieces it
also needs to know where an agent's tools come from, to run one tool alone, to send
request-context values and to try another model or sampling settings in the playground.
This RFC adds that to the HTTP API v1, additively (RFC 0001 rule 20):

- `AgentInfo` gains optional fields: the model, the tool sources (local or an MCP server,
  with its transport), the processors and the JSON Schema of the request-context values
  the agent reads.
- `POST /v1/agents/{agent_id}/tools/{tool_name}/calls` runs one tool with a JSON input and
  answers its output or error. It is off unless the server turns it on (`krusta dev` does).
- `CreateRunRequest` gains `context` (client values, kept apart from the values the
  server's middleware sets) and `settings` (model and sampling). The agent decides what it
  accepts; by default it refuses both, so an existing deployment does not change.

Studio uses these when the server offers them and hides the pages when it answers `404`
or `unsupported`, as it already does for runs. A workspace file browser is left to its
own RFC (open questions).

## Motivation

- A tool fails in a run and the trace shows only its input and error. Running it again
  with the same input, alone, is the fastest way to find out why. Today the only way is
  to write a test.
- MCP tools come from a server the app started (`stdio`) or connects to (`http`). When a
  tool is missing, the first question is which server should have provided it and how it
  was reached.
- Agents read values from the request context (`RequestContext::values`) that middleware
  sets in production (plan, locale, feature flags). In the playground there is no
  middleware, so those code paths cannot be tried.
- Comparing two models or temperatures should not need a rebuild.

## Design

### Agent details (`krusta_core::api`, wire types)

```rust
pub struct AgentInfo {
    pub id: AgentId,
    pub description: Option<String>,
    pub tools: Vec<ToolSpec>,
    // New, all optional and left out of the JSON when absent or empty:
    /// The model, as `provider/name` (for example `anthropic/claude-sonnet-5-5`).
    pub model: Option<String>,
    /// Where the tools come from, in the order the agent adds them.
    pub tool_sources: Vec<ToolSource>,
    /// Input and output processors, in the order they run.
    pub processors: Vec<ProcessorInfo>,
    /// JSON Schema of the client context values the agent accepts (see below). Absent:
    /// the agent accepts none.
    pub context_schema: Option<Value>,
    /// Which run settings a client may change (see below). Absent: none.
    pub settings: Option<SettingsInfo>,
}

/// A set of tools and where it comes from. Tagged by `type`.
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolSource {
    /// Tools written in Rust and added to the agent directly.
    Local { tools: Vec<ToolName> },
    /// Tools listed by an MCP server.
    Mcp {
        /// Name the app gave the server, for display.
        name: String,
        transport: McpTransport,
        tools: Vec<ToolName>,
    },
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
pub enum McpTransport {
    /// A child process. Only the program name: arguments and environment can hold secrets.
    Stdio { command: String },
    /// Streamable HTTP. The URL without user name, query or fragment.
    Http { url: String },
    #[serde(other)]
    Unknown,
}

pub struct ProcessorInfo {
    pub name: String,
    pub kind: ProcessorKind,
}

#[serde(rename_all = "snake_case")]
pub enum ProcessorKind { Input, Output, #[serde(other)] Unknown }
```

Secrets never reach the wire: an MCP `stdio` source names only the program, an `http`
source drops anything but scheme, host, port and path. Processors do not exist in
`krusta-agent` yet; the field is there so the page can be built once, and stays empty
until they land.

`AgentRunner` (RFC 0006) gains one provided method, so existing runners compile:

```rust
/// Everything `GET /v1/agents` shows about this runner beyond id, description and tools.
/// The default has every field empty.
fn details(&self) -> AgentDetails { AgentDetails::default() }

#[non_exhaustive]
#[derive(Debug, Clone, Default)]
pub struct AgentDetails {
    pub model: Option<String>,
    pub tool_sources: Vec<ToolSource>,
    pub processors: Vec<ProcessorInfo>,
    pub context_schema: Option<Value>,
    pub settings: Option<SettingsInfo>,
}
```

`krusta-agent`'s `Agent` fills it from its builder: the model id, one `Local` source for
the tools added with `.tool(...)`, one `Mcp` source per MCP toolset (`krusta-mcp` reports
its name and transport) and the settings it allows.

### Running one tool

```text
POST /v1/agents/{agent_id}/tools/{tool_name}/calls
{"input": {...}, "context": {...}}          (context optional, as in runs)
200 {"output": {...}}
```

```rust
pub struct ToolCallRequest {
    pub input: Value,
    pub context: Option<Map<String, Value>>,
}
pub struct ToolCallResult {
    pub output: Value,
}
```

Errors use the usual envelope: `not_found` for an unknown agent or tool, the tool's own
error (`invalid_input`, `tool`, `timeout`, ...) otherwise. `AgentRunner` gains

```rust
/// Runs one tool outside a run. The default answers `unsupported`.
async fn call_tool(&self, name: &ToolName, input: Value, context: RequestContext) -> Result<Value>;
```

and `Agent` implements it with the same `check_input`, timeout and output cap as a call
from the model, with a fresh `RunId` and `ToolCallId` in the `ToolContext`, and records a
trace with one tool span.

Calling a tool directly skips the model and, for a tool with `requires_approval`, skips the
person who would approve it. So the route is off by default:

```rust
/// Whether `POST .../tools/{tool_name}/calls` is served.
#[non_exhaustive]
pub enum ToolCalls {
    /// The route answers `404`, as if it did not exist (the default).
    Disabled,
    /// Served for callers that may run the agent; tools that require approval still answer
    /// `forbidden` (the approval exists for a reason a test bench does not remove).
    Enabled,
    /// Served, approval-gated tools included. For `krusta dev` and local test benches.
    EnabledWithApprovalTools,
}

impl ServerBuilder {
    pub fn tool_calls(self, mode: ToolCalls) -> Self;
}
```

The generated templates call `.tool_calls(ToolCalls::EnabledWithApprovalTools)` in
`RunMode::Dev` only, next to the Studio router. Authentication and ownership are the ones
of `POST /v1/agents/{agent_id}/runs`.

### Client context values

```rust
pub struct CreateRunRequest {
    // existing fields ...
    /// Values for the agent to read, checked by the agent (see `context_schema`).
    pub context: Option<Map<String, Value>>,
    /// Run settings, checked by the agent (see `settings`).
    pub settings: Option<RunSettings>,
}
```

Values from a client must never pass for values the server set: an agent that reads
`plan` from middleware would otherwise give every caller the plan they ask for. So they go
to a new field, never into `values`:

```rust
pub struct RequestContext {
    pub caller: Caller,
    pub values: Map<String, Value>,
    /// Values the client sent with the request, accepted by the agent. Never mixed into
    /// `values`; a tool reads them with `client_values_as`.
    pub client_values: Map<String, Value>,   // new, serialized with queued runs
    pub extensions: Extensions,
}
```

The server hands the map to `AgentRunner::accept_context(&self, values) -> Result<Map>`
(provided; the default answers `invalid_input` for a non-empty map: "agent `x` accepts no
context values"). `Agent` accepts them when its builder declared a type with
`.client_context::<T: DeserializeOwned + JsonSchema>()`: the map must parse as `T`, and
`T`'s schema is the `context_schema` Studio builds its form from. Size: the map counts
toward the request body limit and is capped at 64 KiB once serialized.

### Run settings

```rust
pub struct RunSettings {
    /// `provider/name`; one of `SettingsInfo::models`.
    pub model: Option<String>,
    /// 0.0 to 2.0.
    pub temperature: Option<f64>,
    /// Greater than 0.0, at most 1.0.
    pub top_p: Option<f64>,
}

pub struct SettingsInfo {
    /// Models a client may pick, the agent's own first. Empty: the model is fixed.
    pub models: Vec<String>,
    /// Whether `temperature` and `top_p` may be set.
    pub sampling: SamplingAccess,
}

#[serde(rename_all = "snake_case")]
pub enum SamplingAccess { Fixed, Adjustable, #[serde(other)] Unknown }
```

`RunInput` gains `settings: RunSettings`, filled only after
`AgentRunner::accept_settings(&self, &RunSettings) -> Result<()>` (provided; refuses any
non-empty settings with `invalid_input`) succeeds. `Agent` accepts the models listed with
`.allow_model(...)` and sampling when `.adjustable_sampling()` was called, and builds the
other model through the same provider factory it was built with. Every value out of range
is `invalid_input`; nothing is clamped.

### Studio

- Agent page: model, tool sources (MCP servers with transport and tools), processors.
- Tools page: pick an agent and a tool, edit the input as JSON (prefilled from
  `input_schema`), run, show output or error and a link to the trace. Hidden when the
  route answers `404`.
- Playground: a request-context panel (a form from `context_schema`, or raw JSON), kept per
  agent in local storage and sent with every chat; a settings panel (model, temperature,
  top-p) when the agent allows them.
- Settings: custom headers sent with every API call, kept per server like the token.

## Alternatives considered

- **Client values merged into `values`.** Simplest for tools, but turns every value an
  agent trusts into one a caller can set. Rejected.
- **A JSON Schema validator on the server** for `context`. Needs a dependency (rule 5) and
  duplicates what `serde` already checks through `T`. Rejected.
- **Tool calls always on, approval-gated tools always refused.** A production server would
  still expose every other tool through a second door. Off by default instead.
- **A separate MCP inventory route** (`GET /v1/mcp/servers`). MCP servers belong to an
  agent's toolsets; listing them with the agent avoids a second ownership check.

## Open questions

- Workspace file browser (read-only and writable sandboxes, issue #447): workspaces are
  per thread and live in `krusta-sandbox`; listing and editing their files needs its own
  routes and ownership rules. Separate RFC.
- Whether `call_tool` should be recorded in the thread's history. Proposed: no, only as a
  trace.
- Processors: this RFC fixes only their display; their trait comes with the processors
  work.
