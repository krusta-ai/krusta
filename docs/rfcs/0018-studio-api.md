# RFC 0018: Studio API for tools, MCP servers, request context and model settings

- Status: Proposed
- Phase: 3
- Issues: #447

## Summary

Studio shows agents, the playground, traces and approvals. To test an agent in pieces it
also needs to know where an agent's tools come from, to run one tool alone, to send
request-context values and to try another model or sampling settings in the playground.
This RFC adds that to the HTTP API v1. On the wire every change is additive (RFC 0001);
in Rust some structs gain fields (see "Rust compatibility").

- `AgentInfo` gains optional fields: the model, the tool sources (local or an MCP server,
  with its transport), the processors, the schema of the client context values the agent
  accepts and the run settings it lets a client change. The server only shows them when
  it is told to (`AgentDetails::Shown`; `krusta dev` does).
- `POST /v1/agents/{agent_id}/tools/{tool_name}/runs` runs one tool as a run of its own
  (stream, approval, cancel and trace as for chat runs). It is off unless the server turns
  it on.
- `CreateRunRequest` gains `context` (client values, kept apart from the values the
  server's middleware sets) and `settings` (model and sampling). The agent decides what it
  accepts; by default it refuses both, so an existing deployment does not change.

Several of these touch what Accepted RFCs 0004 and 0006 fix; "Changes to Accepted RFCs"
lists them; those RFCs were amended first, in their own pull request (#730), as AGENTS.md
rules 1 and 36 require.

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

How the agent knows a tool's source: `Tool` (RFC 0004) gains a provided method,

```rust
/// Where the tool comes from, for display. The default is `None`: a local tool.
fn source(&self) -> Option<ToolOrigin> { None }

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ToolOrigin { Mcp { name: McpServerName, transport: McpTransport } }
```

which the tools of `krusta-mcp` override and wrappers forward. `Agent` lists its tools in
the order they were added, one `ToolSource` per contiguous group of the same origin (local
tools before and after an MCP server give two `Local` entries). A stdio command is the
program's `Path::file_name`, converted with `to_string_lossy`. Processors do not exist in `krusta-agent` yet: the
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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AgentDetails {
    /// `GET /v1/agents` answers id, description and tools only (the default).
    #[default]
    Hidden,
    /// It adds `RunnerDetails` for every caller allowed to see the agent.
    Shown,
}
impl ServerBuilder { pub fn agent_details(self, mode: AgentDetails) -> Self; }
```

### Running one tool

A tool call from Studio is a run whose only step is that call: it goes through the same
run manager, store, stream, cancel, approval and trace as a chat run, so none of that is
specified twice.

```text
POST /v1/agents/{agent_id}/tools/{tool_name}/runs
{"input": {...}, "context": {...}, "thread_id": "...", "resource_id": "..."}
```

The body is a `ToolRunRequest`; the response is that of `POST /v1/agents/{agent_id}/runs`
(a `RunResult`, or the event stream with `Accept: text/event-stream`, with the
`Krusta-Run-Id` header). The run emits `run_started`, `trace_started` when the agent is traced (RFC 0004), one `tool_call` event with the input, the
`tool_result` event (`output`, or the error description the model would have seen, with
`is_error`), one `message` event (role `tool`, a `tool_result` part with the same content,
so a JSON caller finds it in `RunResult.messages`) and the terminal run event. A tool that
fails is a completed run whose result has `is_error`, not a request error; non-2xx answers
are for the request itself, as for runs.

Before anything is stored (rule 15) the server answers:

- `not_found` for an unknown agent, or a tool that is not in `AgentRunner::tools()`;
- `invalid_input` for an `input` that is neither a JSON object nor `null` (what a model can
  send); an absent `input` is `null`;
- the usual run errors (context too large, thread rules) as for chat runs.

A runner that keeps the default `start_tool` answers `unsupported`; like an agent that
fails to start, its run is stored as `failed`.

```rust
#[non_exhaustive]
pub struct ToolRunRequest {
    /// Must be a JSON object (or `null` for a tool without arguments), as from a model.
    #[serde(default)]
    pub input: Value,
    pub context: Option<Map<String, Value>>,   // client values, as in runs (cap and check)
    pub thread_id: Option<ThreadId>,           // same rules and ownership as runs
    pub resource_id: Option<ResourceId>,
}

pub enum RunTarget {
    Agent { agent_id: AgentId },
    /// New, additive: older readers already map unknown targets to `unknown`.
    Tool { agent_id: AgentId, tool_name: ToolName },
    #[serde(other)]
    Unknown,
}
```

The server starts it with a new `RunManager::start_tool(agent, tool: ToolName, request:
ToolRunRequest, context) -> Result<RunId>`, next to `start`. A tool run goes `pending`,
`running`, then terminal, holds a `max_live_runs` slot, is listed by `GET /v1/runs` (whose
`agent_id` filter matches `RunTarget::Tool { agent_id, .. }` too) and can be cancelled,
like a chat run. It is never queued: `QueuedRun` keeps holding a `CreateRunRequest`, so a
tool run whose process dies is failed like a run whose worker died, with no recovery
until the RFC 0012 engine journals tool-run input. With `thread_id` and `resource_id` it
follows the thread rules of chat runs (a missing thread is created) but saves no message
to the thread. Its trace has the usual `invoke_agent` root with one `execute_tool` child
and no `chat` span, so "one trace per run" and the visibility rule hold unchanged.

`AgentRunner` gains

```rust
/// Starts a run that calls the tool `tool` with `arguments`, through the agent's call check and
/// policies. The default answers `unsupported`.
async fn start_tool(&self, input: RunInput, tool: ToolName, arguments: Value)
    -> Result<BoxStream<'static, RunEvent>>;
```

and `Agent` implements it with the tool loop's own call check (RFC 0004, "The call
check"): an unknown tool is `not_found`, an input that fails `check_input` gives an
`is_error` result, a call that needs approval suspends the run with the usual
`ToolApprovalRequest` (Studio's Approvals page resumes it), and a call a policy denies gives
an `is_error` result. It runs the agent's `context_values::<T>()` check as `start` does.
After an approval resume a tool run ends after its `tool_result`; it never calls the
model. So nothing a model call would stop goes through this route.

The route is off unless the server enables it:

```rust
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolRuns {
    /// The route does not exist: `route_not_found` (the default).
    #[default]
    Disabled,
    /// Served to callers that may run the agent.
    Enabled,
}
impl ServerBuilder { pub fn tool_runs(self, mode: ToolRuns) -> Self; }
```

The `krusta new` templates set `ToolRuns::Enabled` and `AgentDetails::Shown` in
`RunMode::Dev` only, next to the Studio router. krusta-server has no per-agent
authorization yet, so "callers that may run the agent" (and see its details) means every
authenticated caller, as for runs.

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
- The server copies the accepted map into `RequestContext::client_values` (replacing
  whatever was there); a queued run keeps it only there, and `start_stored` checks that
  copy again. Likewise `start_stored` checks `settings` again and passes them to
  `RunInput::with_settings`.
- The server then calls `AgentRunner::accept_context(&self, &Map<String, Value>) -> Result<()>`
  (provided; the default answers `invalid_input` for a non-empty map: "agent `x` accepts no
  context values"). This runs when the run is stored as pending (`RunManager`, rule 15) and
  again when it starts, since a queued run may start on another worker.
- `AgentBuilder::client_context::<T: DeserializeOwned + JsonSchema>()` makes `Agent` accept
  maps that parse as `T`; `T`'s schema is `context_schema`. It is independent of the
  existing `context_values::<T>()`, which checks middleware `values` and stays unchanged.
- `RequestContext` and `ToolContext` gain `client_values_as::<T>()`, next to `values_as`.
- `RequestContext` deserializes through `RequestContextRepr`, which gains `client_values`
  (`#[serde(default)]`) and copies it in `TryFrom`, so stored runs keep it.
- A failed `accept_context` or `accept_settings` when a stored run starts fails the run, as
  an agent that fails to start does (RFC 0006, "Stored runs").

### Run settings

```rust
pub struct RunSettings {
    /// One of `SettingsInfo::models`.
    pub model: Option<ModelInfo>,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
}

/// Present only when the agent allows at least one change.
pub struct SettingsInfo {
    /// Models a client may pick, the agent's own first.
    pub models: Vec<ModelInfo>,
    pub sampling: SamplingAccess,
}

#[serde(rename_all = "snake_case")]
pub enum SamplingAccess { Fixed, Adjustable, #[serde(other)] Unknown }
```

- `ModelSettings` gains `top_p: Option<f32>` (additive). `krusta-model-rig` sends it through
  rig's portable `CompletionRequest::top_p`, as it already sends `stop`; each rig wire maps
  it, and one that cannot take it refuses with `unsupported` (rule 22).
- Ranges differ by provider. `ModelProvider` gains a provided
  `check_settings(&ModelSettings) -> Result<()>` (default `Ok`), and `accept_settings`
  calls it on the chosen model (the agent's own or an `allow_model` one) with the settings
  already merged field by field, so a bad choice is `invalid_input` before a run exists.
  `RigModel` checks that `temperature` is finite and in `0.0..=2.0` and `top_p` in
  `0.0..=1.0` (provider-neutral outer bounds; a tighter provider limit, such as Claude's
  `temperature <= 1`, is reported by the provider at send time). It then applies the
  settings part of `convert` (factored into a helper that both use) to a stand-in request
  and calls rig's `DynModel::check`, a dry run of the wire that sends nothing and applies
  the catalog's sampling rules and the wire's own, such as Claude's "`temperature` or
  `top_p`, not both". rig applies catalog rules only when a request sets an option, and
  `temperature` alone is not one, so `convert` always sets the policy
  `on_unsupported = Error`. rig's default policy already acts as `Error`, so this changes
  no policy; a set policy counts as an option, so it turns the catalog rules on for every
  request, and check and send follow the same rules. `CheckError::Unsupported` maps to
  `invalid_input` (the caller chose the settings); `CheckError::Invalid` and any later
  variant go through the existing `from_provider_error` mapping (rule 31). Nothing is
  clamped. An agent's own configured settings are not checked at build time; one its
  model refuses answers `unsupported` when the run sends it. This changes one case: an
  agent that sets only `temperature` (no `stop`) on a model whose catalog entry refuses it
  (rig's `sampling: never` or `reasoning_off`) is refused today only if the provider
  refuses it, with `invalid_input` or `model`, or not at all. It now gets `unsupported`
  before anything is sent, as it already does once it sets `stop`; the implementation PR
  lists this in the changelog, and also updates RFC 0003's `ModelProvider` row and the
  trait rustdoc (rule 36).
- `AgentBuilder::allow_model(model: impl ModelProvider + 'static)` adds a model a client
  may pick, identified by its `ModelProvider::info()`; `build()` fails with
  `invalid_input` on two models with the same `ModelInfo`.
  `AgentBuilder::adjustable_sampling()` allows `temperature` and `top_p`. The agent's own
  model is always allowed; `allow_model` with its `ModelInfo` is the same duplicate error.
- A run's settings override the agent's `ModelSettings` field by field: a field the client
  leaves out keeps the agent's value. (The Rust `GenerateOptions::with_settings` replaces
  settings as a whole; the two stay different on purpose: the HTTP client only names what it
  changes.)
- `AgentRunner::accept_settings(&self, &RunSettings) -> Result<()>` (provided; refuses any
  non-empty settings with `invalid_input`) runs where `accept_context` runs. `RunInput`
  gains `settings: RunSettings`, kept with a suspended run for its resume and recorded on
  the model spans (`gen_ai.request.model`, `gen_ai.request.temperature`,
  `gen_ai.request.top_p`).

### Wire contract

`AgentInfo`'s new fields, `ToolSource`, `McpTransport`, `ProcessorInfo`, `ProcessorKind`,
`SettingsInfo`, `SamplingAccess`, `RunSettings`, `ToolRunRequest` and `RunTarget::Tool`
derive `Serialize`, `Deserialize` and `JsonSchema`; `cargo xtask schema` regenerates
`spec/schemas/`, and `spec/openapi/v1.yaml` gains the route and the fields.

### Rust compatibility

`AgentInfo`, `CreateRunRequest` and `ModelSettings` are built with struct literals (the
`krusta-client` doctest, `krusta-laravel`, `krusta-server`, the model adapters and tests).
Adding fields breaks those in Rust, not on the wire. The first implementation PR marks
them `#[non_exhaustive]` with constructors (`AgentInfo::new(id, tools)`,
`CreateRunRequest::new(messages)` with `with_thread`, `with_resource`, `with_context`,
`with_settings`, `ModelSettings::default()` with `with_temperature`, `with_top_p`, ...),
moves the callers, and is labelled `semver:breaking`. The new structs (`RunSettings`,
`SettingsInfo`, `ToolRunRequest`, `RunnerDetails`) are `#[non_exhaustive]` from the start,
with `ToolRunRequest::new(input)` plus `with_context`, `with_thread`, `with_resource`,
`RunSettings::default()` plus setters, `SettingsInfo::new(models, sampling)`,
`RunInput::with_settings` and `Run::for_tool(agent_id, tool_name)` next to `Run::for_agent`
(`cancel_stored` and the `RunTarget::Unknown` paths handle the new target). RFC 0002 (Proposed)
says `#[non_exhaustive]` is for public enums; it gains "and for wire structs that grow".
No release is affected yet (`0.1.0-alpha.N`).

### Studio

- Agent page: model, tool sources (each MCP server with transport and tools, which is the
  "MCP servers" view the issue asks for; a page that lists them across agents is built
  from the same data), processors once they exist.
- Tools page: pick an agent and a tool, edit the input as JSON (prefilled from
  `input_schema`), run, show the output or the error the tool returned, and link to the
  run's trace. A call that needs approval shows up in Approvals. Always listed; when the
  run answers `route_not_found` it explains how to turn tool runs on
  (`ServerBuilder::tool_runs`), and `unsupported` says the runner cannot run single tools.
- Playground: a request-context panel (a form from `context_schema`, or raw JSON), kept per
  agent and server in local storage and sent with every chat; a settings panel (model,
  temperature, top-p) when the agent allows them.
- Runs and Approvals show the tool name of a tool run (`RunTarget::Tool`).
- Settings: custom headers sent with every API call, kept per server like the token. The
  server's CORS layer mirrors request headers, so no server change is needed.
- Each page gets UI tests for its data logic (`ui/src/lib`), like the existing pages. Server
  URL and API prefix are already in Settings (#716).

## Changes to Accepted RFCs

Amended first, in their own pull request (#730).

RFC 0006 (HTTP server):

- `AgentRunner` gains the provided methods `details`, `start_tool`, `accept_context` and
  `accept_settings`; `RunInput` gains `settings`; `RequestContext` gains `client_values`.
- `CreateRunRequest` gains `context` and `settings`; `AgentInfo` gains the details;
  `RunTarget` gains `Tool`.
- `ServerBuilder` gains `agent_details` and `tool_runs`; `RunManager` gains `start_tool`
  (tool runs are never queued); the `agent_id` filter of `GET /v1/runs` matches tool runs.
- `RequestContext` gains `client_values_as`.
- The route list gains `POST /v1/agents/{agent_id}/tools/{tool_name}/runs`, a run route
  with the ownership, stream and stored-run rules of `POST /v1/agents/{agent_id}/runs`.

RFC 0004 (agent):

- `Tool` gains the provided `source() -> Option<ToolOrigin>` (default `None`).
- `Agent` implements the new `AgentRunner` methods; `AgentBuilder` gains `client_context`,
  `allow_model` and `adjustable_sampling`; `ToolContext` gains `client_values_as`.
- A tool run's trace is an `invoke_agent` root with one `execute_tool` child.
- `chat` spans gain `gen_ai.request.temperature` and `gen_ai.request.top_p` when set.

## Alternatives considered

- **Client values merged into `values`.** Simplest for tools, but turns every value an
  agent trusts into one a caller can set. Rejected.
- **A JSON Schema validator on the server.** Needs a dependency (rule 5) and duplicates what
  `serde` already checks through `T`. Rejected.
- **A plain request/response route for tool calls** (`.../calls` answering the output).
  It needed its own lifecycle, slot, cancel, approval, error and trace rules, and still
  could not show a tool's error, which the server redacts in error envelopes. As a run, the
  error is the `tool_result` the model would see, and everything else exists already.
- **Tool runs always on.** A production server would expose every tool through a second
  door. Off by default instead.
- **A `"provider/name"` string for models.** Model ids contain `/`; `ModelInfo` is already
  a wire type.

## Open questions

- Workspace file browser (read-only and writable sandboxes, also in #447): workspaces are
  per thread and live in `krusta-sandbox`; listing and editing their files needs its own
  routes and ownership rules. Separate issue and RFC.
- The input and output processor trait (the `processors` field is display only).
- Some models take `temperature` or `top_p`, not both. `check_settings` refuses that
  choice with `invalid_input`; whether Studio should prevent it in the form is open.
- Dev mode has no authentication and tool runs make every tool directly callable. A
  `Host` header check against DNS rebinding in `RunMode::Dev` belongs with that work.
