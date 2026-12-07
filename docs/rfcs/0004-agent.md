# RFC 0004: Agent, tool loop and streaming

- Status: Accepted
- Phase: 1
- Issues: #14, #15, #16, #17, #18, #19, #547, #552, #447

## Summary

`krusta-agent` holds the agent runtime: an `Agent` (a model with instructions and tools)
built by a typed builder, a tool loop with a step limit, streaming as a
`futures::Stream` of `RunEvent`s, structured output parsed into a user type, and an
`AgentRunner` impl so `krusta-server` (RFC 0006) can serve agents, and message history
through `krusta-memory`. It depends on `krusta-core` and `krusta-memory`; the facade re-exports it as `krusta::agent` behind the default feature
`agent`.

## Motivation

Phase 1 needs one way to run a model with tools that the SDK user, the HTTP server and the
CLI share. Everything it needs already exists as contracts in `krusta-core`
(`ModelProvider`, `Tool`, `RunEvent`, `Run`, `AgentRunner`), so the runtime adds no wire
types: what it produces is already in `spec/schemas/`.

## Design (complete types)

### Crate and dependencies

`krusta-agent` depends on `krusta-core`, `krusta-memory` (message history, no third-party
dependencies of its own), `async-trait`, `futures-core`, `futures-util`,
`serde`, `serde_json`, `schemars` and `tokio` with only the `sync` feature (the bounded
channel behind `AgentStream`) and the `rt` feature (only `Handle::try_current` and
`Handle::spawn`, to export the spans of a dropped run; see Tracing). No new third-party
crate. The run itself never spawns a task; tests use the workspace `tokio`.

### Public types

```rust
/// Default for `AgentBuilder::max_steps`.
pub const DEFAULT_MAX_STEPS: NonZeroU32 = /* 10 */;
/// Default for `AgentBuilder::max_parallel_tools`.
pub const DEFAULT_MAX_PARALLEL_TOOLS: NonZeroUsize = /* 8 */;

/// A model with instructions and tools, run in a loop until it answers.
/// Cheap to clone (Arc inside), Send + Sync + Clone + 'static (asserted at compile time).
#[derive(Clone)]
pub struct Agent { /* Arc<config> */ }

impl Agent {
    /// `AgentId` (used as is), `&str` and `String` (validated) all work; an invalid id
    /// is kept and reported by `build()`. `Error: Into<Error>`, not `Error = Error`:
    /// `AgentId` converts into itself with `Infallible` (std's blanket impl), and
    /// krusta-core has `From<Infallible> for Error`.
    pub fn builder(id: impl TryInto<AgentId, Error: Into<Error>>) -> AgentBuilder;
    pub fn id(&self) -> &AgentId;
    pub fn description(&self) -> Option<&str>;
    pub fn tools(&self) -> Vec<ToolSpec>;          // registration order
    pub fn max_steps(&self) -> NonZeroU32;
    pub fn max_parallel_tools(&self) -> NonZeroUsize;
    pub fn memory(&self) -> Option<&Memory>;

    pub async fn generate(&self, input: impl Into<AgentInput>, options: GenerateOptions)
        -> Result<AgentOutput>;
    pub fn stream(&self, input: impl Into<AgentInput>, options: GenerateOptions)
        -> AgentStream;
    pub async fn generate_as<T: JsonSchema + DeserializeOwned>(
        &self, input: impl Into<AgentInput>, options: GenerateOptions,
    ) -> Result<Structured<T>>;
}

/// Clone (an invalid id is kept in an `Arc` until `build`), so one partly configured
/// builder can start several agents. `Debug` shows the model's info, not the provider.
#[must_use]
#[derive(Clone)]
pub struct AgentBuilder { /* … */ }
impl AgentBuilder {
    pub fn description(self, description: impl Into<String>) -> Self;
    pub fn model(self, model: impl ModelProvider + 'static) -> Self;      // required
    pub fn model_arc(self, model: Arc<dyn ModelProvider>) -> Self;
    pub fn instructions(self, instructions: impl Into<String>) -> Self;
    /// Instructions built per run from the caller; replaces `instructions`.
    pub fn instructions_fn(self,
        build: impl Fn(&RequestContext) -> String + Send + Sync + 'static) -> Self;
    pub fn tool(self, tool: impl Tool + 'static) -> Self;
    pub fn tool_arc(self, tool: Arc<dyn Tool>) -> Self;
    pub fn tools(self, tools: impl IntoIterator<Item = Arc<dyn Tool>>) -> Self;
    pub fn max_steps(self, max_steps: NonZeroU32) -> Self;                // default 10
    pub fn max_parallel_tools(self, max: NonZeroUsize) -> Self;           // default 8
    pub fn memory(self, memory: krusta_memory::Memory) -> Self;           // default none
    pub fn traces(self, exporter: Arc<dyn TraceExporter>) -> Self;        // default none
    pub fn settings(self, settings: ModelSettings) -> Self;
    // Run execution (RFC 0012), added with the engine in Phase 4; see "Run execution":
    /// Appended to the `ToolPolicy` chain.
    pub fn tool_policy(self, policy: Arc<dyn ToolPolicy>) -> Self;
    /// The effect of a tool the agent does not own (MCP tools).
    pub fn tool_effect(self, name: impl TryInto<ToolName, Error: Into<Error>>,
        effect: ToolEffect) -> Self;
    pub fn max_invalid_tool_calls(self, max: NonZeroU32) -> Self;         // default 3
    pub fn approval_wait(self, policy: WaitPolicy) -> Self;               // default 24 h, decline
    pub fn resume_version(self, version: ResumeVersion) -> Self;          // Latest
    /// invalid_input: invalid id, no model, two tools with one name, a `require_approval`
    /// or `tool_effect` name that is invalid or names no tool. (Zero limits
    /// cannot be expressed: the types are `NonZero*`.)
    pub fn build(self) -> Result<Agent>;
}

/// The new messages of a run. From &str / String (one user message), Message, Vec<Message>;
/// also FromIterator<Message>.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AgentInput { /* Vec<Message> */ }
impl AgentInput {
    pub fn new(messages: Vec<Message>) -> Self;
    pub fn messages(&self) -> &[Message];
    pub fn into_messages(self) -> Vec<Message>;
}

/// Per-run options; `Default` uses the agent's own settings. `Debug` is written by hand
/// and shows the override model's `ModelInfo`, not the provider.
#[derive(Clone)]
#[non_exhaustive]
pub struct GenerateOptions {
    pub run_id: Option<RunId>,                    // generated when None
    pub thread_id: Option<ThreadId>,
    pub resource_id: Option<ResourceId>,
    pub context: RequestContext,
    pub max_steps: Option<NonZeroU32>,
    pub settings: Option<ModelSettings>,
    pub model: Option<Arc<dyn ModelProvider>>,
    pub structured_retries: u32,                  // default 1
    pub on_invalid_output: OnInvalidOutput,       // default Strict
    pub structuring: Option<StructuringModel>,    // default None
    pub schema_injection: SchemaInjection,        // default Auto
    pub schema_format: SchemaFormat,              // default Full
}
// with_run_id, with_thread, with_resource, with_context, with_max_steps, with_settings,
// with_model, with_model_arc, with_structured_retries, with_on_invalid_output,
// with_structuring_model, with_schema_injection, with_schema_format

/// How generate_as gives the model the schema.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SchemaInjection {
    #[default]
    Auto,             // output_schema; after one `unsupported`, System for the rest of the run
    Native,           // output_schema only; `unsupported` fails the run
    System,           // instructions appended to the system prompt
    LastUserMessage,  // instructions appended to the last user message of each request
    FinalAnswerTool,  // a synthetic `final_answer` tool whose arguments are the answer
}

/// How the schema is written in instructions (never in the native output_schema).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SchemaFormat {
    #[default]
    Full,             // the JSON Schema
    Compact,          // a type sketch: `{ celsius?: number | null, city: string }`
}
// (all #[must_use])

/// A second model that turns the agent's answer into generate_as's output type.
#[derive(Clone, Debug)]                 // Debug by hand: prints model.info()
#[non_exhaustive]
pub struct StructuringModel {
    pub model: Arc<dyn ModelProvider>,
    pub instructions: Option<String>,   // None: a built-in "convert this answer" prompt
    pub input: StructuringInput,        // default Answer
}
// new, from_arc, with_instructions, with_input

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StructuringInput {
    #[default]
    Answer,         // only the final answer
    Conversation,   // plus the run's input and messages, as a plain-text transcript
}

/// What generate_as does once the retries are spent.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnInvalidOutput {
    #[default]
    Strict,                 // fail with ErrorCode::Model
    Fallback(Value),        // complete the run with this value (deserialized into T up front)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StopReason {
    /// The model answered without asking for a tool.
    Finished,
    /// max_steps model calls were made and the last one still asked for tools.
    MaxSteps,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Step {
    pub message: Message,                 // the assistant message
    pub tool_results: Option<Message>,    // the `tool` message, None without tool calls
    pub usage: Usage,
    pub finish_reason: FinishReason,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AgentOutput {
    pub run: Run,                 // completed, usage summed over every model call
    pub messages: Vec<Message>,   // new messages in order (input not included)
    pub steps: Vec<Step>,
    pub text: String,             // text of the last assistant message
    pub finish_reason: FinishReason,  // of the last model call
    pub stop: StopReason,
    pub approval: Option<ToolApprovalRequest>,  // calls waiting when stop is Suspended
    pub trace_id: Option<TraceId>,  // the run's trace; None without an exporter
}
impl AgentOutput { pub fn usage(&self) -> Usage; }

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Structured<T> {
    pub value: T,                         // parsed, or the fallback when `invalid` is Some
    pub output: AgentOutput,
    pub invalid: Option<InvalidAnswer>,   // why the model's last answer was not used
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct InvalidAnswer { pub message: String, pub line: usize, pub column: usize }

/// Stream<Item = RunEvent> + Send + Sync + Unpin + 'static (asserted at compile time),
/// and a `FusedStream`: once it returned `None` it keeps returning `None`.
#[must_use = "streams do nothing unless polled"]
pub struct AgentStream { /* driver future + bounded receiver */ }
impl AgentStream { pub fn run_id(&self) -> &RunId; }

impl AgentRunner for Agent { /* see below */ }
```

No new error type: failures are `krusta_core::Error` with an existing `ErrorCode`
(`invalid_input` for configuration and input, the provider's code for model failures,
`model` for invalid structured output).

### Tool loop

One private implementation (`RunState::run_steps`) serves `generate`, `generate_as`,
`stream` and `AgentRunner::start`. They differ only in the event sink: `generate` discards
events and calls `ModelProvider::generate`; `stream` sends events to a bounded channel and
calls `ModelProvider::stream`.

1. **Validate first.** Empty input, or (with memory) a `thread_id`
   without a `resource_id` → `invalid_input`, before any model call. The run is `Run::for_agent(id)` with the chosen `run_id`, `thread_id` and
   `resource_id`, moved to `running`.
2. **Instructions** are resolved once per run: the static text, or `instructions_fn`
   called with `GenerateOptions::context`. Empty text means no system prompt.
3. **Each step** sends one `ModelRequest`: `system` = instructions, `messages` = the
   recalled history (see Memory), then the input, then every message the run created, `tools` = the agent's tool specs, `settings`
   = the options' settings or the agent's, `output_schema` only for `generate_as`. Its
   usage is added to `run.usage` and, when streaming, sent as a `Usage` event.
4. **No tool calls** in the answer → the loop stops with `StopReason::Finished`,
   whatever the `finish_reason` (`length` and `content_filter` are reported, not errors).
5. **Tool calls** → every call is checked (below), the allowed ones run **concurrently**
   in the same task, at most `max_parallel_tools` (default 8) at a time
   (`futures_util::stream::iter(..).buffered(n)`, no spawn), and one `Role::Tool` message
   with one `ToolResult` per call, **in call order**, is appended. The cap bounds the load
   a model can put on tools and backends with one answer that asks for many calls.
6. **Tool failures never fail the run.** A tool `Err` becomes a `ToolResult` with
   `is_error: true` and output `{"error": {"code", "message"}}` (the `ErrorBody` shape the
   HTTP API uses); an unknown tool becomes the same with code `not_found` and the list of
   available tools. The model sees it and can recover.
   **Security:** for `internal` and `backend` errors the message is replaced by a generic
   one ("the tool failed (internal error)" / "(backend error)"), keeping the code. Their
   messages often hold internals (connection strings, hosts, paths, queries) that must not
   reach the model, the transcript or the thread. A tool that wants the model to see a
   reason uses another code (`tool`, `invalid_input`, ...).
7. **Model failures fail the run**: `generate` returns the error; the stream ends with
   `RunFinished { status: failed, error }`. A model stream that ends without a finish
   event is a `model` error too.
8. **`max_steps`** bounds model calls. When the last allowed call still asks for tools,
   those tools run (so every tool call in the transcript has a result and the thread can
   continue), then the loop stops with `StopReason::MaxSteps`. This is not an error: the
   run is `completed`, `text` may be empty, `finish_reason` is that of the last
   model call (normally `tool_calls`).

`ToolContext` gets `run_id`, `call_id`, `thread_id` and `resource_id` of the run, the
`agent_id`, the caller's `RequestContext` as `request` (an `Arc` shared by every call of the
run, typed `extensions` included) and a `cancellation` token (`krusta_core::cancel`,
std-only) that fires when the run's state is dropped: finished, failed, cancelled, or a
dropped stream. A tool that only awaits is already cancelled by the drop; the token is for
work it started elsewhere. `AgentBuilder::context_values::<T>()` makes a run whose context
`values` do not parse as `T` fail with `invalid_input` before any model call;
`ToolContext::values_as::<T>()` (and `RequestContext::values_as`) gives tools the same check;
its error reaches the model and never quotes the values.
A JSON Schema validator was not added (rule 5): serde parsing is the check that matters. A run suspended for approval keeps its
context (extensions included) until it is resumed or expires, and the resumed tools see the
starting caller's context, not the approver's; passing the resumer's identity to tools is an
open question.

#### The call check (approval and policies)

Every tool call passes through one private method before it runs:

```rust
enum CallDecision {
    Allow(Arc<dyn Tool>),
    Reject(Error),                 // unknown tool, declined call, arguments that fail check_input
    NeedsApproval(Arc<dyn Tool>),  // spec.requires_approval
    Provided(Value),               // approved with a client-supplied output
}
fn check_call(&self, call: &Call) -> CallDecision;
```

RFC 0012 runs this method inside the tool call pipeline (parse, validate, the
`ToolPolicy` chain, approval, before hooks, journal and run, after hooks; see "Run
execution" below), right after the policy chain, whose decision becomes its input instead
of `requires_approval` alone; unknown tools are then rejected earlier, at the parse
step. A `Deny` is fed back like `Reject`, with code
`policy_denied` (RFC 0010). `CallDecision` stays private.

**Arguments are checked before approval (#521).** Ahead of the Phase 4 pipeline, its
validate step already runs for calls that need approval: before `check_call` returns
`NeedsApproval`, it passes the arguments to `Tool::check_input`, and an error becomes
`Reject`: the model receives it as the call's result (normally `invalid_input`). Each tool decides
what it accepts, exactly as its `call` would: every `TypedTool` parses its `Input`, and an
MCP tool accepts a JSON object or `null` (no arguments), as `McpTool::call` does. A tool
that keeps the default accepts everything, so only tools that implement the check are
guaranteed never to reach a person with arguments they would refuse.

```rust
// krusta_core::tool
pub trait Tool: Send + Sync {
    fn spec(&self) -> ToolSpec;
    /// Checks arguments without running the tool. Default: accepts everything (MCP and
    /// other runtime tools, whose schema is not known as a Rust type). A tool that wraps
    /// another forwards it.
    fn check_input(&self, _input: &Value) -> Result<()> { Ok(()) }
    async fn call(&self, ctx: &ToolContext, input: Value) -> Result<Value>;
    /// Where the tool comes from, for display (RFC 0018): `krusta-mcp` tools name their
    /// server and transport. Default `None` (a local tool); a wrapper forwards it.
    fn source(&self) -> Option<ToolOrigin> { None }
}
pub trait TypedTool: Send + Sync {
    // ... Input, Output, NAME, DESCRIPTION, REQUIRES_APPROVAL ...
    /// Checks parsed arguments beyond their type (an empty question, a duplicate label),
    /// with `invalid_input`. Default `Ok(())`. Runs in `check_input` and in `call`, before
    /// `run`.
    fn validate(&self, _input: &Self::Input) -> Result<()> { Ok(()) }
    async fn run(&self, ctx: &ToolContext, input: Self::Input) -> Result<Self::Output>;
}
```

- The blanket `Tool` impl of a `TypedTool` implements `check_input` as parsing `Input`
  plus `validate`, with the same `invalid_input` error as `call`. An error from `validate`
  with another code reaches the model unchanged.
- `check_input` and `validate` are pure: the same arguments always give the same answer,
  with no I/O and no state. `check_call` runs more than once for a suspended call (when
  the step is decided, for `pending_approval`, and on resume), and must decide the same way
  each time.
- In a step with several calls, a rejected call does not stop the others: if another call
  still needs approval, the run suspends as before; the rejected call is not in the
  `ToolApprovalRequest` (naming it in a response is `invalid_input`, as for any call that
  does not wait for approval) and gets its error result in call order when the step
  finishes. If no call needs approval any more, the step runs without suspending.
- Calls that need no approval are checked by `call` alone today (parsing twice buys
  nothing), and today's early rejections count toward nothing but `max_steps`. In Phase 4,
  steps 1 and 2 of RFC 0012 (the JSON parse and `check_input`) run for every call, and the
  calls they reject count against `max_invalid_tool_calls`; the early check for approval
  calls is the interim behaviour. Step 2 is what `check_input` does: no JSON Schema
  validator is added, so a tool with the default only gets step 1.
- Tools written with `#[tool]` get the default `validate`; an attribute for it is an open
  question.

#### Tool approval (#19)

A tool needs approval when its `ToolSpec::requires_approval` is set: by the tool
(`TypedTool::REQUIRES_APPROVAL`, default `false`) or by the agent
(`AgentBuilder::require_approval(name)`, for tools it does not own such as MCP tools;
`build` fails with `invalid_input` for a name that is invalid or names no tool). The field is
on the wire (`GET /v1/agents`), so clients can show which tools ask for approval.

```rust
// krusta_core::tool (wire types)
pub const TOOL_APPROVAL_REASON: &str = "tool_approval";
pub struct ToolApprovalRequest { pub calls: Vec<PendingToolCall> }
pub struct PendingToolCall {
    pub call_id: ToolCallId,
    pub name: ToolName,
    pub arguments: Value,
    pub reason: Option<String>,         // from the policy's Ask (RFC 0012)
}
pub struct ToolApprovalResponse {
    pub approved: bool,                 // for every call not listed in `calls`
    pub reason: Option<String>,         // shown to the model when declined
    pub calls: Vec<ToolCallApproval>,   // per-call decisions
}
pub struct ToolCallApproval {
    pub call_id: ToolCallId,
    pub approved: bool,
    pub reason: Option<String>,
    pub output: Option<Value>,          // result provided by the client (#516)
    pub arguments: Option<Value>,       // run with these arguments instead (RFC 0012)
}

// krusta_agent
pub enum StopReason { Finished, MaxSteps, Suspended }
pub struct AgentOutput { /* ... */ pub approval: Option<ToolApprovalRequest> }
impl Agent {
    pub async fn resume(&self, run_id: &RunId, response: ToolApprovalResponse) -> Result<AgentOutput>;
    pub fn resume_stream(&self, run_id: &RunId, response: ToolApprovalResponse) -> Result<AgentStream>;
    pub fn pending_approval(&self, run_id: &RunId) -> Option<ToolApprovalRequest>;
}
impl AgentBuilder {
    pub fn require_approval(self, name: impl TryInto<ToolName, Error: Into<Error>>) -> Self;
    pub fn max_suspended_runs(self, max: NonZeroUsize) -> Self;   // default 1,000
    pub fn suspended_run_ttl(self, ttl: Duration) -> Self;        // default 24 h, > 0
}
```

1. **The whole step waits.** When any call of a step needs approval, the step's assistant
   message is appended (and streamed), no call of the step runs, and the run becomes
   `suspended`. Running the free calls first would split the step's results; waiting keeps
   one `tool` message in call order.
2. **Suspension.** `generate` returns `StopReason::Suspended` with the pending calls in
   `AgentOutput::approval` and `run.status = suspended`; `stream` and `AgentRunner::start`
   end with `RunEvent::Suspended { reason: "tool_approval", payload: ToolApprovalRequest }`
   (no `RunFinished`). The trace of that segment ends (root span `ok`); a resume opens a new
   trace with the same `krusta.run.id`. Nothing is saved to memory until the run completes.
3. **Resume.** `Agent::resume` / `resume_stream` / `AgentRunner::resume` (payload parsed as a
   `ToolApprovalResponse`, otherwise `invalid_input`) run the pending step: approved calls
   run, declined ones become an error result with code `cancelled` and the message "a person
   declined this call of `<tool>`: <reason>", then the loop continues with the remaining
   `max_steps` budget (none left → `StopReason::MaxSteps`). An approved entry of `calls`
   with an `output` does not run its tool: the model receives `output` as a successful
   result (how `ask_user` returns a person's answer; JSON `null` counts as absent). The resumed stream starts with
   `TraceStarted` for the segment's new root span (when traced, RFC 0017), then (after any
   RFC 0012 events) the step's
   `ToolResult` events, without a new `RunStarted`. Usage stays the run's total.
4. **Validation first.** An unknown run (never suspended, already resumed, or expired) is
   `not_found`; a response whose `calls` names a call that does not wait for approval, or
   names one twice, or declines a call and gives it an `output`, is `invalid_input`. So is
   an entry with `arguments` that also has an `output` or declines the call. Both leave the
   run suspended. Edited `arguments` are accepted here and then go through the pipeline's
   validation and policy chain like the model's: a `check_input` failure is an `invalid_input`
   result the model sees, a `Deny` is a `policy_denied` result, and a policy that rewrites
   them sends the call back for approval, so a person approves what actually runs (RFC
   0012, "Approval with edited arguments"). Until the engine of Phase 4, an entry with
   `arguments` is `unsupported` (never ignored) and leaves the run suspended.
5. **Storage.** Suspended runs live in memory in the agent (shared by its clones), at most
   `max_suspended_runs` (a run that would suspend beyond it fails with `rate_limited`) for at
   most `suspended_run_ttl` (expired runs are dropped lazily and answer `not_found`). Without
   a durable `RunStore` they do not survive a restart (see below). A run id the
   agent already keeps suspended is `conflict` (never replaced). `Agent::discard_suspended`
   drops one; the server's cancel does not call it yet (it needs a runner hook, a follow-up),
   so a cancelled run's state stays until its TTL. Resuming takes the run out first:
   dropping the resume future or stream cancels the run for good.
   In Phase 4 this storage is replaced by RFC 0012's durable waits: a suspended run is its
   checkpoint and journal in `RunStore`, resumes on any worker, and holds no slot of
   `max_suspended_runs`. An approval that is not answered in time is then declined (the
   model sees the reason) as set by `approval_wait` (default 24 hours, `decline`), instead
   of the run answering `not_found` after `suspended_run_ttl`. `max_suspended_runs` and
   `suspended_run_ttl` keep their meaning for an agent without a `RunStore`.
6. `generate_as` cannot suspend yet: a call that needs approval fails it with `unsupported`.
7. The resume's `RequestContext` is not used: the run keeps the instructions it resolved when
   it started. Ownership of a run is checked by the server (RFC 0006), not by the agent.

### Run execution (RFC 0012)

RFC 0012 defines what the tool loop guarantees when a run stops in the middle (a crash, a
deploy, a lost lease) and resumes. The types land in `krusta-core` in Phase 1; the engine
in this crate uses them in Phase 4. What changes here:

- **Tool effects.** `ToolSpec` becomes `#[non_exhaustive]` with a constructor (a
  breaking change to a type `Agent::tools` returns), then gains `effect`.
  `ToolSpec::effect` (`ToolEffect`: `read_only`, `idempotent`, `non_idempotent`, the
  default) says whether a call may run again with the same arguments.
  `TypedTool::EFFECT` and `#[tool]` set it for a tool; `AgentBuilder::tool_effect` sets
  it for tools the agent does not own (MCP tools are `non_idempotent` unless the app
  trusts the server's hints). `build` fails with `invalid_input` for a name that is
  invalid or names no tool.
- **Effect key.** `ToolContext::effect_key` (`EffectKey`) is the same on every attempt of
  one call and different for every other call. An `idempotent` tool passes it to an API
  that deduplicates. The field arrives with the journal.
- **Journal.** Every model call and tool call is a journal step: a call that finished is
  never run again on resume; its stored outcome is used. A `non_idempotent` call that was
  started but not finished is not run again: the run pauses, with no timeout, until a
  person with the permission to approve tool calls says whether it happened.
- **Pipeline.** Every tool call is parsed, validated, checked by the `ToolPolicy` chain,
  approved when a policy asks, passed through before hooks, journaled and run, then passed
  through after hooks. Arguments that are not valid JSON, or that the tool's `check_input` rejects,
  give the model an `invalid_input` result instead of failing the run; more than
  `max_invalid_tool_calls` of them (default 3 per run) fail the run with `model`. The
  default chain reproduces today's behaviour: `requires_approval` asks, everything else
  is allowed. `tool_policy` appends a policy to the chain.
- **Agent version.** A run records the `AgentVersion` that started it; `resume_version`
  decides whether a worker with another version continues it (`Latest`, the default,
  emitting `RunEvent::AgentVersionChanged`) or leaves it (`Pinned`).

Until Phase 4 the loop behaves as described in the rest of this RFC. Effects are declared
from Phase 1 and acted on from Phase 4. The builder methods above do not exist yet, and an
approval with edited `arguments` is `unsupported`: no setting or field is ever accepted
and ignored.

### Memory

`AgentBuilder::memory(Memory)` wires message history (`krusta-memory`, re-exported as
`krusta::history`). A run uses it only when memory is configured **and** both `thread_id`
and `resource_id` are set:

1. **Recall** before any model call: `Memory::recall(thread, resource)` returns an
   already-trimmed, model-valid window (empty for a missing thread). A thread of another
   resource fails the run with `not_found` before the model is called (`generate`
   returns it, `stream` ends with `RunFinished { failed }` right after `RunStarted` (and
   `TraceStarted` when traced),
   `AgentRunner::start` returns `Err`).
2. Requests send **history + input + new messages**. Instructions are never part of the
   history.
3. **Save** when the run completes (`Finished` or `MaxSteps`): `Memory::save(thread,
   resource, input + every new message in order)`, which creates the thread. A save error
   fails the run. `AgentOutput::messages` stays the new messages only.
4. **A failed run saves nothing**, not even the input. The thread then holds only complete
   exchanges, and a caller retrying the request does not duplicate its input. (Recall
   would drop a trailing unanswered user message anyway.) `generate_as` saves only when the
   run completes (a parsed value or the fallback); its correction messages are saved with
   the rest.
5. A `thread_id` without a `resource_id` is `invalid_input` with memory (the thread's
   owner is unknown); a `resource_id` without a `thread_id` uses no memory. Without
   memory nothing is recalled or saved and the ids only reach tools and the `Run` record.

### Streaming

`Agent::stream` returns `AgentStream: Stream<Item = RunEvent> + Send + Sync + Unpin +
'static`. The driver future is only `Send` (`async_trait` futures of providers and tools
are not `Sync`), so it sits in a `std::sync::Mutex` that is never locked: `poll_next`
reaches it through `Mutex::get_mut`. This makes the stream `Sync` without `unsafe` and
without a lock on the hot path.
Events, in order:

```text
run_started
trace_started { trace_id, root_span_id }                 (only when traced, RFC 0017)
  per step:  text_delta / reasoning_delta / tool_call   (as the model streams them)
             usage { usage }                             (once, that model call's tokens)
             message (assistant)
             tool_result × N (call order, after all calls of the step finished)
             message (tool)                              (only when there were calls)
run_finished { status, usage, error }                    (exactly once, always last;
                                                          a suspended run ends with
                                                          `suspended` instead)
```

A stream resumed after approval starts with `trace_started` for its segment (when traced),
before any other event, then (after any RFC 0012 events) the step's `tool_result` events.

`Usage` is sent once per successful model call, right after the call's deltas and tool
calls and before its assistant `Message`, so a consumer that drops the stream after it
keeps that call's tokens. It is sent by the loop itself, so it covers every call that
answered; structured-output retries (`generate_as`, not streamed) count in `run.usage` the
same way, and after the `unsupported` fallback the retried call is the one counted (the
rejected request has no usage). `RunFinished.usage` is the sum of every `Usage` event of the run.

This is the `AgentRunner` contract of RFC 0006: no sequence numbers (the server adds
them), `Message` once per completed assistant and tool message, `RunFinished` exactly once (or `Suspended`, see Tool approval).
Invalid input from `Agent::stream` ends the stream with only `RunFinished { failed }`
(`AgentRunner::start` returns `Err` instead, as the contract asks).

**No spawn.** The run is a boxed future (the driver) that writes to a bounded
`tokio::sync::mpsc` channel (32 events). `AgentStream::poll_next` polls the driver and then
the receiver with the same waker. Consequences:

- **Cancellation by drop.** Dropping the stream drops the driver, which drops the model
  request and tool calls in flight. Nothing keeps running in the background (except,
  with tracing, the one-shot export of the cancelled run's spans; see Tracing).
- **Backpressure.** When the consumer is slower than the model, the driver waits on the
  full channel; memory is bounded by the channel size. There is no unbounded buffer.
- **No runtime coupling.** Progress happens only while the stream is polled, on the
  consumer's task. A consumer that wants the run to continue after disconnecting (the
  server) drains the stream in its own task, as RFC 0006 does.

Item type: the issue proposed `Stream<Item = Result<AgentEvent>>`. We use `RunEvent`
without `Result` because the runner contract already turns errors into
`RunFinished { failed }`, a second error channel would be ambiguous, and one event type
for the SDK and the wire means the server forwards events unchanged.

### Structured output

`generate_as::<T>` sends `output_schema = schema_for!(T)` (as JSON, without the
`$schema` key; wrapped as below when its root is not an object) on every model request
of the run; providers apply it to the text answer,
tool calls are unaffected, so tools still work. The last assistant text is parsed as JSON;
the first fenced code block (```` ```json ````, any other tag or none) is accepted when the bare text does not parse.

When the schema's root `type` is absent or not the string `"object"` (`Vec<T>`, a
number, a string, an enum, an `Option`), the native `output_schema` is wrapped as `{ value }` exactly like the
`final_answer` tool's input schema (below): `$defs` move to the new root and a `$ref` to
`#` (a recursive root) is retargeted to `#/properties/value`. Providers' strict structured
output (OpenAI's, for one) requires an object root and rejects others with an error that
is not `unsupported`, so `Auto` could not fall back. This applies to a structuring
model's calls too. The JSON found in the answer of a request sent with a wrapped
`output_schema` (bare, or the first fenced block) is unwrapped before it is deserialized
into `T`: a JSON object whose only key is `value` gives that value; any other answer (a
model that answers the bare value anyway) is used as it is. `AgentOutput::text` and the
stored messages keep the answer as the model wrote it. Schemas in instructions
(`System`, `LastUserMessage`) are never wrapped, and after the `Auto` fallback requests
carry no `output_schema`, so their answers are not unwrapped. (The `final_answer` tool
takes `value` whatever other keys the arguments have, since the provider holds tool
arguments to the tool's schema; a missing `value` gives `null`. A `T` whose own valid
value is an object with the single key `value` would be unwrapped by mistake: see the
open questions.)

- **Retry.** When parsing fails (invalid JSON or a serde mismatch with `T`) and
  `structured_retries` (default 1) remain, the agent appends a user message with the serde
  error and runs the loop again (each attempt has its own `max_steps` budget). These
  correction messages are part of `AgentOutput::messages`.
- **Exhausted.** `Error` with `ErrorCode::Model` whose message holds the serde error and
  the raw answer truncated to 2 KB (the serde error is the `source`). We use `model`
  rather than a new `invalid_output` code: the provider returned something unusable,
  which is exactly what `model` means, and a new `ErrorCode` is a wire change.
- **Error strategy.** `on_invalid_output` decides what happens once the retries are spent:
  `Strict` (default) fails as above; `Fallback(value)` completes the run with `value`
  deserialized into `T`, and `Structured::invalid` holds the parse error (message, line,
  column) as the flag that the value is not the model's. The fallback is deserialized
  before the first model call, so one that does not fit `T` is `invalid_input` without
  spending tokens (it is a `Value`, not a `T`, because `GenerateOptions` is not generic).
  There is no separate "warn and return the raw text" strategy: a typed result has no
  value to return. Its equivalent is `generate_as::<Option<T>>` with `Fallback(null)`: the
  value is `None`, the raw answer is `output.text` and the problem is `invalid`. A run
  that stops at `MaxSteps` still fails: there is no answer to fall back from.
- **Injection modes.** `schema_injection` picks how the schema reaches the model.
  `Auto` (default) is the native `output_schema` with the fallback below: the provider's
  own `unsupported` answer is the capability check, since `ModelInfo` carries no
  capabilities. `Native` never falls back. `System` and `LastUserMessage` send no
  `output_schema` and put instructions with the schema in the system prompt or in the
  last user message of each request; the latter is added to the request only and taken
  out before the conversation is kept, so memory and `AgentOutput::messages` never hold
  it (after a correction, the correction is the last user message and carries it). A
  request with no user message gets the instructions in the system prompt instead.
  `schema_format: Compact` writes the instructions as a TypeScript-like sketch (fields
  sorted by name, `?` for optional ones, `$ref`s resolved, a recursive `$ref` written as
  its definition's name, or the root type's title) instead of the full JSON Schema, for small models and fewer tokens. The modes
  apply to a structuring model's calls too.
- **`final_answer` tool.** `FinalAnswerTool` offers a synthetic `final_answer` tool next
  to the agent's tools (added to each request, never to the agent's tool list) whose input
  schema is the output schema (wrapped as `{ value }`, with `$defs` kept at the root, when
  it is not an object: providers require object arguments), plus a system instruction to
  answer only through it. This is an opt-in mode for providers that cannot combine
  tools with `output_schema` or follow tool schemas better than instructions. A
  step whose assistant message calls `final_answer` ends the loop with `Finished`: its
  arguments are the answer to parse, and a `tool` message closes the step (`final_answer`
  received, any other call of that message reported as not run with `cancelled`), so
  the transcript stays valid for memory and follow-up runs. `AgentOutput::text` is then
  the text of that message, often empty. An answer in plain text is still parsed. A
  correction after invalid arguments comes after that `tool` message. An agent with its
  own tool named `final_answer` (and no structuring model) fails with `invalid_input` before any model call.
- **Fallback without native support (tool-less).** When a request with `output_schema`
  fails with `unsupported`, the run switches (once) to a fallback: no `output_schema`, and
  the system prompt gets "Answer with only a JSON value that matches this JSON Schema …"
  plus the schema. Parsing and retries are the same. The fallback triggers on **any**
  `unsupported` error of such a request (the error's message is not inspected), at most
  once per run; a later `unsupported` fails the run.
- **`MaxSteps`.** A loop that stops with `StopReason::MaxSteps` has no final answer: the
  run fails with `ErrorCode::Model` ("the run reached max_steps without a final answer to parse") at once,
  without a retry, since a correction message would only spend another budget on the
  same tool loop.
- **Structuring model.** With `structuring` set, the agent's own requests carry no
  `output_schema`: the agent answers in prose, with its tools, and its run completes as
  with `generate` (saved to memory at that point). Then the `StructuringModel` gets one
  request: its instructions (or the built-in prompt), one user message with the final
  answer (preceded, with `StructuringInput::Conversation`, by a plain-text transcript of
  the run's input and messages, without history recalled from memory and without the
  final answer twice), no tools, default `ModelSettings`, and the schema as
  `output_schema`. The transcript is text because providers reject tool-call and
  tool-result parts in a request that defines no tools; tool calls and results appear as
  `[call to tool ...]` / `[tool result: ...]`, reasoning is left out. Parsing, `structured_retries` (the invalid reply and the
  correction are appended to the structuring request, the agent's run is not repeated),
  the schema-in-instructions fallback on `unsupported` and `on_invalid_output` apply to
  these calls. Their usage is added to `run.usage`; they are `chat` spans of the run's
  trace but not part of `AgentOutput::messages`, so with a fallback `Structured::invalid`
  describes the structuring model's last reply while `output.text` stays the agent's
  answer. A structuring failure fails
  `generate_as` after the agent's run was saved, since that run did complete. This is
  also the way to combine tools with structured output on providers that cannot send
  both in one request.
- **Streaming (`stream_as`).** `Agent::stream_as::<T>(input, options)` runs like
  `generate_as` (same options, schema modes, retries, fallback, structuring model) but
  returns a `StructuredStream<T>` (`Stream<Item = StructuredEvent<T>>`, `Send + Sync +
  Unpin + 'static`, fused, driven by polling like `AgentStream`, with `run_id()`; dropping
  it cancels the run). `stream_as<T>` requires `T: JsonSchema + DeserializeOwned + Send +
  'static`; `Sync` is not needed, since the driver sits in the never-locked `Mutex` as in
  `AgentStream`. `StructuredStream<T>` implements `Debug` for every `T` (by hand).

  ```rust
  #[derive(Debug)]               // when T: Debug; not Clone or PartialEq (holds Error)
  #[non_exhaustive]
  pub enum StructuredEvent<T> {
      /// A run event, exactly as `stream` yields it, except `RunFinished` (see `Done`)
      /// and `Suspended` (never yielded).
      Run(RunEvent),
      /// The answer of the current model request so far, parsed leniently: open
      /// strings, arrays and objects are closed; a trailing partial number, key, literal
      /// or escape sequence is dropped. Sent only when it changed. Not validated
      /// against `T`. With a wrapped `output_schema`, the `value` of a root object
      /// whose keys so far are only `value` (none until `value` starts), otherwise the
      /// root as it is, matching the final unwrapping.
      Partial(Value),
      /// The parsed answer's root is an array (for `final_answer` or a wrapped
      /// `output_schema`, after unwrapping `{ value }`; then the array's own closing
      /// bracket counts, not the wrapper's), and element `index` is complete (another element or the closing
      /// bracket followed it). Once per element, in order, since the last `Reset`.
      Element { index: usize, value: Value },
      /// The `Partial` and `Element` values sent since the last `Reset` are not the
      /// answer: the model request that produced them ended with tool calls other than
      /// an answering `final_answer` call, or was sent again, or they came from the text
      /// of a request whose `final_answer` call is the answer (the call's arguments
      /// follow) — all in the same attempt — or a correction starts a new attempt (`attempt` + 1; the
      /// first attempt is 1). Later `Partial` and `Element` events start again from an
      /// empty answer and index 0.
      Reset { attempt: u32 },
      /// The last event: what `generate_as` would have returned.
      Done(Result<Structured<T>>),
  }
  ```

  `Partial` and `Element` describe one model request; each request starts from an empty
  answer, and the text deltas of a request are no longer parsed once it sent a tool call.
  Order: the events a request adds at its end (its `Reset`, if any, then for an
  answering `final_answer` call its `Partial` and `Element`s) come right before that
  request's assistant `Run(Message)`, or, for a structuring call, which yields no
  `Run(Message)`, right before its `Run(Usage)`. The `Reset` of a re-sent request comes
  before the second request's first event. A correction's `Reset { attempt }` comes
  after the failed request's last event and before the next request's first. A
  correction always sends `Reset { attempt }` (and its user message is not yielded as a
  `Run(Message)`, as with `stream`). A request that ended with tool calls or was sent
  again sends `Reset` only when a `Partial` or `Element` was sent since the last `Reset`;
  this holds for the agent's own requests and for structuring calls, including the `Auto`
  re-send after `unsupported`.
  The answer is found in the text with the same rule as `parse`: bare JSON while the
  trimmed text starts with `{` or `[`, otherwise the first fenced block, whatever its
  language tag, once its opening line is complete. (Prose that starts with `[` and later
  holds a fence streams useless partials but still parses at the end, like `parse`.) With
  `FinalAnswerTool`, a request whose calls include `final_answer` is the answer: if its
  text already produced `Partial` or `Element` events, one `Reset` (same attempt) comes
  first, then one `Partial` with the arguments (after unwrapping `{ value }`, like
  `Element`), then every `Element` at once, since `ModelEvent` carries a tool call only
  once it is complete. No `Reset` follows unless the arguments fail to parse and a
  correction starts the next attempt. Each delta re-parses
  the request's text from the start; that is quadratic in the answer's length, which is
  acceptable for answers of a few kilobytes and can become incremental later without an
  API change. Partials are `Value`s, not `T`: a half-written object rarely deserializes
  into a type with required fields. The lenient parser is a private function in
  `krusta-agent`, without a new dependency.

  With a structuring model, `stream_as` streams the structuring calls and the partials
  come from them (the agent's own text appears only as `Run(TextDelta)`). Each
  structuring call is a streamed `chat` span. Structuring calls yield no `Run` events
  except one `Run(Usage)` per call (none for a call that failed, as with `stream`), so the sum
  of `Run(Usage)` events is the run's usage, also when the stream ends with `Done(Err)`.
  A structuring correction sends `Reset`. The agent's own run ends without an event of
  its own: it was saved before the structuring calls, as with `generate_as`.

  Invalid input, including a fallback that does not fit `T`, yields only
  `Done(Err(invalid_input))`, without `Run(RunStarted)`. The trace is exported before
  `Done`, as before `RunFinished`. A tool approval cannot suspend a structured run (as
  with `generate_as`): it ends with `Done(Err(unsupported))`.

### `AgentRunner`

```rust
#[async_trait]
impl AgentRunner for Agent {
    fn id(&self) -> &AgentId;
    fn description(&self) -> Option<&str>;
    fn tools(&self) -> Vec<ToolSpec>;
    /// Options from RunInput: run_id, thread_id, resource_id, context.
    /// Err(invalid_input) for empty messages or, with memory, a thread without a
    /// resource; Err(not_found) when recall finds another resource's thread;
    /// otherwise an AgentStream.
    async fn start(&self, input: RunInput) -> Result<BoxStream<'static, RunEvent>>;
    /// Payload: a ToolApprovalResponse. See Tool approval.
    async fn resume(&self, run_id: &RunId, payload: Value, context: RequestContext)
        -> Result<BoxStream<'static, RunEvent>>;
    // Studio API (RFC 0018):
    /// Model (`ModelProvider::info`), tool sources grouped by `Tool::source()`, the
    /// context schema of `client_context::<T>()` and the settings it allows.
    fn details(&self) -> RunnerDetails;
    /// One `tool_call` with `arguments`, through the call check below (unknown tool:
    /// `not_found`; `check_input` or policy rejection: an `is_error` result; approval:
    /// the run suspends as for a model's call), then the `tool_result` and one `tool`
    /// `Message` with the same content (not saved to the thread). Runs the
    /// `context_values::<T>()` check like `start`. Never calls the model, also after an
    /// approval resume.
    async fn start_tool(&self, input: RunInput, tool: ToolName, arguments: Value)
        -> Result<BoxStream<'static, RunEvent>>;
    /// Accepts the map when it parses as the `client_context::<T>()` type.
    fn accept_context(&self, values: &Map<String, Value>) -> Result<()>;
    /// Accepts a model added with `allow_model` (or its own) and, after
    /// `adjustable_sampling()`, `temperature` and `top_p`.
    fn accept_settings(&self, settings: &RunSettings) -> Result<()>;
}
```

`AgentBuilder` gains, for these (RFC 0018): `client_context::<T: DeserializeOwned +
JsonSchema>()` (independent of `context_values::<T>()`, which checks middleware values),
`allow_model(impl ModelProvider + 'static)` (`build` fails with `invalid_input` on two
models with the same `ModelInfo`, the agent's own included) and `adjustable_sampling()`.
`ToolContext` and `RequestContext` gain `client_values_as::<T>()`. A run's `RunSettings` override the agent's
`ModelSettings` field by field (`GenerateOptions::with_settings` still replaces them as a
whole).

**Persistence.** RFC 0006 makes the runner responsible for appending the input and every
`RunEvent::Message` to the thread. With memory configured, `start` recalls the history
(failing with `not_found` for another resource's thread) and the run saves input and
messages when it completes (see Memory). Without memory the agent persists nothing.

### Tracing

`AgentBuilder::traces(Arc<dyn TraceExporter>)` (optional) makes every run produce
OpenTelemetry-shaped `SpanRecord`s (`krusta_core::trace`) following the GenAI semantic
conventions. `generate`, `generate_as`, `stream` and `AgentRunner::start` all trace, through
the same loop. Without an exporter nothing is recorded and the only cost is a branch on an
`Option` per model and tool call.

One trace per run (new random trace id), all children parented to the root:

| Span | Kind | Attributes | Status |
|------|------|------------|--------|
| `invoke_agent <agent id>` (root) | `agent` | `gen_ai.operation.name=invoke_agent`, `gen_ai.agent.name`, `krusta.run.id`, `gen_ai.conversation.id` (when a thread is set), `gen_ai.usage.input_tokens` / `output_tokens` (sum over the run's model calls), `krusta.span.kind`, `krusta.output.fallback=true` (a `generate_as` run completed with its fallback value) | `ok`, or `error` `run failed: <code>` |
| `chat <model>` (per model call) | `model` | `gen_ai.operation.name=chat`, `gen_ai.provider.name`, `gen_ai.request.model` (from `ModelProvider::info`), `gen_ai.request.temperature` / `gen_ai.request.top_p` (when set, RFC 0018), `gen_ai.usage.input_tokens` / `output_tokens` (on success), `krusta.span.kind` | `ok`, or `error` `model call failed: <code>` |
| `execute_tool <tool>` (per tool call) | `tool` | `gen_ai.operation.name=execute_tool`, `gen_ai.tool.name`, `gen_ai.tool.call.id`, `krusta.span.kind` | `ok`, or `error` `tool failed: <code>` |

- A tool run (`start_tool`, RFC 0018) is the root and one `execute_tool` child, with no
  `chat` span.
- A structured-output fallback (`unsupported`, then a retry without `output_schema`) is
  two `chat` spans, the first with an error. A rejected call (unknown tool) still gets an
  `execute_tool` span with the `not_found` error.
- **Spans carry error codes only; they never carry model output.** A span's error
  message is built from the error's code alone (`<code>` is `ErrorCode::as_str`, e.g.
  `tool failed: invalid_input`, `model call failed: rate_limited`, `run failed: timeout`),
  never from the error's own message, in one function (`trace::span_error_status`). Error
  messages can quote model output (a `TypedTool`'s invalid-arguments error quotes serde
  messages with values from the model's arguments; a provider may echo the request) or
  internals (hosts, paths, queries). The tool result fed to the model keeps the full
  message (generic only for `internal` and `backend`), and the caller gets the full
  error. Two fixed messages complete the set: `generate_as`'s invalid-output error gives
  the root span `the model's answer does not match the output schema (line L, column C)`
  (no answer, no serde message), and a dropped run gives `cancelled`. A run completed by
  `OnInvalidOutput::Fallback` ends `ok`, marked only by `krusta.output.fallback=true`.
- **Streaming timing.** With `stream`, a `chat` span lasts until the model's stream ends,
  and the stream is only pulled while the consumer polls the `AgentStream`: its duration
  includes the consumer's backpressure, not only the provider's latency.
- **Runs rejected before they start** (invalid input) are not traced: there is no run.
- **Ids** are lowercase hex (trace 32 characters, span 16), never zero, from the same
  source as `krusta-core` ids (the standard library's randomly seeded `RandomState`, a
  process-wide counter and the clock): unique enough for tracing, not secrets, no `rand`.
  Timestamps are `SystemTime` nanoseconds (`UnixNanos`).

**Trace id in the output.** `AgentOutput::trace_id` (`Option<TraceId>`) is the id of the
run's trace, so callers can link to it; `None` without an exporter. A run resumed after
approval opens a new trace for the resumed segment (same `krusta.run.id`), and the output of
`resume` carries that segment's id. Streams carry it in `RunEvent::TraceStarted {
trace_id, root_span_id }` (RFC 0017), on the wire `{"type": "trace_started", "trace_id":
"<32 hex>", "root_span_id": "<16 hex>"}`. A run is traced when the agent has a trace
exporter (`AgentOutput::trace_id` is `Some`): the event is then sent right after
`RunStarted`, and first in the stream of a run resumed after approval, before
`AgentVersionChanged` and any `StepStarted` (RFC 0012). A resumed segment has a new root
span, in a new trace unless an RFC 0014 trace parent applies. Any runner that opens a
root span for a run (the tool runs of RFC 0018 included) follows the same rule; `stream_as` passes
it through as `Run(TraceStarted)`. Sampling decides at export (below), so a sampled-out
run still announces its ids, and a score attached to them names a trace the store never
received. The run record (`AgentOutput::run`, and the server's copy) names the latest
segment in `Run.trace_id` and `Run.root_span_id`. Recovery of a durable run after a crash
(RFC 0012) is not a resume after approval; whether a recovered attempt opens a new trace,
and so sends `TraceStarted` again, is left to RFC 0012's engine.

**Export.** Finished spans are buffered per run (a `Mutex<Vec<_>>`, never held across an
`.await`) and exported in **one batch when the run ends**: awaited inline at the end of
`generate` / `generate_as`, and in the stream's driver **before** `RunFinished`, so a
consumer that saw `RunFinished` (the Studio) can already read the trace. An export error is
ignored: tracing never fails a run. An exporter that is slow delays the end of the run by
its own latency, which is why `TraceExporter` implementations must not retry forever.

**Cancellation.** A run dropped before it ends (a dropped `AgentStream` or `generate`
future) drops its tracer, whose `Drop` closes every open span (root, model call or tool
calls in flight) with `error` `"cancelled"` and exports them with
`tokio::runtime::Handle::try_current()` + `spawn`. Without a current runtime (a run driven
by another executor) those spans are dropped, without a panic. A stream dropped before it
is ever polled still exports its root span, `cancelled`, with no children. This is the
only task the agent spawns, and it only runs the exporter.

**Sampling.** `krusta_core::connector::SampledExporter` wraps any exporter and forwards only
the traces a `krusta_core::trace::Sampler` keeps: `AlwaysOn` (the default), `AlwaysOff`,
`Ratio(SampleRatio)` (the `TraceIdRatioBased` rule of the OpenTelemetry Rust and Go SDKs:
the last 8 bytes of the trace id, shifted right by one, below `ratio * 2^63`) or
`Custom(Arc<dyn ShouldSample>)`, a closure that receives a `SamplingContext` (the trace id
and the root span, whose attributes carry the agent name, run id and conversation id).
`Sampler::from_env` reads `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG`;
`parentbased_*` behave like their root sampler, since a run always starts its own trace;
names are case-insensitive. Unlike the OpenTelemetry specification, which warns and falls
back, another name is `unsupported` and a malformed ratio `invalid_input`. The decision is a
pure function of the trace id (and the root span for `Custom`), so the spans of one trace
are kept or dropped together, in any batch. Sampling happens at export: an unsampled run is
still recorded, which keeps the agent's tracing path unchanged and costs a few allocations
per span.

### Built-in tools

`krusta-tools` holds first-party tools (#23), behind the facade feature `tools`
(`pub use krusta_tools as tools;`). It depends on `krusta-core`, `reqwest` and `url`, not
on `krusta-agent`: a tool is an ordinary `TypedTool`.

```rust
pub const DEFAULT_MAX_CHARS: usize = 100_000;
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);         // whole call
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);  // per connection
pub const MAX_REDIRECTS: usize = 5;
pub const MAX_CHARS_LIMIT: usize = 10_000_000;                         // largest max_chars

/// Which addresses `http_fetch` may connect to.
#[non_exhaustive]
pub enum NetworkAccess {
    Public,        // default: globally routable unicast only, and never `localhost`
    Unrestricted,  // private networks and this machine too (pair it with an allow-list)
}

/// `http_fetch`: GET a URL, return its text.
pub struct HttpFetch { /* reqwest client, URL policy, limits */ }    // Clone, Send + Sync
impl HttpFetch {
    pub fn new() -> Result<Self>;              // every default
    pub fn builder() -> HttpFetchBuilder;
}
impl TypedTool for HttpFetch { /* Input = HttpFetchInput, Output = HttpFetchOutput */ }

pub struct HttpFetchBuilder { /* ... */ }
impl HttpFetchBuilder {
    pub fn allow_host(self, host: impl Into<String>) -> Self;  // narrows, never widens
    pub fn allow_hosts<I: IntoIterator<Item = S>, S: Into<String>>(self, hosts: I) -> Self;
    pub fn max_chars(self, max_chars: usize) -> Self;
    pub fn timeout(self, timeout: Duration) -> Self;
    pub fn connect_timeout(self, timeout: Duration) -> Self;
    pub fn network_access(self, network: NetworkAccess) -> Self;
    /// invalid_input: a zero limit, max_chars above MAX_CHARS_LIMIT, or an allow-list entry
    /// that is not one exact host (no wildcard, port, path or userinfo) or that the
    /// network access refuses (a private address or `localhost` under `Public`).
    pub fn build(self) -> Result<HttpFetch>;
}

pub struct HttpFetchInput { pub url: String }
pub struct HttpFetchOutput {
    pub url: String,                   // final URL, after redirects
    pub status: u16,                   // any status is a result, 404 included
    pub content_type: Option<String>,
    pub content: String,               // lossy UTF-8, at most max_chars characters
    pub truncated: bool,
}
```

Rules of `http_fetch`:

- Only `http` and `https` URLs without credentials. With `Public`, IP literals in the URL
  and every address of a DNS answer must be public (the IANA special-purpose ranges, cloud
  metadata at `169.254.169.254` included, are refused, as are IPv6 forms that embed such an
  IPv4 address). The check runs inside the client's DNS resolver, so the connection only
  uses checked addresses and DNS rebinding cannot slip past it. System proxies are
  ignored, since a proxy would resolve names itself.
- At most `MAX_REDIRECTS` redirects, each checked like the first URL (scheme, network,
  allow-list). A redirect to another scheme is not followed: the 3xx is the result.
- The body is read up to `4 * max_chars` bytes and cut to `max_chars` characters, with
  `truncated: true`.
- Errors: a refused URL is `invalid_input`; running out of time is `timeout`; a refused
  redirect or DNS answer, or a connection failure, is `tool` with the cause chain in the
  message. None of these codes is masked by the tool loop, so the model sees why. A
  refused DNS answer does not name the address, so a model cannot map a private network
  through refused names.

`ask_user` asks a person a question through tool approval (#19) and the client-provided
result of #516:

```rust
pub struct AskUser;   // TypedTool, REQUIRES_APPROVAL = true
pub struct AskUserInput {
    pub question: String,
    pub options: Vec<AskUserOption>,      // empty: free text
    pub selection_mode: SelectionMode,    // default single_select
}
pub struct AskUserOption { pub label: String, pub description: Option<String>, pub recommended: bool }
pub enum SelectionMode { SingleSelect, MultiSelect }   // "single_select" | "multi_select"
#[serde(untagged)]
pub enum AskUserAnswer { Text(String), Choices(Vec<String>) }   // a string or a list
```

- A call suspends the run (`tool_approval`); the pending call's `arguments` are the
  `AskUserInput`, so the suspend payload carries the structured question. `AskUser`
  implements `TypedTool::validate` (an empty question or label, a repeated label,
  `multi_select` without options), so a malformed question returns `invalid_input` to the
  model and is never shown to a person.
- The client resumes with the answer as the call's `output`: a string (free text or single
  select) or a list of strings (multi select). Answers are not checked against the options,
  so a custom ("other") answer is allowed. Declining tells the model nobody answered.
- When the tool runs without an answer (approved without `output`, or outside a run) it
  returns a readable fallback with the question and options, so the model can ask in its
  reply instead.

### Facade

`krusta` gets feature `agent` (in `default`) → `pub use krusta_agent as agent;` and
`Agent`, `GenerateOptions` in the prelude.

## Alternatives considered

- **Spawn a task per stream** (`tokio::spawn` + channel). Rejected: needs a runtime
  handle, keeps running after the consumer drops the stream unless we add abort plumbing,
  and makes cancellation tests timing-dependent. The polled driver gets cancellation by
  drop for free.
- **`async-stream` / generators** to write the loop as a stream. Rejected: a new
  dependency for what a bounded channel and one `poll_next` already do.
- **`Stream<Item = Result<AgentEvent>>` with a separate event enum.** Rejected (see
  Streaming): two error channels and a second event type to map.
- **Generate through `stream` for `generate` too.** Rejected: providers' non-streaming
  endpoints are simpler and cheaper, and `ModelProvider::stream`'s default already covers
  providers without streaming.
- **Run tool calls sequentially.** Rejected: independent calls (two lookups) would add
  latency for no benefit. A tool that needs exclusivity can lock internally.
- **Stop at `max_steps` without running the last tools, or fail.** Rejected: leaves tool
  calls without results, which providers reject when the thread continues; and hitting a
  budget is an expected outcome, not a failure.
- **A new `ErrorCode::InvalidOutput`.** Rejected for now: `model` fits and keeps the wire
  stable; can be added later as an additive variant if callers need to tell them apart.
- **Validate the answer against the JSON Schema** (a validator crate). Rejected: a new
  dependency; serde deserialization into `T` is the check that matters to the caller.

## Open questions

- **Unwrapping a wrapped `output_schema`**: an answer that is an object with the single key
  `value` is unwrapped, so a `T` whose own valid value has that shape (an enum variant
  renamed to `value`, say) is misread. Rare; a marker key could replace `value` if it
  happens.
- **Trace content**: spans carry no prompts, answers, tool arguments or results
  (`gen_ai.input.messages` and friends). Opt-in content capture needs a redaction story.
- **Trace context propagation**: a run always starts a new trace. Joining a caller's trace
  (W3C `traceparent` in `RequestContext`) and spans for memory recall/save are additive.
- **Sampling inputs**: the custom sampler sees the root span, not the caller's
  `RequestContext` (user, tenant, values). Passing the context needs the tracer to receive
  it when the run starts; additive. A suspended run that resumes (#19) must keep its trace
  id for a ratio decision to carry over.
- **Export of cancelled runs without Tokio**: spans of a run dropped outside a Tokio
  runtime are lost; a blocking fallback would stall the dropping thread.
- **Tool approval, follow-ups**: listing suspended runs per agent and thread (approvals
  that survive a restart, and conditional approval through a `ToolPolicy`, are RFC
  0012), suspension from inside a tool with typed resume data, a `tool_call_resumed`
  event, `generate_as` suspension, and approvals of subagent tools.
- **`validate` for `#[tool]`**: tools written with the attribute get the default
  `TypedTool::validate`; an attribute argument that names a check function is possible.
- **Resumable streams** (#18) are the server's job (RFC 0006); the agent only needs to be
  drainable from a detached task, which it is.
- **Saving on failure**: a failed or cancelled run saves nothing (see Memory). Saving the
  input and the complete steps of a failed run would keep more context but needs a rule
  for unanswered tool calls and for retries; revisit if users ask.
- **Saving per step**: messages are saved at the end of the run, so a long run that is
  dropped (client disconnect) loses all of them. Saving after each step is possible but
  turns one atomic append into many.
- **Memory per run**: memory is per agent; a `GenerateOptions` override (or opting out
  for one run) is additive if needed.
- **Tool error redaction** is by code only. A tool returning `tool` or `invalid_input`
  with secrets in the message still leaks them; tools own their messages.
- **Tool result events** are sent in call order after all calls of a step finish, which
  keeps the order deterministic but delays the result of a fast call behind a slow one.
  Emitting on completion is possible if clients ask for it.
- **Tool timeouts and cancellation of a single call**: none today; a tool that hangs hangs
  the run until the stream is dropped.
- **Partial values over HTTP.** `StructuredEvent` is a Rust API; the server streams
  `RunEvent`s only, and neither `Partial`, `Element`, `Reset` nor `Done` has a wire form.
  The server would send `RunFinished` plus a new `RunEvent` variant for partial values (an
  additive change) once a client asks for them.
- **`final_answer` calls in saved history.** A thread answered with `FinalAnswerTool`
  keeps the `final_answer` call and its result. A later run on that thread that does not
  offer the tool (for example an agent without tools) sends tool parts with no tools,
  which some providers reject. Rendering such past calls as text on recall is possible if
  it shows up.
- **Live tests** for structured output against Anthropic and OpenAI through
  `krusta-model-rig` are not in this crate: `krusta-model-rig` needs Rust 1.97.1 while this
  crate keeps the workspace MSRV (1.89), so they belong in `krusta-model-rig`'s ignored
  live tests.
- **Usage on failure**: `RunFinished { failed }` reports usage up to the failure; a failed
  `generate` returns only the error. Returning partial output on error is open.
