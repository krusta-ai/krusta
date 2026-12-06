# RFC 0012: Run execution contract

- Status: Proposed
- Phase: 1 (types), 3 (replay in evals), 4 (engine, waits, flow control)
- Issues: #547, #347, #373, #374

## Summary

RFC 0011 says who owns each record. This RFC says what happens inside a run: to every
model call, tool call and wait, to the events a client reads, and to the version of the
agent that runs it.

- **Journaled effects, not deterministic replay.** Every model call, tool call and wait is
  one record in the run's **journal**, keyed by `(tenant_id, run_id, seq)`. When a run
  resumes on any worker, finished records return their stored outcome instead of running
  again. Code between effects does not have to be deterministic, so the agent's code may
  change between two attempts.
- **The journal lives in `RunStore`.** A step and the run's state are written in one
  transaction where the backend has transactions.
- **One record per effect.** Large text and binary content are stored as blob references,
  so the journal, the history and the checkpoints stay small.
- **Every tool declares its effect** (`read_only`, `idempotent` or `non_idempotent`), and
  replay follows one rule for each.
- **One decision point before a tool runs.** A `ToolPolicy` returns allow, ask, deny or
  rewrite, in a fixed order with argument validation, approval and the tool hooks of #347.
- **Waits are durable.** Approval, sleep and signals suspend the run without holding a
  task, a connection or a slot, and every wait has a timeout and an action on timeout.
- **Every run records the agent version that started it** (`AgentVersion`).
- **Flow control has keys.** Limits on concurrency, requests and tokens are set per tenant,
  project, provider key and tool, and are checked before each call.

Krusta runs this contract with its own engine. Adapters for external durable engines come
after 0.1 (#162) and must keep the same contract.

Types land in Phase 1, before 0.1, because they change public and wire types (`ToolSpec`,
`Run`, `RunEvent`, `ToolCallApproval`, `MediaSource`, `RunStore`). The engine, the waits
and flow control land in Phase 4; replay of recorded runs as evals in Phase 3.

## Motivation

- **Retries repeat side effects.** A worker that dies after a tool sent an email, or a run
  that is redispatched while its first attempt is still running, calls the tool again.
  Today a checkpoint is opaque engine state, and nothing records which effects finished.
  Making every tool idempotent by hand is the only defence, and tools do not say whether
  they are.
- **The order of checks before a tool runs is not fixed.** RFC 0004 has a private
  `check_call`, RFC 0010 has `Policy`, #347 asks for hooks and #373 for error recovery.
  Without one order, a person can be asked to approve a call whose arguments are invalid,
  a guardrail can fire after the tool already ran, and a rewrite can skip the policy.
- **Waits hold resources.** A run waiting days for an approval must not hold a task, an
  HTTP connection or a live-run slot, and must end somehow if nobody answers.
- **Deploys change code under running runs.** A long run that resumes after a deploy runs
  new code. That is safe for effects once they are journaled, but the run must at least
  record which version started it, and apps that run two versions side by side need to
  route a run to the version that started it.
- **Limits need to be checked before the call.** RFC 0011 defines per-tenant limits and a
  budget tree and leaves their fields to Phase 4. A budget checked after the call (#374)
  only reports the overrun. Provider rate limits are per key, so a tenant that brings its
  own provider key needs its own bucket, shared by every replica.
- **Large content does not belong inline.** Images, files and large tool outputs make
  messages, checkpoints, journal records and trace spans large, and some backends cap a
  record's size.

## Design (complete types)

The sketches leave out derives unless they matter. Every wire type derives `Debug`,
`Clone`, `Serialize`, `Deserialize` and `JsonSchema` (rules 17 and 35), uses `snake_case`,
and every open enum has a `#[serde(other)] Unknown` variant (rule 19). New types live in
`krusta-core`; the engine lives in `krusta-agent` and, for workflows, in the Phase 4 crate.

### Execution model

A run alternates between **code** (the agent loop, a workflow step body) and **effects**
(a model call, a tool call, a wait). Only effects are journaled.

1. Before an effect starts, the engine writes a journal record in state `started`.
2. When it ends, the engine writes the outcome (`completed`, `failed` or `cancelled`).
3. When a run resumes (after a crash, a redispatch, a suspension or a deploy), the engine
   rebuilds the run from its latest `Checkpoint` and reads the journal after it. Every
   effect whose record is `completed` or `failed` returns its stored outcome without
   running. An effect whose record is still `started` follows the rule of its
   [`ToolEffect`](#tool-effects).
4. `seq` numbers effects in the order the engine starts them, without gaps. Parallel tool
   calls of one step get consecutive numbers in call order before any of them starts, so
   the numbering does not depend on which call finishes first.

Code between effects may differ between attempts: it is not replayed, only re-run. This is
the opposite of deterministic replay, where the whole function is re-executed and must take
the same path. It fits agents because the model's answer is itself a journaled effect: on
replay, the same recorded answer drives the same tool calls.

The engine checks that a replayed effect is the one it recorded: same kind, same tool
name, and the same hash of the arguments. A mismatch means the code changed the effects of
a step that already ran; the run fails with `conflict` and the error names the `seq`. It
never runs a different call under a recorded `seq`.

### The journal (`krusta_core::journal`)

```rust
/// One effect of a run. Keyed by `(tenant_id, run_id, seq)`.
#[non_exhaustive]
pub struct StepRecord {
    pub tenant_id: TenantId,
    pub run_id: RunId,
    /// Position in the run, from 0, without gaps.
    pub seq: u64,
    pub kind: StepKind,
    pub state: StepState,
    /// 1 for the first attempt; incremented when a `started` record is attempted again.
    pub attempt: u32,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepKind {
    /// One call to a model provider. Its answer is the step's output.
    ModelCall { model: String },
    /// One tool call, after the policy allowed it (with its final arguments).
    ToolCall {
        call_id: ToolCallId,
        name: ToolName,
        /// SHA-256 of the canonical JSON of the arguments, as `sha256:<hex>`, checked on
        /// replay. The arguments themselves are in the assistant message.
        arguments_hash: String,
        effect: ToolEffect,
    },
    /// A durable wait (see "Durable waits").
    Wait { wait: WaitKind },
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepState {
    Started,
    Completed { output: Payload },
    /// The effect returned an error. Replayed as the same error.
    Failed { error: ErrorBody },
    /// The run was cancelled while the effect ran.
    Cancelled,
    #[serde(other)]
    Unknown,
}

/// A value stored inline or, above the size threshold, in the tenant's `BlobStore`.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Payload {
    Inline { value: Value },
    Blob { blob: BlobRef },
    #[serde(other)]
    Unknown,
}
```

A record read back from storage with `kind` or `state` `unknown` (written by a newer
version) is a `backend` error for the engine: it never guesses how to replay it.

Model calls are effects too. Replaying a completed model call returns the stored answer,
so the run does not pay for it again and gets the same tool calls. A model call still
`started` after a crash is called again: it has no external effect, and its usage is
counted again (it was paid twice).

#### Storage (`RunStore`)

The journal is part of `RunStore`, so a backend with transactions writes a step and the
run in one transaction. The methods are provided and answer `unsupported` by default, like
`transition_run`; a run that needs the journal on a store without it fails before its
first effect, never halfway.

```rust
#[async_trait]
pub trait RunStore: Send + Sync {
    /* RFC 0011 methods */

    /// Writes a `started` record. `Ok(false)` when `(tenant, run, seq)` already exists:
    /// another worker owns the step, or this is a replay.
    async fn begin_step(&self, tenant: &TenantId, record: &StepRecord) -> Result<bool>;
    /// Writes the outcome of a `started` record and, in the same transaction where the
    /// backend has one, the run (usage, status, `updated_at`). Fails with `conflict` when
    /// the record is not `started` or the run's lease is no longer held (#453).
    async fn finish_step(&self, tenant: &TenantId, record: &StepRecord, run: &Run)
        -> Result<()>;
    /// The records after `after` (all when `None`), in `seq` order.
    async fn list_steps(&self, tenant: &TenantId, run: &RunId, after: Option<u64>,
        page: &PageRequest) -> Result<Page<StepRecord>>;
}
```

- A record whose `tenant_id` differs from the `tenant` argument fails with `internal` and
  changes nothing (the RFC 0011 rule).
- Deleting a run deletes its journal. Retention of finished journals follows the run's
  retention (#387).
- Backends without transactions (key-value stores) write the step first and the run second;
  the engine treats a step that is `completed` while the run's usage does not include it
  as already counted on replay. The conformance suite covers both orders.
- A separate `JournalStore`, for an app that wants the journal on another backend, is a
  possible later split through storage routing (#386). It is not part of this RFC.

#### Checkpoints

`Checkpoint` stays the engine's opaque state. The engine writes one after every completed
effect (not per turn, which loses progress, and not per token, which only bloats), and it
names the last `seq` it covers, so resume reads only the journal after it. Two fields are
added:

```rust
pub struct Checkpoint {
    /* run_id, seq, state, created_at */
    /// The last journal `seq` this state includes. `None` before the first effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal_seq: Option<u64>,
    /// Version of the shape of `state`, owned by the engine. An engine that reads a newer
    /// version than it knows fails with `backend`; an older one is migrated by the engine.
    #[serde(default)]
    pub state_version: u32,
}
```

### Tool effects (`krusta_core::tool`)

```rust
/// Whether a tool call may run again with the same arguments. Declared in `ToolSpec`.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ToolEffect {
    /// Reads only. Safe to run any number of times.
    ReadOnly,
    /// Changes something, and running it again with the same `EffectKey` changes nothing
    /// more (the tool passes the key to an API that deduplicates, or checks it itself).
    Idempotent,
    /// Changes something, and running it again may change it again. The default.
    #[default]
    NonIdempotent,
    /// A newer effect. Treated as `non_idempotent`.
    #[serde(other)]
    Unknown,
}

pub struct ToolSpec {
    /* name, description, input_schema, output_schema, requires_approval */
    #[serde(default, skip_serializing_if = "ToolEffect::is_non_idempotent")]
    pub effect: ToolEffect,
}

/// A stable key for one effect: `<tenant_id>:<run_id>:<seq>`. The same on every attempt of
/// the same step, different for every other step. Give it to an API that accepts an
/// idempotency key.
pub struct EffectKey(String);

pub struct ToolContext {
    /* RFC 0004 and RFC 0011 fields */
    pub effect_key: EffectKey,
}
```

`#[tool]` and `TypedTool` gain `EFFECT` (default `NonIdempotent`), and
`AgentBuilder::tool_effect(name, effect)` sets it for tools the agent does not own (MCP
tools, which are `NonIdempotent` unless their annotations say `readOnlyHint` or
`idempotentHint`).

| Record on resume | `read_only` | `idempotent` | `non_idempotent` |
|---|---|---|---|
| `completed` or `failed` | Stored outcome | Stored outcome | Stored outcome |
| `started` (the worker died mid-call) | Run again | Run again with the same `EffectKey` | Not run. The run suspends with `WaitKind::UncertainEffect`; a person decides |
| `cancelled` | Run again | Run again with the same `EffectKey` | Not run; same as `started` |

A person resolving an uncertain effect answers with one of: the effect happened (with an
output the model will see), it did not happen (run it again), or fail the run. The answer is
recorded in the journal and in the audit log (RFC 0011).

`ToolEffect` and RFC 0010's `ToolRisk` answer different questions. Risk decides whether a
call needs approval; effect decides whether it may be repeated. A forge comment is
`external` and `non_idempotent`; a search is `read_only` for both.

### The tool call pipeline (`krusta_core::policy`, `krusta-agent`)

Every tool call goes through the same steps, in this order, inside the tool loop of RFC
0004:

1. **Parse.** The arguments must be a JSON object. Arguments that are not valid JSON (a
   truncated stream, a model that wrote prose) do not fail the run: the call gets an error
   result with code `invalid_input` and the parser's message, so the model can try again.
   Unknown tools keep RFC 0004's `not_found` result.
2. **Validate** against the tool's input schema, as `TypedTool` does today. Same error
   result. No person is ever asked to approve a call that fails here.
3. **Policy.** Every configured `ToolPolicy`, in order (below).
4. **Approval**, when a policy said `ask`: the run suspends with the existing
   `ToolApprovalRequest`.
5. **Before hooks** (#347), which may still reject the call. They see the final arguments.
6. **Journal** `begin_step`, then **run** the tool, then `finish_step`.
7. **After hooks** (#347), which may shape the result for the model and for the UI (#348).

Error results from steps 1 and 2 count against `AgentBuilder::max_invalid_tool_calls`
(default 3 per run). Past it the run fails with `model`, so a model that never produces
valid arguments does not loop until `max_steps`. The assistant message and its error result
stay in the history, so the transcript remains valid for the next turn. A rejected call is
never journaled as an effect.

```rust
/// Decides whether a tool call may run. Checked by code, never by the model.
#[async_trait]
pub trait ToolPolicy: Send + Sync {
    /// Called after the arguments were parsed and validated.
    async fn check(&self, call: &ProposedCall<'_>, ctx: &ToolContext) -> Result<ToolDecision>;
}

/// A call the model asked for, before it is allowed.
#[non_exhaustive]
pub struct ProposedCall<'a> {
    pub spec: &'a ToolSpec,
    pub call_id: &'a ToolCallId,
    pub arguments: &'a Value,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ToolDecision {
    Allow,
    /// A person must approve the call. The reason is shown to the approver.
    Ask { reason: Option<String> },
    /// The call does not run. The reason is shown to the model.
    Deny { reason: String },
    /// Run the call with these arguments instead (validated again).
    Rewrite { arguments: Value },
}
```

Policies combine in order:

- `Deny` stops the chain; the model gets an error result with code `tool` and the reason.
- `Rewrite` replaces the arguments, which are validated again; later policies see the new
  arguments.
- `Ask` from any policy means the call needs approval, unless a later policy denies it.
- A policy that returns an error denies the call (fail closed), and the error is traced.
- Every `Deny`, `Ask` and `Rewrite` is written to the audit log (RFC 0011, Phase 4).

The default chain has one policy that reproduces today's behaviour:
`ToolSpec::requires_approval` gives `Ask`, everything else `Allow`. RFC 0010's `Policy`
becomes a `ToolPolicy` (its `check(&ToolRisk)` maps to `Allow`, `Ask` or `Deny`), and its
protected actions keep needing a person whatever the other policies say. RFC 0004's private
`CallDecision` stays private; only its input changes.

Inside the engine, an allowed call is a separate type that only the pipeline can build,
and only that type can run a tool. Skipping the policy is then a compile error, not a
review finding.

A policy for repeated calls ships with the agent: the same tool with the same
`arguments_hash` more than `n` times in a run is denied, with a reason that tells the model
to change approach.

#### Approval with edited arguments

`ToolCallApproval` gains an optional `arguments`. When present, the call runs with those
arguments instead: they are validated (step 2) and checked by the policies again (step 3),
except that an `Ask` is not asked again, since a person just approved them. A `Deny` still
wins.

```rust
pub struct ToolCallApproval {
    /* call_id, approved, reason, output */
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
}
```

### Durable waits (`krusta_core::journal`)

```rust
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitKind {
    ToolApproval { call_ids: Vec<ToolCallId> },
    /// A `non_idempotent` effect whose outcome is unknown (see "Tool effects").
    UncertainEffect { seq: u64 },
    Sleep { until: Timestamp },
    /// A named external event (#369, #370).
    Signal { name: String },
    #[serde(other)]
    Unknown,
}

#[non_exhaustive]
pub struct WaitPolicy {
    /// Milliseconds; `None` waits forever.
    pub timeout_ms: Option<u64>,
    pub on_timeout: OnWaitTimeout,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnWaitTimeout {
    /// Approvals: decline every pending call (the model sees the reason).
    Decline,
    /// Fail the run with `timeout`.
    Fail,
    #[serde(other)]
    Unknown,
}
```

- A wait is a journal record whose outcome is the answer (the approval, the signal's
  payload, the time it woke up).
- A suspended run holds no task, no connection and no `max_live_runs` slot, on any server;
  its state is the checkpoint and the journal. Resume is a new segment on any worker.
- The default for approvals is a timeout of 24 hours (today's `suspended_run_ttl`) with
  `decline`. `unknown` on read is treated as `fail`.
- `UncertainEffect` has no timeout by default: only a person can say whether an effect
  happened.

### Agent version (`krusta_core::run`)

```rust
/// What defines an agent's behaviour, as one hash: `sha256:<hex>` of the canonical JSON of
/// its instructions (the static text, or a marker for `instructions_fn`), model id and
/// settings, tool specs (name, schemas, effect, approval) and policy names, plus the app's
/// build id when the app sets one.
pub struct AgentVersion(String);

pub struct Run {
    /* existing fields and RFC 0011 fields */
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_version: Option<AgentVersion>,
}

/// What a worker does with a run started by another agent version.
#[non_exhaustive]
pub enum ResumeVersion {
    /// Continue with this worker's version and emit `RunEvent::AgentVersionChanged`.
    /// The default: safe for effects, because they are journaled.
    #[default]
    Latest,
    /// Leave the run for a worker with the same version. For apps that run two versions
    /// side by side during a deploy.
    Pinned,
}
```

`AgentBuilder::resume_version` sets it. Versioned agent definitions stored as data, with
gradual rollout per tenant, build on `AgentVersion` later (#450, #452); they are not part of
this RFC.

### Events and cancellation

RFC 0006 already numbers events with `seq`, resumes with `Last-Event-ID` and cancels on
the server. This RFC adds:

- **Durable events** (Phase 4). The event log is written through `RunStore`
  (`append_events`, `list_events(tenant, run, after)`), so any server resumes any run's
  stream, and several clients follow the same run. RFC 0006 planned multi-instance resume
  over a pub/sub backend (#122); with events in `RunStore`, resume no longer depends on it,
  and pub/sub only speeds up live delivery between servers.
- **Retracted output.** When a model call is attempted again after a crash, the deltas of
  the failed attempt were already sent. The engine emits `StepRetracted { seq }` before the
  new attempt, and clients drop the text they showed for that step.
- **Version change.** `AgentVersionChanged { from, to }` when a run resumes on another
  version.
- **Disconnect is not cancel.** Closing the stream only detaches the client. Only `POST
  /v1/runs/{id}/cancel` (or dropping the run's future in the embedded SDK, which owns it)
  cancels, and cancelling aborts the provider request, so generation stops being billed.
  The effect in flight is journaled as `cancelled` by a task the engine spawns, because a
  dropped future cannot await (rule 33).

```rust
pub enum RunEvent {
    /* existing variants */
    StepRetracted { seq: u64 },
    AgentVersionChanged { from: AgentVersion, to: AgentVersion },
}
```

### Flow control (`krusta_core::limits`)

RFC 0011 leaves the fields of per-tenant `Limits` to Phase 4. They are:

```rust
/// What a limit is counted on. Always inside the caller's tenant.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RateKey {
    Tenant,
    Project { project_id: ProjectId },
    /// The provider key the call uses (from the project, the tenant or the app, as RFC
    /// 0011 resolves it), so a tenant that brings its own key has its own bucket.
    ProviderKey { provider: String, key: SecretRef },
    Agent { agent_id: AgentId },
    Tool { name: ToolName },
    #[serde(other)]
    Unknown,
}

#[non_exhaustive]
pub struct FlowLimit {
    pub key: RateKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_runs: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_minute: Option<NonZeroU64>,
}

/// Shared counters behind the limits, so every replica sees the same numbers.
#[async_trait]
pub trait RateLimiter: Send + Sync {
    /// Reserves `cost` under every key, or none of them. `Ok(Err(retry_after))` when a
    /// limit is reached.
    async fn acquire(&self, tenant: &TenantId, keys: &[RateKey], cost: Cost)
        -> Result<std::result::Result<Permit, Duration>>;
    /// Corrects a reservation with the real usage (tokens are estimated before the call).
    async fn settle(&self, permit: Permit, actual: Cost) -> Result<()>;
    /// Applies the provider's own view (its rate-limit headers) to a key's bucket.
    async fn observe(&self, tenant: &TenantId, key: &RateKey, remaining: Cost,
        reset_in: Duration) -> Result<()>;
}

#[non_exhaustive]
pub struct Cost { pub requests: u32, pub tokens: u64 }
```

`SecretRef` is the reference to a secret defined with RFC 0011's provider keys; a key is
never compared or stored by value.

- **Before every model call** the engine acquires a permit for the tenant, the project,
  the provider key and the agent: tokens are estimated as the prompt's tokens plus the
  request's `max_tokens`, and settled with the real usage after the call. The budget tree
  (RFC 0010 `Budget` per run, RFC 0011 limits per project and tenant) is checked at the same
  point, with the projected spend, so a call that would cross a budget does not start
  (#374). What happens then is the run's choice: suspend for a person (the factory's
  `escalation`) or fail with `rate_limited`.
- **Before every tool call** the same for the tool's key, after the policy allowed it.
- When a limit is reached the run waits up to `max_wait` (default 30 s) for a permit, then
  suspends with a sleep until `retry_after`. A run never spins on a full bucket.
- A provider's `429` updates the bucket with `observe` before the retry, so the next calls
  wait instead of failing the same way.
- `RateLimiter` is a connector trait (RFC 0003) with an in-memory backend (one process)
  and shared backends (Redis, Postgres) in Phase 4, each with the conformance suite.
- Operators can pause a tenant or an agent: new runs and resumes wait, running effects
  finish, nothing is lost.

### Content by reference (`krusta_core::message`)

```rust
/// A blob in the tenant's `BlobStore`. The key is built by `krusta-core` with the tenant
/// as prefix (RFC 0011), never by application code.
pub struct BlobRef {
    pub key: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

pub enum MediaSource {
    Url { url: String },
    Base64 { data: String },
    Blob { blob: BlobRef },   // new
}
```

- Content above a threshold (default 256 KiB) is stored as a blob when a message, a tool
  output or a journal record is written; the record keeps the reference.
- The model provider adapter resolves references when it builds the request, so providers
  never see a reference.
- Trace spans record the reference and the size, never the bytes.
- Deleting a thread or a run deletes the blobs it owns.

## Impact on other RFCs and order of work

| RFC | Change | When |
|---|---|---|
| 0003 (Proposed) | `RunStore` journal and event methods; `RateLimiter` trait; conformance suites | With the code that adds them |
| 0004 (Accepted) | The tool call pipeline (parse errors returned to the model, `max_invalid_tool_calls`, `ToolPolicy` before approval, hooks), `ToolEffect` and `EffectKey`, `ToolCallApproval.arguments`, `ResumeVersion` | Its own PR, before the agent code |
| 0006 (Accepted) | Durable events, `StepRetracted`, `AgentVersionChanged`, disconnect is not cancel, `Run.agent_version` | Its own PR, before the server code |
| 0010 (Accepted) | `Policy` implements `ToolPolicy`; budgets checked before each call | Its own PR when the factory code starts |
| 0011 (Proposed) | The fields of per-tenant limits are the `FlowLimit` of this RFC; journal keys start with the tenant | Updated with this RFC's types PR |

Order of PRs, each small and with a test that fails without it:

1. This RFC.
2. Types in `krusta-core`, with docs and doctests and no logic: `ToolEffect`, `EffectKey`,
   the journal types, `Payload`, `BlobRef`, `WaitKind`, `WaitPolicy`, `ToolPolicy`,
   `ToolDecision`, `AgentVersion`, `RateKey`, `FlowLimit`, the new fields and events. Run
   `cargo xtask schema`.
3. RFC 0004 and RFC 0006 changes, each in its own PR.
4. Phase 4: the journal in `RunStore` with the conformance suite (same `seq` twice, a
   record in another tenant, a worker killed between `begin_step` and `finish_step`), the
   in-memory backend, then one PR per backend.
5. Phase 4: the pipeline in `krusta-agent` with the default policy, then #347, #373 and
   #374 on top of it; durable waits; durable events; the `RateLimiter` backends.
6. Phase 3: replay of a recorded run as an eval case, with tools served from the journal
   so nothing has a real effect (#445).
7. After 0.1: adapters for external durable engines (#162).

## Alternatives considered

- **Deterministic replay of the whole function.** The engine re-executes the code from the
  start and must see the same sequence of effects. Rejected: agent code, prompts and tool
  lists change with every deploy, so every deploy would break running runs or force
  version branches in the code. Journaled effects need the same records without that
  rule.
- **A separate `JournalStore` trait.** Rejected for now: writing a step and the run in two
  stores loses the single transaction, and every backend would implement one more trait.
  Storage routing (#386) can split it later without changing the records.
- **One checkpoint per turn.** Rejected: a crash after three tool calls of a turn would run
  them again. **One per model token or delta**: rejected, it multiplies writes with no
  gain, since deltas are not effects.
- **Idempotency as the tool's problem only.** Rejected: every tool author would rebuild the
  same key and the same "did it happen" logic, and an `EffectKey` that is stable per step
  is something only the engine can give.
- **Limits checked after the call.** Rejected: it reports an overrun instead of preventing
  it, which is the failure mode of runaway loops.
- **An external durable engine as the only engine.** Rejected before 0.1: it adds a server
  to every deployment, and two engines would double the Phase 4 test matrix. Adapters stay
  possible after 0.1 because the contract is in the journal, not in the engine.

## Open questions

- **Provider data in messages.** Some providers return fields that must be sent back on the
  next turn (reasoning items, signatures on tool calls). Should `ContentPart` carry an
  opaque `provider_metadata`, or should the model adapter keep it beside the message?
- **Default effect for MCP tools** without annotations: `non_idempotent` is safe but makes
  a crash mid-call wait for a person. Is a per-server default enough?
- **Estimating tokens before the call** needs a tokenizer per provider, or a rough
  estimate settled afterwards. How rough may it be before a tenant's limit becomes unfair?
- **`ResumeVersion::Pinned` routing.** A pinned run waits for a worker with its version.
  How long, and what happens to it when that version is retired?
- **Blob threshold.** 256 KiB is a guess; measure against the backends' record limits.
