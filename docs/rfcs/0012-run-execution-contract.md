# RFC 0012: Run execution contract

- Status: Proposed
- Phase: 1 (types), 3 (replay in evals), 4 (engine, waits, flow control)
- Issues: #547, #347, #373, #374, #453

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
  transaction where the backend has transactions, and only under the run's lease (#453).
- **One record per effect.** Large content is stored in the tenant's `BlobStore` and
  referenced, so the journal, the history and the checkpoints stay small.
- **Every tool declares its effect** (`read_only`, `idempotent` or `non_idempotent`), and
  replay follows one rule for each.
- **One decision point before a tool runs.** A chain of `ToolPolicy` values returns allow,
  ask, deny or rewrite, in a fixed order with argument validation, approval and the tool
  hooks of #347.
- **Waits are durable.** Approval, sleep and signals suspend the run without holding a
  task, a connection or a slot. A wait may have a deadline, stored with it and fired by a
  queue job, with an action on timeout.
- **Every run records the agent version that started it** (`AgentVersion`).
- **Flow control has keys.** Limits on concurrency, requests and tokens are set per
  tenant, project, provider key, agent and tool, and are checked before each call.

Krusta runs this contract with its own engine. Adapters for external durable engines come
after 0.1 (#162) and must keep the same contract.

Types land in Phase 1, before 0.1, because they change public and wire types (`ToolSpec`,
`ToolContext`, `Run`, `RunEvent`, `ToolCallApproval`, `PendingToolCall`, `MediaSource`,
`Checkpoint`, `RunStore`). The engine, the waits and flow control land in Phase 4; replay
of recorded runs as evals in Phase 3.

## Motivation

- **Retries repeat side effects.** A worker that dies after a tool sent an email, or a run
  that is redispatched while its first attempt is still running, calls the tool again.
  Today a checkpoint is opaque engine state, and nothing records which effects finished.
  Making every tool idempotent by hand is the only defence, and tools do not say whether
  they are.
- **The order of checks before a tool runs is not fixed.** RFC 0004 has a private
  `check_call`, RFC 0010 has `Policy`, #347 asks for hooks and #373 for error recovery.
  Without one order, a person can be asked to approve a call whose arguments are invalid,
  a guardrail can fire after the tool already ran, and a rewrite can skip a policy.
- **Waits hold resources.** A run waiting days for an approval must not hold a task, an
  HTTP connection or a live-run slot, and must end somehow if nobody answers.
- **Deploys change code under running runs.** A long run that resumes after a deploy runs
  new code. That is safe for effects once they are journaled, but the run must at least
  record which version started it, and apps that run two versions side by side need to
  route a run to the version that started it.
- **Limits need to be checked before the call.** RFC 0011 defines per-tenant limits and a
  budget tree and leaves their fields to Phase 4. A budget checked after the call (#374)
  only reports the overrun. Provider rate limits are per key, so every replica and every
  tenant that uses one key must count against the same bucket.
- **Large content does not belong inline.** Images, files and large tool outputs make
  messages, checkpoints, journal records and trace spans large, and some backends cap a
  record's size.

## Design (complete types)

The sketches leave out derives unless they matter. Every wire type derives `Debug`,
`Clone`, `Serialize`, `Deserialize` and `JsonSchema` (rules 17 and 35), uses `snake_case`,
carries integers that fit in 53 bits, and every open enum has a `#[serde(other)] Unknown`
variant (rule 19). New types live in `krusta-core`; the engine lives in `krusta-agent`
and, for workflows, in the Phase 4 crate.

### Execution model

A run alternates between **code** (the agent loop, a workflow step body) and **effects**
(a model call, a tool call, a wait). Only effects are journaled.

1. An effect runs only while the worker holds the run's lease (#453). Every journal write
   carries the lease's fencing token; a write with a stale token fails with `conflict` and
   changes nothing, so a worker that lost its lease cannot record or repeat an effect.
2. Before an effect starts, the engine writes a journal record in state `started`.
3. When it ends, the engine writes its final outcome (`completed`, `failed` or
   `cancelled`). Retries inside one effect (a model call retried after a `429`, #373) are
   part of that effect: only the outcome after the last retry is recorded.
4. When a run resumes (after a crash, a redispatch, a suspension or a deploy), the engine
   rebuilds the run from its latest `Checkpoint` and reads the journal after it. Every
   effect whose record is `completed` or `failed` returns its stored outcome without
   running. An effect whose record is still `started` follows the rule of its
   [`ToolEffect`](#tool-effects); a model call is called again.
5. `seq` numbers journal records from 0 without gaps. A number is given when the record is
   written (`begin_step`), never earlier, so a call that is rejected before it runs leaves
   no gap. The calls of one step that passed the pipeline (steps 1 to 5 below) get
   consecutive numbers in call order, before any of them starts, so the numbering does not
   depend on which call finishes first. Approval waits are recorded before the calls of
   their step: every call of the step that will run, those that needed no approval
   included, is numbered after the step's last `Wait { tool_approval }`, in call order.

Code between effects may differ between attempts: it is not replayed, only re-run. This is
the opposite of deterministic replay, where the whole function is re-executed and must
take the same path. It fits agents because the model's answer is itself a journaled
effect: on replay, the same recorded answer drives the same tool calls.

Replay does not run the pipeline again for a call that has a record: it uses the final
arguments stored in the record, so a policy changed by a deploy cannot turn a run in
flight into a mismatch. The decisions of a step's pipeline (which calls run, with which
arguments, which wait for approval) are written to a checkpoint before its first
`begin_step`, so a resume in the middle of a step reuses them instead of asking the
policies again. The engine checks that a replayed effect is the one it recorded:

- a tool call has the same `call_id`, tool name and `ArgumentsHash` of the final
  arguments;
- a model call is a model call (the model id may change with a deploy and is not
  compared);
- a wait has the same `WaitKind` variant.

A mismatch means the code changed which effects a step makes after it already ran. The run
fails with `conflict`, and the error names the `seq`: the stored journal conflicts with
the current code, which is neither the caller's input nor a bug in Krusta (rule 31). The
engine never runs a different call under a recorded `seq`.

### Run lease (`krusta_core::claim`, #453)

A durable run that loses its process (a crash, a deploy, a blocked worker) must be picked
up by another worker exactly once, and the old worker must not overwrite the new owner's
state. The run lease is called a **claim**; it is the same for agent runs (#80),
background tasks (#81) and workflows.

```rust
/// Identifies one executor process (a server replica, a queue worker). Generated once per
/// process; prefix `wrk_`.
pub struct WorkerId(String);

/// Fencing token of a run's claim: the run and the claim's generation (from 1). Every
/// write made under a claim carries it, and the store refuses it once another worker took
/// the run or the claim was released.
pub struct Fence { run_id: RunId, generation: u64 }

/// How long a claim lasts unless renewed: whole milliseconds, 1 ms to 24 h, default 15 s.
pub struct ClaimTtl(Duration);

/// A worker's claim on a run, as the store returns it. A store-only record.
#[non_exhaustive]
pub struct RunClaim {
    pub tenant_id: TenantId,
    pub run_id: RunId,
    pub owner: WorkerId,
    /// 1 for the first claim of the run; every new claim adds one, a renewal does not.
    pub generation: u64,
    /// By the store's clock.
    pub expires_at: Timestamp,
    /// Claims in a row that took the run from a worker whose claim expired without a
    /// release. A renewal keeps it; a release resets it to 0.
    pub takeovers: u32,
}

#[non_exhaustive]
pub enum ClaimOutcome {
    /// The caller now holds the run.
    Claimed(RunClaim),
    /// Another claim is live (the caller's own included): this one, unchanged.
    Held(RunClaim),
    /// The run is terminal and is never claimed again.
    Finished,
}

#[async_trait]
pub trait RunStore: Send + Sync {
    /* RFC 0011 methods, the journal */

    async fn claim_run(&self, tenant: &TenantId, id: &RunId, owner: &WorkerId,
        ttl: ClaimTtl) -> Result<ClaimOutcome>;
    async fn renew_claim(&self, tenant: &TenantId, fence: &Fence, ttl: ClaimTtl)
        -> Result<RunClaim>;
    async fn release_claim(&self, tenant: &TenantId, fence: &Fence) -> Result<()>;
    async fn put_fenced_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint,
        fence: &Fence) -> Result<()>;
    async fn transition_fenced_run(&self, tenant: &TenantId, id: &RunId, from: RunStatus,
        to: &Run, fence: &Fence) -> Result<bool>;
}
```

The contract is written in full in the `RunStore` rustdoc; in short:

- The five methods are provided and answer `unsupported`, like `transition_run`, and a
  backend implements all of them or none. A run that needs a claim on a store without
  them fails before it starts.
- A fence is **current** while the run's claim has its generation and was not released.
  Expiry alone does not make it stale: a worker whose claim expired but was not taken
  keeps writing and may renew. Only a new claim, which bumps the generation, or a release
  makes it stale. So the store compares integers and never two clocks. Expiry is measured
  by the store's clock (the database's where it has one).
- `claim_run` fails with `not_found` for a run missing in the tenant and answers
  `Finished` for a terminal run, so a recovery worker that listed a run before it finished
  cannot restart it. A live claim, even the caller's own, answers `Held` with that claim,
  so a caller knows who holds the run and when to try again. Otherwise it writes the next
  generation; `takeovers` is the previous claim's plus one when that claim expired
  without a release, and 0 otherwise.
- `renew_claim` fails with `not_found` for a missing run and `conflict` for a stale fence.
  `release_claim` does nothing for a stale fence or a missing run.
- `put_fenced_checkpoint` and `transition_fenced_run` check the fence in the same atomic
  step as the write and fail with `conflict` on a stale one. A fence of another run than
  the one written is a bug in the engine: `internal`. `put_run` and `transition_run` keep
  working unfenced for runs nobody executes (create, cancel of a pending run); a worker
  that holds a claim writes the run only through the fenced methods.
- Claims live beside the run in the same tenant (RFC 0011). The generation survives a
  release, so it only grows for the life of the run. Retention (#387) deletes a run's
  claim with the run.
- The journal methods take the same `Fence`; a backend with transactions checks it in the
  transaction of the write. Under Postgres `READ COMMITTED` the write locks the claim row
  (`SELECT ... FOR SHARE`, or an `UPDATE` of it) so a claim committed meanwhile is seen;
  `claim_run` locks the run row before it reads the status, which also covers a
  first claim with no claim row yet, then the claim row (`FOR UPDATE`), so a renewal or
  release committed meanwhile is seen, not overwritten. A fenced write that also changes
  the run row, or inserts a row whose foreign key references it (a new journal record),
  locks the run row before the claim row, in the order `claim_run` takes them, so the two
  never deadlock; SQLite writes in `BEGIN IMMEDIATE`; Redis checks and writes in one script, by the
  server's clock (`TIME`); like the rest of `RedisStore`, it needs a single Redis node, not
  Redis Cluster, since a script touches the run, its claim, its journal and the index of claims.

The engine side, in `krusta-agent` and the workflow crate:

- **Renewal.** The worker renews every third of the TTL (default 15 s, set per workflow
  and per run) on a task of its own, so a busy step does not starve it. When a renewal
  fails with `conflict`, or the worker cannot renew before the claim expires by its own
  monotonic clock less a margin, the run's effects in flight are cancelled and the
  worker stops writing. That clock counts from when the worker sent the claim or renew
  request, not from the answer, so it always stops before the store's expiry; this is
  what "an effect runs only while the worker holds the run's lease" means above.
- **Recovery.** At boot (`restart_all_active_runs`) and every 60 s, one worker lists the
  runs whose claim lapsed at least a grace period ago (default 30 s) while the run was
  active, with `list_lapsed_claims`, and restarts each with `claim_run` (except a run with
  `Run.experiment` set, which RFC 0017 fails instead, since a restart would lose its
  mocks); a workflow opts
  out with `auto_restart_active_runs: false`, and a server with
  `RecoveryConfig::disabled()`. `krusta-server` restarts runs started from a queue
  (`start_stored`), from their queued-run record. Until the journal lands, a restarted
  run starts over from its request, so its effects can run again. A restart that takes a
  lapsed claim (`takeovers > 0`) takes it with the TTL doubled per takeover, at most 8
  times the base, and logs a warning: a run that keeps losing its workers gets more time
  instead of looping. A round pages through the lapsed claims with a `LapsedCursor`, so
  runs this worker cannot restart never hide the ones it can. A leader that lacks the
  agent of a lapsed run, or is at capacity, gives the lease up after its round, so another
  server can lead the next one.
- **Leader.** Workers that share a store elect the recovery worker with a `NamedLease`
  (`run_recovery`), taken and kept with `hold_lease` every tick; only the holder lists
  runs. Two workers that both believe they lead for a moment are harmless, since each
  restart goes through `claim_run` and only one claim wins.

```rust
/// Name of a lease held by one worker at a time; same rules as `ToolName`.
pub struct LeaseName(String);

#[non_exhaustive]
pub struct NamedLease { pub name: LeaseName, pub owner: WorkerId, pub expires_at: Timestamp }

/// Where a page of lapsed claims resumes: just after the claim it was made from.
#[non_exhaustive]
pub struct LapsedCursor { pub expires_at: Timestamp, pub tenant_id: TenantId, pub run_id: RunId }

#[async_trait]
pub trait RunStore: Send + Sync {
    /* ... */
    /// Claims of any tenant, not released, that expired at least `grace` ago while their
    /// run was active; oldest first (expiry, then tenant and run in the store's order of
    /// ids), starting just after `after` when given.
    async fn list_lapsed_claims(&self, grace: Duration, after: Option<&LapsedCursor>,
        limit: u32) -> Result<Vec<RunClaim>>;
    /// Takes the lease when free or already held by `owner`; `None` while another holds it.
    async fn hold_lease(&self, name: &LeaseName, owner: &WorkerId, ttl: ClaimTtl)
        -> Result<Option<NamedLease>>;
    async fn release_lease(&self, name: &LeaseName, owner: &WorkerId) -> Result<()>;
}
```

  These three are provided (`unsupported`) and come with run claims. `list_lapsed_claims`
  and the lease are the only store methods that span tenants (RFC 0011 keeps every other
  call in one tenant): the recovery worker is part of the deployment and serves every
  tenant of its store. It never reads a tenant's records, only claims, and restarts each
  run in that run's own tenant. A `grace` over 24 hours is `invalid_input`.
- Because a step can run twice (a worker loses its claim after the effect but before its
  record), tools with an effect use the record's `EffectKey` (tenant, run and `seq`) as
  their idempotency key.

### The journal (`krusta_core::journal`)

```rust
/// One effect of a run. Keyed by `(tenant_id, run_id, seq)`. A store-only record, like
/// the types it holds: not a wire type of the HTTP API.
#[non_exhaustive]
pub struct StepRecord {
    pub tenant_id: TenantId,
    pub run_id: RunId,
    /// Position in the run, from 0, without gaps.
    pub seq: u64,
    pub kind: StepKind,
    pub state: StepState,
    /// 1 for the first attempt; `retry_step` increments it.
    pub attempt: u32,
    pub started_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
    /// Tokens the effect used (model calls), written by `finish_step`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepKind {
    /// One call to a model provider, retries included. Its answer is the step's output.
    ModelCall { model: String },
    /// One tool call, with the arguments it runs with (after rewrites and edits).
    ToolCall {
        call_id: ToolCallId,
        name: ToolName,
        arguments: Payload,
        arguments_hash: ArgumentsHash,
        effect: ToolEffect,
    },
    /// A durable wait (see "Durable waits").
    Wait {
        wait: WaitKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline: Option<Timestamp>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        on_timeout: Option<OnWaitTimeout>,
    },
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepState {
    Started,
    Completed { output: Payload },
    /// The effect's final error. Replayed as the same error.
    Failed { error: ErrorBody },
    /// The run was cancelled while the effect ran.
    Cancelled,
    #[serde(other)]
    Unknown,
}

/// `sha256:<64 hex>` of the arguments in RFC 8785 canonical JSON, except that integers
/// that fit a 64-bit integer are written exactly instead of rounded to a double, so two
/// different integers never share a hash. Built from a value with
/// `ArgumentsHash::of(&Value)`; deserialization checks the format, and a bad value read
/// from storage is `backend`. `AgentVersion` follows the same rules.
pub struct ArgumentsHash(String);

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

Replaying a completed model call returns the stored answer, so the run does not pay for it
again and gets the same tool calls. A model call still `started` after a crash is called
again (`retry_step`): it has no external effect. The usage of the attempt that crashed was
never recorded and is lost; only the new attempt's usage is counted.

#### Storage (`RunStore`)

The journal is part of `RunStore`, so a backend with transactions writes a step and the
run in one transaction. The methods are provided and answer `unsupported` by default, like
`transition_run`; a run that needs the journal on a store without it fails before its
first effect, never halfway. `Fence` is the fencing token of the run lease that #453
defines; #453 is a prerequisite of the Phase 4 journal.

```rust
#[async_trait]
pub trait RunStore: Send + Sync {
    /* RFC 0011 methods */

    /// Writes a `started` record with the next `seq`. Fails with `conflict` when `seq` is
    /// not the run's next number or `fence` is stale.
    async fn begin_step(&self, tenant: &TenantId, record: &StepRecord, fence: &Fence)
        -> Result<()>;
    /// Takes over a `started` record for another attempt: `attempt` becomes
    /// `expected_attempt + 1`. Fails with `conflict` when the record is not `started`,
    /// its attempt is not `expected_attempt`, or `fence` is stale.
    async fn retry_step(&self, tenant: &TenantId, run: &RunId, seq: u64,
        expected_attempt: u32, fence: &Fence) -> Result<()>;
    /// Writes the outcome of a `started` record and, in the same transaction where the
    /// backend has one, the run (usage, `usage_through_seq`, status, `updated_at`). Fails
    /// with `conflict` when the record is not `started` or `fence` is stale.
    async fn finish_step(&self, tenant: &TenantId, record: &StepRecord, run: &Run,
        fence: &Fence) -> Result<()>;
    async fn get_step(&self, tenant: &TenantId, run: &RunId, seq: u64)
        -> Result<Option<StepRecord>>;
    /// The records after `after` (all when `None`), in `seq` order.
    async fn list_steps(&self, tenant: &TenantId, run: &RunId, after: Option<u64>,
        page: &PageRequest) -> Result<Page<StepRecord>>;
}
```

- A record whose `tenant_id` differs from the `tenant` argument fails with `internal` and
  changes nothing (the RFC 0011 rule). So does a `fence` of another run; a `run` of
  `finish_step` that is not the record's run is `invalid_input`, like `to.id` of
  `transition_run`.
- `begin_step` takes a record that is `started` with `attempt` 1, without `finished_at`
  or `usage`, and of a kind this version knows, or fails with `invalid_input`.
  `retry_step` and `finish_step` answer `not_found` for a missing record; `finish_step`
  also fails with `conflict` when the stored record has another `attempt` (a newer
  attempt took it over), and with `invalid_input` when `record` is still `started`, has
  no `finished_at`, or has a state this version does not know. It writes only the
  outcome (`state`, `finished_at`, `usage`) and keeps the stored `kind`, `attempt` and
  `started_at`, which `retry_step` sets to the store's clock. The full contract is in
  the `RunStore` rustdoc.
- The five methods come together or not at all, and need the run claims of #453.
- A redispatched run whose previous worker still runs an effect cannot record it twice:
  the new worker first takes the lease (which makes the old fence stale), then calls
  `retry_step`, and only one `retry_step` per attempt succeeds.
- Retention (#387) deletes a run's journal with the run.
- `Run` gains `usage_through_seq: Option<u64>`: the highest `seq` such that every record
  at or below it is finished. `Run.usage` holds exactly the usage of those records; a
  record that finishes out of order is added when the finished prefix reaches it. On
  resume the engine recomputes the usage above `usage_through_seq` from the records, so a
  crash between writing the step and writing the run (backends without transactions write
  the step first) neither loses nor doubles recorded usage. `finish_step` calls of one run
  are serialized by the worker that holds its lease, so two parallel finishes never
  overwrite each other's run update. The conformance suite kills a worker between the two
  writes.
- A separate `JournalStore`, for an app that wants the journal on another backend, is a
  possible later split through storage routing (#386). It is not part of this RFC.

#### Checkpoints

`Checkpoint` stays the engine's opaque state. The engine writes one after every finished
effect (not per turn, which loses progress, and not per token, which only bloats). It
holds the counters that must survive a resume: invalid tool calls so far and the
repeated-call counts of the pipeline. Two fields are added:

```rust
pub struct Checkpoint {
    /* run_id, seq, state, created_at */
    /// The highest journal `seq` such that every record at or below it is finished and
    /// included in `state`. `None` before the first effect finishes. With parallel calls
    /// that finish out of order, it stays below the first one still running.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal_seq: Option<u64>,
    /// Version of the shape of `state`, owned by the engine. An engine that reads a newer
    /// version than it knows fails with `backend`; an older one is migrated by the engine.
    /// Checkpoints written before this field existed read as 0.
    #[serde(default)]
    pub state_version: u32,
}
```

### Tool effects (`krusta_core::tool`)

```rust
/// Whether a tool call may run again with the same arguments. Declared in `ToolSpec`.
#[derive(Default)]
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

/// A stable, opaque key for one effect: `ek_` and the hex SHA-256 of the tag
/// `krusta/effect_key/v1` and a NUL byte, then `tenant_id` and `run_id`, each after its
/// length as a big-endian `u64`, then `seq` as a big-endian `u64`. The same on every attempt of a step, different for every
/// other step, and it reveals no id. Give it to an API that accepts an idempotency key.
/// Built with `EffectKey::new(tenant, run, seq)`; it has `as_str()` and no parser.
pub struct EffectKey(String);

pub struct ToolContext {
    /* RFC 0004 and RFC 0011 fields */
    /// Set once the call has its journal record, so tools always see it.
    pub effect_key: EffectKey,
}
```

`ToolSpec` is `#[non_exhaustive]` and built with `ToolSpec::new` and `with_*` methods.
`TypedTool` has `EFFECT` (default `NonIdempotent`) and `#[tool]` an `effect = "..."`
argument; `AgentBuilder::tool_effect(name, effect)` sets it for tools the agent does not
own, from Phase 4. MCP tools are `non_idempotent`: MCP's `readOnlyHint` and
`idempotentHint` come from the server and are untrusted, so they count only for a server
the app marks as trusted.

| Record on resume | `read_only` | `idempotent` | `non_idempotent` |
|---|---|---|---|
| `completed` or `failed` | Stored outcome | Stored outcome | Stored outcome |
| `started` (the worker died or lost its lease mid-call) | `retry_step`, run again | `retry_step`, run again with the same `EffectKey` | Not run. The run pauses with `RunPause::UncertainEffect`; a person decides |

The pause is entered only after the previous worker's lease has expired, and a worker that
cannot renew its lease before it expires, by its own clock with a margin, aborts its calls
in flight. A person therefore never answers `NotHappened` while a worker may still be
running the call. A request the remote side already received cannot be taken back, which
is why the answer is a person's.

A `cancelled` record belongs to a run that was cancelled, or failed by `FailRun` (whose
named record is `failed` with `tool`); such a run is terminal and never resumes. A tool
that runs out of time is `failed` with `timeout`, not `cancelled`.

The pause is on the run, not a journal record, so it takes no `seq` (a crash decides
whether it happens, and a replay would not see it again). A person answers with an
`UncertainEffectResolution` (it needs the same permission as approving a tool call, RFC
0011 `Action::Approve`, because `Happened` puts text in front of the model), which is
applied to the `started` record the pause names and written to the audit log (RFC 0011):

```rust
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum UncertainEffectResolution {
    /// It happened: `finish_step` records `completed` with this output, which the model
    /// sees.
    Happened { output: Value },
    /// It did not happen: `retry_step`, then run it again with the same `EffectKey`.
    NotHappened,
    /// Fail the run with `tool`.
    FailRun,
    /// Rejected with `invalid_input`.
    #[serde(other)]
    Unknown,
}
```

`ToolEffect` and RFC 0010's `ToolRisk` answer different questions. Risk decides whether a
call needs approval; effect decides whether it may be repeated. A forge comment is
`external` and `non_idempotent`; a search is `read_only` for both.

### The tool call pipeline (`krusta_core::policy`, `krusta-agent`)

Every new tool call goes through the same steps, in this order, inside the tool loop of
RFC 0004:

1. **Parse.** The arguments must be valid JSON; which shapes a tool accepts (an object,
   `null` for no arguments, ...) is the tool's decision in step 2. Arguments that are not
   valid JSON (a truncated stream, a model that wrote prose) do not fail the run: the call
   gets an error result with code `invalid_input` and the parser's message, so the model
   can try again.
   Unknown tools keep RFC 0004's `not_found` result.
2. **Validate** with the tool's `Tool::check_input` (RFC 0004: for a `TypedTool`, parsing
   `Input` plus `TypedTool::validate`; no JSON Schema validator). Same error result. No
   person is ever asked to approve a call that fails here.
3. **Policy.** The `ToolPolicy` chain (below). Before it, a run with
   `RunInput::tool_mocks`, on a runner that supports them, passes the call to
   `MockSet::take` (RFC 0017, "Tool mocks"): a mocked call returns its recorded result
   and skips steps 3 to 7, a refused call fails the run.
4. **Approval**, when the chain said `ask`: the run suspends with the existing
   `ToolApprovalRequest`, whose `PendingToolCall` gains the optional `reason` of the
   `Ask`.
5. **Before hooks** (#347). They may reject the call; they never change its arguments (a
   change of arguments is a policy's `Rewrite`, so it is checked).
6. **Journal** `begin_step` with the final arguments, then **run** the tool, then
   `finish_step`.
7. **After hooks** (#347), which may shape the result for the model and for the UI (#348).

Error results from steps 1 and 2 count against `AgentBuilder::max_invalid_tool_calls`
(default 3 per run, kept in the checkpoint). Past it the run fails with `model`, so a
model that never produces valid arguments does not loop until `max_steps`. The assistant
message and its error result stay in the history, so the transcript remains valid for the
next turn. A call rejected in steps 1 to 5 gets no journal record and no `seq`.

```rust
/// Decides whether a tool call may run. Checked by code, never by the model.
#[async_trait]
pub trait ToolPolicy: Send + Sync {
    /// Called after the arguments were parsed and validated.
    async fn check(&self, call: &ProposedCall<'_>, ctx: &PolicyContext)
        -> Result<ToolDecision>;
}

/// A call the model asked for, before it is allowed.
#[non_exhaustive]
pub struct ProposedCall<'a> {
    pub spec: &'a ToolSpec,
    pub call_id: &'a ToolCallId,
    pub arguments: &'a Value,
}

/// What a policy may know about the call: who runs it and where. No effect key yet.
#[non_exhaustive]
pub struct PolicyContext {
    pub run_id: RunId,
    pub agent_id: Option<AgentId>,
    pub thread_id: Option<ThreadId>,
    /// The caller (RFC 0011), shared by every call of the run.
    pub request: Arc<RequestContext>,
    /// True on the pass after a person approved or edited the call.
    pub approved: bool,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ToolDecision {
    Allow,
    /// A person must approve the call. The reason is shown to the approver.
    Ask { reason: Option<String> },
    /// The call does not run. The reason is shown to the model.
    Deny { reason: String },
    /// Run the call with these arguments instead.
    Rewrite { arguments: Value },
}
```

The chain:

- Policies run in order. `Deny` stops the chain; the model gets an error result with code
  `policy_denied` (RFC 0010) and the reason.
- `Rewrite` replaces the arguments, which are validated again, and the **whole chain
  starts again from the first policy**, so every policy sees the arguments that will run.
  More than 3 rewrites of one call is a `Deny`; the count is per call over the whole
  pipeline, approval passes included. Only the decisions of the last pass count: an `Ask`
  from a pass that a rewrite restarted no longer applies.
- `Ask` from any policy means the call needs approval, unless a policy denies it.
- A policy that returns an error does not decide for the model: the run fails with that
  error's code (a policy backend that is down is not the model's fault, rule 31), and
  nothing runs.
- Every `Deny`, `Ask` and `Rewrite` is written to the audit log (RFC 0011, Phase 4).

The default chain has one policy that reproduces today's behaviour:
`ToolSpec::requires_approval` gives `Ask`, everything else `Allow`. RFC 0010's `Policy`
becomes a `ToolPolicy` (its `check(&ToolRisk)` maps to `Allow`, `Ask` or `Deny`), and its
protected actions keep needing a person whatever the other policies say. RFC 0004's
private `CallDecision` stays private; only its input changes.

Inside the engine, an allowed call is a separate type that only the pipeline can build,
and only that type can run a tool. Skipping the policy is then a compile error, not a
review finding.

A policy for repeated calls ships with the agent: the same tool with the same
`ArgumentsHash` more than `n` times in a run is denied, with a reason that tells the model
to change approach. Its counts are kept in the checkpoint.

#### Approval with edited arguments

`ToolCallApproval` gains an optional `arguments`. When present, the call runs with those
arguments instead. They are validated (step 2) and the chain runs again with
`PolicyContext::approved` set:

- `Allow` and `Ask` both allow the call, since a person just approved these arguments.
- `Deny` still wins.
- `Rewrite` does not apply silently: the call goes back to step 4 with the rewritten
  arguments, so a person approves what will actually run. The decisions of every pass are
  checkpointed before the next `begin_step` or wait, as for the first pass.

`arguments` together with `output`, or with `approved: false`, is `invalid_input`. A call
answered with `output` does not run: the output is part of the approval wait's recorded
outcome, and the call gets no `ToolCall` record.

```rust
pub struct ToolCallApproval {
    /* call_id, approved, reason, output */
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<Value>,
}

pub struct PendingToolCall {
    /* call_id, name, arguments */
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
```

### Durable waits (`krusta_core::journal`)

```rust
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum WaitKind {
    ToolApproval { call_ids: Vec<ToolCallId> },
    Sleep { until: Timestamp },
    /// A named external event (#369, #370), validated like `ToolName`.
    Signal { name: SignalName },
    #[serde(other)]
    Unknown,
}

/// How long a kind of wait may last. Set on the agent builder or the workflow step; the
/// engine turns it into the record's `deadline` and `on_timeout`.
#[non_exhaustive]
pub struct WaitPolicy {
    /// `None` waits until answered.
    pub timeout: Option<Duration>,
    pub on_timeout: OnWaitTimeout,
}

/// A signal's name, validated like `ToolName`.
pub struct SignalName(String);

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OnWaitTimeout {
    /// Approvals: decline every pending call (the model sees the reason).
    Decline,
    /// Fail the run with `timeout`.
    Fail,
    /// Read as `fail`.
    #[serde(other)]
    Unknown,
}
```

- A wait is a journal record. Its outcome is the answer (the approval, the signal's
  payload, the time it woke up); its `deadline` and `on_timeout` are stored in the record,
  so any worker knows them.
- A suspended run holds no task, no connection and no `max_live_runs` slot, on any server;
  its state is the checkpoint and the journal. Resume is a new segment on any worker.
- A wait with a deadline enqueues a job on the app's `Queue` with `run_at = deadline`,
  identified by `(tenant_id, run_id, seq)`. The job and the handler of an answer both take
  the run's lease and finish the wait with `finish_step`; `finish_step` fails with
  `conflict` on a record that is no longer `started`, so exactly one of them wins. A
  `Sleep` wakes up the same way.
- The default for approvals is a timeout of 24 hours (today's `suspended_run_ttl`) with
  `decline`. A `RunPause::UncertainEffect` has no timeout: only a person can say whether
  an effect happened.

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_through_seq: Option<u64>,
    /// The trace and root `invoke_agent` span of the run's latest segment, copied from
    /// `RunEvent::TraceStarted` (RFC 0017).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_span_id: Option<SpanId>,
    /// The experiment item the run belongs to, copied from `RunInput::experiment`
    /// (RFC 0017). Recovery never restarts such a run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub experiment: Option<ExperimentRef>,
}

/// What a worker does with a run started by another agent version. Builder setting, not a
/// wire type.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResumeVersion {
    /// Continue with this worker's version and emit `RunEvent::AgentVersionChanged`. The
    /// default: recorded effects are never repeated, and the next model call uses the new
    /// instructions, model and tools.
    #[default]
    Latest,
    /// Leave the run for a worker with the same version. For apps that run two versions
    /// side by side during a deploy.
    Pinned,
}
```

`AgentBuilder::resume_version` sets it. Versioned agent definitions stored as data, with
gradual rollout per tenant, build on `AgentVersion` later (#450, #452); they are not part
of this RFC.

RFC 0017 adds, additively, `RunInput::tool_mocks` and `RunInput::experiment` (the
recorded tool results and the experiment item of a run) and the provided method
`AgentRunner::supports_tool_mocks` (default `false`); the runner contract that goes with
them is in RFC 0017, "Tool mocks".

### Events and cancellation

RFC 0006 already numbers events with `seq`, resumes with `Last-Event-ID` and cancels on
the server. This RFC adds:

- **Durable events** (Phase 4). The event log is written through `RunStore`
  (`append_events`, `list_events(tenant, run, after)`), so any server resumes any run's
  stream, and several clients follow the same run. RFC 0006 planned multi-instance resume
  over a pub/sub backend (#122); with events in `RunStore`, resume no longer depends on
  it, and pub/sub only speeds up live delivery between servers.
- **Steps are visible.** `StepStarted { step_seq, kind }` comes before the events an
  effect produces, so a client knows which deltas and tool events belong to which journal
  step. `step_seq` is the journal's number; the envelope's `seq` stays the event's number.
- **Retracted output.** When any step is attempted again after a crash (a model call, or a
  `read_only` or `idempotent` tool), the events of the failed attempt were already sent.
  The engine emits `StepRetracted { step_seq }` before the new attempt, and clients drop
  what they showed since the matching `StepStarted`.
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
    StepStarted { step_seq: u64, kind: StepEventKind },
    StepRetracted { step_seq: u64 },
    AgentVersionChanged { from: AgentVersion, to: AgentVersion },
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum StepEventKind { ModelCall, ToolCall, Wait, #[serde(other)] Unknown }
```

### Flow control (`krusta_core::limits`)

RFC 0011 leaves the fields of per-tenant `Limits` to Phase 4. They are:

```rust
/// What a limit is counted on.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RateKey {
    Tenant,
    Project { project_id: ProjectId },
    /// A model provider key. Counted where the key is defined (the app, a tenant or a
    /// project, as RFC 0011 resolves it), so every tenant and replica that uses one key
    /// shares its bucket, as the provider does.
    ProviderKey { provider: ProviderName, key: SecretRef },
    Agent { agent_id: AgentId },
    Tool { name: ToolName },
    #[serde(other)]
    Unknown,
}

/// A model provider's name, as in OpenTelemetry's `gen_ai.provider.name` (`anthropic`,
/// `gcp.gemini`, ...): 1 to 64 characters among `A-Z a-z 0-9 _ - .`, not only dots.
/// `ModelInfo::provider_name` converts the name a model provider reports.
pub struct ProviderName(String);

/// A reference to a stored secret, never its value. Where it is defined decides who may
/// use it and where its rate limit is counted.
#[non_exhaustive]
pub struct SecretRef {
    pub owner: SecretOwner,
    pub name: SecretName,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SecretOwner {
    App,
    Tenant { tenant_id: TenantId },
    Project { tenant_id: TenantId, project_id: ProjectId },
    #[serde(other)]
    Unknown,
}

/// A secret's name in its owner, validated like `ToolName`.
pub struct SecretName(String);

/// Built by `FlowLimit::builder`; `build()` fails with `invalid_input` for a zero, for a
/// number above 2^53 - 1, or for no limit at all (rule 32). Deserialization runs the same checks
/// (`#[serde(try_from = ...)]`). The setter of a tenant's limits fails with `invalid_input`
/// when a limit names a `ProviderKey` whose owner is not the app, that tenant or one of its
/// projects.
#[non_exhaustive]
pub struct FlowLimit {
    pub key: RateKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_segments: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requests_per_minute: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens_per_minute: Option<u64>,
}

/// Shared counters behind the limits, so every replica sees the same numbers.
#[async_trait]
pub trait RateLimiter: Send + Sync {
    /// Reserves `cost` under every key, or under none of them. The permit expires after
    /// `ttl` unless renewed, so a worker that dies returns what it held.
    async fn acquire(&self, tenant: &TenantId, keys: &[RateKey], cost: Cost, ttl: Duration)
        -> Result<Acquire>;
    /// Extends a permit; renewed together with the run's lease.
    async fn renew(&self, permit: &Permit, ttl: Duration) -> Result<()>;
    /// Corrects a reservation with the real usage and releases its concurrency slot.
    async fn settle(&self, permit: Permit, actual: Cost) -> Result<()>;
    /// Applies the provider's own view (its rate-limit headers or a `429`) to a key.
    async fn observe(&self, tenant: &TenantId, key: &RateKey, remaining: Cost,
        reset_in: Duration) -> Result<()>;
}

#[non_exhaustive]
pub enum Acquire {
    Granted(Permit),
    /// A limit is reached; try again after this long.
    Wait { retry_after: Duration },
}

/// A reservation. Opaque; only the limiter that issued it reads it.
pub struct Permit { /* limiter-defined */ }

#[non_exhaustive]
pub struct Cost { pub requests: u32, pub tokens: u64 }
```

- `RateKey` values other than `ProviderKey` are counted inside the caller's tenant.
  `ProviderKey` is counted under the key's owner; an app-level key shared by every tenant
  has one bucket. Only counts are shared, never data.
- **Before every model call** the engine acquires a permit for the tenant, the project,
  the provider key and the agent: tokens are estimated as the prompt's tokens plus the
  request's `max_tokens`, and settled with the real usage after the call. The budget tree
  (RFC 0010 `Budget` per run, RFC 0011 limits per project and tenant) is checked at the
  same point, with the projected spend, so a call that would cross a budget does not start
  (#374). The run then pauses for a person (the factory's `escalation`) or fails with
  `budget_exceeded` (RFC 0010), as configured.
- **Before a step's tool calls** the same for each tool's key, after the pipeline allowed
  them, any approval wait was answered and the before hooks passed, and before the first
  `ToolCall` `begin_step`: all permits of the step or none, so a step never pauses with
  calls recorded as `started` that did not run.
- A concurrency slot is held by a run segment (from start or resume to suspension or end),
  so a suspended run holds none.
- When a limit is reached the run waits up to `AgentBuilder::rate_limit_wait` (default
  30 s) for a permit, then pauses until `retry_after`. A run never spins on a full bucket.
- **Pauses are not journal records.** Whether a limit is reached, or whether a worker
  crashed mid-call, depends on load and luck, not on the run's code, so a pause must not
  take a `seq` that a replay would not see again. The run's status becomes `suspended`
  with a `RunPause` stored on the run; it holds no slot, and its wake-up or deadline is a
  `Queue` job like a wait's. A pause is entered only between effects: never while a record
  of the run is `started`, except uncertain ones. A step's `read_only` and `idempotent`
  records are retried and finished first; its uncertain `non_idempotent` records are then
  resolved one at a time, in `seq` order, each with its own pause, while the others stay
  `started`. Each resolution, a `NotHappened` re-run included, finishes before the next
  pause. After `FailRun`, the remaining uncertain records are written as `cancelled`.
- On the server, a paused run has a `Suspension` whose `reason` is the pause's `type` and
  whose `payload` is the `RunPause`. Resuming a `rate_limited` run is `conflict` (it wakes
  up by itself); a `budget_exceeded` run resumes with a new `Budget` (RFC 0010
  `RaiseBudget`) or is cancelled, and may have a timeout after which it fails with
  `budget_exceeded`; an `uncertain_effect` run resumes with an
  `UncertainEffectResolution`.

```rust
pub struct Run {
    /* ... */
    /// Private, like `status` and `error`: read with `Run::pause()`, set with
    /// `Run::pause_with`, cleared by `transition` and `fail`. A stored run whose `pause`
    /// is set while its status is not `suspended` fails to decode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pause: Option<RunPause>,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunPause {
    RateLimited { until: Timestamp },
    BudgetExceeded { limit: BudgetLimit },
    /// A `non_idempotent` record left `started` (see "Tool effects").
    UncertainEffect { seq: u64 },
    #[serde(other)]
    Unknown,
}
```

- A provider's `429` and its rate-limit headers update the bucket with `observe` before
  the retry, so the next calls wait instead of failing the same way.
- `RateLimiter` is a connector trait (RFC 0003) with an in-memory backend (one process)
  and shared backends (Redis, Postgres) in Phase 4, each with the conformance suite,
  including a slot that comes back after its permit expires.
- Operators can pause a tenant or an agent: new runs and resumes wait, running effects
  finish, nothing is lost.

### Content by reference (`krusta_core::message`)

```rust
/// A blob in the tenant's `BlobStore`. The key is relative to the tenant: `BlobStore`
/// takes the tenant on every call (RFC 0011) and adds the prefix itself, so a key never
/// names or reaches another tenant.
pub struct BlobRef {
    pub key: BlobKey,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
}

/// A key relative to the tenant: 1 to 1,024 UTF-8 bytes, no control characters, no `\`,
/// no leading `/`, no `.` or `..` segment. Checked on construction and on deserialization; a bad key
/// read from storage is `backend`.
pub struct BlobKey(String);

#[non_exhaustive]
pub enum MediaSource {
    Url { url: String },
    Base64 { data: String },
    Blob { blob: BlobRef },   // new
    #[serde(other)]
    Unknown,                  // new
}
```

- The engine stores a blob when it writes media in a message (`MediaSource`) or a journal
  `Payload` above a threshold (default 256 KiB), and keeps the reference. Keys are built
  by `krusta-core` under the owning record, `threads/<thread_id>/...` or
  `runs/<run_id>/...`, so deleting a thread or a run deletes its prefix.
- In 0.1, `MediaSource::Blob` and `Payload::Blob` are written only by the server. A client
  request that contains a blob reference is `invalid_input`; an upload route that hands
  out references owned by a thread can come later.
- The model provider adapter resolves references when it builds the request, so providers
  never see a reference.
- Trace spans record the reference and the size, never the bytes.

## Impact on other RFCs and order of work

| RFC | Change | When |
|---|---|---|
| 0003 (Proposed) | `RunStore` journal and event methods; `RateLimiter` trait; conformance suites | With the code that adds them |
| 0004 (Accepted) | The tool call pipeline (parse errors returned to the model, `max_invalid_tool_calls`, `ToolPolicy` chain before approval, hooks), `ToolEffect` and `EffectKey`, `ToolCallApproval.arguments`, `PendingToolCall.reason`, `ResumeVersion`; an approval that times out is declined (`WaitPolicy`) instead of the run answering `not_found` after `suspended_run_ttl` | Its own PR, before the types PR |
| 0006 (Accepted) | Durable events, `StepStarted`, `StepRetracted`, `AgentVersionChanged`, disconnect is not cancel, `Run.agent_version`, `usage_through_seq` and `pause`, the `Suspension` and resume payloads of each `RunPause`, blob references rejected in client input | Its own PR, before the types PR |
| 0010 (Accepted) | `Policy` implements `ToolPolicy`; budgets checked before each call | Its own PR when the factory code starts |
| 0011 (Proposed) | The fields of per-tenant limits are the `FlowLimit` of this RFC; `SecretRef` is defined here; journal keys start with the tenant | Updated in the types PR |

Order of PRs, each small and with a test that fails without it:

1. This RFC.
2. The RFC 0004 and RFC 0006 changes, each in its own PR (rules 1 and 36).
3. Types in `krusta-core`, with docs and doctests and no logic: `ToolEffect`, `EffectKey`,
   the journal types, `ArgumentsHash`, `Payload`, `BlobRef`, `WaitKind`, `WaitPolicy`,
   `ToolPolicy`, `PolicyContext`, `ToolDecision`, `AgentVersion`, `RateKey`, `SecretRef`,
   `FlowLimit`, `RunPause`, `UncertainEffectResolution`, `SignalName`, `BlobKey`, the new
   fields and events, and the `policy_denied` and `budget_exceeded` error codes of
   RFC 0010. Run `cargo xtask schema`.
4. Phase 4, after the run lease (#453): the journal in `RunStore` with the conformance
   suite (same `seq` twice, a stale fence, a record in another tenant, a worker killed
   between `begin_step` and `finish_step` and between the step and the run), the in-memory
   backend, then one PR per backend.
5. Phase 4: the pipeline in `krusta-agent` with the default policy, then #347, #373 and
   #374 on top of it; durable waits; durable events; the `RateLimiter` backends.
6. Phase 3: replay of a recorded run as an eval case, with tools served from the journal
   so nothing has a real effect (#445).
7. After 0.1: adapters for external durable engines (#162).

## Alternatives considered

- **Deterministic replay of the whole function.** The engine re-executes the code from the
  start and must see the same sequence of effects. Rejected: agent code, prompts and tool
  lists change with every deploy, so every deploy would break running runs or force
  version branches in the code. Journaled effects need the same records without that rule.
- **A separate `JournalStore` trait.** Rejected for now: writing a step and the run in two
  stores loses the single transaction, and every backend would implement one more trait.
  Storage routing (#386) can split it later without changing the records.
- **One checkpoint per turn.** Rejected: a crash after three tool calls of a turn would
  run them again. **One per model token or delta**: rejected, it multiplies writes with no
  gain, since deltas are not effects.
- **Idempotency as the tool's problem only.** Rejected: every tool author would rebuild
  the same key and the same "did it happen" logic, and an `EffectKey` that is stable per
  step is something only the engine can give.
- **Limits checked after the call.** Rejected: it reports an overrun instead of preventing
  it, which is the failure mode of runaway loops.
- **An external durable engine as the only engine.** Rejected before 0.1: it adds a server
  to every deployment, and two engines would double the Phase 4 test matrix. Adapters stay
  possible after 0.1 because the contract is in the journal, not in the engine.

## Open questions

- **Provider data in messages.** Some providers return fields that must be sent back on
  the next turn (reasoning items, signatures on tool calls). Should `ContentPart` carry an
  opaque `provider_metadata`, or should the model adapter keep it beside the message?
- **Large text in messages.** `MediaSource::Blob` covers media; long text parts and tool
  outputs inside messages have no blob form yet. A `ContentPart` variant, or only the
  journal's `Payload`?
- **Trusted MCP servers.** With every MCP tool `non_idempotent` by default, a crash
  mid-call waits for a person. Is trusting annotations per server enough, or is a per-tool
  override needed?
- **Estimating tokens before the call** needs a tokenizer per provider, or a rough
  estimate settled afterwards. How rough may it be before a tenant's limit becomes unfair?
- **`ResumeVersion::Pinned` routing.** A pinned run waits for a worker with its version.
  How long, and what happens to it when that version is retired?
- **Traces of recovered attempts.** A run resumed after approval opens a new root span
  and sends `RunEvent::TraceStarted` (RFC 0004, RFC 0017). Should an attempt recovered
  after a crash keep the trace of the segment it continues, or open a new root span and
  send `TraceStarted` again, so `Run.trace_id` and `Run.root_span_id` follow it?
- **Blob threshold.** 256 KiB is a guess; measure against the backends' record limits.
- **Hashing in `krusta-core`.** `EffectKey`, `ArgumentsHash` and `AgentVersion` need
  SHA-256 and RFC 8785 canonical JSON in `krusta-core`, which has no hashing dependency
  today. The types PR asks for approval of `sha2` in core (rule 5); canonical JSON is a
  small function over `serde_json::Value` written in core.
- **Blob references in client history.** Clients that send history back would echo
  `MediaSource::Blob`, which 0.1 rejects, and there is no route to read a blob's bytes.
  Should a client be allowed to echo a reference owned by the same thread, and should
  `/v1` serve blob content?
