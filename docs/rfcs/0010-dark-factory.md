# RFC 0010: Dark Factory architecture

- Status: Accepted
- Phase: 0 (shape), 1+ (primitives), 6 and after 0.1.0 (`krusta-factory`)

## Summary

Krusta's north star is an open-source **dark factory**: a software factory in which agents
take an issue, write a spec, plan the data structures, implement in a sandbox, prove the
work with tests and quality gates, and open a pull request that another agent reviews.
People set the intent and approve two gates: the plan (with its data structures) and the
merge. Work that fails verification goes back to implementation without a person.

This RFC fixes the shape of the factory now, before the primitives it needs are built, so
that Phases 1 to 6 build the right ones. It defines:

1. the pipeline stages and which Krusta primitive serves each;
2. the human gates and the actions the factory may **never** take without approval;
3. verification as backpressure: tests and `cargo xtask quality --json`, not model review;
4. the complete types (ids, wire records, events, traits, errors) and where they live;
5. which crates provide the agent building blocks the factory needs: workspaces, a coding
   agent, an agent controller and goals.

Nothing here is implemented in this RFC. The types are the contract that later PRs must
match; a PR that needs a different shape changes this RFC first (AGENTS.md rule 1).

## Motivation

- **It is the product goal.** If Krusta can run a factory that turns issues into reviewed,
  tested pull requests, it can run any serious agent system. The factory is also
  dogfooding: Krusta itself will be built by it (epic #142).
- **Retrofitting is expensive.** A factory needs things that are cheap to plan for and
  costly to add late: runs that suspend for days, sandboxes with a cloned repository,
  budgets on every run, tool calls that can wait for approval, and verification results
  in a machine-readable shape. If Phase 1 builds `Sandbox`, `Run` and the agent loop
  without them in mind, Phase 6 rewrites them.
- **Safety has to be structural.** "The agent must never merge to `main` without a person"
  should not be a sentence in a prompt. It should be impossible to express in code that
  compiles. This RFC uses the type system for that (see [Human gates](#human-gates)).

## Pipeline

```text
          ┌────────┐   ┌──────┐   ┌──────┐   ╔═══════════╗   ┌───────────┐   ┌────────┐
 issue ──►│ intake │──►│ spec │──►│ plan │──►║ gate:plan ║──►│ implement │──►│ verify │
          └────────┘   └──────┘   └──────┘   ╚═══════════╝   └───────────┘   └────────┘
                                                                   ▲   retry    │ pass
                                                                   └────────────┤
                                                                                ▼
                                    ╔════════════╗   ┌────────┐   ┌──────────────────┐
                           merged ◄─║ gate:merge ║◄──│ review │◄──│ open pull request│
                                    ╚════════════╝   └────────┘   └──────────────────┘
                                                        │ changes requested
                                                        └──────► implement
```

| Stage | What happens | Output | Krusta primitive | Phase it depends on |
|---|---|---|---|---|
| `intake` | Read the issue, its comments, linked issues and `AGENTS.md`; classify (bug, feature, dependency update, docs); reject what is out of scope for the factory | `TaskSource`, `TaskKind` | `Forge` connector, agent with structured output | 1 (agent), 6 (Forge) |
| `spec` | Write acceptance criteria, out-of-scope list and open questions | `Spec` | Agent + structured output, memory of past decisions (ADRs, RFCs, PRs) | 1, 5 (recall) |
| `plan` | Write the data structures first (types, traits, errors) and the steps; list files to touch | `Plan` | Agent in a read-only `RepoWorkspace` (code index, LSP) | 1 (sandbox), 6 (LSP) |
| gate `plan` | A person approves or rejects the plan | `Approval` | Workflow suspend/resume, human-in-the-loop | 4 |
| `implement` | Edit files, run tests locally in the workspace, commit on the work branch | commits on a `WorkBranch` | Coding agent: `RepoWorkspace` tools (files, shell, git) inside a `Sandbox` | 1 (sandbox), 6 (coding agent) |
| `verify` | Run the repository's quality command and tests; turn the report into a `Verdict` | `Verification` | `Verifier` trait, `QualityReport` (same JSON as `cargo xtask quality --json`), evals as scorers | 1 (sandbox), 3 (evals) |
| `review` | Open or update the pull request; a reviewer agent with a different prompt (and ideally a different model) reviews the diff against the spec and plan | `PullRequestRef`, `Review` | `Forge` connector, second agent, CI checks read back through `Forge` | 6 |
| gate `merge` | A person approves the merge | `MergeAuthorization` | Workflow suspend/resume, `Forge::merge` | 4, 6 |

Rules that hold for every stage:

- A stage runs as a **step of a durable workflow** (Phase 4). The task is checkpointed after
  each stage (`RunStore::put_checkpoint`), so a crash or a deploy resumes at the last
  finished stage. Before Phase 4, a single process runs the stages in order and the task
  is lost on restart; that is acceptable for the first issue-to-PR demos.
- Every stage runs under the task's `Budget`. Exceeding it suspends the task with
  `escalation` (never fails silently, never keeps spending).
- Every agent call in a stage is a normal `Run` with its own trace, so Observe shows the
  whole task as one trace tree (`krusta.factory.task_id` attribute on every span).
- `verify` failing sends the task back to `implement` with the report as feedback, up to
  `Budget::max_implement_attempts`. Then it escalates to a person.
- `review` requesting changes sends the task back to `implement` too, and counts against
  the same attempt budget.

Stages that come later: `deploy` (preview, then production behind
a gate) and `monitor` (incident to fix). The `Stage` enum is open (`#[serde(other)]`) so they
are additive.

## Human gates

### Gates in the pipeline

| Gate | When | Who can approve | What approval unlocks |
|---|---|---|---|
| `plan` | After `plan` | A person with write access to the repository | `implement` |
| `merge` | After `review` passed and required CI checks are green | A person with write access | `Forge::merge` on the default branch |
| `escalation` | Budget exhausted, verification keeps failing, policy denied an action, or the agent asked a question | A person | Resume at the stage named in the decision, or cancel |

Configurable later (Phase 6+): skipping the `plan` gate for task kinds a team trusts (for
example dependency updates). The `merge` gate is **not** configurable away (below).

### Actions that always need a person

For the actions in `ProtectedAction`, `Policy` cannot turn approval off: the check is in
code (`ProtectedAction::always_requires_human` is a `const fn` that returns `true` for every
variant, including the `unknown` fallback), not in configuration.

| Action | Why |
|---|---|
| `merge_to_default_branch` | The merge is the human checkpoint of the factory |
| `deploy_production` | Changes what real users see |
| `delete_data` | Dropping tables, buckets, blobs, branches others own; not reversible |
| `force_push` | Rewrites shared history |
| `change_secrets` | Reading or writing credentials outside the injected ones |
| `change_ci_or_policy` | Changing anything that decides whether work passes: CI workflows, `xtask/`, `AGENTS.md`, lint and deny configuration, `[workspace.lints]`, new dependencies, branch protection, the factory `Policy`, or adding `#[ignore]` / `#[allow(...)]`. The factory must not be able to weaken its own checks |
| `publish_release` | Publishing crates or packages, creating release tags |

How it is enforced. The real boundaries are the credentials and the forge; the types
catch mistakes in our own code early.

1. **The sandbox holds no write credential.** The agent works in a sandbox that can
   clone with a read-only token scoped to one repository, and nothing else. It cannot push,
   merge, tag or call the forge API. When `implement` ends, the engine (a separate process
   the agent cannot reach) exports the new commits from the workspace as a git bundle,
   checks them (layer 2) and pushes the `WorkBranch` itself, never with force.
2. **The engine checks the diff, not the tool calls.** Before every push and before
   `verify`, the engine lists the files changed between `base` and the head
   (`git diff --name-only`) and scans the added lines. Any change under
   `Policy::protected_paths` (always including the defaults: `.github/` and `xtask/` at
   the root; and, **in any directory**, `.cargo/`, `AGENTS.md`, `deny.toml`, `clippy.toml`,
   `.clippy.toml`, `rustfmt.toml`, `.rustfmt.toml`, `rust-toolchain`,
   `rust-toolchain.toml`), any change to dependencies or to a `[lints]` or `[workspace.lints]` table in
   any `Cargo.toml`, any change to the root `Cargo.toml` outside a member's own dependencies
   (`[workspace]` members, `[patch]`, `[profile]`, `[workspace.lints]`), and any added lint
   or test exception (`#[allow(`, `#![allow(`, `#[expect(`, `#[ignore`, and the same inside
   `cfg_attr(...)`) suspends the task for a `change_ci_or_policy` approval. Checking the
   diff covers changes made by any route (`exec`, `build.rs`, a script), not only the file
   tools. As a second line, the verify checkout restores every protected path from the
   base revision before running the quality command, so the command and its configuration
   are the base revision's even if the diff check missed something. When a person approved
   a `change_ci_or_policy` change, verify runs twice: once with the base tooling (the
   change must not break the existing gates) and once with the head tooling (the approved
   change itself works); both must pass.
3. **The forge enforces the merge gate.** Repository rulesets that the factory requires
   before it runs on a repository: the default branch needs a pull request with an
   approving review from a person with write access, stale approvals are dismissed on
   push, and force pushes are blocked; tags are protected so only release maintainers can
   create them; the factory's own credential may push only branches matching `krusta/*`.
   CI for factory branches runs code the agent wrote, so it is treated like a fork: the
   workflows that run on `krusta/*` branches get `permissions: contents: read` and no
   secrets at all. Before the first task on a repository, the factory checks the
   rulesets and the workflow permissions through the forge and refuses to run
   (`policy_denied`) if it cannot confirm them.
4. **Approvals are authenticated.** A decision is recorded only through the server's
   approval endpoint, after the caller is authenticated and the forge confirms the person
   has write access. It produces a `VerifiedHuman`, which `Approval::decide` requires.
5. **Types.** `Forge::merge` takes a `&MergeAuthorization`, built only by
   `Approval::authorize_merge`, which checks the gate, the decision, and that the approval
   is pinned to this exact pull request and head commit. Agents only reach the engine
   through tools, and no tool returns or accepts a `MergeAuthorization`. This is a guard
   against bugs in Krusta's own code, not a security boundary: any Rust code linked into the
   engine could call the public constructors. Layers 1 to 4 are the boundary.
6. **Policy on tools.** Every tool declares a `ToolRisk`; the engine checks each call
   against `Policy` and suspends the run for approval when needed. This gives early, clear
   feedback to the agent; layer 2 is what makes it safe.

## Verification as backpressure

Correctness is proven by running things, not by asking a model (AGENTS.md rule 4). The
factory treats a model review as an **extra** signal that can block, never as a signal
that can pass work on its own.

- The `verify` stage runs the repository's quality command in the workspace. For Rust
  repositories that follow this repo's layout it is `cargo xtask quality --json --strict`
  (with `--strict`, a tool that is not installed counts as a failure instead of
  `skipped`); the command is configurable per repository (`VerifyConfig::command`, argv).
- Its JSON output is parsed into `QualityReport`, which has **exactly the shape** the
  command already prints: `{"version":1,"ok":bool,"checks":[{"name","status","blocking","command","duration_ms","output"?}]}`.
  The command must exit with status 0 **and** print a valid report; anything else (a
  timeout, a kill, a non-zero exit, unparsable output) counts as a failed check.
- `ok: true` and every blocking check `pass` is required to leave `verify`. The engine
  computes this itself from `checks` (it does not trust `ok` alone).
- The diff must also add or change at least one test unless the task kind is `docs` or
  `dependency_update` (AGENTS.md rule 4: "every behaviour change comes with a test").
- Optional evals (Phase 3) run as `Scorer`s on the diff and the spec and contribute
  `ScoreResult`s; a score below its threshold is a blocking failure.
- The reviewer agent's `Review` is read after verification. `request_changes` sends the
  task back; `approve` does **not** skip the `merge` gate.
- The CI checks on the pull request (read through `Forge::checks`) must be green before
  the `merge` gate opens. Local verification and CI must agree; if CI fails where local
  verification passed, that is a `verify` failure with the CI output as feedback.

Feedback to `implement` is the failing checks' `output` (already trimmed to the last lines
by the quality command), not the full log, to keep the agent's context small.

## Design (complete types)

### Where things live

| Crate | Holds | Phase |
|---|---|---|
| `krusta-core` | Wire types and records (`factory` module), `ProtectedAction`, `ToolRisk`, ids, the `RepoWorkspace`, `Forge` and `Verifier` traits (`connector` module), new `ErrorCode`s | Types now (this RFC); added to the code when first used |
| `krusta-sandbox` | Already ships `krusta_sandbox::Workspace` (sandboxes per thread or run, with `execute_code`, `read_file`, `write_file`, `list_dir` and `search` tools). Adds `SandboxRepoWorkspace` (a `RepoWorkspace` over any `Sandbox`: clone, files, exec, git), reusing its path confinement and output caps, and `LocalRepoWorkspace` (git worktree on disk, for `krusta dev`), each behind its own feature | 1 (shipped) to 6 |
| `krusta-agent` | `coding` module: coding-agent builder with workspace tools, goals | 6 |
| `krusta-harness` | `AgentController` equivalent (sessions, modes, approvals, steering), `Goal` | 4 to 6 |
| `krusta-github`, `krusta-gitlab` | `Forge` backends | 6 |
| `krusta-factory` | The pipeline as a workflow, stage runners, default prompts, `QualityVerifier` | After 0.1.0 |

`krusta-core` gets only types and traits (no git, no HTTP), so it stays small (AGENTS.md
rule 5). Every type below that crosses a process boundary derives `Serialize`,
`Deserialize` and `JsonSchema`, and follows RFC 0001's wire rules: `snake_case`, tagged
unions with `type`, timestamps as integer milliseconds, open enums with a fallback.

### Ids (`krusta_core::id`)

Built with the existing `define_id!` macro, so they share the validation rules.

```rust
define_id!(
    /// Identifies a factory task (one issue going through the pipeline).
    TaskId, "task", "task"
);
define_id!(
    /// Identifies a request for a human decision.
    ApprovalId, "approval", "apr"
);
define_id!(
    /// Identifies a live workspace.
    WorkspaceId, "workspace", "ws"
);
```

### Validated values (`krusta_core::factory::refs`)

Newtypes with `TryFrom<String>` (AGENTS.md rule 9). Serialized as plain strings.

```rust
/// A repository on a forge, as `owner/name` (GitHub) or `group/subgroup/name` (GitLab).
/// 1 to 255 characters, segments of `A-Z a-z 0-9 _ - .`, no empty segment, no `..`.
pub struct RepoSlug(String);

/// A git branch name that passes `git check-ref-format --branch` rules
/// (no `..`, no `@{`, no control characters, no trailing `/` or `.lock`, ...).
pub struct BranchName(String);

/// A branch the factory may push to: a `BranchName` that starts with the configured
/// prefix (default `krusta/`). The engine only ever pushes `WorkBranch`es, so it cannot
/// be asked to push to `main`.
pub struct WorkBranch(BranchName);

impl WorkBranch {
    /// Builds a work branch, refusing names without `prefix` with `invalid_input`.
    pub fn new(prefix: &str, name: BranchName) -> Result<Self>;
    /// `krusta/<task id>`, the default name for a task.
    pub fn for_task(prefix: &str, task: &TaskId) -> Result<Self>;
    pub fn as_branch(&self) -> &BranchName;
}

/// A full 40-character (SHA-1) or 64-character (SHA-256) lowercase hex commit id.
pub struct CommitSha(String);

/// A path relative to the workspace root: `/`-separated, no leading `/`, no `..`
/// segment, no NUL. The empty path is the root. Tools take `WorkspacePath`, so an agent
/// cannot name a file outside the checkout (symlinks are handled by the `RepoWorkspace`
/// contract).
pub struct WorkspacePath(String);

/// An `https://` URL without user info (no credentials in the URL), for cloning.
pub struct HttpsUrl(String);
```

```rust
/// Which forge hosts a repository. Open enum.
#[serde(rename_all = "snake_case")]
pub enum ForgeKind { Github, Gitlab, #[serde(other)] Other }

/// An issue on a forge.
pub struct IssueRef {
    pub forge: ForgeKind,
    pub repo: RepoSlug,
    /// Issue number (GitHub) or iid (GitLab). Positive.
    pub number: u64,
}

/// A pull request (merge request on GitLab).
pub struct PullRequestRef {
    pub forge: ForgeKind,
    pub repo: RepoSlug,
    pub number: u64,
    /// Head commit when this reference was taken. Approvals are tied to it.
    pub head: CommitSha,
}

/// A pull request as the forge reports it now.
pub struct PullRequest {
    pub pr: PullRequestRef,
    pub state: PullRequestState,
    pub head_branch: BranchName,
    pub base_branch: BranchName,
    pub draft: bool,
}

#[serde(rename_all = "snake_case")]
pub enum PullRequestState { Open, Closed, Merged, #[serde(other)] Unknown }
```

### The task record (`krusta_core::factory`)

```rust
/// A stage of the pipeline. Open enum: `deploy` and `monitor` arrive later.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Stage {
    Intake,
    Spec,
    Plan,
    Implement,
    Verify,
    Review,
    Merge,
    #[serde(other)]
    Unknown,
}

impl Stage {
    /// The next stage on the happy path. `None` after `merge` and for `unknown`.
    pub const fn next(self) -> Option<Stage>;
    /// The gate that must be approved before entering this stage, if any
    /// (`implement` -> `plan`, `merge` -> `merge`).
    pub const fn gate_before(self) -> Option<GateKind>;
}

/// Lifecycle of a task. Same idea as `RunStatus`: a closed state machine with one
/// `can_transition_to` that every caller goes through.
///
/// ```text
/// queued ──► running ◄──► awaiting_approval
///   │           │                │
///   │           ├──► completed   │        (only from `merge`)
///   └───────────┴────────────────┴──► failed | cancelled
/// ```
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Accepted, waiting for a worker.
    Queued,
    /// A worker is executing `FactoryTask::stage`.
    Running,
    /// Waiting for a person (a gate or an escalation). See `FactoryTask::pending_approval`.
    AwaitingApproval,
    /// Merged. Terminal.
    Completed,
    /// Gave up (rejected at a gate, intake refused it, unrecoverable error). Terminal.
    Failed,
    /// Stopped by a person. Terminal.
    Cancelled,
}

impl TaskStatus {
    pub const fn is_terminal(self) -> bool;
    /// queued -> running | failed | cancelled; running -> awaiting_approval | completed |
    /// failed | cancelled; awaiting_approval -> running | failed | cancelled; terminal -> none.
    /// Exhaustive `match`, like `RunStatus::can_transition_to`.
    pub const fn can_transition_to(self, next: Self) -> bool;
}

/// What kind of work the task is. Decides defaults (gates, budget, whether a test is required).
#[serde(rename_all = "snake_case")]
pub enum TaskKind {
    Bug,
    Feature,
    DependencyUpdate,
    Refactor,
    Docs,
    #[serde(other)]
    Other,
}

/// Where the task came from.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum TaskSource {
    /// An issue on a forge.
    Issue { issue: IssueRef },
    /// Typed by a person (CLI, Studio, API).
    Manual { title: String, body: String },
    #[serde(other)]
    Unknown,
}

/// Limits for one task. Every field is a hard cap; reaching one escalates.
pub struct Budget {
    /// Tokens over every model call of the task.
    pub max_tokens: u64,
    /// Cost in millionths of a US dollar (integer, so it is exact on the wire).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cost_micro_usd: Option<u64>,
    /// Wall-clock time from `running` to `completed`, in milliseconds, excluding time spent
    /// in `awaiting_approval`.
    pub max_active_ms: u64,
    /// How many times `implement` may run (the first time plus retries after `verify`
    /// or `review`).
    pub max_implement_attempts: u32,
}

/// What a task has used so far. `Usage` is the existing per-run type.
pub struct Spend {
    pub usage: Usage,
    pub cost_micro_usd: u64,
    pub active_ms: u64,
    pub implement_attempts: u32,
}

impl Budget {
    /// The first limit `spend` reaches, if any. Pure, so it is easy to test.
    pub fn exceeded_by(&self, spend: &Spend) -> Option<BudgetLimit>;
}

#[serde(rename_all = "snake_case")]
pub enum BudgetLimit { Tokens, Cost, ActiveTime, ImplementAttempts, #[serde(other)] Unknown }

/// One issue going through the factory, as stored and as returned by the API.
///
/// `status`, `stage` and `pending_approval` are private and change only through
/// `FactoryTask::advance`, `retry`, `suspend_for`, `resume`, `finish`, so no caller can put
/// a task in an impossible state (for example `awaiting_approval` with no approval).
/// Deserialization goes through `#[serde(try_from = "FactoryTaskRecord")]`, which checks
/// the same invariants, so a stored or received record cannot bypass them either (same
/// pattern as `Run` / `RunRecord`).
pub struct FactoryTask {
    pub id: TaskId,
    pub source: TaskSource,
    pub kind: TaskKind,
    pub repo: RepoSlug,
    /// Branch the work starts from (usually the default branch).
    pub base: BranchName,
    stage: Stage,
    status: TaskStatus,
    pub budget: Budget,
    pub spend: Spend,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<Plan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<WorkBranch>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_request: Option<PullRequestRef>,
    /// Last verification, if `verify` has run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification: Option<Verification>,
    /// Set exactly when `status` is `awaiting_approval`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_approval: Option<ApprovalId>,
    /// The approved `plan` gate. Set when the plan gate is approved, cleared when the task
    /// goes back to `spec` or `plan`. `implement` can only be entered while it is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    plan_approval: Option<ApprovalId>,
    /// Every agent run started for this task, oldest first (for Observe).
    #[serde(default)]
    pub run_ids: Vec<RunId>,
    /// Set exactly when `status` is `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<ErrorBody>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

impl FactoryTask {
    pub fn new(source: TaskSource, kind: TaskKind, repo: RepoSlug, base: BranchName, budget: Budget) -> Self;
    pub fn stage(&self) -> Stage;
    pub fn status(&self) -> TaskStatus;
    pub fn pending_approval(&self) -> Option<&ApprovalId>;
    /// Moves to `stage.next()`. `conflict` if not `running`, or if the next stage has a
    /// gate (use `suspend_for` first), or after `merge`.
    pub fn advance(&mut self) -> Result<()>;
    /// Goes back to `implement` and counts an attempt. `conflict` unless the current stage
    /// is `verify` or `review`.
    pub fn retry(&mut self) -> Result<()>;
    /// `running` -> `awaiting_approval` with this approval pending. `invalid_input` if
    /// `approval.task_id` is not this task or the approval is already decided.
    pub fn suspend_for(&mut self, approval: &Approval) -> Result<()>;
    /// `awaiting_approval` -> next status, given the decided approval. `conflict` unless
    /// `decided.id` equals `pending_approval` and `decided.task_id` equals `self.id`.
    ///
    /// | Gate | Approved | Rejected | Redirect |
    /// |---|---|---|---|
    /// | `plan` | `running`, enters `implement` | `failed` | refused by `decide` |
    /// | `merge` | `running`, enters `merge` (the engine then calls `Forge::merge`) | `failed` | refused |
    /// | `escalation` | `running`, same stage | `failed` | `running`, enters the named stage (`RaiseBudget`: same stage, new budget) |
    /// | `tool_call` | `running`; the engine runs the held call | `running`; the call returns a "denied" result to the agent | refused |
    pub fn resume(&mut self, decided: &Approval) -> Result<()>;
    /// Terminal transition. `completed` only from stage `merge`. `error` is required for
    /// `failed` and refused otherwise.
    pub fn finish(&mut self, status: TaskStatus, error: Option<ErrorBody>) -> Result<()>;
}
```

### Spec and plan

```rust
/// Output of `spec`. Written for a person to read at the `plan` gate.
pub struct Spec {
    /// One paragraph: what changes and why.
    pub summary: String,
    /// Each one must be checkable by a test or by the quality command.
    pub acceptance_criteria: Vec<Criterion>,
    #[serde(default)]
    pub out_of_scope: Vec<String>,
    /// Questions the agent could not answer from the issue and the repository. If not
    /// empty, the `plan` gate shows them first.
    #[serde(default)]
    pub open_questions: Vec<String>,
}

pub struct Criterion {
    pub text: String,
    /// How it will be proven.
    pub check: CriterionCheck,
}

#[serde(tag = "type", rename_all = "snake_case")]
pub enum CriterionCheck {
    /// A test that fails before the change and passes after it.
    Test { name: String },
    /// A check of the quality report (for example `schema` has no drift).
    QualityCheck { name: String },
    /// Needs a person to look (UI, wording). Shown at the `merge` gate.
    Manual,
    #[serde(other)]
    Unknown,
}

/// Output of `plan`. "Types first": the structures come before the steps.
pub struct Plan {
    /// The new or changed public types, traits and errors, as source code in the
    /// repository's language, ready to paste. This is what the person reviews.
    pub contracts: String,
    /// RFCs this plan follows or changes. A change to an RFC is listed in `steps` too.
    #[serde(default)]
    pub rfcs: Vec<WorkspacePath>,
    pub steps: Vec<PlanStep>,
    /// Files the agent expects to touch. Not enforced; a large drift is flagged at review.
    pub files: Vec<WorkspacePath>,
    pub risk: Risk,
}

pub struct PlanStep { pub title: String, pub detail: String }

#[serde(rename_all = "snake_case")]
pub enum Risk { Low, Medium, High }
```

### Approvals and gates

```rust
#[serde(rename_all = "snake_case")]
pub enum GateKind {
    /// Approve the spec and plan before implementation.
    Plan,
    /// Approve the merge of a pull request.
    Merge,
    /// The factory is stuck (budget, repeated failures, a question, a denied action).
    Escalation,
    /// A tool call needs approval (see `ToolRisk`).
    ToolCall,
    #[serde(other)]
    Unknown,
}

/// Who did something, for display and the audit log. Not proof of identity: approvals
/// require a `VerifiedHuman`.
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Actor {
    Human { login: String },
    Agent { agent_id: AgentId },
    System,
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
pub enum Decision {
    Approved,
    Rejected { reason: String },
    /// Escalation only: resume at `stage` with `note` added to the agent's context.
    /// `stage` may be `spec`, `plan` or `implement` only: a redirect never skips a gate,
    /// `verify`, `review` or CI. Going back to `spec` or `plan` clears the plan approval,
    /// so the `plan` gate runs again. Other stages are refused with `invalid_input` by
    /// `decide`; `FactoryTask::resume` refuses (`conflict`) a redirect to `implement` when
    /// the task has no approved plan.
    Redirect { stage: Stage, note: String },
    /// Escalation for an exceeded budget only: resume with a larger budget. Each field
    /// must be greater than or equal to the current one, and the limit that was exceeded
    /// must be strictly greater.
    RaiseBudget { budget: Budget, note: String },
    #[serde(other)]
    Unknown,
}

/// A request for a human decision, and its answer. Deserialized through
/// `#[serde(try_from = ...)]`, which checks the same invariants as the constructors: gate
/// `merge` has a `pull_request` and no `action`, gate `tool_call` has no `pull_request`,
/// other gates have neither, a decided approval has a human `by`, and `Redirect` / `RaiseBudget` only on
/// `escalation`.
///
/// Every field is private, with getters: what was asked cannot change after it is asked.
pub struct Approval {
    id: ApprovalId,
    task_id: TaskId,
    gate: GateKind,
    /// What the person is asked, for display.
    question: String,
    /// The pull request this approval is about (gate `merge`), pinned to its head commit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pull_request: Option<PullRequestRef>,
    /// The protected action, when the gate is `tool_call`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    action: Option<ProtectedAction>,
    requested_at: Timestamp,
    /// `None` while pending.
    decision: Option<Decided>,
}

pub struct Decided {
    pub decision: Decision,
    /// The person, as `Actor::Human`, copied from the `VerifiedHuman`.
    pub by: Actor,
    pub at: Timestamp,
}

/// A person whose identity and write access were checked by the server's auth layer
/// (session or token, then a forge permission lookup). Built only by
/// `krusta-server`'s approval endpoint; not `Deserialize`, so it never comes from JSON.
pub struct VerifiedHuman {
    login: String,
    forge: ForgeKind,
}

impl VerifiedHuman {
    /// For the server's auth layer only. Documented as such; see layer 5 above for why a
    /// public constructor is acceptable.
    pub fn after_authentication(login: String, forge: ForgeKind) -> Self;
    pub fn login(&self) -> &str;
}

impl Approval {
    /// Gates `plan` and `escalation`. `invalid_input` for `merge` and `tool_call`.
    pub fn request(task_id: TaskId, gate: GateKind, question: impl Into<String>) -> Result<Self>;
    /// Gate `merge`, pinned to `pr` (including its head commit).
    pub fn request_merge(task_id: TaskId, pr: PullRequestRef, question: impl Into<String>) -> Self;
    /// Gate `tool_call` for a protected action.
    pub fn request_action(task_id: TaskId, action: ProtectedAction, question: impl Into<String>) -> Self;
    /// Gate `tool_call` for a call above `Policy::auto_approve_up_to` that is not a
    /// protected action (`action` stays `None`).
    pub fn request_tool_call(task_id: TaskId, risk: ToolRisk, question: impl Into<String>) -> Self;
    pub fn id(&self) -> &ApprovalId;
    pub fn task_id(&self) -> &TaskId;
    pub fn gate(&self) -> GateKind;
    pub fn question(&self) -> &str;
    pub fn pull_request(&self) -> Option<&PullRequestRef>;
    pub fn action(&self) -> Option<ProtectedAction>;
    pub fn requested_at(&self) -> Timestamp;
    pub fn decision(&self) -> Option<&Decided>;
    /// Records the decision. `conflict` if already decided; `invalid_input` for
    /// `Redirect` or `RaiseBudget` on a gate other than `escalation`, or for a `Redirect`
    /// to a stage it may not target.
    pub fn decide(&mut self, decision: Decision, by: &VerifiedHuman, at: Timestamp) -> Result<()>;
    /// The only way to get a `MergeAuthorization`. Checks: gate is `merge`, decision is
    /// `approved` by a human, and `pr` equals `self.pull_request` including the head
    /// commit (a push after approval invalidates it).
    pub fn authorize_merge(&self, pr: &PullRequestRef) -> Result<MergeAuthorization>;
}

/// Record that a person approved merging this exact pull request at this exact commit.
/// Private fields, no `Deserialize`, built only by `Approval::authorize_merge`. A guard
/// against bugs, not a security boundary (see "How it is enforced").
pub struct MergeAuthorization {
    approval: ApprovalId,
    pull_request: PullRequestRef,
    approved_by: String,
    forge: ForgeKind,
}

impl MergeAuthorization {
    pub fn approval(&self) -> &ApprovalId;
    pub fn pull_request(&self) -> &PullRequestRef;
    /// Login of the person who approved, so a `Forge` backend can confirm the matching
    /// approving review on the forge.
    pub fn approved_by(&self) -> &str;
    /// The forge the login belongs to.
    pub fn forge(&self) -> ForgeKind;
}
```

### Policy and tool risk (`krusta_core::policy`)

These two types are used by the agent loop from Phase 1, not only by the factory.

```rust
/// How dangerous a tool call is. Declared by every tool in its `ToolSpec` (new
/// optional field; the default for tools that do not declare one is an open question).
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolRisk {
    /// Reads only (read a file, search, list).
    ReadOnly,
    /// Changes state inside the sandbox or workspace only (edit a file, run tests).
    Sandboxed,
    /// Reaches outside (network, forge write, send a message).
    External,
    /// One of the protected actions: always needs a human approval.
    Protected { action: ProtectedAction },
    /// A risk added by a newer version. Treated like `protected`: always needs approval.
    #[serde(other)]
    Unknown,
}

/// Actions the factory may never take without a person. Adding one is an RFC change.
/// The `unknown` fallback exists so older clients can read events that carry a newer
/// action; it is protected too, so an unknown action is never treated as weaker.
#[serde(rename_all = "snake_case")]
pub enum ProtectedAction {
    MergeToDefaultBranch,
    DeployProduction,
    DeleteData,
    ForcePush,
    ChangeSecrets,
    ChangeCiOrPolicy,
    PublishRelease,
    #[serde(other)]
    Unknown,
}

impl ProtectedAction {
    /// `true` for every variant, `unknown` included. A `const fn` with an exhaustive
    /// `match`, so the rule is in code, not configuration.
    pub const fn always_requires_human(self) -> bool;
}

/// What an agent may do without asking. Applied by the engine before every tool call.
pub struct Policy {
    /// Highest risk allowed without approval. `Protected` is never allowed, whatever
    /// this says.
    pub auto_approve_up_to: AutoApprove,
    /// Programs `exec` may start (argv[0], exact match). Empty means none.
    pub allowed_programs: Vec<String>,
    /// Hosts the sandbox may reach. Empty means no network except the forge and the
    /// package registries listed here.
    pub allowed_hosts: Vec<String>,
    /// Extra paths whose change needs a `change_ci_or_policy` approval. `check_diff` and
    /// `check_write` always add the defaults ("How it is enforced", layer 2) to this list,
    /// so a policy can add paths but cannot remove the defaults.
    pub protected_paths: Vec<WorkspacePath>,
}

#[serde(rename_all = "snake_case")]
pub enum AutoApprove { ReadOnly, Sandboxed, External }

/// The engine's decision for one tool call.
pub enum PolicyDecision { Allow, NeedsApproval(GateKind), Deny(Error) }

impl Policy {
    pub fn check(&self, risk: &ToolRisk) -> PolicyDecision;
    pub fn check_exec(&self, argv: &[String]) -> PolicyDecision;
    pub fn check_write(&self, path: &WorkspacePath) -> PolicyDecision;
    /// Checks a whole change (paths and added lines) before push and verify. This is the
    /// check that matters; the others give early feedback.
    pub fn check_diff(&self, diff: &ChangeSummary) -> PolicyDecision;
}

/// What a change touches, computed by the engine from the git diff between `base` and
/// the head, never reported by the agent.
pub struct ChangeSummary {
    pub files: Vec<WorkspacePath>,
    pub dependencies_changed: bool,
    /// Any change to a `[lints]` or `[workspace.lints]` table in any `Cargo.toml`.
    pub lints_changed: bool,
    pub added_ignores: u32,
    pub added_allows: u32,
    pub tests_changed: bool,
    /// Test functions deleted or renamed away. Non-zero needs a `change_ci_or_policy`
    /// approval, like an added `#[ignore]`.
    pub tests_removed: u32,
}
```

### Verification

```rust
/// Exactly the JSON printed by `cargo xtask quality --json` (version 1).
pub struct QualityReport {
    pub version: u32,
    pub ok: bool,
    pub checks: Vec<QualityCheck>,
}

pub struct QualityCheck {
    pub name: String,
    pub status: CheckStatus,
    pub blocking: bool,
    pub command: String,
    pub duration_ms: u64,
    /// Last lines of output; present when the check failed or was skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
}

/// The `status` strings `cargo xtask quality` prints today: `pass`, `fail`, `skipped`.
#[serde(rename_all = "snake_case")]
pub enum CheckStatus { Pass, Fail, Skipped, #[serde(other)] Unknown }

impl QualityReport {
    /// `true` only if `ok` and every blocking check is `pass` (a blocking `skipped` or
    /// `unknown` is a failure, which is stricter than the command's own `ok`).
    pub fn passes(&self) -> bool;
    /// The blocking checks that did not pass, for feedback to `implement`.
    pub fn failures(&self) -> impl Iterator<Item = &QualityCheck>;
}

/// Result of the `verify` stage.
pub struct Verification {
    pub report: QualityReport,
    /// Eval scores (Phase 3). Empty before evals exist.
    #[serde(default)]
    pub scores: Vec<ScoreResult>,
    /// What the change touches (`tests_changed` decides the "needs a test" rule).
    pub changes: ChangeSummary,
    pub verdict: Verdict,
    pub at: Timestamp,
}

pub struct ScoreResult { pub scorer: String, pub score: f64, pub threshold: f64 }

#[serde(tag = "type", rename_all = "snake_case")]
pub enum Verdict {
    Pass,
    /// Back to `implement` with this feedback.
    Retry { feedback: String },
    /// Needs a person (for example the quality command itself is broken).
    Escalate { reason: String },
    #[serde(other)]
    Unknown,
}

/// The reviewer agent's opinion. Can block, never approves a merge.
pub struct Review {
    pub verdict: ReviewVerdict,
    pub summary: String,
    #[serde(default)]
    pub comments: Vec<ReviewComment>,
    pub reviewer: Actor,
}

#[serde(rename_all = "snake_case")]
pub enum ReviewVerdict { Approve, RequestChanges, #[serde(other)] Unknown }

pub struct ReviewComment {
    pub path: WorkspacePath,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    pub body: String,
}
```

### RepoWorkspace (`krusta_core::connector::repo_workspace`)

A repository workspace is a git checkout the agent works in: files plus a shell plus git,
usually inside a `Sandbox`. It is named `RepoWorkspace`, not `Workspace`, because
`krusta_sandbox::Workspace` already names the per-thread sandbox and file tools that
ship today; `SandboxRepoWorkspace` builds on it rather than replacing it.

```rust
/// What workspace to open.
pub struct RepoWorkspaceSpec {
    pub repo: RepoSlug,
    /// Clone URL. The provider passes a read-only token scoped to `repo` through git's
    /// credential helper, never in the URL and never as a forge-write credential.
    pub clone_url: HttpsUrl,
    pub base: BranchName,
    /// Branch created from `base` for the work.
    pub branch: WorkBranch,
    /// The sandbox to run in.
    pub sandbox: SandboxSpec,
}

/// Opens workspaces (`SandboxRepoWorkspace` over any `SandboxProvider`, `LocalRepoWorkspace`
/// over a git worktree).
#[async_trait]
pub trait RepoWorkspaceProvider: Send + Sync {
    /// Clones `repo` at `base` and checks out `branch`. Fails with `not_found` if the
    /// repository or base branch does not exist.
    async fn open(&self, spec: &RepoWorkspaceSpec) -> Result<Box<dyn RepoWorkspace>>;
}

/// A checkout an agent can read, edit, run commands in and commit to.
///
/// # Contract (checked by `krusta_testkit::repo_workspace`)
///
/// - Every path is a `WorkspacePath`, relative to the checkout root; there is no way to
///   name a file outside it. A path whose resolution goes through a symlink that points
///   outside the root fails with `invalid_input` for `read_file`, `write_file`,
///   `delete_file` and `list` (`list` does not follow such links).
/// - `exec` follows `Sandbox::exec` (argv, no shell, non-zero exit is `Ok`) with `cwd`
///   a `WorkspacePath`.
/// - `commit` with no changes fails with `conflict`.
/// - The workspace has no forge-write credential and cannot push. `bundle` exports the
///   commits since `base` for the engine, which checks and pushes them.
/// - `close` destroys the sandbox and is idempotent.
#[async_trait]
pub trait RepoWorkspace: Send + Sync {
    fn id(&self) -> &WorkspaceId;
    fn branch(&self) -> &WorkBranch;
    async fn read_file(&self, path: &WorkspacePath) -> Result<Option<Vec<u8>>>;
    async fn write_file(&self, path: &WorkspacePath, bytes: &[u8]) -> Result<()>;
    async fn delete_file(&self, path: &WorkspacePath) -> Result<()>;
    /// Paths under `dir`, recursively, in path order, respecting `.gitignore`.
    async fn list(&self, dir: &WorkspacePath) -> Result<Vec<WorkspacePath>>;
    async fn exec(&self, request: &WorkspaceExec) -> Result<ExecOutput>;
    /// Unified diff of the working tree against `base`.
    async fn diff(&self) -> Result<String>;
    /// Stages everything and commits. Returns the new commit.
    async fn commit(&self, message: &str, author: &Actor) -> Result<CommitSha>;
    /// The commits from `base` to the head of `branch()`, as a git bundle, and that head.
    async fn bundle(&self) -> Result<GitBundle>;
    async fn close(&self) -> Result<()>;
}

/// `ExecRequest` with a checked working directory.
pub struct WorkspaceExec {
    /// Program and arguments. Not passed through a shell.
    pub command: Vec<String>,
    /// Relative to the root; `None` is the root.
    pub cwd: Option<WorkspacePath>,
    pub timeout: Option<Duration>,
}

/// Commits exported from a workspace. Opaque bytes plus the head they lead to.
/// An in-process type, not a wire type: no `Serialize` / `JsonSchema`.
pub struct GitBundle {
    pub head: CommitSha,
    pub bytes: Vec<u8>,
}
```

`read_file` returns `Option` (absence is not an error, AGENTS.md rule 11), unlike
`Sandbox::read_file`, which predates that rule for raw sandboxes.

After `implement`, the engine calls `bundle`, applies it to a fresh checkout it owns (a new
sandbox, not the agent's workspace), computes the `ChangeSummary` there and runs
`Policy::check_diff`. `verify` runs in that same fresh checkout, so nothing the agent left
behind in its own sandbox (changed tools, caches, processes) affects the result. That
sandbox runs code the agent wrote (tests, `build.rs`), so it gets no credentials at all and
the same network policy as the agent's sandbox. Only then does the engine call
`Forge::push_branch`.

### Forge (`krusta_core::connector::forge`)

```rust
pub struct Issue {
    pub issue: IssueRef,
    pub title: String,
    pub body: String,
    pub labels: Vec<String>,
    pub author: String,
    pub comments: Vec<ForgeComment>,
}

pub struct ForgeComment { pub author: String, pub body: String, pub at: Timestamp }

pub struct NewPullRequest {
    pub repo: RepoSlug,
    pub head: WorkBranch,
    pub base: BranchName,
    pub title: String,
    pub body: String,
    pub draft: bool,
}

pub struct CheckRun {
    pub name: String,
    pub status: CiStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// State of a CI check on the forge.
#[serde(rename_all = "snake_case")]
pub enum CiStatus { Pending, Pass, Fail, Skipped, #[serde(other)] Unknown }

/// GitHub, GitLab, ... The factory's only way to talk to a forge.
///
/// # Contract (checked by `krusta_testkit::forge` against a fake forge)
///
/// - Reads return `Option` for missing issues and pull requests.
/// - `open_pull_request` is idempotent per `head`: a second call returns the open PR.
/// - `push_branch` fast-forwards `branch` to the bundle's head and never forces; a remote
///   that moved fails with `conflict`. It refuses any branch that is not a `WorkBranch`
///   (the type already ensures this).
/// - `merge` re-checks on the forge that the PR head still equals the authorized commit
///   and that it has an approving review from `approved_by()` at that commit; otherwise
///   `conflict`. It never merges past failing required checks or bypasses rulesets.
/// - Backends never expose a way to push or merge without these methods.
#[async_trait]
pub trait Forge: Send + Sync {
    fn kind(&self) -> ForgeKind;
    async fn issue(&self, issue: &IssueRef) -> Result<Option<Issue>>;
    async fn comment_on_issue(&self, issue: &IssueRef, body: &str) -> Result<()>;
    async fn open_pull_request(&self, pr: &NewPullRequest) -> Result<PullRequestRef>;
    async fn pull_request(&self, repo: &RepoSlug, number: u64) -> Result<Option<PullRequest>>;
    async fn push_branch(&self, repo: &RepoSlug, branch: &WorkBranch, bundle: &GitBundle) -> Result<CommitSha>;
    async fn checks(&self, pr: &PullRequestRef) -> Result<Vec<CheckRun>>;
    async fn post_review(&self, pr: &PullRequestRef, review: &Review) -> Result<()>;
    async fn merge(&self, auth: &MergeAuthorization) -> Result<CommitSha>;
}
```

Incoming forge events (issue labelled `factory`, PR review submitted, checks finished)
arrive through webhooks on `krusta-server` and become harness signals (Phase 6). That
transport is out of scope here.

### Verifier and stages (`krusta-factory`, not in core)

```rust
/// Runs verification in a workspace.
#[async_trait]
pub trait Verifier: Send + Sync {
    async fn verify(&self, workspace: &dyn RepoWorkspace, task: &FactoryTask) -> Result<Verification>;
}

/// The default: runs `VerifyConfig::command`, parses `QualityReport`, adds eval scores.
pub struct QualityVerifier { pub config: VerifyConfig }

pub struct VerifyConfig {
    /// Default `["cargo", "xtask", "quality", "--json", "--strict"]`.
    pub command: Vec<String>,
    pub timeout: Duration,
    /// Task kinds that do not need a test change.
    pub test_exempt: Vec<TaskKind>,
}

/// What a stage decided.
pub enum StageOutcome {
    /// Done; move to the next stage (the engine applies the gate if there is one).
    Advance,
    /// Go back to `implement` with feedback (`verify` and `review` only).
    Retry { feedback: String },
    /// Ask a person.
    Escalate { reason: String },
    /// Stop: the task cannot be done (for example intake refused it).
    Abandon { reason: String },
}

/// Everything a stage needs. Built by the engine for each stage.
pub struct StageContext<'a> {
    pub task: &'a mut FactoryTask,
    pub workspace: Option<&'a dyn RepoWorkspace>,
    pub forge: &'a dyn Forge,
    pub policy: &'a Policy,
    pub models: &'a ModelRouter,
    /// Feedback from the last `Retry`, if any.
    pub feedback: Option<&'a str>,
}

#[async_trait]
pub trait StageRunner: Send + Sync {
    fn stage(&self) -> Stage;
    async fn run(&self, cx: &mut StageContext<'_>) -> Result<StageOutcome>;
}

/// Picks a model per stage (cheap for intake, strong for plan and implement, a
/// different one for review).
pub struct ModelRouter { /* map Stage -> Arc<dyn ModelProvider> + model id */ }
```

### Events (`krusta_core::factory::FactoryEvent`)

Streamed over SSE like `RunEvent` (same `EventEnvelope` idea, per task), and recorded for
the audit log.

```rust
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FactoryEvent {
    TaskQueued { task_id: TaskId },
    StageStarted { stage: Stage, attempt: u32 },
    RunStarted { run_id: RunId, stage: Stage },
    StageFinished { stage: Stage },
    VerificationReported { verification: Verification },
    PullRequestOpened { pull_request: PullRequestRef },
    ApprovalRequested { approval_id: ApprovalId, gate: GateKind, question: String },
    ApprovalDecided { approval_id: ApprovalId, decision: Decision, by: Actor },
    PolicyDenied { risk: ToolRisk, reason: String },
    BudgetExceeded { limit: BudgetLimit, spend: Spend },
    TaskFinished {
        status: TaskStatus,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<ErrorBody>,
    },
    #[serde(other)]
    Unknown,
}
```

### Errors

Two new `ErrorCode` variants (additive within `v1`, RFC 0001):

| Code | HTTP | Meaning | Retryable |
|---|---|---|---|
| `policy_denied` | 403 | The action is not allowed by `Policy` (and cannot be approved) | No |
| `budget_exceeded` | 402 | A run or task reached a `Budget` limit | No |

402 (Payment Required) is used for `budget_exceeded` because the limit is a spending
limit and retrying does not help, unlike 429. `Unauthorized` stays for "not authenticated or not allowed by auth"; `policy_denied` is
about what an agent may do, which callers need to tell apart in the UI.

### Agent building blocks and their crates

| Building block | What it does | Krusta | Crate | Phase |
|---|---|---|---|---|
| Workspace | Filesystem, shell and git given to an agent | Today: `krusta_sandbox::Workspace` and its file and code tools. For the factory: `RepoWorkspace` / `RepoWorkspaceProvider` traits; `SandboxRepoWorkspace` (any `Sandbox`), `LocalRepoWorkspace` (git worktree). A local workspace still runs commands through `Policy` | `krusta-core` (traits), `krusta-sandbox` | 1 (shipped) to 6 |
| Coding agent | Agent with workspace tools, task tracking, retries and an optional goal | `krusta_agent::coding::CodingAgent::builder(model)` adds workspace tools (`read_file`, `write_file`, `list`, `exec`, `diff`, `commit`) each with a `ToolRisk`, plus task tracking and default retry policies. Plain builder output: everything it adds can be done by hand | `krusta-agent` | 6 |
| Agent controller | Sessions around a shared agent runtime with modes, state, approvals, steering, queueing and stop | `krusta_harness::Controller`: sessions keyed by `ThreadId`, `Mode` (for example `plan` read-only vs `build`), approvals through `Approval` + `GateKind::ToolCall`, steering through signals, `cancel` | `krusta-harness` | 4 to 6 |
| Goals | Keep working on a thread-scoped objective until done or out of budget | `krusta_harness::Goal { objective, judge: Box<dyn GoalJudge>, budget: Budget }`. In the factory the judge is **not** a model: the `verify` stage's `QualityReport::passes` is the judge for `implement` | `krusta-harness` | 4 to 6 |
| Signals | Events from GitHub, Slack, CI delivered to threads | Forge webhooks become signals that resume or steer a task | `krusta-harness`, `krusta-server` | 6 |
| Durable runs | Long work that survives restarts | Factory task = durable workflow run; stages are steps; checkpoint per stage | `krusta-workflow` | 4 |

### Example (target API, not compiled yet)

```rust
let factory = Factory::builder()
    .forge(GithubForge::from_env()?)
    .workspaces(SandboxRepoWorkspace::new(DaytonaProvider::from_env()?))
    .store(store.clone())
    .policy(Policy::default())               // auto-approves `sandboxed`, never `protected`
    .verifier(QualityVerifier::default())   // cargo xtask quality --json
    .models(ModelRouter::single(model))
    .build()?;

let task = factory
    .submit(
        TaskSource::Issue {
            issue: IssueRef { forge: ForgeKind::Github, repo: "krusta-ai/krusta".parse()?, number: 200 },
        },
        Budget::small(),
    )
    .await?;
// The task runs to the `plan` gate and waits. A person approves in Studio, Slack or with
// `krusta factory approve <approval id>`; the task resumes from its checkpoint.
```

## What Phase 1 should anticipate

None of this needs factory code in Phase 1. It needs Phase 1 not to close doors. The
"Today" column says where the code stands.

| Phase 1 area | Ask | Today |
|---|---|---|
| Agent and tools | `ToolSpec` gets an additive `risk: ToolRisk` field (Phase 1 can default it and ignore it). The tool loop should have one place where a call is checked before it runs, so `Policy` and approvals plug in there and suspend the run with `RunEvent::Suspended` instead of failing. Enforce a per-run token limit (`max_tokens`) and stop with `budget_exceeded` once the code exists. | The single check exists (`CallDecision` in `krusta-agent`, RFC 0004); `RunEvent::Suspended` is on the wire. `ToolSpec::risk`, the token limit and the two error codes are not in the code yet. `ToolSpec` is not `#[non_exhaustive]` and has no `Default`, so `risk` breaks Rust code that builds it with a struct literal: add a constructor (or `Default`) and `#[non_exhaustive]` first. |
| Sandbox (Daytona) | Keep `SandboxSpec` additive: Phase 6 adds optional `resources` (cpu, memory, disk), `network` (allowed hosts) and `auto_stop_ms`. `exec` must keep cwd and timeout working (and the sandbox's env), because `SandboxRepoWorkspace` runs `git` and the quality command through it. Make sure a sandbox can `git clone` over HTTPS with a read-only token given through a credential helper, not in the URL. | `SandboxSpec` has `image` and `env` and is not `#[non_exhaustive]`, so a new field breaks Rust callers that build it with a struct literal (semver-checked) while staying additive on the wire; mark it `#[non_exhaustive]` before the Phase 6 fields land. `ExecRequest` keeps `command`, `cwd` and `timeout`; environment variables are per sandbox (`SandboxSpec::env`), so a per-command `env` on `ExecRequest` is an additive Phase 6 ask. |
| Store and runs | `RunTarget` is `#[non_exhaustive]`; Phase 4 adds `Workflow`, and the factory runs as a workflow. Keep checkpoints opaque JSON so a whole `FactoryTask` fits in one. | Holds: `RunTarget` is `#[non_exhaustive]`, `RunStore::put_checkpoint` stores opaque checkpoints. |
| Server | `POST /v1/runs/{id}/resume` takes `{"payload": <any JSON>}`; the approval flow sends its decision there. Keep the event log and SSE generic over the event type (`RunEvent` now, `FactoryEvent` later). The routes `/v1/factory/...` and `/v1/approvals/{id}` are defined by this RFC but enter `spec/openapi/v1.yaml` only with their implementation, because every route in the spec must be served and contract-tested. | `POST /v1/runs/{run_id}/resume` is in `spec/openapi/v1.yaml` with `ResumeRunRequest { payload }`. |
| CLI | Reserve the `krusta factory` subcommand name. | Done: `krusta factory` returns `unsupported`. |
| Studio | Render unknown event types without failing (they will include factory events) and plan a place for suspended runs waiting for approval. | Studio has an approvals view for suspended runs. |

## Alternatives considered

- **Let a model review decide when work is done.** Rejected: models agree with plausible
  code. Tests and the quality command are cheap, deterministic and already written. A
  model review can only add blocking signals.
- **Configurable gates for everything, including merge.** Rejected: the factory must not
  be able to make itself autonomous by editing a config file. The merge gate and the list
  of protected actions are in code; changing them is an RFC.
- **One big agent with all tools instead of stages.** Rejected: separate stages give
  checkpoints, separate budgets, separate models, a human gate at the right place and a
  trace that is easy to read. The coding agent is used for `implement`, not for the
  whole pipeline.
- **Push directly to the default branch behind a check.** Rejected: pull requests give a
  place for human review, CI and an audit trail for free on every forge.
- **Put the factory types in `krusta-factory` only.** Rejected for the records, events and
  `ProtectedAction`: they cross process boundaries (API, Studio, other runtimes, Go clients), so
  they are wire types and live in `krusta-core` (RFC 0001). The engine stays out of core.
- **Run commands directly on the host by default.** Rejected for the factory: the factory always uses a sandbox. `LocalRepoWorkspace` exists for
  `krusta dev` and still goes through `Policy`.

## Open questions

- **Default `ToolRisk` for tools that do not declare one.** `external` (safe, more approval
  prompts) or `sandboxed` (convenient)? Recommendation: `external`, so a forgotten
  declaration fails safe.
- **Cost accounting.** `Budget::max_cost_micro_usd` needs a price table per model. Does it
  live in `ModelInfo` (provider-owned) or in config? Until then only tokens are enforced.
- **Parallel implementation.** A later version splits a plan across several agents,
  each in its own worktree, and merges the results. Does that need `Plan::steps` to carry
  dependencies now, or can it be added later as an optional field? Leaning to later.
- **Transactions.** Updating a `FactoryTask` and appending a checkpoint should be atomic;
  this is the same question RFC 0003 leaves open for `ThreadStore` + `RunStore`.
- **Who can approve.** "A person with write access" is checked against the forge. Does
  Krusta keep its own RBAC and how do the two combine? Leaning: the forge check is always
  required; a Krusta role, if one comes, can only narrow it, never replace it.
- **Owner scope of tasks and approvals.** Runs and threads carry a tenant and an owner
  `Principal` (RFC 0006, RFC 0011). `FactoryTask` and `Approval` will follow the same owner scope and any
  later storage scoping; the fields are additive and are left out of this RFC until that
  scoping is decided.
- **Path checks on `Sandbox`.** `ExecRequest::cwd` is a plain `String` today. Should
  `Sandbox` also get a validated path type, or is `WorkspacePath` at the `RepoWorkspace` level
  enough?
- **Scope of a `change_ci_or_policy` approval.** It is pinned to the head commit it was
  given for; a later push with a different `ChangeSummary` asks again. Should an unchanged
  summary on a retry reuse the approval, or always ask? The merge gate catches it either way.
- **Raising budgets.** `Decision::RaiseBudget` lets a person continue an over-budget task.
  Should there also be an organisation-level ceiling that a single approval cannot exceed?
- **Monorepos.** One task touching several crates is fine; one task touching several
  repositories is out of scope for now.
