# RFC 0011: Tenancy, scopes and identity

- Status: Proposed
- Phase: 1 (types and storage keys), 4 (audit), 5 (knowledge scopes), 6 (authorization and roles)
- Issues: #138

## Summary

Krusta gets one domain model for who owns data and where it lives, from an agent running
in a test to a server with thousands of customers:

- A **tenant** is the isolation boundary. Every storage key starts with a `TenantId`, ids
  are unique per tenant, and quotas, budgets, keys and secrets are set per tenant.
- Inside a tenant, work is organised along an optional path: **project**, **source** (a
  repository or another knowledge source), **thread**, **subthread** and **run**.
- Every request acts as a **principal** (a user, a service account, or an agent acting on
  behalf of one of those), resolved by the `Authenticator` into a `Caller`.
- Memory and knowledge live in exactly one **knowledge scope** (thread, resource, source,
  project or tenant) and are only read through a list of scopes the server authorised.
- Nothing of this is required for a simple app. Every value has an implicit default (the
  tenant `default`, no project), so an agent built with `Agent::builder` and run with
  `GenerateOptions::default()` keeps the same code and behaviour. Code that reads
  `RequestContext::user_id`, uses `Owner` or `Thread::new(resource_id)`, or implements a
  storage trait changes (see [Breaking changes](#breaking-changes)); v1 is unpublished, so
  this is allowed.

The types are the contract that later PRs must match. Of the RFCs this touches, 0006 and
0007 are Accepted: they change first, in their own PRs (AGENTS.md rule 1). 0001 and 0003
are Proposed: they are updated in the same PRs as the code that changes them (rule 36).
Derives (`Debug`, `Clone`, `Serialize`, `Deserialize`, `JsonSchema`) are left out of the
sketches below unless they matter; every wire type has them (rules 17 and 35).

## Motivation

- **Isolation belongs in the key, not in a filter.** Today `RequestContext` carries
  `user_id` and `tenant_id` as optional strings, `Owner` records them on runs and threads,
  and the `/v1` routes hide what the caller does not own. Ids are unique across the store,
  and no storage trait method receives a tenant, so isolation depends on every code path
  calling the ownership check. When the tenant is part of every key, a backend cannot even
  express a query that crosses tenants.
- **Every later phase needs scopes.** Phase 5 lists "Knowledge: scopes"; Phase 6 lists
  fine-grained authorization (#138); RFC 0010 asks who may approve and whether an
  organisation-wide budget ceiling exists. Defining the scopes once avoids each phase
  inventing its own.
- **Durable, high-load systems need per-tenant limits.** One customer with a burst of runs
  must fill its own queue, not everyone's. Limits, fair queues and budgets need a stable key
  to hang on.
- **Agents need an identity.** An agent that calls tools, spawns subagents or opens a pull
  request acts for someone. Recording both names, and never giving the agent more access
  than that person, is what makes agent actions auditable.
- **v1 is not published.** No release and no crate exist yet, so changing keys and trait
  signatures now costs a fraction of what it will after 0.1.

## Design (complete types)

### The model at a glance

```text
Organization (Krusta Cloud only: billing, members, deployed apps)
  └─ App (one Krusta binary) ─────────────────────── data plane starts here
       └─ Tenant            isolation boundary; tenant_id in every key
            ├─ Project?      optional grouping: work, knowledge, budget, keys
            │    └─ Source*  repository, document collection, site (n:n with projects)
            ├─ Resource*     whose long-term memory a conversation feeds (a stored record)
            └─ Thread        durable conversation ("session" in docs), optional project
                 ├─ Subthread*  a thread with a parent: subagent, workflow step, fork
                 └─ Run*        one execution of an agent or workflow
Principal: User | ServiceAccount | Agent { on_behalf_of }  (acts inside one tenant)
```

| Entity | What it is | Belongs to | Required |
|---|---|---|---|
| Tenant | Isolation boundary inside one app: data, quotas, keys, secrets, retention. What an app calls an organisation, workspace or customer | App | Yes; implicit `default` |
| Project | Grouping of work inside a tenant: threads, knowledge, sources, budget, API keys | Tenant | No: `None` is the tenant root |
| Source | Something outside that feeds knowledge and work: a git repository, a document collection, a site. Linked to one or more projects | Tenant | No |
| Resource | Whose long-term memory a conversation feeds: an end user, a team. A stored record with an owner | Tenant | No: without it there is only thread memory |
| Thread | Durable conversation: messages, title, metadata | Tenant (optionally a project and a resource) | Yes, to converse |
| Subthread | A thread with `parent`: delegation, a workflow step, a fork | The root thread | No |
| Run | One execution, with events, checkpoints and usage | A thread, or only the tenant | Yes, to execute |
| Principal | Who acts | Members of a tenant | Yes, on every authenticated request |

"Organization" is not a type in this repository. It is the customer of a hosted control
plane (Phase 7), which deploys apps; each app has its own tenants. A hosted product that
serves one organisation creates one tenant for it, so "organisation-wide knowledge" is
the `tenant` knowledge scope.

Rules:

1. **Everything carries the tenant.** Every stored record has a `tenant_id`, and every
   primary key starts with it: `(tenant_id, id)`, or `(tenant_id, owner, id)` for
   resources (rule 5). Ids are unique within a tenant; the same id in two tenants names
   two unrelated records, and ids in one tenant are independent of ids in another.
2. **Nothing changes tenant.** A thread may move to another project of the same tenant
   (an explicit, audited operation); it never moves to another tenant. Knowledge already
   promoted to the old project stays there; the thread's messages move with it. The only
   possible exception is an operator migration out of `default` (see
   [The simple path](#the-simple-path)), never a `/v1` operation.
3. **Subthreads inherit the scope.** A subthread's tenant and project are the root's; the
   API does not accept others. It records `parent` and `root`, so a whole tree loads with
   one query.
4. **Sources are many-to-many with projects** inside one tenant, so one repository serves
   two projects without indexing it twice.
5. **A resource labels memory; it does not grant access.** Who may read a thread is
   decided by its owner and the `Authorizer`. The resource only says which long-term
   memory the conversation feeds. A resource is a stored record keyed by
   `(tenant_id, owner, resource_id)`, so two owners may use the same resource id without
   seeing each other's memory. `KnowledgeScope::Resource` carries no owner: it means the
   resource of the caller's subject, which the server puts in `AuthorizedScopes`. When a
   `/v1` route filters threads by resource, the server sets `ThreadFilter.owner` to the
   caller's key. The owner in the key is the subject's canonical string,
   `PrincipalKey` (`user:<id>` or `service_account:<id>`), never an agent.
6. **No sub-tenants and no sharing across tenants** in 0.1. Branches of a customer use
   projects. If cross-tenant sharing comes later, it is an explicit, audited operation,
   never an ordinary read.

### Ids and scope (`krusta_core::id`, `krusta_core::scope`)

```rust
define_id!(
    /// Identifies a tenant: the isolation boundary inside one app.
    TenantId, "tenant", "ten"
);
define_id!(
    /// Identifies a project inside a tenant.
    ProjectId, "project", "prj"
);
define_id!(
    /// Identifies a knowledge source (repository, document collection, ...) in a tenant.
    SourceId, "source", "src"
);
define_id!(
    /// Identifies a service account (an API key's identity) in a tenant.
    ServiceAccountId, "service account", "svc"
);

/// A user, as the application's authenticator names it. Not a `define_id!` id: user ids
/// come from identity providers (emails, `auth0|123`), so the rule is 1 to 256 characters
/// with no control characters. Validated by `TryFrom<String>`, also on the wire
/// (`#[serde(try_from = "String", into = "String")]`, like `define_id!`).
pub struct UserId(String);

impl TenantId {
    /// The implicit tenant of local use and single-tenant servers: `default`.
    pub fn local() -> Self;
}

/// Where something lives. Every storage call receives the tenant; listings may also
/// narrow to a project.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub struct Scope {
    pub tenant_id: TenantId,
    /// `None` is the tenant root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,
}

impl Scope {
    /// `default` tenant, no project. What every API uses when nothing is said.
    pub fn local() -> Self;
    pub fn tenant(tenant_id: TenantId) -> Self;
    pub fn with_project(self, project_id: ProjectId) -> Self;
}

impl Default for Scope { /* Scope::local() */ }
```

### Principals and callers (`krusta_core::principal`)

```rust
/// Who acts. Open enum. `Unknown` never matches an owner and is never allowed.
/// `on_behalf_of` nests at most 8 levels; deeper chains are `invalid_input` from a
/// caller and `backend` when read back from storage.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Principal {
    User { user_id: UserId },
    ServiceAccount { service_account_id: ServiceAccountId },
    /// An agent during a run. It may do at most what `on_behalf_of` may do.
    /// `#[non_exhaustive]`: built only by `Principal::agent`, which checks the depth.
    #[non_exhaustive]
    Agent { agent_id: AgentId, run_id: RunId, on_behalf_of: Box<Principal> },
    #[serde(other)]
    Unknown,
}

impl Principal {
    /// The user or service account (or `Unknown`) at the end of the `on_behalf_of` chain.
    pub fn subject(&self) -> &Principal;
    /// The canonical key of `subject()`, used in storage keys. `None` when the subject is
    /// `Unknown`; `OwnerOnly` then denies.
    pub fn key(&self) -> Option<PrincipalKey>;
}

/// `user:<id>` or `service_account:<id>`: the subject of a principal as one string, for
/// storage keys and indexes.
pub struct PrincipalKey(String);

/// What the server knows about the caller. Replaces the free `user_id` / `tenant_id`
/// strings of `RequestContext`. Stored with queued runs, so a queued run keeps its caller.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Caller {
    /// `None` only when authentication is off.
    pub principal: Option<Principal>,
    /// Default: `Scope::local()`.
    pub scope: Scope,
    /// Roles in `scope.project_id`, or in the tenant when there is no project.
    pub roles: Vec<ProjectRole>,
}

impl Caller {
    /// A caller in `scope`, with no roles. Authenticators build callers with this.
    pub fn new(principal: Option<Principal>, scope: Scope) -> Self;
    pub fn with_roles(self, roles: Vec<ProjectRole>) -> Self;
    /// `principal.subject()`: what this caller creates belongs to it.
    pub fn owner(&self) -> Option<Principal>;
    /// The caller's tenant and the same subject (RFC 0006, "Ownership").
    pub fn owns(&self, tenant: &TenantId, owner: Option<&Principal>) -> bool;
}

/// Reads an owner column: a `Principal`, or the earlier `{user_id}` object.
pub struct StoredOwner(pub Option<Principal>);

/// Built-in roles (Phase 6). Open enum; `Unknown` grants nothing.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ProjectRole { Owner, Member, Approver, Viewer, #[serde(other)] Unknown }
```

`RequestContext` keeps its `values` map for application data and gains `caller: Caller`;
`user_id` and `tenant_id` are removed. The `Authenticator` trait keeps its signature and
returns a `RequestContext` whose `caller` it filled. Filling the caller from the
credential (a token claim, an API key) and never from a body field or a client-chosen
header is a rule for authenticators, documented on the trait; the server builds `Caller`
values only there.

`Owner` is replaced by `Principal`: `Run.owner` and `Thread.owner` become
`Option<Principal>`, and both records gain `tenant_id`. This changes their wire shape
(`Owner` was an untagged object; `Principal` is a tagged union), which rule 20 allows only
because v1 is unpublished. `owner` always records `principal.subject()`: a record that an
agent creates belongs to the user or service account the agent acted for. The full
`on_behalf_of` chain is kept in traces and audit events. Stored `Owner` values convert
as: `{user_id}` becomes `User` (an id that fails `UserId` is never silently dropped: the
record keeps it, and reading it fails with `backend`, which the operator sees);
`{tenant_id}` alone becomes `owner: None` in that tenant; `{user_id, tenant_id}` becomes
`User` in that tenant. Until a backend's migration
has moved its rows (order of work, step 4), `{user_id}` reads as `User` as it is, and an
owner or a stored `RequestContext` that names a tenant fails with `backend`, so nothing
lands silently in `default`. A backend without a tenant column yet answers
`create_thread` of any tenant but `default` with `unsupported`
(`connector::ensure_local_tenant`), and the server, single-tenant by default (`TenancyMode::Single`),
answers a caller of another tenant with `unauthorized`.

### Threads, subthreads and runs (`krusta_core::connector::store`, `krusta_core::run`)

```rust
#[non_exhaustive]
pub struct Thread {
    pub id: ThreadId,
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,                     // new; old records read as `default`
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,           // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<ResourceId>,         // was required
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ThreadParent>,            // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Principal>,                // was Option<Owner>
    /* title, metadata and created_at unchanged */
}

pub struct ThreadParent {
    pub thread_id: ThreadId,
    /// The root of the tree (the parent itself for a direct child).
    pub root_id: ThreadId,
    /// The run that created the subthread, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    pub kind: SubthreadKind,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum SubthreadKind { Subagent, WorkflowStep, Fork, #[serde(other)] Unknown }

// The same four fields go on `RunRecord`.
pub struct Run {
    /* existing fields */
    #[serde(default = "TenantId::local")]
    pub tenant_id: TenantId,                     // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,           // new
    /// The run that started this one (a subagent, a workflow step).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_run_id: Option<RunId>,            // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Principal>,                // was Option<Owner>
}

/// A stored resource, keyed by `(tenant, owner, id)` (RFC 0006, "Resources").
pub struct Resource {
    pub tenant_id: TenantId,
    pub id: ResourceId,
    pub owner: Option<Principal>,
    pub created_at: Timestamp,
}
```

### Storage traits

Every write and read of `ThreadStore`, `RunStore`, `VectorStore`, `BlobStore` and the future
knowledge stores takes the tenant (or a `Scope` for listings), as its first argument
or inside the record it writes:

```rust
#[async_trait]
pub trait ThreadStore: Send + Sync {
    async fn create_thread(&self, thread: &Thread) -> Result<()>;   // key from the record
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>>;
    async fn list_threads(&self, tenant: &TenantId, filter: &ThreadFilter, page: &PageRequest)
        -> Result<Page<Thread>>;   // a `Scope` once threads have projects (step 6)
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()>;
    async fn append_messages(&self, tenant: &TenantId, thread: &ThreadId, messages: &[Message])
        -> Result<()>;
    async fn list_messages(&self, tenant: &TenantId, thread: &ThreadId, page: &PageRequest)
        -> Result<Page<Message>>;
    // provided: answer `unsupported` until the backend stores resources (step 4)
    async fn put_resource(&self, resource: &Resource) -> Result<()>;
    async fn get_resource(&self, tenant: &TenantId, owner: Option<&PrincipalKey>, id: &ResourceId)
        -> Result<Option<Resource>>;
}

/// Which threads `list_threads` returns: those of one resource, `(tenant, owner, id)`.
/// `#[non_exhaustive]`; built with `ThreadFilter::resource(id).owned_by(owner)`.
pub struct ThreadFilter {
    /// The resource id.
    pub resource_id: ResourceId,
    /// The owner's key; `None` is the resource that has no owner (as
    /// `get_resource(.., None, ..)`). A thread's resource is `(tenant_id, owner key,
    /// resource_id)`; there is no separate resource owner. A thread whose owner has no
    /// key (`Unknown`) belongs to no resource and no filter lists it.
    pub owner: Option<PrincipalKey>,
    // With subthreads (step 6): `root_id: Option<ThreadId>`, the tree under this root,
    // and an optional `resource_id`, for every thread of an owner or a tree.
}

#[async_trait]
pub trait RunStore: Send + Sync {
    async fn put_run(&self, run: &Run) -> Result<()>;               // key from the record
    async fn get_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<Run>>;
    async fn put_checkpoint(&self, tenant: &TenantId, checkpoint: &Checkpoint) -> Result<()>;
    async fn latest_checkpoint(&self, tenant: &TenantId, run: &RunId)
        -> Result<Option<Checkpoint>>;
    // These four stay provided methods that answer `unsupported` by default.
    async fn transition_run(&self, tenant: &TenantId, id: &RunId, from: RunStatus, to: &Run)
        -> Result<bool>;
    async fn put_queued_run(&self, tenant: &TenantId, id: &RunId, queued: &QueuedRun) -> Result<()>;
    async fn get_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<Option<QueuedRun>>;
    async fn delete_queued_run(&self, tenant: &TenantId, id: &RunId) -> Result<()>;
}
```

`VectorStore` and `BlobStore` take the tenant the same way (`upsert(tenant, index, ...)`,
`query(tenant, index, ...)`). Jobs that start a stored run carry `(tenant_id, run_id)`, so
`RunManager::start_stored` reads the run in the right tenant.

Contract additions (checked by `krusta_testkit`):

- A record written under tenant A is never returned, listed, updated or deleted through
  tenant B, even with the same id. The suite writes the same ids into two tenants.
- `create_thread` fails with `conflict` only when the id exists in the same tenant.
- A write whose tenant argument differs from the tenant inside its record
  (`transition_run`, `put_queued_run`) fails with `internal` and changes nothing.
- A resource with no owner is stored under an empty owner key, so SQL backends never
  hold NULL in a key column.
- `Cache` and `Queue` keys and queue names are prefixed with the tenant by `krusta-core`
  helpers, never by application code.
- Trace spans carry `krusta.tenant.id` (and `krusta.project.id` when set); trace reads
  filter by it before any other rule.

The `/v1` routes do not call the traits directly. They get a handle bound to the
caller's tenant, so a route cannot name another tenant:

```rust
/// A store handle bound to one tenant. Every write through it whose record carries a
/// tenant (`create_thread`, `put_run`, `transition_run`, `put_resource`,
/// `put_queued_run`) fails with `internal` (a bug in server or route code) when the
/// record's tenant is not the handle's; for a queued run that is
/// `queued.context.caller.scope.tenant_id`.
pub struct Scoped<'a, S: ?Sized> { store: &'a S, tenant: TenantId }

impl ServerState {
    /// The store, bound to `caller.scope.tenant_id`. What custom routes should use.
    pub fn scoped(&self, caller: &Caller) -> Scoped<'_, dyn Store>;
}
```

`ServerState::store()` stays public for operators and migrations; its docs say that it is
not bound to a tenant and point custom routes to `scoped`.

SQL backends make `tenant_id` the first column of every primary key and index (which
also allows partitioning by tenant later). The Postgres backend additionally enables
Row Level Security keyed on a per-transaction setting, as defence in depth.

### Knowledge scopes (`krusta_core::knowledge`, Phase 5)

```rust
/// Where a piece of memory or knowledge lives. Exactly one per record.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum KnowledgeScope {
    Thread { thread_id: ThreadId },
    Resource { resource_id: ResourceId },
    /// A source at a revision (for a repository, a commit).
    Source {
        source_id: SourceId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        revision: Option<Revision>,
    },
    Project { project_id: ProjectId },
    Tenant,
    #[serde(other)]
    Unknown,
}

/// A source revision: a commit id or a version label, 1 to 255 characters, no control
/// characters.
pub struct Revision(String);

/// A list of scopes that the `Authorizer` approved for one caller. Built only by the
/// server, from what `Authorizer::knowledge_scopes` returned and in the caller's tenant;
/// searches take `&AuthorizedScopes`, so they run only on approved scopes.
pub struct AuthorizedScopes {
    tenant_id: TenantId,
    /// The caller's `principal.key()`: whose `Resource` scopes are searched.
    owner: Option<PrincipalKey>,
    scopes: Vec<KnowledgeScope>,
}
```

| Scope | What it holds | Who writes |
|---|---|---|
| `thread` | History and working memory of one conversation | The agent, during the run |
| `resource` | Facts and preferences of one subject across conversations | The agent, through extraction rules |
| `source` | Index and graph of a repository or collection, per revision | Importers, never the agent directly |
| `project` | Decisions, glossary, pinned context, links between sources | People and agents, with approval if policy says so |
| `tenant` | Organisation-wide conventions and the graph across sources | Admins and importers |

- Vector records, graph nodes and graph edges store `tenant_id` and the scope as fixed
  columns, not as free metadata. An edge only links nodes of one tenant.
- Knowledge moves to a wider scope only through an explicit **promotion** that records
  its provenance (thread, run, message) and, if the project policy asks, a person's
  approval. Text that an agent read (an issue, a web page) never becomes tenant-wide
  knowledge on its own.

### Authorization (`krusta_core::authz`, Phase 6)

```rust
#[async_trait]
pub trait Authorizer: Send + Sync {
    /// Whether `caller` may do `action` on `target`. Called by the server before every
    /// operation, after the tenant was fixed by the key.
    async fn check(&self, caller: &Caller, action: Action, target: &Target)
        -> Result<AccessDecision>;
    /// The subset of `wanted` that `caller` may read in this request. The server wraps
    /// it in `AuthorizedScopes`.
    async fn knowledge_scopes(&self, caller: &Caller, wanted: &[KnowledgeScope])
        -> Result<Vec<KnowledgeScope>>;
}

/// What a principal wants to do. Open enum.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Action {
    Read, Create, Update, Delete, Run, Resume, Cancel, Approve, Promote, MoveProject,
    #[serde(other)]
    Unknown,
}

/// What it acts on.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Target {
    Thread { thread_id: ThreadId, owner: Option<Principal>, project_id: Option<ProjectId> },
    Run { run_id: RunId, owner: Option<Principal>, project_id: Option<ProjectId> },
    Resource { resource_id: ResourceId },
    Project { project_id: ProjectId },
    Source { source_id: SourceId },
    #[serde(other)]
    Unknown,
}

/// `Unknown` is treated as `Deny` (fail closed). Defined in `krusta_core::audit` with the
/// audit types (Phase 4); the `Authorizer` reuses it.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum AccessDecision { Allow, Deny, #[serde(other)] Unknown }
```

- Two questions, two places: "is this record in the caller's tenant?" is answered by the
  key; "may this principal do this action on it?" by the `Authorizer`.
- The default is `OwnerOnly`: exactly the current RFC 0006 rules (only the owner reads;
  others get the same answer as for an unknown id), comparing `principal.key()` with the
  stored owner's. Apps that configure nothing see no change.
- Phase 6 ships `ProjectRoles` with the built-in roles `owner`, `member`, `approver` and
  `viewer`, and apps may plug their own implementation.
- An `Agent` principal is allowed only what both the agent's policy and its
  `on_behalf_of` principal allow.
- The protected actions of RFC 0010 still need a person whatever the `Authorizer` says.
  A role never turns an agent into an approver.

### Budgets, limits, keys and audit

- **Budgets form a tree.** RFC 0010's run `Budget` gets ceilings above it: `Limits`
  (tokens and cost per period, concurrent runs, queue depth) on the tenant and on the
  project. A run never exceeds its project's remaining limits, which never exceed the
  tenant's; a subthread's run gets a share of its parent's budget. This is the
  organisation-wide ceiling RFC 0010 leaves open. The rate and concurrency fields of
  `Limits` are RFC 0012's `FlowLimit` values (`krusta_core::limits`, one per `RateKey`);
  the token and cost ceilings are defined with the code (Phase 4).
- **Limits per tenant.** Request rate, concurrent runs and queue depth are limited per
  tenant, and work is taken from queues fairly across tenants. A full queue answers
  `rate_limited` with a retry hint right away instead of accepting work it cannot start.
- **Provider keys.** A model provider key is resolved by project, then tenant, then app.
  Agents and tools receive a secret reference (RFC 0012's `SecretRef`: its owner and its
  name), never the value. A provider key's rate limit is counted under the key's owner.
- **Krusta API keys** belong to one tenant (optionally one project) and act as a service
  account with roles.
- **Idempotency.** Idempotency keys for creating runs are unique per tenant.
- **Audit.** An append-only `AuditEvent { tenant_id, principal, action, target, decision,
  at }` records approvals, promotions, project moves, policy changes and denied accesses.
  It is written through `AuditSink`, whose contract is append-only (no update, no delete):

  ```rust
  #[async_trait]
  pub trait AuditSink: Send + Sync {
      async fn record(&self, event: &AuditEvent) -> Result<()>;
      /// Oldest first, only `tenant`'s events; `unsupported` for a write-only sink.
      async fn list(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<AuditEvent>>;
  }
  ```

  `action` is an open enum with the names of `Action` (Authorization, above) plus `reject` and
  `change_policy`, so a denied access records the action that was tried (`delete` with
  `deny`), and an approver's answer is `approve` or `reject` with `allow`; `target` is a
  tagged union (`tenant`, `project`, `thread`, `run`, `tool_call`, `resource`, `source`);
  `decision` is the `AccessDecision` above (`allow` or `deny`), defined with the audit
  types and reused by the `Authorizer`. Each reads an unknown value as
  `unknown`, and a sink refuses to record an event with an `unknown` value
  (`invalid_input`). `at` is the producer's clock; a sink lists in record order. Phase 4
  adds both, in `krusta_core::audit` and `krusta_core::connector`.
  `krusta-server` records through the sink given to `ServerBuilder::audit`: each answer to
  a pending tool call (`approve` or `reject` with `allow`), before the agent resumes, so
  an answer whose event cannot be recorded does not take effect (an event records the
  answer given, so a resume that fails afterwards, or is retried, keeps or repeats it); and each access denied
  to another caller's run (`read`, `resume`, `cancel` with `deny`) or run started in
  another caller's thread (`run` with `deny`), recorded in a spawned task and only logged
  on failure, because the caller is answered like for an unknown id either way. Each
  record waits at most 10 seconds. Without authentication there is no principal and
  nothing is recorded. Custom routes record their own actions through
  `ServerState::audit`. Denied reads and deletes of threads and traces, promotions,
  project moves and policy changes are recorded once their routes do (see Open
  questions).

### Tenancy mode (`krusta-server`)

```rust
/// How a server treats tenants. Default: `Single`.
#[non_exhaustive]
pub enum TenancyMode {
    /// Every caller is in `TenantId::local()`. A caller whose authenticator set another
    /// tenant is rejected with `unauthorized`, so a misconfigured server fails loudly.
    Single,
    /// The authenticator sets the tenant. A caller left in `TenantId::local()` is
    /// `unauthorized` (unless authentication is off), so an authenticator that forgets
    /// the tenant fails loudly; an app that wants a real tenant named `default` picks
    /// another name.
    Multi,
}
```

### Each layer

| Layer | Tenants | Who builds the `Caller` | What the developer writes |
|---|---|---|---|
| Embedded SDK (an `Agent` in code, tests) | One: `default` | Nobody: `Scope::local()` | Nothing new |
| `krusta dev` and Studio | One: `default` | No auth | Nothing new |
| `krusta-server` | One or many (`TenancyMode::Single` default, or `Multi`) | The app's `Authenticator` | An authenticator that also returns the tenant |
| `krusta-laravel` | One per app team, or one | `LaravelAuth`, from `caller`: user, and the relation that is the tenant (`KrustaUser::tenant`, RFC 0007) | One line naming that relation |
| Hosted control plane | Many per app | Its gateway | Nothing: same binary |

### The simple path

A simple app writes nothing about tenants. This stays valid:

```rust
let agent = Agent::builder("support")
    .instructions("You answer questions about the product.")
    .model(model)
    .build()?;
let out = agent.generate("How do I reset my password?", GenerateOptions::default()).await?;
```

A multi-tenant app changes only who names the tenant:

```rust
let scope = Scope::tenant(TenantId::try_from("acme")?)
    .with_project(ProjectId::try_from("billing")?);
let out = agent
    .generate("How do I reset my password?", GenerateOptions::default().with_scope(scope))
    .await?;
```

`with_scope` sets `context.caller.scope`; there is no second copy of the scope. On a
server, `TenancyMode::Multi` plus an authenticator that returns the tenant is all
there is. Agent, tool and workflow code is the same in both modes; tools read the scope
from `ToolContext` only if they need it.

Moving up needs no schema change: in single-tenant mode every record is written with
`tenant_id = 'default'`, and the columns are the same in both modes. `Multi` rejects
callers in `default`, so an app that will be multi-tenant starts in `Multi`; moving
existing `default` data to a customer's tenant is an operator migration this RFC does not
design (see Open questions). Projects stay optional forever. The `/v1` routes are the
same in both modes, because the tenant comes from the credential and not from the URL.

The cost when unused is one short column in every row and in front of every index, always
with the same value.

### Breaking changes

All in unpublished v1 code:

- `RequestContext::user_id` and `tenant_id` are removed; read `context.caller`.
- `Owner` is removed; `owner` fields hold `Principal`.
- `Thread::new(resource_id)` becomes `Thread::new(scope)`, and `Thread.resource_id`
  becomes optional.
- `list_threads` lists by `Scope` and `ThreadFilter` instead of per resource.
- `RunManager::start_stored` takes the tenant with the run id.
- Every storage trait method takes the tenant (or finds it in the record it writes);
  every backend changes.
- `Thread`, `Run` and `RunRecord` gain `tenant_id` (read as `default` when absent), and
  `Thread` becomes `#[non_exhaustive]`.
- `RequestContext::for_user` takes a validated `UserId` and builds
  `Caller::new(Some(Principal::User { .. }), Scope::local())`; `SimpleAuth` validates its
  user ids. `UserId::from_static` checks a literal at compile time, like
  `ToolName::from_static`.
- With an authenticator set, a context without a principal is `unauthorized`.

### Impact on other RFCs and order of work

| RFC | Change | When |
|---|---|---|
| 0001 (Proposed) | New wire types; `Owner` becomes `Principal`, a tagged union instead of an untagged object (a wire shape change, allowed because v1 is unpublished); `tenant_id` on stored records | In the types PR |
| 0003 (Proposed) | Storage traits take the tenant; `Cache`/`Queue` prefixes; isolation suite | In the storage traits PR |
| 0006 (Accepted) | Ownership: tenant in the key, ids unique per tenant, stored resources, traces filtered by tenant, `Caller` from the `Authenticator`, `TenancyMode` | Its own PR before the server code |
| 0007 (Accepted) | `KrustaUser::tenant` names the tenant relation, read by `caller` for `LaravelAuth` | Additive, its own PR |
| 0010 (Accepted) | Task in a project, repository as a `Source`, stages as subthreads, `approver` role together with the forge check, tenant budget ceiling | Its own PR when the factory code starts |

Order of PRs, each small and with a test that fails without it:

1. This RFC, then the RFC 0006 change (Accepted, its own PR).
2. Types in `krusta-core`: ids, `Scope`, `Principal`, `Caller`, `Resource`, docs and
   doctests, no logic.
3. Storage traits with the tenant, the isolation suite in `krusta-testkit`, the in-memory
   backend. `ThreadStore` and `RunStore` come first; until the backend PRs (step 4), the
   SQLite, Postgres, Redis, D1 and Laravel stores answer writes in any tenant but
   `default` with `unsupported` and read there as empty. `list_threads` takes
   `(tenant, resource, page)` until `ThreadFilter` and stored resources arrive with the
   server (step 5). `VectorStore` and `BlobStore` follow the same way (Postgres vectors,
   Cloudflare Vectorize and R2 keep `default` only until step 4). The resource methods
   are provided methods that answer `unsupported` until each backend stores them (step
   4); `TenantCache` and `TenantQueue` add the `Cache`/`Queue` prefixes (`tenant/name`;
   `/` is not allowed in a tenant id).
4. One PR per backend (SQLite, Postgres and pgvector, Redis, Cloudflare D1, Vectorize
   and R2, Laravel) with its migration. Existing rows go to the tenant recorded in their
   owner, or `default`; messages and checkpoints follow their thread and run, a queued
   run follows its stored context, and earlier owners and contexts are rewritten in the
   current shape (`Principal`, `caller`), so they read back.
5. Server: `Caller` from the `Authenticator`, `TenancyMode`, the `Scoped` handle, stored
   resources, per-tenant limits. A new thread records its owner's `Resource`, and
   `list_threads` takes a `ThreadFilter` (resource id and owner key), which every backend
   applies in its query: each keeps the owner key next to the thread (a migration fills
   it for existing threads), so pages are full.
6. Subthreads: `Thread.parent`, `Run.parent_run_id`, listing by tree (`ThreadFilter`
   gains `root_id`, and `list_threads` takes a `Scope` once threads have projects).
7. Phase 4: audit sink. Phase 5: projects, sources and knowledge scopes. Phase 6:
   `Authorizer` and built-in roles.

## Alternatives considered

- **Keep isolation as a check in the routes.** Rejected: it works only where someone
  remembers to call it. Custom routes, queue workers and background tasks use the store
  directly, and every new store method is a new chance to forget.
- **Make `Organization` a level of the SDK.** Rejected: an app built with Krusta has its
  own customers, and they need the isolation boundary, not the hosting account. The
  hosting organisation is a control-plane concept.
- **A mandatory project.** Rejected: it simplifies some queries but forces a `default`
  project on every app. `None` means the tenant root.
- **Nested tenants.** Rejected for now: they complicate isolation, quotas and billing.
  Projects cover branches of one customer.
- **Scope as free vector metadata.** Rejected: a metadata filter is easy to forget and
  easy to set from input. Tenant and scope are fixed columns and searches take
  `AuthorizedScopes`.
- **Tenant in the URL (`/v1/tenants/{id}/...`).** Rejected: it lets a client choose the
  tenant and doubles every route. The credential decides; administration routes for
  operators can come later.

## Open questions

- **Audit coverage.** `krusta-server` does not yet record denied reads and deletes of
  threads, messages and traces (#720), and has no routes for promotions, project moves or policy
  changes; each records through the same sink when it is added.
- **Audit details.** An `AuditEvent` names one target. A `move_project` does not yet say
  which project the target left or joined, a `promote` which scope it reached, and events
  carry no id, so a retried `record` cannot be told from a second decision. Each can be
  an optional field (additive in `v1`) once the server records these actions.

- **Leaving `default`.** Should there be an operator command that moves a single-tenant
  deployment's data into a named tenant? It must cover every store (checkpoints, queued
  runs, queue jobs, vectors, blobs), rewrite tenant fields inside records, and either move
  everything or nothing across stores. If it comes, it gets its own RFC change (0005 for
  the CLI, 0003 for a store method) and only ever moves out of `default`.

- **Ids.** Generated ids stay random (unique in practice everywhere), but uniqueness is
  only guaranteed per tenant. Should the wire format ever show a tenant-qualified id, or
  is `(tenant from the credential, id)` always enough?
- **Moving a thread between projects.** Messages move with the thread and promoted
  knowledge stays. Should its runs' traces be re-tagged with the new project, or keep the
  project they ran in? Leaning to keep: traces record what happened.
- **Row Level Security** in Postgres costs a setting per transaction. Measure it with a
  benchmark before making it the default.
- **Repository revisions.** How many revisions of a source index to keep (last N commits
  per branch?) is a retention policy, decided in Phase 5.
