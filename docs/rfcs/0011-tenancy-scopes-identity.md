# RFC 0011: Tenancy, scopes and identity

- Status: Proposed
- Phase: 1 (types and storage keys), 4 (leases, audit), 5 (knowledge scopes), 6 (roles)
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
  tenant `default`, no project), so an agent built today compiles and behaves the same.

The types are the contract that later PRs must match. Changes to the Accepted RFCs this
touches (0003 storage traits, 0006 ownership) are made first, in their own PRs
(AGENTS.md rule 1), before the code that depends on them.

## Motivation

- **Isolation belongs in the key, not in a filter.** Today `RequestContext` carries
  `user_id` and `tenant_id` as optional strings, `Owner` records them on runs and threads,
  and the `/v1` routes hide what the caller does not own. Ids are unique across the whole
  process, and no storage trait method receives a tenant. A route, a background job or a
  custom handler that forgets the ownership check sees everything. When the tenant is part
  of every key, a backend cannot even express a query that crosses tenants.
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
   primary key is `(tenant_id, id)`. Ids are unique within a tenant; the same id in two
   tenants names two unrelated records, and one tenant never learns that an id exists in
   another.
2. **Nothing changes tenant.** A thread may move to another project of the same tenant
   (an explicit, audited operation); it never moves to another tenant. Knowledge already
   promoted to the old project stays there; the thread's messages move with it.
3. **Subthreads inherit the scope.** A subthread's tenant and project are the root's; the
   API does not accept others. It records `parent` and `root`, so a whole tree loads with
   one query.
4. **Sources are many-to-many with projects** inside one tenant, so one repository serves
   two projects without indexing it twice.
5. **A resource labels memory; it does not grant access.** Who may read a thread is
   decided by its owner and the `Authorizer`. The resource only says which long-term
   memory the conversation feeds. A resource is a stored record keyed by
   `(tenant_id, owner, resource_id)`, so two owners may use the same resource id without
   seeing each other's memory.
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
    /// Identifies a user, as the application's authenticator names it.
    UserId, "user", "usr"
);
define_id!(
    /// Identifies a service account (an API key's identity) in a tenant.
    ServiceAccountId, "service account", "svc"
);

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
/// Who acts. Open enum.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum Principal {
    User { user_id: UserId },
    ServiceAccount { service_account_id: ServiceAccountId },
    /// An agent during a run. It may do at most what `on_behalf_of` may do.
    Agent { agent_id: AgentId, run_id: RunId, on_behalf_of: Box<Principal> },
    #[serde(other)]
    Unknown,
}

impl Principal {
    /// The user or service account at the end of the `on_behalf_of` chain.
    pub fn subject(&self) -> &Principal;
}

/// What the server knows about the caller. Built by the `Authenticator`, never from
/// request fields. Replaces the free `user_id` / `tenant_id` strings of `RequestContext`.
#[derive(Debug, Clone, PartialEq)]
pub struct Caller {
    /// `None` only when authentication is off.
    pub principal: Option<Principal>,
    pub scope: Scope,
    pub roles: Vec<Role>,
}

/// Built-in project roles (Phase 6). Open enum.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Role { Owner, Member, Approver, Viewer, #[serde(other)] Unknown }
```

`RequestContext` keeps its `values` map for application data and gains `caller: Caller`;
`user_id` and `tenant_id` are removed (v1 is unpublished). `Owner` is replaced by
`Principal`: `Run.owner` and `Thread.owner` become `Option<Principal>`, and both records
gain `tenant_id`. The tenant comes from the credential (a token claim, an API key), never
from a body field or a client-chosen header.

### Threads, subthreads and runs (`krusta_core::connector::store`, `krusta_core::run`)

```rust
pub struct Thread {
    pub id: ThreadId,
    pub tenant_id: TenantId,                     // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<ProjectId>,           // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<ResourceId>,         // was required
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ThreadParent>,            // new
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Principal>,                // was Option<Owner>
    pub title: Option<String>,
    pub metadata: Map<String, Value>,
    pub created_at: Timestamp,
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

pub struct Run {
    /* existing fields */
    pub tenant_id: TenantId,                     // new
    pub project_id: Option<ProjectId>,           // new
    pub parent_run_id: Option<RunId>,            // new: the run that started this one
    pub owner: Option<Principal>,                // was Option<Owner>
}

/// A stored resource. Replaces "the owner of a resource is the owner of its newest
/// thread".
pub struct Resource {
    pub tenant_id: TenantId,
    pub id: ResourceId,
    pub owner: Option<Principal>,
    pub created_at: Timestamp,
}
```

### Storage traits

Every method of `ThreadStore`, `RunStore`, `VectorStore`, `BlobStore` and the future
knowledge stores takes the tenant (or a `Scope` for listings) as its first argument:

```rust
#[async_trait]
pub trait ThreadStore: Send + Sync {
    async fn create_thread(&self, thread: &Thread) -> Result<()>;   // key from the record
    async fn get_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<Option<Thread>>;
    async fn list_threads(&self, scope: &Scope, filter: &ThreadFilter, page: &PageRequest)
        -> Result<Page<Thread>>;
    async fn delete_thread(&self, tenant: &TenantId, id: &ThreadId) -> Result<()>;
    async fn append_messages(&self, tenant: &TenantId, thread: &ThreadId, messages: &[Message])
        -> Result<()>;
    async fn list_messages(&self, tenant: &TenantId, thread: &ThreadId, page: &PageRequest)
        -> Result<Page<Message>>;
    async fn put_resource(&self, resource: &Resource) -> Result<()>;
    async fn get_resource(&self, tenant: &TenantId, owner: Option<&Principal>, id: &ResourceId)
        -> Result<Option<Resource>>;
}

/// Filters for `list_threads`. All fields optional; none means every thread in scope.
pub struct ThreadFilter {
    pub resource_id: Option<ResourceId>,
    pub owner: Option<Principal>,
    pub root_id: Option<ThreadId>,
}
```

Contract additions (checked by `krusta_testkit`):

- A record written under tenant A is never returned, listed, updated or deleted through
  tenant B, even with the same id. The suite writes the same ids into two tenants.
- `create_thread` fails with `conflict` only when the id exists in the same tenant.
- `Cache` and `Queue` keys and queue names are prefixed with the tenant by `krusta-core`
  helpers, never by application code.
- Trace spans carry `krusta.tenant.id` (and `krusta.project.id` when set); trace reads
  filter by it before any other rule.

The server code that handles requests does not call the traits directly. It gets a
handle bound to the caller's tenant, so a route cannot name another tenant:

```rust
/// A store handle bound to one tenant. Built only from an authenticated `Caller`.
pub struct Scoped<'a, S: ?Sized> { store: &'a S, tenant: TenantId }

impl ServerState {
    pub fn scoped(&self, caller: &Caller) -> Scoped<'_, dyn Store>;
}
```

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
    Source { source_id: SourceId, revision: Option<String> },
    Project { project_id: ProjectId },
    Tenant,
    #[serde(other)]
    Unknown,
}

/// A list of scopes that the `Authorizer` approved for one caller. Its constructor is
/// private to the authorizing module, so a search can only run on approved scopes.
pub struct AuthorizedScopes { tenant_id: TenantId, scopes: Vec<KnowledgeScope> }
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
    async fn check(&self, caller: &Caller, action: Action, target: &Target) -> Result<Decision>;
    /// The knowledge scopes `caller` may read in this request.
    async fn knowledge_scopes(&self, caller: &Caller, wanted: &[KnowledgeScope])
        -> Result<AuthorizedScopes>;
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Decision { Allow, Deny, #[serde(other)] Unknown }
```

- Two questions, two places: "is this record in the caller's tenant?" is answered by the
  key; "may this principal do this action on it?" by the `Authorizer`.
- The default is `OwnerOnly`: exactly the current RFC 0006 rules (only the owner reads;
  others get the same answer as for an unknown id). Apps that configure nothing see no
  change.
- Phase 6 ships `ProjectRoles` with the built-in roles `owner`, `member`, `approver` and
  `viewer`, and apps may plug their own implementation.
- An `Agent` principal is allowed only what both the agent's policy and its
  `on_behalf_of` principal allow.
- The protected actions of RFC 0010 still need a person whatever the `Authorizer` says.
  A role never turns an agent into an approver.

### Budgets, limits, keys and audit

- **Budgets form a tree.** A `Budget` (tokens, cost, time, concurrent runs) may be set on
  the tenant, the project and the run. A run never exceeds its project's remaining budget,
  which never exceeds the tenant's; a subthread gets a share of its parent's. This is the
  organisation-wide ceiling RFC 0010 leaves open.
- **Limits per tenant.** Request rate, concurrent runs and queue depth are limited per
  tenant, and work is taken from queues fairly across tenants. A full queue answers
  `rate_limited` with a retry hint right away instead of accepting work it cannot start.
- **Provider keys.** A model provider key is resolved by project, then tenant, then app.
  Agents and tools receive a secret reference, never the value.
- **Krusta API keys** belong to one tenant (optionally one project) and act as a service
  account with roles.
- **Idempotency.** Idempotency keys for creating runs are unique per tenant.
- **Audit.** An append-only `AuditEvent { tenant_id, principal, action, target, decision,
  at }` records approvals, promotions, project moves, policy changes and denied accesses,
  through an `AuditSink` trait (Phase 4).

### Each layer

| Layer | Tenants | Who builds the `Caller` | What the developer writes |
|---|---|---|---|
| Embedded SDK (an `Agent` in code, tests) | One: `default` | Nobody: `Scope::local()` | Nothing new |
| `krusta dev` and Studio | One: `default` | No auth | Nothing new |
| `krusta-server` | One or many (`TenancyMode::Single` default, or `Multi`) | The app's `Authenticator` | An authenticator that also returns the tenant |
| `krusta-laravel` | One per app team, or one | `LaravelAuth`: user, and the relation that is the tenant | One line naming that relation |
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
let scope = Scope::tenant(TenantId::try_from("acme")?).with_project(project_id);
let out = agent.generate("How do I reset my password?", GenerateOptions::in_scope(scope)).await?;
```

On a server, `TenancyMode::Multi` plus an authenticator that returns the tenant is all
there is. Agent, tool and workflow code is the same in both modes; tools read the scope
from `ToolContext` only if they need it.

Moving up is a data change, not a schema change: in single-tenant mode every record is
written with `tenant_id = 'default'`, and switching to multi-tenant mode keeps them in
that tenant (which an operator may rename to the first customer). Projects stay optional
forever. The `/v1` routes are the same in both modes, because the tenant comes from the
credential and not from the URL.

The cost when unused is one short column in every row and in front of every index, always
with the same value.

### Impact on other RFCs and order of work

| RFC | Change | When |
|---|---|---|
| 0001 | New wire types; `Owner` becomes `Principal`; `tenant_id` on stored records | With the types PR |
| 0003 (Accepted) | Storage traits take the tenant; `Cache`/`Queue` prefixes; isolation suite | Its own PR before the storage code |
| 0006 (Accepted) | Ownership: tenant in the key, ids unique per tenant, stored resources, traces filtered by tenant, `Caller` from the `Authenticator`, `TenancyMode` | Its own PR before the server code |
| 0007 (Accepted) | `LaravelAuth` names the tenant relation | Additive, its own PR |
| 0010 (Accepted) | Task in a project, repository as a `Source`, stages as subthreads, `approver` role together with the forge check, tenant budget ceiling | Its own PR when the factory code starts |

Order of PRs, each small and with a test that fails without it:

1. This RFC, then the RFC 0003 and RFC 0006 changes.
2. Types in `krusta-core`: ids, `Scope`, `Principal`, `Caller`, `Resource`, docs and
   doctests, no logic.
3. Storage traits with the tenant, the isolation suite in `krusta-testkit`, the in-memory
   backend.
4. One PR per backend (SQLite, Postgres, Redis, Cloudflare D1, Laravel) with its
   migration. Existing rows go to the tenant recorded in their owner, or `default`.
5. Server: `Caller` from the `Authenticator`, `TenancyMode`, the `Scoped` handle, stored
   resources, per-tenant limits.
6. Subthreads: `Thread.parent`, `Run.parent_run_id`, listing by tree.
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
  easy to forge from input. Tenant and scope are fixed columns and searches take
  `AuthorizedScopes`.
- **Tenant in the URL (`/v1/tenants/{id}/...`).** Rejected: it lets a client choose the
  tenant and doubles every route. The credential decides; administration routes for
  operators can come later.

## Open questions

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
