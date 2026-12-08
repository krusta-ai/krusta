# Changelog

All notable changes to Krusta. All workspace crates share one version. Entries are written
from merged pull requests, grouped by their `type:*` label, breaking changes first
(see [docs/contributing/library-policy.md](docs/contributing/library-policy.md#releases)).

## 0.1.0-alpha.1 - Unreleased

The first pre-release. It closes Phase 1 (SDK core): a useful agent runs locally, with a
playground, traces and a sandbox. It ships the `Agent` runtime with tools (`#[tool]`),
streaming, structured output and tool approval; model providers over `rig-core` (Anthropic,
OpenAI, Gemini, Ollama, Microsoft Foundry and Cloudflare); an MCP client; message history
memory; and storage backends for SQLite, Postgres (with pgvector), Redis and Cloudflare D1,
R2 and Vectorize, all checked by shared conformance suites. Apps are served by the Axum HTTP
API `v1` with resumable Server-Sent Events, authentication and tenant-scoped ownership,
described by an OpenAPI spec with Rust and TypeScript clients, and are created, run and built
with the `krusta` CLI and inspected in Studio.

It also carries the first pieces of the later phases, as previews: Observe (a `TraceStore`
for memory, SQLite and Postgres, with trace and span queries and aggregations over the HTTP
API, the clients and `krusta traces`), the run journal and the recovery of runs whose worker
died, an audit log, datasets, experiments, scores, scorers and evals (`krusta-evals`) with
online scoring, annotation queues, `krusta observe mcp` (an MCP server over the trace store),
`krusta studio` (Studio on its own, against remote servers) and a Docker image. These
previews are incomplete and their API will change in the next pre-releases.

Pre-releases may break anything: depend on `krusta = "=0.1.0-alpha.1"`.

### Breaking changes

- krusta-server: read traces from a `TraceStore`: `MemoryTraces`, `TraceQuery`, `ServerBuilder::traces` and `ServerState::traces` are replaced by `MemoryTraceStore`, `StoreExporter`, `ServerBuilder::trace_store` and `ServerState::trace_store`, and `GET /v1/traces?agent_id=` matches the root span only (#760)
- krusta-client: `list_traces` takes a `SpanFilter` instead of an optional agent id (#768)
- krusta-core: `RunStore::list_lapsed_claims` takes a `LapsedCursor`, so recovery pages past runs it cannot restart (#740)
- krusta-core: ThreadStore and RunStore take the tenant (#583); VectorStore and BlobStore take the tenant (#587)
- krusta-core: record owners as principals and give requests a caller (#578)
- krusta-core: add ToolEffect and a ToolSpec constructor (#572); add the tool policy types and two error codes (#574)
- krusta-core: add TraceId and SpanId newtypes (#307); add an Unknown fallback to RunTarget (#297); make AppConfig.agents private behind an accessor (#303)
- krusta-agent: suspend runs for tool approval and resume them (#509); take an AgentId in Agent::builder and non-zero limits (#324)
- krusta-model-rig: validate secrets and deployment names with newtypes (#325); validate embedding dimensions once in RigEmbedding::new (#672)
- krusta-core: BlobStore takes a BlobKey instead of raw strings (#691)
- krusta-server: reject a zero MemoryTraces capacity instead of clamping it (#657)
- krusta-client: validate the bearer token in with_token (#665)
- krusta-sandbox: share exit codes with the scripts and simplify tool inputs (#288); mark growing public types #[non_exhaustive] (#301)
- krusta-mcp: type skip reasons and take OS strings for stdio (#299)
- krusta-cloudflare: bound response bodies, validate the account id and map Vectorize errors by identifier (#308); make store constructors consistent (#316); reject a zero mutation wait in VectorizeStore (#682); keep R2 files and Vectorize indexes per tenant (#645)

### Features

- krusta-core: workspace, wire types, errors, connector traits, in-memory backends and conformance suites (#1)
- krusta-core: tenancy and identity types (#571); tenant prefixes for Cache and Queue, and resource methods (#588)
- krusta-core: run journal types (#575), flow control and run pause types (#581), step and agent version events (#579), agent_version, usage_through_seq and pause on Run (#586)
- krusta-core: queued-run records and conditional run writes in RunStore (#342); blob and unknown media sources, rejected in input (#582)
- krusta-core: sample traces by ratio, rule or custom closure (#510); RunEvent::Usage with per-call usage, kept when a run is cancelled (#211)
- krusta-core: let an approval resume provide a tool call's result (#518)
- krusta-core: run claim types (WorkerId, ClaimTtl, Fence, RunClaim, ClaimOutcome) and RunStore claim methods that answer unsupported by default (#648), implemented by MemoryStore with a conformance suite (#687); lapsed claims and named leases for run recovery (#699)
- krusta-core: append-only audit events and AuditSink (#707)
- krusta-core: Observe query types and the `TraceStore` trait (#721); `MemoryTraceStore`, `StoreExporter` and the trace store suite (#728); observability events and the `EventExporter` trait (#737)
- krusta-core: run journal methods on `RunStore` (#688), kept in `MemoryStore` (#750); `journal_seq` and `state_version` on `Checkpoint` (#755)
- krusta-core: score types and the `Scorer` trait (#723); score records, feedback requests and score ids (#787); `ScoreStore` with a memory backend and suite (#796); the score observe event (#808); the score aggregation query and `ScoreStore::score_stats` (#850), answered by the memory store, with a stats suite (#853)
- krusta-core: dataset types (#738) and `DatasetStore` with a memory backend (#749)
- krusta-core: experiments: the `mock_failed` error code (#813), `MockSet` and item failure types (#814), tool mocks and the experiment item on runs (#815), experiment records, item results and comparisons (#818, #820), `ExperimentStore` with a suite and memory backend (#819)
- krusta-core: online scoring types (#833), filters and run sampling (#834) and hand-off types (#836); annotation queue types and store methods (#843), kept in the memory score store (#844), with reads of one entry (#847)
- krusta-agent: Agent, tool loop, streaming and structured output (#204); trace spans (#214), usage events (#215) and the trace id in AgentOutput (#519)
- krusta-agent: generate_as with a fallback for invalid output (#504), a separate structuring model (#524), a choice of schema mode (#529), a final_answer tool (#543) and stream_as with partial answers (#551)
- krusta-agent: pass the request context, agent id and a cancellation token to tools (#523)
- krusta-agent: check tool arguments (`Tool::check_input`, `TypedTool::validate`) before a run suspends for approval, so a malformed call goes back to the model instead of a person (#684)
- krusta-agent: record and announce the trace of each run segment (#793); serve tool calls from mocks in experiment runs (#816); hand completed runs to online scoring (#837)
- krusta-macros: the #[tool] attribute (#189)
- krusta-model-rig: model providers over rig-core: Anthropic, OpenAI, Gemini, Ollama, Microsoft Foundry and Cloudflare (#2); providers::from_env(&ModelInfo) (#208)
- krusta-mcp: MCP servers as agent tools (#190)
- krusta-tools: the http_fetch (#501) and ask_user (#527) built-in tools
- krusta-evals: a new crate (feature `evals`): the LLM judge, pipeline scorers and run preparation (#734), deterministic checks and text scorers (#741), LLM-judge and tool scorers (#746, #747) and evals that run under `cargo test` (#752); experiment targets, hooks and observers (#823), run in memory (#824) or from the stores (#825), with agent and scorer targets (#826); the online scoring worker (#838)
- krusta-memory: message history for agents (#196)
- krusta-sandbox: code execution and workspace file tools (#203)
- krusta-otlp: export traces over OTLP/HTTP (#500)
- Storage backends: Postgres, Redis, Cloudflare and Daytona (#3); SQLite Store (#194); tenant-keyed tables with migrations for SQLite (#590) and Postgres (#594, #595); queued-run records and transition_run for SQLite, Postgres, Redis, D1 and Laravel (#478, #479, #480, #481, #482); tenant-keyed records with migrations for Redis (#639) and D1 (#638); run claims and recovery leases for SQLite (#702) and Postgres (#703)
- Storage: `TraceStore` for SQLite (#736) and Postgres (#743), aggregated in SQL (#753, #757); the run journal for SQLite (#758), Postgres (#761), Redis (#766) and Laravel (#769); run claims and recovery leases for Redis (#717) and Laravel (#745); dataset (#754, #756), score (#803, #805) and experiment (#821, #822) stores and annotation queues (#845, #846) for SQLite and Postgres; score aggregation in SQL for SQLite and Postgres (#857)
- krusta-server: HTTP API v1 with resumable SSE, auth and custom routes (#195); list runs with their suspension (#216); TenancyMode, with Multi taking the tenant from the authenticator (#596); Scoped, a store handle bound to the caller's tenant (#626); the live-run table keyed by tenant and run id (#668)
- krusta-agent, krusta-server: spans tagged with the tenant, and trace reads filtered by it (#650)
- krusta-server: Authenticator::authenticate_parts (#331), ServerBuilder::require_store (#333), store_pending, start_stored and StoredRunGuard (#486), conditional cancel of queued runs (#491), spawned run tasks inside the caller's span (#497)
- krusta-server: claim stored runs, renew the claim and fence their writes (#712); restart runs whose worker died, with an elected leader (#726); record approvals and denied accesses in the audit log (#725)
- krusta-server: trace query, span query and aggregate routes (#765); dataset CRUD, items, versions and history (#759) and snapshot export and import (#767); feedback and score routes (#806) and `PUT /v1/scores/{id}` (#849); annotation queues (#848)
- krusta-server: experiments: start them (#830), read, cancel, delete and compare them (#827), stream their results over SSE (#831), end those whose server stopped (#829) and fail their lapsed runs instead of restarting them (#817); registered scorers at `GET /v1/scorers` (#835), including agents' online scorers (#839)
- krusta-client and TypeScript client: HTTP API v1 clients and contract tests (#210)
- krusta-client: dataset (#763), trace query and aggregate (#768), feedback and score (#807) and experiment calls, with experiment results followed over SSE (#832)
- TypeScript client: trace query, span query and aggregate calls (#768)
- krusta-cli: krusta dev and krusta build (#192); krusta new with basic, mcp and daytona templates (#213)
- krusta-cli: `krusta studio` serves Studio on its own for remote servers (#727); `krusta traces list`, `get`, `query` and `aggregate` (#770); `krusta observe mcp`, the Observe MCP server (#785)
- krusta-studio: Studio v0, a Vite SPA embedded in the binary under /studio (#193), with the approved design on every screen (#253)
- krusta-studio: serve under any base path, call remote servers and load assets from a CDN (#716)
- krusta: re-export serde, serde_json and schemars (#305)
- krusta-laravel: provider, callers and errors (#322), LaravelStore on the app's database connection (#335), the HTTP API v1 mounted with Laravel's auth (#397), agents on the app's queue workers (#493), LaravelStore keyed by tenant, with a migration (#683), and KrustaUser naming the tenant of the caller (#686)
- clients/chat: Inertia chat components for React, Vue and Svelte (#300)
- templates: a Laravel Rust starter kit with an agent and chat (#485), queued runs on its worker (#496), and approval before its agent sends feedback (#517)
- Deploy: a multi-arch Docker image that runs `krusta studio`, with Docker and Cloudflare Containers guides (#735)
- xtask: semver and feature checks (#476), `cargo xtask metrics` (#489), Krusta lints for blocking I/O in async code and Send + Sync (#495)

### Fixes

- krusta-core: report corrupt cached JSON as backend, not invalid_input (#291); Queue leases are matched on their queue name too (#591); ProviderName accepts OpenTelemetry provider names (#642); the id and BlobKey schemas reject what TryFrom rejects (#652)
- krusta-core: refuse journal records a store cannot keep as given (#786); hash JSON numbers that fit no Rust number type by their text (#789); refuse unknown fields in trace query requests (#811)
- krusta: re-export the cancel, factory, journal, limits and policy modules (#646) and the claim module (#698)
- krusta-agent: wrap non-object output schemas sent as output_schema (#558); reject input with lost content before the first model call (#673)
- krusta-macros: report an error instead of panicking on a bad struct name (#659)
- krusta-model-rig: fixes from review (#5); reject empty API keys from environment variables (#287); time and cap unary provider HTTP calls (#660); report unusable embedding replies as model errors (#670)
- krusta-server: map bad path ids to the invalid_input error envelope (#260); reject zero stream settings in build() instead of clamping (#262); fix bind error codes, signal task lifetime and validation order (#267); scope resource ids by owner instead of first use (#548); answer a wrong method with the API error envelope (#647); page MemoryTraces with a keyset cursor (#654); return the agent's start error when storing the failed run fails (#640)
- krusta-client: treat only API not-found responses as absence (#259); set connect, request and stream idle timeouts (#398); cap response bodies and SSE event size (#477)
- krusta-cli: apply the 1 MiB and UTF-8 checks to instructions files (#264); use backend error codes for toolchain failures and accept --help (#294); keep blocking calls out of async fn in the app templates (#296); keep traces in memory under krusta dev (#506); stop documenting the krusta binary (#475); refuse app names Cargo forbids as binary names (#666); stop the app with SIGTERM before SIGKILL in krusta dev (#662); `krusta new` depends on the released krusta version, with `--krusta-git` and `--krusta-path` for other sources (#689)
- krusta-studio: read embedded files on the blocking pool (#254); access token text, message events and no retries on client errors (#207, #209); follow the cursor past short trace pages (#336)
- krusta-studio, krusta-cli: say in the terminal when the Studio UI is missing, and fail the build without it under `KRUSTA_STUDIO_REQUIRE_UI=1` (#812)
- Storage: report corrupt stored data as backend errors (#311); delete Redis threads atomically in one script (#265); report malformed connection URLs as invalid_input (#667); bound Postgres statements on pools from connect_pool with a timeout (#653); report pool, response and busy timeouts as timeout (#663)
- Storage: report database timeouts as timeout in krusta-laravel (#801) and in Postgres transactional writes (#810)
- krusta-cloudflare: set request and connect timeouts on the HTTP client (#256); read R2 object bodies with a size cap (#681)
- krusta-cloudflare: keep Vectorize dot-product scores as they are (#733)
- krusta-daytona: pass the live conformance run (#205); delete the exec session even when the call is cancelled (#261); report a malformed sandbox id from Daytona as backend (#321); delete the sandbox when a create call is dropped (#641); set a connect timeout and reject zero timeouts and bad URLs (#651); percent-encode ids from Daytona in URL paths (#656)
- krusta-mcp: enable the axum features its HTTP tests use (#343)
- krusta-testkit: create vector suite indexes with 32 dimensions (#567)
- krusta-testkit: re-read vector writes for eventually consistent backends (#704)
- krusta-laravel: answer caller resolution failures in forward with a 500 (#644)
- clients/chat: show every pending call of a tool approval (#514)
- Examples: give the daytona-sandbox terminal approver a time limit (#671)
- Wire format, Run invariants and forwarding impls (#6)

### Performance

- krusta-agent: stop deep-cloning the conversation on every step (#309)
- krusta-model-rig: move provider responses into Krusta types instead of cloning (#289)
- krusta-server: summarize traces at export time instead of under the list lock (#292)
- Storage: keyset queries and shared cursor helpers (#313); close SQLite connections off the async runtime (#263)

### Security

- krusta-server: listing pages (traces, trace queries, threads by resource) are filled, so a cursor only continues after an item the caller was given and a page is short only when it is the last one (#854)
- krusta-server: trim API tokens before hashing and reject non-header tokens (#258); scope stored runs (#283) and threads, messages and traces (#315) to their owner
- krusta-postgres: parse sslmode properly and set pool timeouts (#270)

### Documentation

- RFCs 0001 to 0007 and 0010 to 0012, kept in line with the code (#185, #186, #187, #206, #285, #304, #306, #334, #484, #487, #488, #498, #499, #511, #513, #525, #528, #530, #544, #545, #546, #549, #557, #559, #568, #573, #598, #655, #694, #852)
- RFCs 0013 to 0018: the Observe store and trace queries (0013, #710, #809), the span model and trace context (0014, #715), observability event export (0015, #722), scorers and evals (0016, #713), datasets, experiments, online scoring and feedback (0017, #714, #790, #842) and the Studio API (0018, #729, #730); RFC 0006 reads traces through the `TraceStore` (#719)
- krusta-server: unknown routes under /v1 answer route_not_found, so clients tell them apart from a missing resource (#310)
- krusta-core: VectorStore backends may reject Or and Not filters with unsupported (#330); connector docs brought up to date (#664)
- krusta-core: `StepRecord` documented as a store-only record, with a `check_finish_step` example (#794)
- Public roadmap (#188), contributor guide, labels and issue templates (#217), rules from recurring audit findings (#268), versioning policy for 0.1.0-alpha.N (#344)
- Examples: support bot, MCP agent and Daytona sandbox (#508, #526); Laravel Cloud deploy guide for the starter kit (#503)

### Other

- Storage: shared stored-id decoding and overfetch paging in krusta-core (#674)
- Errors keep their sources and use one constructor per code across crates (#286, #332, #339, #483, #669)
- krusta-core: AppManifest is validated when parsed (#295); backends implement Debug (#293)
- krusta-core: journal paging, cursor and error helpers shared between backends (#802)
- krusta-agent: AgentStream is a FusedStream, AgentBuilder is Clone and AgentInput collects from messages (#284)
- Examples: ResourceId for ticket customers and Send + Sync assertions (#680)
- krusta-server: typed run state instead of boolean flags (#337); storage helper cleanup (#269); krusta-cli cleanup (#323)
- Conformance suites for model providers and embeddings (#298), checks for the queue, vector and blob contract rules they skipped (#661) and failures that name the backend call (#649); compile-time Send + Sync assertions for shared handles (#314, #345, #675); tests for stopping MCP child processes (#677) and for LaravelStore on tables migrated by krusta-postgres (#692)
- CI: every crate checked at its declared rust-version (#520); OpenAPI lint (#255); quality gate fails on formatted error sources (#490); dependency updates (#505)
