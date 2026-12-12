# RFC 0017: Datasets, experiments, online scoring and feedback

- Status: Proposed
- Phase: 3
- Issues: #708 (this RFC), #66, #67, #445, #65, #58

## Summary

RFC 0016 says how one output gets a score: a `Scorer` reads a `ScoreInput` and returns a
`ScoreResult`. This RFC says where outputs and scores come from and where they are kept.

- **Datasets are versioned.** A dataset is a list of items (input, optional ground truth,
  optional tool mocks). Every write to a dataset creates a new dataset version, and every
  item keeps its history, so an experiment that pinned version 7 reads the same items next
  year. Deleting an item hides it from later versions; purging it removes its history.
- **An experiment runs one target over one dataset version** and scores every output.
  The target is an agent, a workflow (Phase 4) or a scorer (to calibrate a judge against
  human labels). Experiments are compared against a baseline, item by item.
- **Tool mocks make experiments safe.** An item can carry the outputs of the tools its run
  will call. A tool that has a mock never runs; a tool without one runs or fails the item,
  as the experiment's `unmocked_tool_policy` says.
- **Every score is one `ScoreRecord`**, whatever produced it: an experiment, online
  scoring of sampled production runs, a user's feedback through the API, or a reviewer in
  an annotation queue. One record type means one table, one query and one export event.
- **Online scoring is sampled from the trace id**, after the run, off its path: the run
  never waits for a scorer, and two scorers at the same rate score the same runs.
- **Three store traits** (`DatasetStore`, `ExperimentStore`, `ScoreStore`), each per
  tenant (RFC 0011), with a conformance suite in `krusta-testkit`, memory, SQLite and
  Postgres backends, and `/v1` routes.

## Motivation

- **Evals need fixed inputs.** A score only means something next to the score of the
  previous version on the same inputs. Inputs copied by hand into test files drift, and
  production traces, the best source of real inputs, cannot be reused today.
- **Datasets change, experiments must not.** Someone fixes a ground truth or adds items
  after an experiment ran. Without versions, re-reading the experiment shows results for
  items it never saw, and two experiments a week apart cannot be compared.
- **Agents with side effects cannot run against datasets.** Running a support agent over
  200 recorded conversations would issue 200 refunds. The tools must be served from
  recorded outputs, and a call nobody recorded must be caught before it runs.
- **Scores come from four places** (offline experiments, online sampling, end users,
  reviewers) and are read in the same places (the trace view, dashboards, exporters). Five
  issues written one at a time would give four score shapes.
- **Online scoring must not slow or break runs.** A judge call takes seconds and fails
  sometimes; neither may reach the user's response.

## Design (complete types)

The sketches leave out derives unless they matter. Every wire type derives `Debug`,
`Clone`, `Serialize`, `Deserialize` and `JsonSchema` (rules 17 and 35), uses `snake_case`,
carries integers that fit in 53 bits and timestamps as integer milliseconds
(`Timestamp`). Enums the server sends back have a `#[serde(other)] Unknown` variant
(rule 19); request-only enums (`EligibilityFilter`, `FeedbackValue`, `AnswerValue`,
`ScoreDimension`, `ScoreMeasure`) have none, on purpose, as in RFC 0013: an unknown filter or measure is
`invalid_input`, never a filter that matches nothing. Every `Unknown` read back from
storage fails closed: it is shown as it is, and acting on it (running an `Unknown`
target, reviewing an entry in an `Unknown` status, using an `Unknown` policy) answers
`unsupported` unless the type says otherwise below. An `Unknown` in a request body or a
write (a newer client talking to an older server) is `invalid_input` and nothing is
written, so a variant this version cannot read is never stored as `unknown` and lost. Every free-text field has a cap: names 1 to
200 characters, descriptions, comments, labels and reasons at most 4096, and lists at
most 100 entries unless stated; above that, `invalid_input`.
Arbitrary JSON (`input`, `ground_truth`, `output`, `metadata`) is `serde_json::Value` or
`Map<String, Value>`.

Where the types live:

| Module or crate | Contents |
|---|---|
| `krusta_core::score` (RFC 0016) | `ScorerName`, `ScoreValue`, `Score`, `ScoreResult`, `ScoreInput`, `Scorer` |
| `krusta_core::dataset` | datasets, items, versions, tool mocks, snapshots |
| `krusta_core::experiment` | experiments, item results, events, comparison |
| `krusta_core::feedback` | `ScoreRecord`, its source and target, annotation queues |
| `krusta_core::online` | online scoring config, eligibility filters |
| `krusta_core::connector::{dataset, experiment, score}` | the three store traits |
| `krusta-evals` (RFC 0016) | the experiment runner, the online scoring worker |
| `krusta-memory`, `krusta-sqlite`, `krusta-postgres` | backends |
| `krusta-server` | `/v1` routes; `krusta-client` and Studio use them |

### Ids

```rust
// krusta_core::id, with define_id! (validated, prefixed when generated)
define_id!(DatasetId, "dataset id", "ds");
define_id!(DatasetItemId, "dataset item id", "dsi");
define_id!(ExperimentId, "experiment id", "exp");
define_id!(ScoreId, "score id", "sc");
define_id!(AnnotationQueueId, "annotation queue id", "aq");

// krusta_core::id, with define_name! (same rules as ToolName: 1 to 64, A-Z a-z 0-9 _ -)
define_name!(DatasetName, "dataset name", ...);
```

Names are unique per tenant; ids are what other records reference, so renaming a dataset
breaks nothing.

### Datasets (`krusta_core::dataset`, #66)

#### Versions

```rust
/// Version of a dataset: 1 for the first write, then one more for every write
/// (an item added, changed or deleted; a batch is one write; a purge creates none). Built with
/// `TryFrom<u64>`; 0 is invalid. At most 2^53 - 1, like every wire integer.
pub struct DatasetVersion(u64);
```

A dataset at version *N* holds, for every item, its latest revision written at a version
at most *N*, unless that revision is a deletion. Reading a version is therefore a query
over item revisions, not a copy: writing one item to a 10 000-item dataset stores one
revision.

#### Dataset

```rust
/// A named, versioned list of items in one tenant.
#[non_exhaustive]
pub struct Dataset {
    pub tenant_id: TenantId,
    pub id: DatasetId,
    pub name: DatasetName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// JSON Schema that every item's `input` must match, checked on every write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    /// JSON Schema that every item's `ground_truth` must match when it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth_schema: Option<Value>,
    /// Version after the latest write. `None` for a dataset with no write yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_version: Option<DatasetVersion>,
    /// Items at `latest_version`.
    pub item_count: u64,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}
```

Changing `input_schema` or `ground_truth_schema` does not check items already stored, and
does not create a version; the next write of an item checks it against the new schema.
Checking a schema needs a JSON Schema validator, which is a new dependency (open
question 1). Until one is approved, setting a schema answers `unsupported`.

#### Items

```rust
/// One item of a dataset, as of one version.
#[non_exhaustive]
pub struct DatasetItem {
    pub id: DatasetItemId,
    pub dataset_id: DatasetId,
    /// Version at which this revision was written.
    pub version: DatasetVersion,
    /// What the target receives. For an agent: a string (one user message), or an
    /// array of `Message` (a conversation, the last one from the user).
    pub input: Value,
    /// The expected answer, given to scorers as `ScoreInput::expected`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ground_truth: Option<Value>,
    /// Outputs of the tools the target will call (#445).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_mocks: Vec<ToolMock>,
    /// Overrides the experiment's policy for calls without a mock.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unmocked_tool_policy: Option<UnmockedToolPolicy>,
    /// Scorers that score this item. Empty: every scorer of the experiment. A name the
    /// experiment does not have is recorded as `not_scorable` with reason
    /// "scorer not in experiment" for that item (checked per item, no pre-scan).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scorers: Vec<ScorerName>,
    /// Where the item came from.
    pub source: ItemSource,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    pub created_at: Timestamp,
}

/// Where an item came from.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemSource {
    /// Written through the API or the SDK.
    Manual,
    /// Copied from a stored trace ("add to dataset").
    Trace { trace_id: TraceId, #[serde(default, skip_serializing_if = "Option::is_none")] span_id: Option<SpanId> },
    /// Imported from a file (CSV, JSON, JSON Lines, a snapshot).
    Import { #[serde(default, skip_serializing_if = "Option::is_none")] file_name: Option<String> },
    #[serde(other)]
    Unknown,
}

/// One revision in an item's history.
#[non_exhaustive]
pub struct ItemRevision {
    pub version: DatasetVersion,
    pub change: ItemChange,
    /// The item as written; `None` for a deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<DatasetItem>,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemChange { Created, Updated, Deleted, #[serde(other)] Unknown }

/// The fields a caller writes; the store sets the id (when absent), the version and the
/// timestamps.
#[non_exhaustive]
pub struct NewItem {
    /// Present to update an item, absent to create one.
    pub id: Option<DatasetItemId>,
    pub input: Value,
    pub ground_truth: Option<Value>,
    pub tool_mocks: Vec<ToolMock>,
    pub unmocked_tool_policy: Option<UnmockedToolPolicy>,
    pub scorers: Vec<ScorerName>,
    pub source: ItemSource,
    pub metadata: Map<String, Value>,
}
```

Delete and purge differ on purpose:

- **Delete** writes a `Deleted` revision. Earlier versions still contain the item, so
  experiments that pinned them stay reproducible.
- **Purge** removes every revision of the item (personal data copied from a trace, a
  legal request), its results in every experiment of the dataset and their scores,
  since outputs and judge reasons may quote the input. Versions that contained it no
  longer do, and `item_count` drops by one if the item was present at the latest
  version. Purge does not create a version: it rewrites history, which is the point.
  The audit event of #541 records it.

  The route `POST /datasets/{id}/items/{item}/purge` runs these steps, each idempotent:

  1. If an experiment of the dataset is `Pending` or `Running`, answer `conflict`
     ("experiments running"); nothing changed.
  2. `DatasetStore::hide_item`: the item disappears from every version and every read
     at once, so no experiment created from now on can see it (runners write the
     experiment record before reading items). Its revisions stay, content included,
     until step 6.
  3. Check again for a `Pending` or `Running` experiment (one created between steps 1
     and 2 may hold the item in memory). If there is one, answer `conflict` ("purge
     started, call again when experiments end"); the item is hidden and nothing is lost.
  4. Delete the item's scores (`ScoreStore::delete_item_scores`) for the dataset's
     experiments, listed with `list_experiments`, in chunks of 1000.
  5. `ExperimentStore::purge_item_results` deletes the results' content and keeps only
     a tombstone with their run trace ids, which it returns on this and every later
     call.
  6. `DatasetStore::purge_item` removes the revisions and returns the source trace ids
     (`ItemSource::Trace`) they held, deduplicated.
  7. `ExperimentStore::drop_purge_tombstones` removes the tombstones. A failure here is
     logged and does not fail the call, which still answers 200 with both lists: a
     leftover tombstone holds only trace ids, and the next purge of the item drops it.

  The response lists both sets of trace ids (each capped at 10 000, with `truncated`),
  so an operator can delete those traces too; they otherwise follow trace retention
  (RFC 0013). Until step 6 succeeds, a call again re-runs every step and still finds
  the revisions and the tombstones, so a purge that stopped half-way loses no trace id;
  route tests make step 6 fail after step 5, and step 7 fail, and check the HTTP bodies. A call after a finished purge finds nothing and returns empty
  lists. Traces whose
  `TraceSummary.run_ids` is incomplete (RFC 0013 keeps at most 64) are not involved:
  purge reads results, not traces.

#### Snapshots, import and export

```rust
/// The only snapshot format: serialized as the string `krusta.dataset`.
pub enum SnapshotFormat { #[serde(rename = "krusta.dataset")] KrustaDataset }

/// A dataset at one version, as one file. JSON Lines: the first line is the header,
/// then one `DatasetItem` per line, ordered by item id
/// (byte order, the `Ord` of `DatasetItemId`).
#[non_exhaustive]
pub struct SnapshotHeader {
    /// Lets a reader reject other files early.
    pub format: SnapshotFormat,
    /// 1. A reader rejects higher versions with `invalid_input`.
    pub format_version: u32,
    pub dataset: Dataset,
    pub version: DatasetVersion,
    pub item_count: u64,
}

/// Reads and writes snapshots.
pub struct Snapshot;

impl Snapshot {
    /// Writes the header and items to `out`, one line each.
    pub fn write(header: &SnapshotHeader, items: impl IntoIterator<Item = DatasetItem>, out: impl std::io::Write) -> Result<()>;
    /// Reads the header, then returns an iterator over the items that checks each line
    /// (at most 1 MiB) and, at the end, that exactly `item_count` items followed.
    pub fn read<R: std::io::BufRead>(input: R) -> Result<(SnapshotHeader, SnapshotItems<R>)>;
}
```

Import ignores the tenant, dataset id and versions in the file: items are written into
the caller's tenant and dataset (which must have no version yet, see `import_items`) as
version 1, keeping their item ids; two items with the same id are `invalid_input`.

Limits, measured on the serialized `DatasetItem` (one snapshot line) so that every
export can be imported again: one item is at most 1 MiB; a dataset holds at most 100 000
items and 256 MiB of serialized items at its latest version (`write_items` and
`import_items` answer `invalid_input` above either). A snapshot line is read with a
1 MiB cap; the serialized `Dataset` (the header's largest part: schemas and metadata)
is at most 256 KiB, checked by `create_dataset` and `update_dataset` with
`invalid_input`; and an import body is capped at 256 MiB + 256 KiB + 64 KiB for the rest
of the header + 100 001 bytes of line breaks, so a dataset at its limits exports and imports again (the suite does exactly
that). An HTTP batch write body is at most 64 MiB. Large inputs (files, images) are stored by reference in the `BlobStore`,
as RFC 0012's content by reference.

Snapshots are the export format and an import format: `import_items` writes all items
of one snapshot into an empty dataset in one version, keeping their item ids, so
restoring an export gives back the same dataset and the `ItemSource` links and item ids
quoted elsewhere still match. Studio also imports CSV
and plain JSON arrays: it maps columns to `input`, `ground_truth` and `metadata` in the
browser and sends `NewItem` batches, so the server parses one format only. `Snapshot` is
synchronous (`std::io`); async callers run it in `spawn_blocking` (rule 13).

#### From a trace

"Add to dataset" from a trace builds a `NewItem` from the trace's root agent span, or from
a chosen span:

- `input`: the user messages that started the run, from the span's input attribute.
- `ground_truth`: the run's final answer, when the caller asks to keep it as expected.
- `tool_mocks`: when the caller asks, one `Arguments` mock per tool span that is a
  direct child of the agent span, in start order. A sub-agent called as a tool is one
  mock; its own tool spans are left out, since a mocked sub-agent never runs them.
- `source`: `ItemSource::Trace`.

This needs spans that carry their inputs and outputs. RFC 0014 decides those attributes
(content capture is opt-in); a span without them answers `invalid_input` with the missing
attribute named. Once the run journal of RFC 0012 is stored, the journal is read instead,
since it keeps exact arguments and outputs.

### Tool mocks (`krusta_core::dataset`, #445)

```rust
/// A recorded output of one tool call.
#[non_exhaustive]
pub struct ToolMock {
    pub tool: ToolName,
    /// How a call is matched to this mock.
    pub matcher: MockMatcher,
    /// What the call returns.
    pub result: MockResult,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MockMatcher {
    /// Arguments equal to these as JSON values: object key order is ignored, arrays
    /// compare in order, and numbers compare by type and value as `serde_json::Value`
    /// does (`1` and `1.0` differ). The suite tests each rule.
    Arguments { arguments: Value },
    /// Any arguments.
    Any,
    #[serde(other)]
    Unknown,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MockResult {
    /// The tool succeeded with this output.
    Output { output: Value },
    /// The tool failed with this message (the model sees an error result).
    Error { message: String },
    #[serde(other)]
    Unknown,
}

/// What happens to a tool call that no mock covers.
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum UnmockedToolPolicy {
    /// The real tool runs. Only for read-only tools you trust.
    Allow,
    /// The item fails with `tool_not_mocked` before the tool runs. The default.
    #[default]
    Deny,
    /// Read back from a newer version: acts as `Deny`.
    #[serde(other)]
    Unknown,
}
```

An item whose mocks hold an `Unknown` matcher or result fails with `mock_mismatch`
before the target runs: a mock this version cannot read must not turn into a live call.

Matching, for each call the model makes during an item:

1. Among the item's mocks for this tool name that are not used yet, in item order, take
   the first `Arguments` mock whose arguments equal the call's, else the first `Any`
   mock. Mocks are consumed: two identical calls need two mocks.
2. A match returns its `result`; the tool does not run, and its `ToolPolicy` chain and
   approval do not run either (a recorded result needs no approval).
3. No match, and some mock exists for this tool: the item fails with
   `mock_exhausted` if every mock for the tool was used, else with `mock_mismatch`
   (naming the closest mock's differing keys).
4. No mock exists for this tool: `UnmockedToolPolicy::Deny` fails the item with
   `tool_not_mocked` before the tool runs; `Allow` runs the tool, through its policy
   chain, and records a live call.
5. A failure here aborts the item at once and is never retried: running it again gives
   the same answer.
6. The agent runs tool calls in parallel (`max_parallel_tools`), so the tool loop calls
   `take` for every call of one model response in the order the response lists them,
   before any is spawned. Mock consumption therefore depends only on the model's answer,
   never on timing; the suite tests it with two identical calls in one response.

How a mock failure ends the run: the tool loop fails the run with a new error code,
`ErrorCode::MockFailed` (additive, wire name `mock_failed`, HTTP 422, not retryable), and the `MockSet` keeps which rule
failed. The runner reads `MockSet::failure()` to set the item's `ItemFailure`, whose kind is
`MockMismatch`, `MockExhausted` or `ToolNotMocked`; the stored `Run.error` carries the
code and a message naming the tool. The same PR adds `Error::mock_failed` and puts
`MockFailed` on krusta-server's list of codes whose message reaches clients.

Only runners that run the standard tool loop can serve mocks:

```rust
// krusta_core::runner, additive provided method
pub trait AgentRunner: Send + Sync {
    // ...
    /// Whether this runner honours `RunInput::tool_mocks`. Provided: `false`.
    /// `krusta-agent`'s agents return `true`.
    fn supports_tool_mocks(&self) -> bool { false }
}
```

`EvalTarget::calls_tools` says whether a target runs tools at all; scorer targets and
closures say `false`, and mocks do not apply to them. For a target that calls tools
without supporting mocks (a custom, remote or A2A runner), an item that has mocks or
whose effective `unmocked_tool_policy` is `deny` (the default) fails with
`ItemFailureKind::MocksUnsupported` before its target runs, so real tools never run
silently (rule 22). The check is per item, so it needs no pass over the whole dataset.

Experiment runs must never continue without their mocks:

- An item's run is started with `RunInput::experiment` set (below). Such a run is never
  restarted by the recovery worker of RFC 0012: a lapsed experiment run is failed, and
  the item fails with `Timeout`.
- An experiment run never waits. In `krusta-agent`, a run with `RunInput::experiment`
  or `RunInput::tool_mocks` set (a resumed run carries no mocks) fails instead of suspending when a live call (policy `allow`) needs approval or
  any other durable wait starts: the run fails with `unsupported`, and
  `MockSet::refuse_wait` records `WaitInExperiment` as the set's failure. For any other
  runner, `AgentTarget` cancels a run that
  ends `suspended` and marks it failed. Either way the item fails with
  `ItemFailureKind::WaitInExperiment`, and `resume`, which carries no mocks, is never
  called.

Mocks reach the tool loop through the `RunInput` (a field the agent reads, below), not
through the model's view: the model sees the same tools with the same specs. Sub-agents
called as tools are mocked like any tool; their own tool calls are not, since they never
run.

```rust
// krusta_core::runner, additive
pub struct RunInput {
    // ...
    /// Serve these tools from recorded results (an experiment). The tool loop checks it
    /// after argument validation and before the policy chain.
    pub tool_mocks: Option<Arc<MockSet>>,
    /// Set when the run belongs to an experiment item. Stored on the `Run` (additive
    /// `Run.experiment`), so recovery skips it, online scoring ignores it, and the trace
    /// shows where it came from.
    pub experiment: Option<ExperimentRef>,
}

/// The experiment item a run belongs to. Wire type.
pub struct ExperimentRef { pub experiment_id: ExperimentId, pub item_id: DatasetItemId }

/// The mocks of one item, with their use state. Shared by the tool loop and the runner,
/// which reads the report after the run. Implements `Debug` (mocks and state), since
/// `RunInput` derives it.
pub struct MockSet { /* std::sync::Mutex<state>; never held across an await */ }

impl MockSet {
    pub fn new(mocks: Vec<ToolMock>, policy: UnmockedToolPolicy) -> Self;
    /// The decision for one call; records it in the report.
    pub fn take(&self, tool: &ToolName, arguments: &Value) -> MockDecision;
    pub fn report(&self) -> ToolMockReport;
    /// The first failure, if any: an unreadable mock found by `new` (the item fails
    /// before its target runs), or the first one `take` returned. Once failed, every
    /// `take` returns it again and uses no mock.
    pub fn failure(&self) -> Option<ItemFailure>;
    /// Records that a call would make an experiment run wait: `WaitInExperiment`,
    /// unless the set already failed. Returns the set's first failure.
    pub fn refuse_wait(&self, tool: &ToolName) -> ItemFailure;
}

#[non_exhaustive]
pub enum MockDecision { Mocked(MockResult), RunLive, Fail(ItemFailure) }

/// Per item: which mocks were used, which were left, and which calls were allowed to run
/// for real. `take` runs for every call of a response before any runs, so when a later
/// call fails, earlier ones are listed although they never ran.
#[non_exhaustive]
pub struct ToolMockReport {
    /// Indexes into the item's `tool_mocks`, in call order.
    pub used: Vec<u32>,
    pub unused: Vec<u32>,
    pub live_calls: Vec<ToolName>,
}
```

Unused mocks do not fail the item; scorers that check the trajectory see them in the
report.

### Experiments (`krusta_core::experiment`, #67)

#### The record

```rust
#[non_exhaustive]
pub struct Experiment {
    pub tenant_id: TenantId,
    pub id: ExperimentId,
    /// Display name, for example `support-v2 on sonnet`.
    pub name: String,
    pub dataset_id: DatasetId,
    /// The dataset version it ran on, fixed when it starts.
    pub dataset_version: DatasetVersion,
    pub target: ExperimentTarget,
    /// Scorers applied to every item (unless the item narrows them).
    pub scorers: Vec<ScorerName>,
    pub config: ExperimentConfig,
    pub status: ExperimentStatus,
    /// Set by `POST /cancel`; the owning server then cancels the running items and
    /// starts no new one (rule 3 of the runner).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancel_requested: bool,
    /// Why it failed, with status `Failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ExperimentError>,
    pub summary: ExperimentSummary,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    pub created_at: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<Timestamp>,
}

/// What an experiment runs on each item.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentTarget {
    /// An agent of the app; `version` is the `AgentVersion` that ran (RFC 0012).
    Agent { agent_id: AgentId, #[serde(default, skip_serializing_if = "Option::is_none")] version: Option<AgentVersion> },
    /// A workflow (Phase 4). Accepted on the wire now; running it answers `unsupported`.
    Workflow { workflow_id: String },
    /// A scorer, to calibrate it: each item's `input` is a `ScoreInput` and its
    /// `ground_truth` the score a person gave. The experiment's scorers then compare the
    /// two (for example an exact-match or distance scorer).
    Scorer { scorer: ScorerName },
    /// Code that is not registered in the app (a closure in `cargo test`), named by the
    /// caller.
    Custom { name: String },
    #[serde(other)]
    Unknown,
}

#[non_exhaustive]
pub struct ExperimentConfig {
    /// Items running at once. 1 to 64, default 4.
    pub concurrency: u32,
    /// Time for one attempt of the target on one item. 1 second to 1 hour, default 5
    /// minutes.
    pub item_timeout_ms: u64,
    /// Time for one scorer on one item, counted separately, so a slow judge never fails
    /// a target that finished. 1 second to 10 minutes, default 60 seconds.
    pub scorer_timeout_ms: u64,
    /// Time for each hook call. 1 second to 10 minutes, default 60 seconds.
    pub hook_timeout_ms: u64,
    /// Extra attempts for an item whose target failed with a retryable error
    /// (`ErrorCode::is_retryable`). 0 to 5, default 1. Never retried: mock failures,
    /// an attempt that ran past `item_timeout_ms` (even though `timeout` is otherwise
    /// retryable), cancellation, an attempt that made a live tool call (its side
    /// effects would repeat), and any attempt of a target that calls tools without
    /// serving mocks (nothing says whether it ran one).
    pub max_retries: u32,
    /// Default for items that do not set their own.
    pub unmocked_tool_policy: UnmockedToolPolicy,
    /// What is stored for each item.
    pub persistence: Persistence,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Persistence {
    /// Output, scores, trace link and mock report. The default.
    #[default]
    Full,
    /// Status, scores (value and label; no `reason` and no `details`, which a judge may
    /// fill with quotes of the output; a `not_scorable` reason is replaced by
    /// "redacted") and no output, in `ExperimentStore`, `ScoreStore` and
    /// `ExperimentEvent`s. The trace link stays: the trace has its own retention.
    ScoresOnly,
    /// Read back from a newer version: acts as `ScoresOnly`.
    #[serde(other)]
    Unknown,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentStatus { Pending, Running, Completed, Failed, Cancelled, #[serde(other)] Unknown }

/// Counters and aggregates, updated as items finish.
#[non_exhaustive]
pub struct ExperimentSummary {
    pub total: u64,
    pub completed: u64,
    pub failed: u64,
    pub cancelled: u64,
    /// Per scorer, over the items it scored.
    pub scores: BTreeMap<ScorerName, ScoreAggregate>,
    pub usage: Usage,
    pub duration_ms: u64,
}

#[non_exhaustive]
pub struct ScoreAggregate {
    /// Items with a value.
    pub count: u64,
    pub not_scorable: u64,
    /// `None`, and absent on the wire, when `count` is 0 (never NaN on the wire).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
}
```

`ExperimentConfig` is built by a builder that returns `invalid_input` for values out of
range (rule 32); the wire form is checked the same way when the server reads it, and an
`unknown` `unmocked_tool_policy` or `persistence` in a request is `invalid_input` too
(`Unknown` stands only for a value read back from a newer version). A field missing on
the wire takes its default. `ExperimentStatus::Unknown` counts as terminal, so a version
never runs, claims or writes results to an experiment whose status it cannot read.
`ScoreAggregate` counts a `ScoreResult` it cannot read like `not_scorable`.

#### Item results

```rust
#[non_exhaustive]
pub struct ItemResult {
    pub experiment_id: ExperimentId,
    pub item_id: DatasetItemId,
    /// The item revision that ran.
    pub item_version: DatasetVersion,
    pub status: ItemStatus,
    /// The target's output (for an agent: its final messages). Absent with
    /// `Persistence::ScoresOnly` or when the target failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<ItemFailure>,
    /// One result per scorer of the item, `not_scorable` included. Stored with the
    /// result, so aggregates and comparisons can be rebuilt; the `scored` ones are also
    /// written to `ScoreStore` as `ScoreRecord`s, so traces and analytics see them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scores: Vec<ScoreResult>,
    pub attempts: u32,
    /// Set by the store on every `put_item_result`: the experiment's next sequence
    /// number, from 1, taken from a counter on the experiment's record in the same
    /// transaction as the result write (which also checks that the experiment is not
    /// terminal). Writers of one experiment are thus serialized, and a result with a
    /// lower `seq` is never visible after one with a higher `seq`. The SSE event id, so
    /// a client reconnects with `Last-Event-ID` and misses nothing.
    #[serde(default)]
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<TraceId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_mocks: Option<ToolMockReport>,
    pub usage: Usage,
    pub duration_ms: u64,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemStatus { Completed, Failed, Cancelled, #[serde(other)] Unknown }

/// Why an item failed.
#[non_exhaustive]
pub struct ItemFailure {
    pub kind: ItemFailureKind,
    pub message: String,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ItemFailureKind {
    /// The target returned an error (`code` says which).
    Target { code: ErrorCode },
    /// A call's arguments matched no unused mock of its tool.
    MockMismatch,
    /// Every mock of the tool was used.
    MockExhausted,
    /// The tool has no mock and the policy is `deny`.
    ToolNotMocked,
    /// The attempt ran past `item_timeout_ms`.
    Timeout,
    /// A `before_each` or `after_each` hook failed.
    Hook,
    /// The target calls tools but cannot serve mocks, and the item needs them.
    MocksUnsupported,
    /// The run tried to wait (an approval, a sleep, a signal) during an experiment.
    WaitInExperiment,
    #[serde(other)]
    Unknown,
}
```

A scorer that fails or runs past `scorer_timeout_ms` does not fail the item: the item
keeps its other scores, and the failed scorer is recorded as `ScoreResult::NotScorable`
with the error as reason. An item is `Completed` when its target finished, whatever its
scores; a threshold that turns scores into pass or fail is RFC 0016's `EvalVerdict`.

#### The runner (`krusta-evals`)

```rust
/// What an experiment runs on each item. Implemented by three wrappers (a blanket impl
/// for closures would conflict with impls for `Arc<_>`):
/// - `AgentTarget(Arc<dyn AgentRunner>, Arc<dyn RunStore>)`: the item's `input` is a
///   text (one user message) or a list of messages (`invalid_input` for the item
///   otherwise). Stores the item's `Run` as `pending` (with `experiment` set) in the
///   experiment's tenant, then calls `start`, and stores it again when it runs, when its
///   trace starts and when it ends (with its usage; not the events). An agent that serves
///   no mocks runs every tool call for real, so its attempts are never retried. The output is the run's final assistant messages
///   (after its last tool results) as a JSON list, `score_input` one turn: the input and
///   every message the run produced. When the attempt runs out of time or the
///   experiment is cancelled, a task of its own cancels the run and stores it
///   `cancelled`.
/// - `ScorerTarget(Arc<dyn Scorer>)`: calibration. The item's `input` must parse as a
///   `ScoreInput` (`invalid_input` for the item otherwise); the output is the scorer's
///   `ScoreResult` as JSON. The experiment's scorers then get a `ScoreInput` whose one
///   turn's output is that JSON as an assistant text message and whose `expected` is the
///   item's `ground_truth` (the score a person gave), so a distance or exact-match scorer
///   compares the two. The turn's input is the first turn's input of the item's
///   `ScoreInput`, whose `system`, `context` and `metadata` are kept.
/// - `FnTarget<F>`: a closure, for `cargo test`.
#[async_trait]
pub trait EvalTarget: Send + Sync {
    fn describe(&self) -> ExperimentTarget;
    /// Whether the target runs tools (agents, workflows). Provided: `false`.
    fn calls_tools(&self) -> bool { false }
    /// Whether it honours `TargetContext::tool_mocks`. Provided: `false`.
    fn supports_tool_mocks(&self) -> bool { false }
    async fn run(&self, item: &DatasetItem, ctx: TargetContext) -> Result<TargetOutput>;
}

/// What a target gets besides the item.
#[non_exhaustive]
pub struct TargetContext {
    pub experiment_id: ExperimentId,
    pub request: RequestContext,
    pub tool_mocks: Arc<MockSet>,
    pub cancel: CancellationToken,
}

/// What a target returns: the output and, for an agent, the conversation that scorers
/// read as `ScoreInput::turns`.
#[non_exhaustive]
pub struct TargetOutput {
    pub output: Value,
    pub score_input: ScoreInput,
    pub run_id: Option<RunId>,
    pub trace_id: Option<TraceId>,
    pub usage: Usage,
}

/// Runs before and after the experiment and each item.
#[async_trait]
pub trait ExperimentHooks: Send + Sync {
    async fn before_all(&self, experiment: &Experiment) -> Result<()> { Ok(()) }
    async fn before_each(&self, item: &DatasetItem) -> Result<()> { Ok(()) }
    async fn after_each(&self, item: &DatasetItem, result: &ItemResult) -> Result<()> { Ok(()) }
    async fn after_all(&self, experiment: &Experiment) -> Result<()> { Ok(()) }
}

/// Receives lifecycle events. Must not block: a slow observer delays nothing, because
/// events go through a bounded channel and the oldest are dropped when it is full
/// (counted in `ExperimentEvent::Dropped`).
pub trait ExperimentObserver: Send + Sync {
    fn on_event(&self, event: &ExperimentEvent);
}

pub struct ExperimentRunner { /* built by ExperimentRunner::builder() */ }

impl ExperimentRunner {
    pub fn builder(target: Arc<dyn EvalTarget>) -> ExperimentRunnerBuilder;
    /// Runs the items of `.dataset(id, version)`, paged from the `DatasetStore`; the
    /// experiment and every item result are written as they finish. The report holds the
    /// experiment and a summary only, never every output.
    pub async fn run(&self, cancel: CancellationToken) -> Result<ExperimentReport>;
    /// Runs items passed in memory, with no store (`cargo test`, #68): at most 10 000
    /// items, else `invalid_input`; the report holds every item result.
    pub async fn run_items(&self, items: Vec<DatasetItem>, cancel: CancellationToken)
        -> Result<ExperimentReport>;
}

// builder: .name(), .dataset(id, version), .scorers(Vec<Arc<dyn Scorer>>), .config(cfg),
// .hooks(Arc<dyn ExperimentHooks>), .observer(Arc<dyn ExperimentObserver>),
// .stores(Arc<dyn DatasetStore>, Arc<dyn ExperimentStore>, Arc<dyn ScoreStore>),
// .request_context(ctx), .build()?  (`run` without stores is `invalid_input`)

#[non_exhaustive]
pub struct ExperimentReport {
    pub experiment: Experiment,
    /// Empty for `run`; every result, by item id, for `run_items`.
    pub items: Vec<ItemResult>,
}
```

Execution rules:

1. Items run in item id order with at most `concurrency` at once; the report lists them
   in item id order, so the same dataset gives the same report layout whatever finished
   first. `run_items` checks that every item has the builder's `dataset_id` and a
   `version` at most the builder's version, that no id repeats and that there are at
   most 10 000 items (`invalid_input` otherwise).
2. Each attempt runs the target under `item_timeout_ms`, then the item's scorers
   concurrently, each under its own `scorer_timeout_ms`; a scorer past it gives
   `not_scorable`, and so does one that answers under another scorer's name or with a
   result of a newer type. A scorer the item names and the experiment lacks gives
   `not_scorable` with reason "scorer not in experiment", after the others. A retry starts a fresh `MockSet`. A panic in user code counts as its
   failure: a target's fails the attempt with `internal` (not retried), a scorer's gives
   `not_scorable` and a hook's is a failure of that hook.
3. `cancel` stops scheduling new items and cancels the running ones (their status is
   `cancelled`); the experiment ends `Cancelled`.
4. Hooks: each call runs under `hook_timeout_ms`; running past it is a failure of that
   hook. A failing `before_all` ends the experiment `Failed` before any item runs.
   `before_each` and `after_each` run once per item, around all its attempts. A failing
   `before_each` fails that item with kind `Hook` without running the target, and
   `after_each` still runs. `after_each` gets the result once the attempts and scorers
   are done (cancelled items too) and before it is stored; when it fails, the stored
   result is turned `Failed` with kind `Hook`. Hook failures are not retried. An item
   that had not started when the experiment was cancelled ends `cancelled` with no hook
   run. The
   runner fills a target's empty `ScoreInput::expected` with the item's `ground_truth`.
   The runner's `EvalTarget`, `FnTarget` and `AgentTarget` live in
   `krusta_evals::experiment`, next to RFC 0016's same-named eval types in
   `krusta_evals::eval`; the module tells them apart.
   `after_all` runs on every exit path (completed, failed, cancelled, and when the
   future returned by `run` is dropped): the run happens in a spawned task that a drop
   cancels but does not abort, and that task calls `after_all` last (rule 33). An
   `after_all` error turns a `Completed` experiment into `Failed`; it never replaces an
   earlier error.
5. With a store, the experiment is created `Pending` and leased, written `Running`
   before the first item and in its final status after `after_all`; each item result
   (and its `scored` results, in `ScoreStore`) is written when the item finishes, so a
   crashed experiment shows what ran. The summary is written at most once a second while
   items run, and once at the end. The runner renews the lease every third of its TTL
   and reads the experiment then: a `cancel_requested` flag, a lost lease or an
   experiment ended or deleted by someone else cancels the run. The runner still tries
   its final transition: transitions are conditional, so when recovery failed the
   experiment first, it stays failed and the report holds it. Items not started when a stored run
   is cancelled get no result, and its summary's `total` counts the items that got one. A store error while items run cancels the rest
   and fails the experiment; one while creating or ending it is returned, and recovery
   fails an experiment left behind. A store error that hides whether the experiment
   turned `Running` fails it from whichever non-terminal status it has. When the final transition finds the experiment
   already moved (cancel, recovery), the report holds the stored experiment.

#### Lifecycle events

```rust
/// Sent to observers and, with a server, on the experiment's SSE stream.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExperimentEvent {
    ExperimentStarted { experiment: Experiment },
    ItemStarted { item_id: DatasetItemId, attempt: u32 },
    ItemCompleted { result: ItemResult },
    ExperimentFinished { experiment: Experiment },
    /// Events the observer missed because its channel was full.
    Dropped { count: u64 },
    #[serde(other)]
    Unknown,
}
```

The issue names them `run.started`, `item.completed` and `run.finished`; the wire uses the
`type` tag in `snake_case` like `RunEvent` (rule 19), and "versioned" means the usual
rule: variants and fields are only added within `v1`.

#### Comparison

```rust
/// 2 to 10 experiments on the same dataset, against the first one.
#[non_exhaustive]
pub struct ExperimentComparison {
    pub baseline: ExperimentId,
    /// Every experiment, baseline first, in request order.
    pub experiments: Vec<Experiment>,
    /// Per scorer present in the baseline: each experiment's aggregate and its
    /// difference from the baseline's mean.
    pub scorers: Vec<ScorerComparison>,
    /// Per item present in any experiment, by item id; a page of at most 100, and the
    /// results in it carry no `output` (read one item result for it).
    pub items: Page<ItemComparison>,
}

#[non_exhaustive]
pub struct ScorerComparison {
    pub scorer: ScorerName,
    pub direction: ScoreDirection,
    /// Same order as `experiments`; `None` when an experiment did not use the scorer.
    pub aggregates: Vec<Option<ScoreAggregate>>,
    /// Mean minus the baseline's mean; `None` when either mean is `None`.
    pub mean_delta: Vec<Option<f64>>,
    /// Items better, worse and equal than the baseline, per experiment (equal: within
    /// 1e-9).
    pub improved: Vec<u64>,
    pub regressed: Vec<u64>,
    pub unchanged: Vec<u64>,
}

#[non_exhaustive]
pub struct ItemComparison {
    pub item_id: DatasetItemId,
    /// Same order as `experiments`; `None` when the experiment did not run the item.
    pub results: Vec<Option<ItemResult>>,
}
```

The store computes the comparison (`ExperimentStore::compare_experiments`); the route runs
it under a 10 second timeout (`timeout`), like RFC 0013's queries. The request body is
`{ "baseline": id, "experiments": [ids], "limit": n, "cursor": c }`.
The request names the baseline and 1 to 9 other experiments, all distinct (a repeated id
or the baseline among the others is `invalid_input`). Experiments of different dataset
versions may be compared (that is how a fixed ground
truth shows up); items are matched by id. Experiments of different datasets answer
`invalid_input`. "Better" follows the scorer's `ScoreDirection`; `unknown` counts no
item as improved or regressed.

### Scores and feedback (`krusta_core::feedback`, #58, #65)

```rust
/// A stored score: one `Score` of RFC 0016, what it is about and who gave it.
#[non_exhaustive]
pub struct ScoreRecord {
    pub tenant_id: TenantId,
    pub id: ScoreId,
    pub target: ScoreTarget,
    pub source: ScoreSource,
    /// The score itself (scorer name, value in [0, 1], direction, kind, label, reason,
    /// details).
    pub score: Score,
    /// Free text from a person (a feedback comment, a reviewer's note).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    /// Who gave it: the end user, the reviewer, or the service account that ran a scorer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<PrincipalKey>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub metadata: Map<String, Value>,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

/// What a score is about. At least the trace when there is one, so the trace view shows
/// it.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreTarget {
    /// A trace, or one span of it.
    Trace { trace_id: TraceId, #[serde(default, skip_serializing_if = "Option::is_none")] span_id: Option<SpanId>,
            #[serde(default, skip_serializing_if = "Option::is_none")] run_id: Option<RunId> },
    /// A run without a trace (tracing off).
    Run { run_id: RunId },
    /// An item of an experiment, with the trace and run of the attempt it scored.
    ExperimentItem { experiment_id: ExperimentId, item_id: DatasetItemId,
        #[serde(default, skip_serializing_if = "Option::is_none")] trace_id: Option<TraceId>,
        #[serde(default, skip_serializing_if = "Option::is_none")] run_id: Option<RunId> },
    #[serde(other)]
    Unknown,
}

/// Where a score came from.
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreSource {
    /// An experiment's scorer.
    Experiment,
    /// Online scoring of a sampled production run.
    Online,
    /// An application sent it through the feedback API (thumbs, stars, a correction).
    Feedback,
    /// A reviewer, through an annotation queue.
    Annotation { queue_id: AnnotationQueueId },
    #[serde(other)]
    Unknown,
}
```

Scores that are written again replace the earlier record, through deterministic ids
computed in one place, `krusta_core::feedback::score_id` (rule 34; `krusta-core` already
depends on `sha2`):

```rust
/// `sc_` + the first 32 hex digits of the SHA-256 of the parts, each written as its
/// UTF-8 length (8 bytes, big endian) followed by its bytes. Built from the resolved
/// `ScoreTarget`, never from the request, as `target parts`:
///   Trace { trace_id, span_id, .. }  -> ["trace", trace_id, span_id or ""]
///   Run { run_id }                   -> ["run", run_id]
///   ExperimentItem { experiment_id, item_id, .. } -> ["item", experiment_id, item_id]
/// The attempt ids inside `ExperimentItem` are never hashed. A trace can hold
/// several runs (sub-agents), so when a `Trace` target is resolved from a run (online
/// scoring, feedback sent with `run_id`), its `span_id` is set to that run's root agent
/// span, and two runs of one trace never share an id. The parts, by source (author and reviewer: the `PrincipalKey`, or ""):
///   experiment: ["experiment", scorer, ..target parts]
///   online:     ["online", scorer, ..target parts]
///   feedback:   ["feedback", name, author, ..target parts]
///   annotation: ["annotation", field name, queue_id, reviewer, ..target parts]
/// `invalid_input` for an `Unknown` source or target, which is never written.
pub fn score_id(source: &ScoreSource, scorer: &ScorerName, author: Option<&PrincipalKey>,
    target: &ScoreTarget) -> Result<ScoreId>;
```

Only the stable identity is hashed, never the attempt's `run_id` or a field a second
writer may fill differently. So a backfill replaces the online score of the same trace,
a retried item replaces its scores, a user who changes a thumb from down to up replaces
their earlier feedback instead of adding a second record (feedback sent by run id on a
traced run resolves to the `Trace` target with the run's root span, so it hashes the
same as feedback sent with that trace and span id), and a reviewer who submits
again replaces each field. Sources never replace each other's records. `put_scores`
inserts or replaces by id within the tenant, keeping the stored `created_at` and taking
`updated_at` (like every other field) from the new record. A test in the suite checks fixed ids for fixed parts.

Feedback is a `ScoreRecord` with source `Feedback` and `score.kind = human`. The feedback
name (`thumbs`, `stars`, `correct`) is the `ScorerName`, and the value is normalized to
[0, 1] as RFC 0016 requires: thumbs up is 1, a 4 of 5 is 0.75 with the raw value in
`details`. `POST /v1/feedback` takes the raw form and normalizes it:

```rust
/// What an application sends. The server turns it into a `ScoreRecord`.
#[non_exhaustive]
pub struct FeedbackRequest {
    /// The run, the trace, or both. At least one, else `invalid_input`; `span_id` only
    /// with `trace_id` and without `run_id` (a run resolves to its root span). With both, `run_id` must be a run of that trace
    /// (`Run.trace_id`), else `invalid_input`.
    pub trace_id: Option<TraceId>,
    pub span_id: Option<SpanId>,
    pub run_id: Option<RunId>,
    /// Default `higher_is_better`.
    pub direction: Option<ScoreDirection>,
    pub name: ScorerName,
    pub value: FeedbackValue,
    pub comment: Option<String>,
    pub metadata: Map<String, Value>,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum FeedbackValue {
    /// 1 for true, 0 for false.
    Boolean { value: bool },
    /// Normalized as `(value - min) / (max - min)`; all three finite, `min < max`,
    /// `value` within them, else `invalid_input`.
    Scale { value: f64, min: f64, max: f64 },
    /// A category; the value is 1 and the category is the score's `label`.
    Label { label: String },
    /// Free text (a correction, a note); the value is 1 and the text is the record's
    /// `comment`.
    Text { text: String },
}
```

The server sets `author` to the caller's principal key and `source` to `Feedback`; neither
is a field of the request. A request holds 1 to 100 feedback entries. A comment, a
label or a text is at most 4096 characters, a label is not empty, and `Text` goes without
`comment` (its text is the comment). The target is
resolved and checked before anything is written:

- With `run_id`: the run must exist in the caller's tenant and the caller may read it
  (below). When the run has a `trace_id`, the record's target is
  `Trace { trace_id, span_id, run_id }`, so the feedback shows on the trace; otherwise
  `Run { run_id }`.
- With only `trace_id`: the trace store of RFC 0013 resolves its runs and the caller
  must be allowed to read the trace (RFC 0006 rules). Without a trace store,
  `unsupported`.
- Otherwise `not_found`, as for an unknown id. To let a UI attach
feedback to a message, `Run` gains `trace_id: Option<TraceId>` and `root_span_id:
Option<SpanId>` (additive, the run's own root agent span), set when the run is traced,
and the HTTP responses that return a run return them. Feedback by `run_id` and online
scoring take the `span_id` of a resolved `Trace` target from `root_span_id`, so neither
needs the trace store to build the score id. The agent sets both on the run record it
returns (`AgentOutput::run`) when it opens the root span, and announces them with an
additive `RunEvent::TraceStarted { trace_id, root_span_id }`, right after `RunStarted`
(RFC 0004, RFC 0006); the server copies them to the `Run` it stores when the event
arrives, as it does with `Usage`. A run resumed after approval opens a new root span for
the resumed segment, in a new trace unless an RFC 0014 trace parent applies (RFC 0004), and its stream starts with a new `TraceStarted`: the fields
always name the latest segment, the one that holds the answer a user reacts to. So
feedback by `run_id` always lands on the latest segment; only feedback sent with an
earlier segment's `trace_id` reaches that segment.

Scores are exported as they are written: the `ObserveEvent` of RFC 0015 gets a
`Score(ScoreRecord)` variant, and exporters that understand feedback (Langfuse, Datadog,
PostHog) forward the records whose source is `Feedback` or `Annotation`: those route to
`Signal::Feedback`, every other source to `Signal::Scores`.

#### Analytics

Score analytics reuse the aggregation shapes of RFC 0013 (`NumericAgg`, `AggregateResult`,
`AggregateRow`, the bucket and row limits), so the dashboards of #57 draw scores and span
metrics with the same code. Only the filter, the dimensions and the measures are
score-specific.

```rust
#[non_exhaustive]
pub struct ScoreFilter {
    pub scorer: Option<ScorerName>,
    /// The source variant, without its fields (`experiment`, `online`, ...).
    pub source: Option<ScoreSourceKind>,
    /// Matches every target that names this trace (`Trace` and `ExperimentItem`).
    pub trace_id: Option<TraceId>,
    /// Matches every target that names this run (`Trace` with that `run_id`, `Run`,
    /// `ExperimentItem` with that `run_id`).
    pub run_id: Option<RunId>,
    pub experiment_id: Option<ExperimentId>,
    pub queue_id: Option<AnnotationQueueId>,
    pub author: Option<PrincipalKey>,
    /// `created_at` at or after, in milliseconds. (RFC 0013's `TimeRange` is on span
    /// start times in nanoseconds; scores have no span time, so they use their own.)
    pub from: Option<Timestamp>,
    /// `created_at` before, in milliseconds.
    pub to: Option<Timestamp>,
}

/// Like RFC 0013's `AggregateQuery`, over scores, with its limits: `from` and `to`
/// required and at most 400 days apart, `bucket_ms` 1 second to 31 days, `limit` 1 to
/// 1000 (default 100), at most 10 000 rows.
#[non_exhaustive]
pub struct ScoreAggregateQuery {
    pub filter: ScoreFilter,
    /// 0 to 3.
    pub group_by: Vec<ScoreDimension>,
    /// 1 to 10.
    pub measures: Vec<ScoreMeasure>,
    pub bucket_ms: Option<u64>,
    pub limit: Option<u32>,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreDimension { Scorer, Source, Label, Author }

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScoreMeasure {
    Count,
    /// Over `score.value`; `Percentile { p }` gives p50, p90, p99.
    Value { agg: NumericAgg },
}

/// `ScoreSource` without its fields, for filters. Request-only: no fallback.
#[serde(rename_all = "snake_case")]
pub enum ScoreSourceKind { Experiment, Online, Feedback, Annotation }
```

`score_stats` returns RFC 0013's `AggregateResult`, with the same rules: at most 10 000
rows, exact nearest-rank percentiles in every backend, the same answer on the same
fixture. `ScoreDimension` and `ScoreMeasure` are request-only and closed, like RFC 0013's
`Dimension` and `Measure`: an unknown one is `invalid_input`, and so is an unknown
field of `ScoreFilter`. Buckets are aligned at multiples of `bucket_ms` on `created_at`
(milliseconds since the Unix epoch); `from` is not negative and the 400-day cap applies
to `to - from`. A group value is a string (`GroupValue::String`): the scorer name, the
source kind's wire name, the label or the author's principal key, `null` when the record
has none. Groups tied on the first measure are ordered by their values, bytewise with
`null` last, so every backend keeps the same groups at `limit`. Backends reuse RFC
0013's shared steps, generalized from spans to any record with a group key, a time and
measure inputs, not copied: the in-memory step behind `observe::eval::aggregate` for the
memory store, and the passes behind `observe::sql::aggregate_in_passes` for SQL
(`aggregate_scores_in_passes`, with buckets in milliseconds). Its first pass orders groups
tied on the first measure by each dimension's value (`COLLATE "C"` in Postgres, `BINARY`
in SQLite, `NULLS LAST`) before the limit, and the rows read back are ranked by value,
not by their JSON text. `feedback::aggregate_scores` is the
reference answer over a set of records, and `krusta_testkit::score_store::run_stats`
checks a backend against it. A record whose source this version does not know cannot be
written, so the suite cannot store one to check its `null` source group (open question).

#### Annotation queues

```rust
#[non_exhaustive]
pub struct AnnotationQueue {
    pub tenant_id: TenantId,
    pub id: AnnotationQueueId,
    pub name: String,
    pub description: Option<String>,
    /// What a reviewer fills in for each entry.
    pub rubric: Vec<RubricField>,
    pub created_at: Timestamp,
}

#[non_exhaustive]
pub struct RubricField {
    /// Becomes the `ScorerName` of the score written.
    pub name: ScorerName,
    /// Default `higher_is_better`.
    pub direction: Option<ScoreDirection>,
    pub description: Option<String>,
    pub kind: RubricKind,
    pub required: bool,
}

#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum RubricKind {
    Boolean,
    Scale { min: f64, max: f64 },
    Label { options: Vec<String> },
    /// Free text; stored as the record's `comment` with value 1.
    Text,
    /// Read back from a newer version: the field is shown read-only and cannot be
    /// answered, so a required one blocks the review with `unsupported`.
    #[serde(other)]
    Unknown,
}

/// A trace waiting for, or done with, review.
#[non_exhaustive]
pub struct QueueEntry {
    pub queue_id: AnnotationQueueId,
    pub trace_id: TraceId,
    pub span_id: Option<SpanId>,
    pub status: ReviewStatus,
    pub assigned_to: Option<PrincipalKey>,
    pub reviewed_by: Option<PrincipalKey>,
    pub added_at: Timestamp,
    pub reviewed_at: Option<Timestamp>,
}

#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ReviewStatus { NeedsReview, Reviewed, #[serde(other)] Unknown }
```

The routes take these bodies (wire types, `deny_unknown_fields`; `RubricField` is also
sent back inside `AnnotationQueue`, so it ignores unknown fields like every response
type):

```rust
/// `POST /annotation-queues`; the server sets the tenant, id and `created_at`.
pub struct CreateQueueRequest { pub name: String, pub description: Option<String>, pub rubric: Vec<RubricField> }
/// `POST /annotation-queues/{id}/entries`: 1 to 1000 traces, each at most once.
pub struct AddEntriesRequest { pub entries: Vec<EntryTarget> }
pub struct EntryTarget { pub trace_id: TraceId, pub span_id: Option<SpanId> }
/// `PUT .../entries/{trace}/assignee`; `null` or absent clears it.
pub struct AssignRequest { pub assigned_to: Option<PrincipalKey> }
/// `POST .../entries/{trace}/review`: at most one answer per rubric field.
pub struct ReviewRequest { pub answers: Vec<ReviewAnswer> }
pub struct ReviewAnswer { pub field: ScorerName, pub value: AnswerValue, pub comment: Option<String> }
/// Request-only: no fallback.
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AnswerValue { Boolean { value: bool }, Scale { value: f64 }, Label { label: String }, Text { text: String } }
```

A queue name is 1 to 200 characters, a description at most `MAX_TEXT_CHARS`, and a
rubric 1 to 50 fields with distinct names; `CreateQueueRequest::validate` and
`AnnotationQueue::validate` check it, with `RubricField::validate` for each field (a
known direction and kind, the scale and label rules below). `ReviewRequest::check(&queue)`
checks the answers. An answer's `comment` is the reviewer's note; a `Text` answer's
text is the note, so it takes no `comment`. An entry is keyed by its trace: a trace is
in a queue at most once, about the whole trace or one span. Deleting a queue deletes its
entries and keeps the scores its reviews wrote, which are about traces.

`add_to_queue` takes at most 1000 `EntryTarget`s; the store sets
`status: needs_review` and `added_at`, and leaves a trace already in the queue as it is.
`assign` sets `assigned_to` (or clears it). Submitting a review for an entry already
`Reviewed` first deletes that reviewer's earlier records for the entry (so a field left
out the second time does not linger), then writes the new ones, whose ids include the
field name, and keeps it `Reviewed`. The server checks the rubric; the store only writes.
A `Scale` rubric needs finite `min < max` with a finite range, and a `Label` rubric 1 to
100 distinct, non-empty options of at most `MAX_TEXT_CHARS`, checked when the queue is
written.

Submitting a review checks the answers against the rubric (a missing required field, a
label outside `options`, a value outside the scale: `invalid_input`, nothing written),
writes one `ScoreRecord` per answered field with source `Annotation`, and marks the entry
`Reviewed`, in one store call.

### Online scoring (`krusta_core::online`, #65)

```rust
/// Scores a sample of an agent's production runs. Not a wire type: built with
/// `OnlineScorer::new(scorer, sample)` and `.with_filter(filter)`, which validates the
/// filter; `Debug` is written by hand and shows the scorer's name.
pub struct OnlineScorer {
    scorer: Arc<dyn Scorer>,
    /// Share of runs scored.
    sample: SampleRatio,
    /// Only runs that match.
    filter: Option<EligibilityFilter>,
}

/// A predicate over a run's context. Validated when the agent is built.
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
#[non_exhaustive]
pub enum EligibilityFilter {
    Eq { field: FilterField, value: Value },
    Ne { field: FilterField, value: Value },
    Gt { field: FilterField, value: f64 },
    Gte { field: FilterField, value: f64 },
    Lt { field: FilterField, value: f64 },
    Lte { field: FilterField, value: f64 },
    In { field: FilterField, values: Vec<Value> },
    Exists { field: FilterField },
    And { filters: Vec<EligibilityFilter> },
    Or { filters: Vec<EligibilityFilter> },
    Not { filter: Box<EligibilityFilter> },
    /// A filter of a newer version; `validate` refuses it.
    #[serde(other)]
    Unknown,
}

/// What a filter reads. On the wire a string: `tenant_id`, `project_id`, `agent_id`,
/// `thread_id`, `resource_id`, `user_id`, or `context.<key>` for a value of the
/// `RequestContext`. Built with `TryFrom<&str>`.
pub struct FilterField(/* enum of the above */);
```

Rules:

1. **Off the run's path.** When a run completes, the agent hands the run (its messages and
   spans, as an `OnlineRun`) to the online scoring worker with `OnlineScoring::submit`,
   which puts it on a bounded channel and returns. A full channel drops the work and
   counts it in a metric; it never waits. Only completed runs are scored: a failed,
   cancelled or suspended run has no answer to grade.
2. **Sampled from the trace id**, with the same rule as `Sampler::ratio` (the last 8
   bytes of the id against the ratio), so a scorer at 10% and another at 10% score the
   same runs and a scorer at 20% scores those plus others. Without tracing, the run id is
   hashed instead: the first 8 bytes of its SHA-256, read big-endian and shifted right by
   one, are kept when below `ratio * 2^63`, like the trace rule (`run_1` gives
   `0x37ddff8ee13f1e57`, kept at 22% and not at 21%). A run whose trace was not kept is
   not scored, since its score would point at nothing. "Kept" is asked of the agent's
   trace exporter with `TraceExporter::keeps(&SamplingContext)` (trace id and the root
   span as exported, closed, since a sampler may read its status and usage), a provided
   method that answers `true`; `SampledExporter` answers its sampler's decision
   and its inner exporter's, and the `Arc`/`Box` wrappers forward it.
3. **Filters are validated when the agent is built**: an unknown field, `Gt` on a
   non-number, an empty `And`, or a depth above 8 is `invalid_input` from `build()`.
   At run time a missing field makes its comparison false (`Exists` exists for that).
   Ids are strings, so the order comparisons (`Gt`, `Gte`, `Lt`, `Lte`) apply to
   `context.<key>` fields only, with a finite bound; `And`, `Or` and `In` take 1 to 100
   items; a context key is 1 to 128 characters with no control characters (a flat key,
   not a path); `Eq`, `Ne` and `In` on an id take strings only; a filter is at most
   16 KiB of JSON; a key a variant does not have is refused when read; and an `Unknown`
   filter is refused. `EligibilityFilter::validate` checks all of it, and
   `OnlineScorer::with_filter` calls it. `Ne` is false on a missing field, like every
   comparison (so it differs from `Not` of `Eq` there), and numbers compare by value,
   also inside arrays and objects (`1` equals `1.0`). `Exists` is true for a key whose
   value is `null`. `EligibilityFilter::matches(&RunFacts)` evaluates a filter on a run's
   ids and context values; for a stored run (a backfill) the context is not known, so
   every `context.<key>` is missing, and `reads_context()` tells the backfill to skip
   such scorers. `online::sampled(ratio, trace_id, run_id)` is the sampling rule of
   point 2, and `OnlineScorer::selects` combines both.
4. **Bounded work.** The worker runs at most `online_concurrency` scorers at once (default
   4), each under a timeout (default 60 s). Errors become a metric
   (`OnlineWorker::stats`), never a run error. Once content capture lands,
   with a queue configured, the work goes through the `Queue` instead, as an
   `OnlineScoreJob { tenant_id, run_id, trace, agent_id, scorers }` (`trace` is
   `JobTrace { trace_id, root_span_id }`, absent for a run without tracing, whose scores
   point at the run; `scorers` holds 1 to 100 distinct names, checked by
   `OnlineScoreJob::validate`; unknown fields are ignored, so older workers read newer
   jobs) that carries ids only; the worker reads the run's messages and spans in that
   tenant and writes scores there only. A run whose content is not stored (content capture
   off) is recorded as `not_scorable` in a metric, never guessed. The content is the run's
   root span `input` (the run's input, the thread's history included) and `output` (the
   messages it added), a shape RFC 0014 is to adopt for the root span (#841), so this
   path waits for RFC 0014's content capture; until then the worker scores in process
   only.
5. **Scorers are registered on the server** (`ServerBuilder::scorer`), so it knows their
   names and descriptions. The scorers of each agent's `OnlineScorer`s
   (`AgentRunner::online_scorers`, provided: none) are registered too when the server is
   built; a name already registered for another scorer (not the same `Arc`) makes
   `build()` fail with `conflict`. `GET /v1/scorers` lists them all by name (RFC 0016's
   `ScorerInfo`, in a page with no cursor, to any authenticated caller, like the agents),
   and a stored score whose scorer is not registered is still shown, by name.
6. **Re-scoring stored traces** (`POST /v1/scorers/{name}/backfill` with a
   `BackfillRequest { filter, limit, cursor }`: a trace filter of RFC 0013, a required
   `limit` of jobs, 1 to 10 000, and an optional `cursor`)
   enqueues the same jobs for the matching traces' runs, newest trace first, stops after
   the trace that reaches `limit` jobs (a trace's jobs are always enqueued together, so
   `limit` may be passed by at most 63) or after 10 seconds, and answers a
   `BackfillResponse { enqueued, skipped_experiment, skipped_no_root_span,
   skipped_context_filter, partial_traces, next_cursor }` (`krusta_core::online`), where
   `next_cursor` is RFC 0013's trace cursor of the last trace finished. A scorer attached as an
   `OnlineScorer` to no agent is `invalid_input`. Each job is built from a run of the
   trace (`TraceSummary.run_ids` of RFC 0013) whose agent has this scorer as an
   `OnlineScorer`, with that agent's filter; runs with `Run.experiment` set are skipped
   and counted (rule 8). Each job's `trace` (`JobTrace { trace_id, root_span_id }`) is read from that stored
   `Run`, never from the trace's own root span; runs without `root_span_id` are skipped
   and counted. So the score ids match the online path, and scores already present for
   the same scorer and run are replaced. Whether a run's content is stored is
   checked by the worker (rule 9), not by the route. It needs a configured `Queue`; without one,
   `unsupported`. Like the queue path of rule 4, it waits for RFC 0014's content capture.
7. Scorers on workflow steps come with workflows (Phase 4), on the same worker.
8. Runs of an experiment (`Run.experiment` set) are never scored online: they have
   their own scorers, and production metrics stay clean.
9. A queued job (rule 4) may arrive before the run's spans reach the trace store. The worker
   retries a job whose content is missing twice, 10 and 60 seconds later, before it
   counts the run as without content.
10. Backfill has no `RequestContext` (it is not stored). Runs of an agent whose filter
    for this scorer reads `context.*` are skipped and counted, like the other skips of
    rule 6; filters on stored ids (tenant, project, agent, thread, resource, user) are
    applied. A trace whose `TraceSummary.run_ids` is incomplete (RFC 0013 keeps at most
    64) is backfilled for the runs listed and counted as partial.

The hand-off, in `krusta_core::online` (not wire types: they stay in the process):

```rust
/// A finished run handed to online scoring, with the scorers that selected it. Built with
/// `OnlineRun::new(run, messages, spans, scorers) -> Result<Self>`: no scorer or more
/// than 100 is `invalid_input`, a repeated name `conflict`. Read with getters or
/// `into_parts`.
pub struct OnlineRun {
    run: Run,                    // ids, trace and root span ids, owner
    messages: Vec<Message>,      // the run's input, then its new messages
    spans: Vec<SpanRecord>,      // as exported; empty without tracing
    scorers: Vec<OnlineScorer>,  // 1 to 100, distinct by name
}

/// What became of a run handed over. `#[must_use]`; a later variant is a run not taken.
#[non_exhaustive]
pub enum Handoff { Accepted, Full, Closed }

/// Takes finished runs to score; never waits and never fails the run.
pub trait OnlineScoring: Send + Sync + Debug {
    fn submit(&self, run: OnlineRun) -> Handoff;
}
```

The agent builder takes the scorers and the worker (`AgentBuilder::online_scorer` and
`AgentBuilder::online_scoring`); `build()` refuses scorers without a worker
(`invalid_input`) and two scorers with one name (`conflict`). The worker,
`krusta_evals::online::OnlineWorker`, implements `OnlineScoring` over a `ScoreStore`, with
the limits of rule 4: a bounded queue (`capacity`, default 1024), at most `concurrency`
scorers at once (default 4) and a `timeout` per scorer (default 60 s), all set on its
builder, where zero is `invalid_input`. A scorer starts only once a permit is free, so a
busy worker fills its queue and `submit` answers `Full`. Each graded result is written as
its own `ScoreRecord` (source `online`, no author) in the run's tenant, about the run's
root span (`ScoreTarget::Trace` with the run id) or, without tracing, the run
(`ScoreTarget::Run`). The conversation is split into turns at each user message. A
`not_scorable` result, an error, a panic, a score under another name than the scorer's (it
could replace another scorer's score), a timeout, or a write that fails or does not end
within the timeout is counted, never retried;
`OnlineWorker::stats()` returns the counters (accepted, dropped, scored, not scorable,
failed, timed out, store errors), the metric of rules 1 and 4.

Once content capture lands (rule 4), with a `Queue` configured, the worker turns each
`OnlineRun` into an `OnlineScoreJob` from its own task (`submit` only buffers, since
`Queue::enqueue` is async) and drops the in-memory content: the job's consumer reads it
back from the stores. For a run suspended and then resumed, `OnlineRun` holds the trace
and root span of the last segment, and the whole run's messages: its input (the thread's
history included) and every message it added, in both segments. The agent selects the run
when it completes, through `generate`, `resume`, `stream`, the structured runs and
`AgentRunner::start`, and hands it over once its spans are exported.

### Store traits (`krusta_core::connector`)

Three traits, because a backend may keep datasets but not scores, and because each has its
own conformance suite. They follow RFC 0011: every method works in one tenant, given as
its first argument or inside the record it writes, and a record of tenant A is never read,
changed or deleted through tenant B. Reads of one record return `Result<Option<T>>`;
lists take a `PageRequest` and return a `Page`.

```rust
#[async_trait]
/// Every method except `create_dataset`, `get_dataset`, `get_dataset_by_name`,
/// `list_datasets` and `delete_dataset` names a dataset: for one missing in the tenant
/// (the same id in another tenant included) it answers `not_found`, checked before any
/// other rule; `get_item` included. The exceptions are `hide_item` and `purge_item`,
/// which answer `Ok` (with nothing purged) for a missing dataset or item: they are
/// idempotent. A `version` above the dataset's `latest_version` (or any version of a
/// dataset with no version yet) is `invalid_input` in `get_item` and `list_items`.
pub trait DatasetStore: Send + Sync {
    /// Creates a dataset from `new` in `tenant` and returns it (id, timestamps,
    /// `latest_version: None`, `item_count: 0` set by the store). `conflict` when the
    /// name exists in the tenant.
    async fn create_dataset(&self, tenant: &TenantId, new: &NewDataset) -> Result<Dataset>;
    async fn get_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<Option<Dataset>>;
    async fn get_dataset_by_name(&self, tenant: &TenantId, name: &DatasetName) -> Result<Option<Dataset>>;
    /// By name.
    async fn list_datasets(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<Dataset>>;
    /// Applies the fields set in `patch` (name, description, schemas, metadata) and
    /// returns the dataset. Never touches versions or counts, so it cannot race with
    /// `write_items`. `not_found` for an unknown id; `conflict` for a name another dataset
    /// of the tenant has. Does not create a version.
    async fn update_dataset(&self, tenant: &TenantId, id: &DatasetId, patch: &DatasetPatch)
        -> Result<Dataset>;
    /// Deletes the dataset, its items, their history and its versions. Idempotent.
    async fn delete_dataset(&self, tenant: &TenantId, id: &DatasetId) -> Result<()>;

    /// Applies one write as one new version, atomically, and returns it. See the rules
    /// below.
    async fn write_items(&self, tenant: &TenantId, dataset: &DatasetId, write: &ItemWrite)
        -> Result<DatasetVersion>;
    /// Writes `items` into a dataset that has no version yet, keeping their ids (an item
    /// without one gets a new id), as version 1. `conflict` when the dataset already has a version; at most 100 000
    /// items; atomic. Backends may write in chunks inside one transaction.
    async fn import_items(&self, tenant: &TenantId, dataset: &DatasetId, items: &[NewItem])
        -> Result<DatasetVersion>;
    /// The item as of `version` (latest when `None`); `None` when absent, deleted or hidden then.
    async fn get_item(&self, tenant: &TenantId, dataset: &DatasetId, id: &DatasetItemId,
        version: Option<DatasetVersion>) -> Result<Option<DatasetItem>>;
    /// Items as of `version` (latest when `None`), by item id in byte order (SQL stores
    /// sort with a binary collation, such as `COLLATE "C"`).
    async fn list_items(&self, tenant: &TenantId, dataset: &DatasetId,
        version: Option<DatasetVersion>, filter: &ItemFilter, page: &PageRequest)
        -> Result<Page<DatasetItem>>;
    /// Every revision of an item, oldest first; empty for an item that is missing,
    /// purged or hidden. Cursors of `list_datasets` (a name), `list_items` (an item id),
    /// `item_history` and `list_versions` (a version) are parsed by helpers in
    /// `krusta_core::dataset`, so every backend reads the same cursors.
    async fn item_history(&self, tenant: &TenantId, dataset: &DatasetId, id: &DatasetItemId,
        page: &PageRequest) -> Result<Page<ItemRevision>>;
    /// Versions of a dataset, newest first.
    async fn list_versions(&self, tenant: &TenantId, dataset: &DatasetId, page: &PageRequest)
        -> Result<Page<VersionInfo>>;
    /// Hides the item from every version and every read (`get_item`, `list_items`,
    /// `item_history`, snapshots) and from `item_count`, keeping its revisions until
    /// `purge_item`. An update or delete of it is then `not_found`. Idempotent.
    async fn hide_item(&self, tenant: &TenantId, dataset: &DatasetId, id: &DatasetItemId)
        -> Result<()>;
    /// Removes every revision of the item, hidden or not. Idempotent. Does not create a
    /// version, and the versions it was written in stay listed, with `changed`
    /// unchanged. Returns the trace ids of `ItemSource::Trace` in the removed
    /// revisions, deduplicated, at most 10 000 (`truncated` beyond); empty when there
    /// was nothing to remove.
    async fn purge_item(&self, tenant: &TenantId, dataset: &DatasetId, id: &DatasetItemId)
        -> Result<PurgedSources>;
}

/// What `create_dataset` takes: the fields a caller chooses.
pub struct NewDataset { pub name: DatasetName, pub description: Option<String>,
    pub input_schema: Option<Value>, pub ground_truth_schema: Option<Value>,
    pub metadata: Map<String, Value> }

/// Fields to change; `None` leaves a field as it is. `Some(None)` clears an optional one.
/// On the wire an absent field is `None` and `null` is `Some(None)`: the double options
/// use `#[serde(default, deserialize_with = "present")]`, a small helper in
/// `krusta-core` that wraps any present value, `null` included, in `Some` (no new
/// dependency), with a schema that allows `null`. A test checks both cases.
pub struct DatasetPatch { pub name: Option<DatasetName>, pub description: Option<Option<String>>,
    pub input_schema: Option<Option<Value>>, pub ground_truth_schema: Option<Option<Value>>,
    pub metadata: Option<Map<String, Value>> }

/// One write: creates, updates and deletes, applied as one version.
pub struct ItemWrite {
    /// 0 to 1000 items to create or update.
    pub upsert: Vec<NewItem>,
    /// 0 to 1000 items to delete.
    pub delete: Vec<DatasetItemId>,
    /// The version the caller read: `Some(0)` means "the dataset has no version yet". The
    /// write fails with `conflict`, writing nothing, when it differs from the dataset's.
    pub expected_version: Option<u64>,
}

/// Item search. `text` (1 to 200 characters) matches, case-insensitively (ASCII case
/// folding) and literally (no wildcards), a substring of any string value inside
/// `input`, `ground_truth` or `metadata`; keys and non-string values are not searched,
/// so every backend gives the same answer. `source` keeps items whose source has that
/// type.
pub struct ItemFilter { pub text: Option<String>, pub source: Option<ItemSourceKind> }

/// One version, from the versions table (kept apart from revisions so purge cannot
/// remove a version).
pub struct VersionInfo { pub version: DatasetVersion, pub created_at: Timestamp, pub changed: u64 }
```

`write_items` rules, each checked by the suite:

- An empty write (no upsert, no delete) is `invalid_input`; so is an id that appears twice
  in `upsert`, twice in `delete`, or in both.
- A `NewItem` without `id` creates an item with a new id. With an `id`, it updates that
  item; an id the dataset never had, or one deleted or hidden at the latest version, is
  `not_found` (`import_items` is the only way to choose ids; a deleted item is not
  revived, write a new one).
- Deleting an id that is absent, already deleted or hidden at the latest version is
  `not_found`.
- Without `expected_version`, concurrent writes all succeed, as consecutive versions.
- A schema set on the dataset is checked for every upserted item; a failure is
  `invalid_input` naming the item's index, and nothing is written.
- Any error writes nothing and creates no version.

```rust
#[async_trait]
pub trait ExperimentStore: Send + Sync {
    /// Creates the experiment in its tenant; `conflict` when the id exists.
    async fn create_experiment(&self, experiment: &Experiment) -> Result<()>;
    /// Moves `id` from status `from` to `to`, setting `started_at` or `finished_at`;
    /// `Ok(false)` when its status is not `from` or it does not exist.
    /// `error` is stored with the move (required when `to` is `Failed`, else
    /// `invalid_input`; ignored otherwise).
    async fn transition_experiment(&self, tenant: &TenantId, id: &ExperimentId,
        from: ExperimentStatus, to: ExperimentStatus, error: Option<&ExperimentError>)
        -> Result<bool>;
    /// Replaces the summary of a `Running` experiment; `Ok(false)` otherwise.
    async fn update_experiment_summary(&self, tenant: &TenantId, id: &ExperimentId,
        summary: &ExperimentSummary) -> Result<bool>;
    /// Sets `cancel_requested` (a field of `Experiment`); `not_found` when absent.
    async fn request_cancel(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()>;
    // Leases. Provided: `unsupported`; all three or none. A store-backed run needs
    // them: `ExperimentRunner::run` and `POST /experiments` answer `unsupported` on a
    // store without leases.
    /// `not_found` for an experiment missing in the tenant. A terminal experiment:
    /// `Finished`, nothing changed. A live lease (not expired by the store's clock) of
    /// another owner: `Held` with it, nothing changed. Otherwise (none, expired, or the
    /// caller's own) the lease is written for `owner`, expiring `ttl` from now:
    /// `Claimed`.
    async fn claim_experiment(&self, tenant: &TenantId, id: &ExperimentId,
        owner: &WorkerId, ttl: ClaimTtl) -> Result<ExperimentClaimOutcome>;
    /// Extends the lease when `owner` holds it live and the experiment is not terminal;
    /// `Ok(false)` otherwise (expired, another owner, terminal, missing). By owner, not by fence: one runner per experiment, and
    /// every write it makes is already conditional on `Running`.
    async fn renew_experiment_claim(&self, tenant: &TenantId, id: &ExperimentId,
        owner: &WorkerId, ttl: ClaimTtl) -> Result<bool>;
    /// Up to `limit` experiments of any tenant (the only method that spans tenants)
    /// that are not terminal and whose lease expired at least `grace` ago (a `Pending`
    /// one too: a server that died between claim and start), or that have no lease and
    /// were created at least `grace` ago (a server that died between create and claim).
    /// Oldest first. `grace` beyond `ClaimTtl::MAX` is `invalid_input`.
    async fn list_lapsed_experiments(&self, grace: Duration, limit: u32)
        -> Result<Vec<(TenantId, ExperimentId)>>;
    async fn get_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<Option<Experiment>>;
    /// Newest first; optionally only one dataset's.
    async fn list_experiments(&self, tenant: &TenantId, dataset: Option<&DatasetId>,
        page: &PageRequest) -> Result<Page<Experiment>>;
    /// Deletes the experiment and its item results. Idempotent. The route also calls
    /// `ScoreStore::delete_experiment_scores`, since scores may live in another backend.
    async fn delete_experiment(&self, tenant: &TenantId, id: &ExperimentId) -> Result<()>;
    /// Inserts or replaces the result of `(experiment, item)`. Fails with `not_found`
    /// when the experiment does not exist in the tenant, and with `conflict` when it is
    /// terminal, so a late writer cannot recreate results of a deleted or finished one.
    /// Returns the `seq` it assigned (the `seq` field of `result` is ignored); the
    /// suite checks that the returned values strictly increase per experiment.
    async fn put_item_result(&self, tenant: &TenantId, result: &ItemResult) -> Result<u64>;
    /// Results by item id, with the `scores` stored on them.
    async fn list_item_results(&self, tenant: &TenantId, experiment: &ExperimentId,
        page: &PageRequest) -> Result<Page<ItemResult>>;
    /// Results written after `after_seq`, by `seq` (each `put_item_result` gives the
    /// result the experiment's next `seq`, a retry included), at most `limit` (1 to
    /// 1000). What the SSE polling path reads.
    async fn item_results_since(&self, tenant: &TenantId, experiment: &ExperimentId,
        after_seq: u64, limit: u32) -> Result<Vec<ItemResult>>;
    /// Deletes `item`'s results in every experiment of `dataset` and writes a
    /// tombstone: a separate record keyed by `(tenant_id, dataset_id, item_id)` that
    /// holds only their run trace ids. Returns those ids, from the tombstone too on a
    /// repeated call (at most 10 000; `truncated` beyond). Idempotent. Tombstones are
    /// not results: no read (`list_item_results`, `item_results_since`,
    /// `compare_experiments`) returns them, and `delete_experiment` leaves them.
    async fn purge_item_results(&self, tenant: &TenantId, dataset: &DatasetId,
        item: &DatasetItemId) -> Result<PurgedResults>;
    /// Removes the tombstones `purge_item_results` left for `item`. Idempotent.
    async fn drop_purge_tombstones(&self, tenant: &TenantId, dataset: &DatasetId,
        item: &DatasetItemId) -> Result<()>;
    /// The comparison of `baseline` and `others` (1 to 9, distinct, same dataset), with
    /// one page of items by item id over the union of their results (cursor: the last
    /// item id), at most 100 per page, outputs left out. Aggregates and counters are
    /// computed over every result in the same call, never cached, so comparing a
    /// `Running` experiment shows its current state. Provided: `unsupported`.
    async fn compare_experiments(&self, tenant: &TenantId, baseline: &ExperimentId,
        others: &[ExperimentId], page: &PageRequest) -> Result<ExperimentComparison>;
}

/// Why an experiment failed (recovery: "server stopped"; a hook error; a target that
/// cannot run).
pub struct ExperimentError { pub code: ErrorCode, pub message: String }

pub enum ExperimentClaimOutcome { Claimed(ExperimentLease), Held(ExperimentLease), Finished }
pub struct ExperimentLease { pub experiment_id: ExperimentId, pub owner: WorkerId,
    pub expires_at: Timestamp }
pub struct PurgedResults { pub trace_ids: Vec<TraceId>, pub truncated: bool }
pub struct PurgedSources { pub trace_ids: Vec<TraceId>, pub truncated: bool }

#[async_trait]
pub trait ScoreStore: Send + Sync {
    /// Inserts or replaces (by id) up to 1000 records, atomically. A record whose
    /// `tenant_id` is not `tenant` is `internal`; an invalid record (`ScoreRecord::validate`:
    /// an id that is not its `score_id`, text over the caps) or an id twice is
    /// `invalid_input`; nothing is written on any error.
    async fn put_scores(&self, tenant: &TenantId, scores: &[ScoreRecord]) -> Result<()>;
    async fn get_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<Option<ScoreRecord>>;
    /// Newest first.
    async fn list_scores(&self, tenant: &TenantId, filter: &ScoreFilter, page: &PageRequest)
        -> Result<Page<ScoreRecord>>;
    /// Replaces the record with the same id, keeping its `created_at` (`not_found` when
    /// absent).
    async fn replace_score(&self, score: &ScoreRecord) -> Result<()>;
    /// Idempotent.
    async fn delete_score(&self, tenant: &TenantId, id: &ScoreId) -> Result<()>;
    /// Deletes every record whose target is an item of `experiment`. Idempotent.
    async fn delete_experiment_scores(&self, tenant: &TenantId, experiment: &ExperimentId)
        -> Result<()>;
    /// Deletes every record whose target is `item` in one of `experiments` (at most
    /// 1000). Idempotent.
    async fn delete_item_scores(&self, tenant: &TenantId, experiments: &[ExperimentId],
        item: &DatasetItemId) -> Result<()>;
    /// Deletes records created before `before`, at most `limit` (1 to 1000); returns how
    /// many. Retention, as RFC 0013's `prune`. Provided: `unsupported`.
    async fn prune_scores(&self, before: Timestamp, limit: u32) -> Result<u64>;
    /// Provided: `unsupported`.
    async fn score_stats(&self, tenant: &TenantId, query: &ScoreAggregateQuery)
        -> Result<AggregateResult>;

    // Annotation queues. Provided: `unsupported`; a backend implements all or none.
    async fn put_queue(&self, queue: &AnnotationQueue) -> Result<()>;
    async fn get_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<Option<AnnotationQueue>>;
    /// Newest `created_at` first, then by id.
    async fn list_queues(&self, tenant: &TenantId, page: &PageRequest) -> Result<Page<AnnotationQueue>>;
    /// Deletes the queue and its entries, not its scores. Idempotent.
    async fn delete_queue(&self, tenant: &TenantId, id: &AnnotationQueueId) -> Result<()>;
    /// Adds 1 to 1000 traces as `needs_review`; a trace already in the queue is left as
    /// it is.
    async fn add_to_queue(&self, tenant: &TenantId, queue: &AnnotationQueueId,
        traces: &[EntryTarget]) -> Result<()>;
    /// Sets or clears who should review an entry. `not_found` when it is not queued.
    async fn assign(&self, tenant: &TenantId, queue: &AnnotationQueueId, trace: &TraceId,
        to: Option<&PrincipalKey>) -> Result<()>;
    /// Oldest `added_at` first, then by trace id. `not_found` for an absent queue.
    async fn list_queue_entries(&self, tenant: &TenantId, queue: &AnnotationQueueId,
        status: Option<ReviewStatus>, page: &PageRequest) -> Result<Page<QueueEntry>>;
    /// One entry; `None` when the trace is not in the queue, `not_found` for an absent
    /// queue.
    async fn get_queue_entry(&self, tenant: &TenantId, queue: &AnnotationQueueId,
        trace: &TraceId) -> Result<Option<QueueEntry>>;
    /// In one atomic step: deletes the `Annotation` records of this queue, `reviewer`
    /// and trace, writes `scores`, and marks the entry reviewed by `reviewer`. So a
    /// field left out of a second review does not linger. `not_found` when the entry
    /// is not in the queue; `unsupported` for an entry in an `Unknown` status (only the
    /// store sees it). Nothing is written on any error.
    async fn submit_review(&self, tenant: &TenantId, queue: &AnnotationQueueId,
        trace: &TraceId, reviewer: Option<&PrincipalKey>, scores: &[ScoreRecord]) -> Result<()>;
}
```

`ItemSourceKind` is `ItemSource` without its fields (request-only, no fallback).
Cursors are keyset cursors in `krusta_core::page` shared by every backend (rule 34):
`(name)` for datasets, `(item_id)` for items and item results, `(version)` for versions
and history, `(created_at, id)` for experiments, scores and queues, `(added_at,
trace_id)` for queue entries. Score cursors are `krusta_core::page::ScoreCursor`
(`<created_at millis>:<score id>`, newest first, then by id); SQL stores compare ids
bytewise (`COLLATE "C"` in Postgres, SQLite's default `BINARY`).

Items and revisions can each be up to `MAX_ITEM_BYTES` (1 MiB), and item results hold
outputs too, so a page of them also ends before its records would pass
`krusta_core::page::MAX_PAGE_BYTES` (8 MiB) of stored size, keeping at least one, and then
carries a next cursor; the limit alone could build a response past the 16 MiB a client
reads. `PageRequest::split_overfetch_sized` does the cut for every backend.

Queue cursors are `QueueCursor` (`<created_at millis>:<queue id>`, newest first) and
`EntryCursor` (`<added_at millis>:<trace id>`, oldest first). The entries of one
`add_to_queue` call share one `added_at`. The store-free checks of `add_to_queue` and
`submit_review` are `feedback::check_entry_batch` and `feedback::check_review_batch`:
every record of a review must be an `Annotation` record of that queue, trace and
reviewer (`is_review_record`), else `internal` (the server builds them). A review
without a reviewer replaces the earlier one without a reviewer, so SQL stores match a
null author with `IS NULL`.

SQL backends keep item revisions in one table keyed by `(tenant_id, dataset_id,
item_id, version)`; reading version *N* selects, per item, the highest version at most
*N*, and drops deletions. Scores are keyed by `(tenant_id, id)` with indexes on
`(tenant_id, trace_id)`, `(tenant_id, experiment_id)` and `(tenant_id, scorer,
created_at)`, plus `(created_at)` alone for `prune_scores`, which spans tenants. Every primary key and
index starts with `tenant_id` (RFC 0011), except that `(created_at)` retention index, like
RFC 0013's `(start_ns)`. The tables live in
the same database as the trace store of RFC 0013, so a trace and its scores are one
connection away; the traits stay separate so that a ClickHouse trace store (#60) can sit
next to a Postgres score store.

`krusta_testkit::{dataset_store, experiment_store, score_store}::run_all` check the contract: versions and
history, `expected_version` conflicts, delete versus purge, reading old versions, two
tenants with the same ids, atomic batches, paging, joins of results and scores, the
review rules.

### HTTP routes (`krusta-server`)

All under `/v1`, bound to the caller's tenant (RFC 0011: the stores of this RFC take the
tenant on every call, and the routes pass the caller's), with the usual error body. Lists
take `limit` and `cursor`. The write answers the version it created:

```rust
/// Response of `POST /v1/datasets/{id}/items`.
#[non_exhaustive]
pub struct ItemWriteResult {
    pub version: DatasetVersion,
}
```

| Method and path | Does |
|---|---|
| `GET, POST /datasets` | list, create |
| `GET, PATCH, DELETE /datasets/{id}` | read, update, delete |
| `GET /datasets/{id}/versions` | list versions |
| `GET, POST /datasets/{id}/items` | list (`version`, `q`, `source`), batch write (creates a version; answers `ItemWriteResult`) |
| `GET /datasets/{id}/items/{item}` | read (`version`) |
| `GET /datasets/{id}/items/{item}/history` | item history |
| `POST /datasets/{id}/items/{item}/purge` | purge (delete goes through the batch write) |
| `POST /datasets/{id}/items/from-trace` | add an item from a trace |
| `GET /datasets/{id}/snapshot?version=N`, `POST /datasets/{id}/snapshot` | export (streamed), import into an empty dataset (answers `ItemWriteResult`); JSON Lines as `application/x-ndjson` (import also takes `application/jsonl`), body at most `MAX_SNAPSHOT_BYTES` |
| `GET, POST /experiments` | list (`dataset_id`), start one on the server (an agent of the app) |
| `GET, DELETE /experiments/{id}` | read, delete |
| `POST /experiments/{id}/cancel` | cancel |
| `GET /experiments/{id}/events` | SSE of `ExperimentEvent` |
| `GET /experiments/{id}/items` | item results with scores |
| `POST /experiments/compare` | `{ "baseline": id, "experiments": [ids] }` |
| `GET /scores`, `GET, PUT, DELETE /scores/{id}`, `POST /scores/stats` | scores (records are created by feedback, reviews, experiments and online scoring, never directly) |
| `POST /feedback` | one or a batch of `FeedbackRequest` |
| `GET /traces/{id}/scores`, `GET /runs/{id}/scores` | the scores of a trace or a run (the trace and run routes themselves do not change) |
| `GET /scorers`, `POST /scorers/{name}/backfill` | registered scorers, re-scoring |
| `GET, POST /annotation-queues`, `GET, DELETE /annotation-queues/{id}` | queues |
| `GET, POST /annotation-queues/{id}/entries`, `PUT /annotation-queues/{id}/entries/{trace}/assignee`, `POST /annotation-queues/{id}/entries/{trace}/review` | entries, assignment, review |

The annotation queue routes answer `201` with the queue on create, `200` with the
reviewed entry on review, and `204` on adding entries, assigning and deleting.

`PUT /scores/{id}` takes a `ScoreUpdate` (`value`, `comment`, `metadata`) and answers
the changed record. It replaces `comment` and `metadata` (absent clears them) and, with
`value`, the value of a `Feedback` record (a `FeedbackValue`, the direction kept); a
value on any other record is `invalid_input`: a review changes by reviewing again, and
machine scores are not edited by hand. `source`, `target`, `author` and the scorer never
change. The last write wins: a change built from a stale read can undo a review that
landed in between (a version precondition is an open question). Who may change or
delete a record is under "Who may do what" below.

```rust
/// Body of `PUT /scores/{id}`; replaces what it names, absent clears.
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct ScoreUpdate {
    /// Only for `Feedback` records; absent keeps the value.
    pub value: Option<FeedbackValue>,
    pub comment: Option<String>,
    pub metadata: Map<String, Value>,
}
```

`POST /feedback` takes one `FeedbackRequest` or an array of 1 to 100, checks and resolves
every request before writing, and answers `201` with the stored records in request order:

```rust
/// Response of `POST /v1/feedback`.
#[non_exhaustive]
pub struct FeedbackResult {
    pub scores: Vec<ScoreRecord>,
}
```

A record replaced by the write (the same feedback sent again) comes back with its first
`created_at`. `GET /scores/{id}` follows the delete rule below: a record the caller may not
change or delete answers `not_found`, like an unknown id, and `DELETE /scores/{id}` answers
`204` without deleting anything, like `DELETE /threads/{id}`.
Feedback by trace id on a run's root span has the id of the same feedback sent by run id
(the id leaves the run out); when it replaces such a record, the record keeps its
`run_id`, so it stays in the run's scores. An agent principal acting for a user has that
user's key (RFC 0011), so feedback it sends is stored as the user's. A principal of a kind
the server does not know has no key and gets `policy_denied`: its feedback would share
ids with every other such caller's.

#### Starting an experiment on the server

```rust
/// Body of `POST /v1/experiments`.
#[non_exhaustive]
pub struct CreateExperimentRequest {
    /// 1 to 200 characters, like a `workflow_id` or `custom` target name.
    pub name: String,
    pub dataset_id: DatasetId,
    /// Default: the dataset's latest version; a dataset with no version is
    /// `invalid_input`.
    pub dataset_version: Option<DatasetVersion>,
    /// `agent` (registered in the app) or `scorer` (registered with
    /// `ServerBuilder::scorer`); `custom` and `workflow` are `unsupported` on the server.
    pub target: ExperimentTarget,
    /// 1 to 20 distinct scorers registered with `ServerBuilder::scorer`; an unknown or
    /// repeated name is `invalid_input`.
    pub scorers: Vec<ScorerName>,
    /// Defaults as in `ExperimentConfig`.
    pub config: Option<ExperimentConfig>,
    pub metadata: Map<String, Value>,
}
// The whole request is at most 256 KiB of JSON, metadata included (`invalid_input`).
```

Experiments started through the server run in the server process, on a task that
outlives the request, with `ExperimentRunner::run`. Their runs are stored like any
other (with `Run.experiment` set) but are not live runs of RFC 0012's run manager: they
stream to no client, so an experiment's load is bounded by its `concurrency` and by the
experiments running at once. A tenant runs at most 4 experiments at once on one server
(`ServerBuilder::max_experiments_per_tenant`), and one server at most 16 across all
tenants (`ServerBuilder::max_experiments`); one more answers `rate_limited`, whatever
the target, so scorer-target experiments that start no runs are bounded too. The body is
read up to twice the request's cap (512 KiB) before it is parsed.
The route answers `201` with the experiment once it runs (or is already over), so it can
be read right away; an unknown agent or scorer is `invalid_input`, and so is an agent
target with a `version` (the server records the version that ran). A server without
dataset, experiment and score stores answers `unsupported`. Scorers are registered with
`ServerBuilder::scorer`.

RFC 0012's claims are keyed by run, so experiments get their own small lease in
`ExperimentStore`, with the same `ttl` and store clock as RFC 0012's claims but no
generation or fence (see the trait):
`claim_experiment`, `renew_experiment_claim` and `list_lapsed_experiments`. The server
that starts an experiment claims it and renews the claim while it runs. The recovery
worker lists lapsed experiments of every tenant and marks each `Failed` with the
reason "server stopped" (code `timeout`; its runs are failed too, never restarted, see
the tool mocks), or `Cancelled` when its cancel was requested. It claims each one first,
so an experiment a live server took meanwhile is left alone; every server runs it, since
the claim and the conditional status change keep two servers from both ending one. A runner
whose renewals fail past its lease and the grace is ended the same way, although its
server still runs: it then sees the lost lease and stops, and writes nothing more.

Status changes are conditional, so three writers (the runner, cancel, recovery) never
overwrite each other: `transition_experiment(tenant, id, from, to)` changes the record
only when its status is `from`, and says whether it did, like `transition_run`. The
runner's progress writes (`update_experiment_summary`) apply only to a `Running`
experiment. `POST /cancel` sets `cancel_requested` through the store; the owning server
checks it when it renews its claim (every third of the TTL), cancels its token, and moves the
experiment from `Running` to `Cancelled`. `DELETE` of a `Running` or `Pending` experiment
answers `conflict` while it holds a live lease (cancel it first), and deletes it
otherwise. The route finds out by claiming the experiment for a worker whose id it
derives from the tenant and experiment ids: `Held` is the live lease; `Claimed` (a
lapsed lease, or none) keeps any other server from claiming it while it is deleted, and
a retry after a failed delete claims it again as the same owner. A store that keeps no
leases gives no such protection. The route deletes the score records last, also when
the experiment is already gone, so a retry finishes a delete that failed there. A
cancel of a terminal experiment answers `conflict`, like a cancel of a terminal run, and
`GET /experiments/{id}/items` of an unknown experiment answers `not_found`. The runner
(`ExperimentRunner::run` in CI too) claims and renews the lease the same way, so an
experiment whose process died is always found by recovery.

`GET /experiments/{id}/events` reads results from the store on every replica, the owning
one included, so it cannot reorder or drop them: it sends `ItemCompleted` for each
result of `item_results_since(last seq)` in `seq` order, with the SSE `id:` set to that
`seq`, and `ExperimentFinished` once the experiment is terminal. Each round reads the
experiment's status first, then drains `item_results_since` until it returns nothing,
and sends `ExperimentFinished` only if the status read first was terminal; since
`put_item_result` refuses a terminal experiment, every result is stored before the
status turns terminal, so none is missed. A route test checks a result stored just
before the final transition. The owning server wakes
the stream when it stores a result; other replicas poll every 2 seconds. A round reads
at most 100 results and reads again at once when it got that many, so a stream never
holds more than one batch. The stream also ends when the experiment is deleted or the
store fails (logged); the client reconnects with `Last-Event-ID` to go on. A request with
`Last-Event-ID` starts after that `seq`, so a client that reconnects to any replica
misses no result; a retried item appears again with its new result. `ItemStarted` and
`Dropped` exist only for in-process `ExperimentObserver`s, which may drop events as
described there. `cargo test` experiments (#68) use the runner directly, with no server.

#### Who may do what

The routes are bound to the caller's tenant and then checked by the `Authorizer` of
RFC 0011, which gains these `Target` variants (additive):

```rust
pub enum Target {
    // ...
    Dataset { dataset_id: DatasetId },
    Experiment { experiment_id: ExperimentId },
    /// Scores and feedback about a trace or run; `owner` is the run's owner.
    Scores { run_id: Option<RunId>, owner: Option<Principal> },
    AnnotationQueue { queue_id: AnnotationQueueId },
}
```

Until Phase 6 ships roles, the default `OwnerOnly` authorizer decides, following RFC 0006
for traces and RFC 0013 for anything that looks across traces:

- **Feedback** (`POST /feedback`) runs the same check as reading the run or trace
  (RFC 0006): with authentication on, a caller sends feedback only on runs it owns.
- **Tenant-wide tools** look inside traces the caller may not own: score lists and
  analytics, backfill, datasets (`from-trace` included), experiments (their outputs
  quote agent answers) and annotation queues (adding traces and reviewing them). With
  authentication on, they need `ProjectRole::Owner` at the tenant level, the same rule
  under which RFC 0013 lets a caller query spans of any trace of the tenant; they read
  trace content through RFC 0013's span queries, so RFC 0006's per-trace rule is not
  widened. Other callers get `policy_denied` (HTTP 403), as RFC 0013 now says too (this PR names the code there).
  Reviewers are people with that role until Phase 6 adds a reviewer role.
- **Scores of one trace or run** (`GET /traces/{id}/scores`, `GET /runs/{id}/scores`):
  a tenant Owner sees every record, for any trace or run of the tenant. Any other caller who may read the trace or run sees
  only the `Feedback` records it authored: judge reasons, reviewer notes and reviewer
  keys are internal to the team.
- **Changing a score** (`PUT`, `DELETE /scores/{id}`): a `Feedback` or `Annotation`
  record by its author or a tenant owner; machine records by a tenant owner.
- With authentication off (`krusta dev`, a single developer), the routes answer as the
  other routes do. There is no principal then, so `author` and `reviewed_by` are
  `None`, and the deterministic ids use the empty string for them.

`ScoreRecord.author`, `ScoreFilter.author`, `QueueEntry.assigned_to` and
`reviewed_by` are `PrincipalKey`s, which RFC 0011 kept internal. They go on the wire, so
`PrincipalKey` gains `Serialize`, `Deserialize`, `JsonSchema` and a validating
`TryFrom<String>` (`user:<id>` or `service_account:<id>`, the id checked as
`UserId` or `ServiceAccountId`).

## Impact on other RFCs and order of work

| RFC | Change | When |
|---|---|---|
| 0016 | None: this RFC uses `Score`, `ScoreResult`, `ScoreInput`, `ScorerName`, `Scorer` as defined there | — |
| 0013 | The score, dataset and experiment tables sit in the trace store's database; score analytics reuse `NumericAgg` and `AggregateResult`; optional score counters in `TraceSummary` later | When both land |
| 0013 (Proposed) | Its tenant-wide routes name their error code: `policy_denied` (HTTP 403) instead of `403 forbidden` | This PR |
| 0006 (Accepted) | Trace and run reads keep its ownership rules; the new tenant-wide routes follow RFC 0013's `ProjectRole::Owner` rule. One new event, `TraceStarted { trace_id, root_span_id }`, copied to `Run.trace_id` and `Run.root_span_id` | A docs-only PR, before the run fields code |
| 0004 (Accepted) | Streams carry the trace id in `TraceStarted`, after `RunStarted` and first in a resumed stream | A docs-only PR, before the run fields code |
| 0015 | `ObserveEvent::Score(ScoreRecord)` | With the scores PR |
| 0014 | Input and output attributes on agent and tool spans, needed by "add to dataset" and mocks from a trace | Before those two PRs |
| 0012 (Proposed) | `RunInput::tool_mocks`, `AgentRunner::supports_tool_mocks`, `ErrorCode::MockFailed`; the tool pipeline serves mocks after validation and before the policy chain; `RunInput::experiment` and the additive `Run.experiment`; recovery never restarts an experiment run, and such a run fails instead of waiting | In the tool mocks and experiment PRs |
| 0018 (Proposed) | A traced tool run emits `trace_started` after `run_started` | The docs PR of `TraceStarted` |
| 0012 (Proposed) | The additive `Run.trace_id` and `Run.root_span_id`; an open question on the traces of attempts recovered after a crash | The question in the docs PR of `TraceStarted`, the fields in step 5, before the score store |
| 0011 (Proposed) | Its rule that every index starts with `tenant_id` gets an exception for retention indexes that span tenants (RFC 0013's `(start_ns)`, this RFC's `(created_at)`) | In the scores PR |
| 0011 (Proposed) | Three more stores bound by `Scoped`; `Target` variants for datasets, experiments, scores and queues; `PrincipalKey` becomes a wire type | In the stores and routes PRs |

Order, one concern per PR:

1. This RFC.
2. Types in `krusta-core`: ids, datasets, items, mocks, snapshot format (no store yet),
   with schemas. Does not need RFC 0016.
3. `DatasetStore` with its suite and the memory backend, then SQLite, then Postgres.
4. Dataset routes, client, snapshot import and export.
5. Once RFC 0016's types are on `main`: `ScoreRecord`, `ScoreStore` (suite, memory,
   SQLite, Postgres), feedback and score routes. `Run.trace_id` and
   `Run.root_span_id` come first (score ids depend on both).
6. `MockSet` and the tool loop change (#445), then experiment types, `ExperimentStore`,
   the runner, routes, comparison (#67).
7. Online scoring (#65) in process, then the queue path and backfill once RFC 0014's
   content capture stores a run's messages on its root span.
8. Annotation queues and analytics (#58).
9. Studio pages: datasets (with CSV and JSON import), experiments and comparison, the
   Scorers tab with live online results per scorer (#65), scores on the trace view, and
   annotation queues.

## Alternatives considered

- **Copy the whole dataset on every version.** Simple to read, but a one-item fix to a
  large dataset copies everything. Revisions per item give the same reads with one row
  per change.
- **Feedback as its own record type.** Feedback and scores have the same shape (a value
  about a trace from someone), are shown together and exported together. One type keeps
  one table, one filter and one exporter path; `ScoreSource` tells them apart.
- **Mocks as a `ToolPolicy` that rewrites results.** A policy decides whether a call
  runs; it cannot return a result, and a mocked call must skip approval. A separate step
  in the pipeline is clearer.
- **Mocks by wrapping each `Tool`.** Works only for agents built in the same process and
  needs the agent rebuilt per item; passing them in `RunInput` works for any agent that
  runs the standard tool loop, and the agent stays shared.
- **One `EvalStore` trait.** Fewer names, but a backend that cannot run percentiles or
  queues would still have to answer them, and the suites would be one large suite.
- **Online scoring inside the run.** Simpler, but a slow or failing judge would slow or
  fail the user's response.

## Open questions

1. **JSON Schema validation** for `input_schema` and `ground_truth_schema` needs a
   validator crate (rule 5). Candidates: `jsonschema` (most complete, many dependencies)
   and `boon` (smaller). Until one is approved, setting a schema answers `unsupported`.
2. **Datasets per project.** RFC 0011 projects group work; datasets, experiments and
   queues could carry `project_id`. Left out until a project-scoped route needs it.
3. **Retention.** Scores follow RFC 0013's `RetentionPolicy` through `prune_scores`
   (like `prune`, it spans tenants, run by the server's background task). Experiments,
   item results and datasets are kept until deleted: they are deliberate work, not
   telemetry. Open: should deleting a trace by retention also delete its scores at once,
   rather than at their own age?
4. **Waiting for an experiment to start.** `POST /v1/experiments` answers when the
   runner's `experiment_started` event arrives. The runner's event queue drops its oldest
   events when full, so a run that floods it before that event is delivered makes the
   request wait for `experiment_finished`, that is the whole run. Lifecycle events could
   bypass the drop-oldest policy.
5. **Shutdown.** Experiments started on a server are not tracked when it shuts down:
   their runs are abandoned, and recovery fails them as "server stopped" once their lease
   lapses. A graceful shutdown could cancel them, so they end `cancelled` at once.
6. **Event streams per tenant.** Like run streams, experiment event streams have no
   limit of their own: each open one reads the store every 2 seconds while idle. Only
   tenant owners open them; a per-tenant cap can come if that load shows up.
7. **What an online score sees.** The worker's `ScoreInput` has no system prompt
   (`OnlineRun` does not carry it, and instructions may depend on the request), and its
   turns include the thread's history, so `output()` and `tool_calls()` cover earlier
   runs of the thread while the score is about this run (`output_text`, the last answer,
   is this run's). `OnlineRun` could carry the system prompt and the index where the
   run's own input starts.
