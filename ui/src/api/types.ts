// Wire types of the Krusta API v1, written by hand from spec/schemas and spec/openapi.
// They will be replaced by the generated client (`@krusta/client`, clients/ts) once it
// exists. Field names and shapes must match the JSON Schemas exactly.

export type RunStatus = "pending" | "running" | "suspended" | "completed" | "failed" | "cancelled";

type ErrorCode =
  | "invalid_input"
  | "not_found"
  | "route_not_found"
  | "conflict"
  | "unauthorized"
  | "timeout"
  | "cancelled"
  | "rate_limited"
  | "policy_denied"
  | "budget_exceeded"
  | "mock_failed"
  | "model"
  | "tool"
  | "backend"
  | "unsupported"
  | "internal"
  | "unknown";

export interface ErrorBody {
  code: ErrorCode;
  message: string;
}

export interface Usage {
  input_tokens?: number;
  output_tokens?: number;
}

type Role = "system" | "user" | "assistant" | "tool";

type ContentPart =
  | { type: "text"; text: string }
  | { type: "reasoning"; text: string }
  | { type: "tool_call"; call_id: string; name: string; arguments: unknown }
  | { type: "tool_result"; call_id: string; output: unknown; is_error?: boolean };

/** A stored message (`Message.schema.json`). */
interface Message {
  id: string;
  role: Role;
  content: ContentPart[];
  created_at: number;
  metadata?: Record<string, unknown>;
}

interface InputMessage {
  role: Role;
  content: ContentPart[];
}

interface ToolSpec {
  name: string;
  description: string;
  input_schema: unknown;
}

export interface AgentInfo {
  id: string;
  description?: string;
  tools: ToolSpec[];
}

export interface CreateRunRequest {
  messages: InputMessage[];
  thread_id?: string;
  resource_id?: string;
}

/** A run event. Types this version does not know are kept as `KnownEvent`-less objects. */
export type RunEvent =
  | { type: "run_started" }
  | { type: "text_delta"; text: string }
  | { type: "reasoning_delta"; text: string }
  | { type: "tool_call"; call_id: string; name: string; arguments: unknown }
  | { type: "tool_result"; call_id: string; output: unknown; is_error?: boolean }
  | { type: "usage"; usage: Usage }
  | { type: "message"; message: Message }
  | { type: "suspended"; reason: string; payload?: unknown }
  | { type: "run_finished"; status: RunStatus; usage: Usage; error?: ErrorBody | null }
  | { type: "step_started"; step_seq: number; kind: "model_call" | "tool_call" | "wait" | "unknown" }
  | { type: "step_retracted"; step_seq: number }
  | { type: "agent_version_changed"; from: string; to: string }
  | { type: "trace_started"; trace_id: string; root_span_id: string };

/** An event with its position in the run's stream (fields flattened on the wire). */
export type EventEnvelope = RunEvent & { run_id: string; seq: number };

type SpanKind = "agent" | "model" | "tool" | "workflow" | "step" | "custom";

export type SpanStatus = { type: "unset" } | { type: "ok" } | { type: "error"; message: string };

/** A finished span. Timestamps are nanoseconds as decimal strings (they exceed 2^53). */
export interface SpanRecord {
  trace_id: string;
  span_id: string;
  parent_span_id?: string | null;
  name: string;
  kind: SpanKind;
  start_time_unix_nano: string;
  end_time_unix_nano: string;
  status: SpanStatus;
  attributes?: Record<string, unknown>;
}

/** One row of `GET /v1/traces`. */
export interface TraceSummary {
  trace_id: string;
  name: string;
  start_time_unix_nano: string;
  end_time_unix_nano: string;
  status: SpanStatus;
  span_count: number;
  agent_id?: string;
  run_id?: string;
}

/** `GET /v1/traces/{trace_id}`. */
export interface TraceDetail {
  trace_id: string;
  spans: SpanRecord[];
}

/** A page of a list endpoint. */
export interface Page<T> {
  items: T[];
  next_cursor?: string;
}

/** What a run executes. */
interface RunTarget {
  type: "agent";
  agent_id: string;
}

/** A run (`Run.schema.json`). Timestamps are milliseconds. */
export interface Run {
  id: string;
  target: RunTarget;
  status: RunStatus;
  thread_id?: string;
  resource_id?: string;
  usage?: Usage;
  error?: ErrorBody | null;
  created_at: number;
  updated_at: number;
}

/** Why a run is suspended. Tool approvals use `ToolApprovalPayload`. */
interface Suspension {
  reason: string;
  payload?: unknown;
}

/** One row of `GET /v1/runs`: the run and, when suspended, why. */
export interface RunInfo {
  run: Run;
  suspension?: Suspension | null;
}

/** A tool call waiting for approval (`reason: "tool_approval"`). */
export interface PendingToolCall {
  call_id: string;
  name: string;
  arguments: unknown;
}

/** Decision on one pending tool call, sent to `POST /v1/runs/{id}/resume`. */
export interface ToolDecision {
  call_id: string;
  approved: boolean;
  note?: string;
}

/** What a score is about (`ScoreTarget` in `ScoreRecord.schema.json`). */
type ScoreTarget =
  | { type: "trace"; trace_id: string; span_id?: string; run_id?: string }
  | { type: "run"; run_id: string }
  | { type: "experiment_item"; experiment_id: string; item_id: string; trace_id?: string; run_id?: string }
  | { type: string };

/** Where a score came from; `type` may be a source added by a newer server. */
export type ScoreSource =
  | { type: "experiment" }
  | { type: "online" }
  | { type: "feedback" }
  | { type: "annotation"; queue_id: string }
  | { type: string };

/** A score record (`ScoreRecord.schema.json`, RFC 0017). */
export interface ScoreRecord {
  tenant_id: string;
  id: string;
  target: ScoreTarget;
  source: ScoreSource;
  score: {
    scorer: string;
    /** From 0 to 1. */
    value: number;
    /** `unknown` (a direction added by a newer server) reads as higher is better. */
    direction: "higher_is_better" | "lower_is_better" | "unknown";
    kind: string;
    label?: string;
    reason?: string;
    details?: Record<string, unknown>;
  };
  comment?: string;
  author?: string;
  metadata?: Record<string, unknown>;
  created_at: number;
  updated_at: number;
}

/** A dataset (`Dataset.schema.json`, RFC 0017). */
export interface Dataset {
  tenant_id: string;
  id: string;
  name: string;
  description?: string | null;
  input_schema?: unknown;
  ground_truth_schema?: unknown;
  metadata?: Record<string, unknown>;
  item_count: number;
  /** Absent before the first write. */
  latest_version?: number | null;
  created_at: number;
  updated_at: number;
}

/** Body of `POST /v1/datasets` (`NewDataset.schema.json`). */
export interface NewDataset {
  name: string;
  description?: string | null;
  metadata?: Record<string, unknown>;
}

/** Where a dataset item came from; `type` may be a source added by a newer server. */
export type ItemSource =
  | { type: "manual" }
  | { type: "trace"; trace_id: string; span_id?: string | null }
  | { type: "import"; file_name?: string | null }
  | { type: string };

/** A dataset item at a version (`DatasetItem.schema.json`). */
export interface DatasetItem {
  id: string;
  dataset_id: string;
  version: number;
  input: unknown;
  ground_truth?: unknown;
  metadata?: Record<string, unknown>;
  scorers?: string[];
  tool_mocks?: unknown[];
  /** What a tool call no mock covers does (`allow`, `deny`, or a newer policy). */
  unmocked_tool_policy?: string | null;
  source: ItemSource;
  created_at: number;
}

/** An item to create, or to update with its `id` (`NewItem.schema.json`). */
export interface NewItem {
  id?: string;
  input: unknown;
  ground_truth?: unknown;
  metadata?: Record<string, unknown>;
  scorers?: string[];
  tool_mocks?: unknown[];
  unmocked_tool_policy?: string | null;
  source?: ItemSource;
}

/** Body of `POST /v1/datasets/{id}/items` (`ItemWrite.schema.json`): 0 to 1000 of each. */
export interface ItemWrite {
  upsert?: NewItem[];
  delete?: string[];
  /** The version the caller read; `0` for no version yet. */
  expected_version?: number;
}

/** One version of a dataset (`VersionInfo.schema.json`). */
export interface VersionInfo {
  version: number;
  created_at: number;
  /** Items the write created, updated or deleted. */
  changed: number;
}

/** Which way a score is better; `unknown` (added by a newer server) reads as higher. */
export type ScoreDirection = "higher_is_better" | "lower_is_better" | "unknown";

/** Status of an experiment; a newer server may also send a status name not listed here. */
export type ExperimentStatus = "pending" | "running" | "completed" | "failed" | "cancelled" | "unknown";

/** What an experiment runs on each item (`ExperimentTarget` in `Experiment.schema.json`). */
export type ExperimentTarget =
  | { type: "agent"; agent_id: string; version?: string | null }
  | { type: "workflow"; workflow_id: string }
  | { type: "scorer"; scorer: string }
  | { type: "custom"; name: string }
  | { type: string };

/** One scorer over the items it scored (`ScoreAggregate`). */
export interface ScoreAggregate {
  count?: number;
  mean?: number | null;
  min?: number | null;
  max?: number | null;
  not_scorable?: number;
}

/** Counts and totals of an experiment (`ExperimentSummary`). */
export interface ExperimentSummary {
  total?: number;
  completed?: number;
  failed?: number;
  cancelled?: number;
  duration_ms?: number;
  usage?: Usage;
  /** Per scorer, over the items it scored. */
  scores?: Record<string, ScoreAggregate>;
}

/** One run of a target over a dataset version (`Experiment.schema.json`, RFC 0017). */
export interface Experiment {
  tenant_id: string;
  id: string;
  name: string;
  dataset_id: string;
  dataset_version: number;
  target: ExperimentTarget;
  scorers: string[];
  config: Record<string, unknown>;
  status: ExperimentStatus;
  cancel_requested?: boolean;
  summary?: ExperimentSummary;
  error?: { code: string; message: string } | null;
  metadata?: Record<string, unknown>;
  created_at: number;
  started_at?: number | null;
  finished_at?: number | null;
}

/** The outcome of one scorer on one item (`ScoreResult`). */
type ScoreResult =
  | {
      type: "scored";
      scorer: string;
      value: number;
      direction: ScoreDirection;
      kind: string;
      label?: string | null;
      reason?: string | null;
      details?: Record<string, unknown>;
    }
  | { type: "not_scorable"; scorer: string; reason: string }
  | { type: "unknown" };

/** Why an experiment item failed (`ItemFailure`). */
interface ItemFailure {
  kind: { type: string; code?: string };
  message: string;
}

/** The result of one dataset item in an experiment (`ItemResult.schema.json`). */
export interface ItemResult {
  experiment_id: string;
  item_id: string;
  item_version: number;
  status: "completed" | "failed" | "cancelled" | "unknown";
  attempts: number;
  duration_ms: number;
  output?: unknown;
  failure?: ItemFailure | null;
  scores?: ScoreResult[];
  run_id?: string | null;
  trace_id?: string | null;
  usage?: Usage;
  seq?: number;
}

/** One scorer across compared experiments; every list follows `experiments`. */
export interface ScorerComparison {
  scorer: string;
  direction: ScoreDirection;
  /** `null` where an experiment did not use the scorer. */
  aggregates: (ScoreAggregate | null)[];
  /** Mean minus the baseline's mean. */
  mean_delta: (number | null)[];
  improved: number[];
  regressed: number[];
  unchanged: number[];
}

/** Experiments compared item by item with a baseline (`ExperimentComparison.schema.json`). */
export interface ExperimentComparison {
  baseline: string;
  /** The baseline first, then the others in the order asked. */
  experiments: Experiment[];
  scorers: ScorerComparison[];
  /** One page of items; each has one result per experiment, `null` where it has none. */
  items: { items: { item_id: string; results: (ItemResult | null)[] }[]; next_cursor?: string | null };
}

/** The kind of answer a rubric field takes (`RubricKind`); `type` may be newer. */
type RubricKind =
  | { type: "boolean" }
  | { type: "scale"; min: number; max: number }
  | { type: "label"; options: string[] }
  | { type: "text" }
  | { type: string };

/** One question of an annotation queue's rubric; its answers are scores named `name`. */
export interface RubricField {
  name: string;
  kind: RubricKind;
  description?: string | null;
  /** Default: higher is better. */
  direction?: ScoreDirection | null;
  required?: boolean;
}

/** A queue of traces for people to review with a rubric (`AnnotationQueue.schema.json`). */
export interface AnnotationQueue {
  tenant_id: string;
  id: string;
  name: string;
  description?: string | null;
  rubric: RubricField[];
  created_at: number;
}

/** Body of `POST /v1/annotation-queues` (`CreateQueueRequest.schema.json`). */
export interface CreateQueueRequest {
  name: string;
  description?: string;
  rubric: RubricField[];
}

/** A review status; a newer server may send another name. */
export type ReviewStatus = "needs_review" | "reviewed" | "unknown";

/** A trace in an annotation queue (`QueueEntry.schema.json`). */
export interface QueueEntry {
  queue_id: string;
  trace_id: string;
  span_id?: string | null;
  status: ReviewStatus;
  /** `user:<id>` or `service_account:<id>`. */
  assigned_to?: string | null;
  reviewed_by?: string | null;
  reviewed_at?: number | null;
  added_at: number;
}

/** One answer of a review (`ReviewAnswer`). */
export interface ReviewAnswer {
  field: string;
  value:
    | { type: "boolean"; value: boolean }
    | { type: "scale"; value: number }
    | { type: "label"; label: string }
    | { type: "text"; text: string };
  comment?: string;
}

/** Who produces a scorer's scores; a newer server may send a kind not listed here. */
export type ScorerKind = "code" | "judge" | "human" | "unknown";

/** Static facts about a registered scorer (`ScorerInfo.schema.json`). */
export interface ScorerInfo {
  name: string;
  kind: ScorerKind;
  direction: ScoreDirection;
  description: string;
}

/** A source kind to filter scores by (`ScoreSourceKind`). */
export type ScoreSourceKind = "experiment" | "online" | "feedback" | "annotation";

/** The body of `POST /v1/scores/stats` (`ScoreAggregateQuery.schema.json`, RFC 0013). */
export interface ScoreAggregateQuery {
  filter: { from: number; to: number; source?: ScoreSourceKind; scorer?: string };
  group_by: ({ type: "scorer" } | { type: "source" } | { type: "label" } | { type: "author" })[];
  measures: ({ type: "count" } | { type: "value"; agg: { type: "avg" | "min" | "max" | "sum" } })[];
  bucket_ms?: number;
  limit?: number;
}

/** One group in one bucket of an aggregation (`AggregateRow`). */
interface AggregateRow {
  bucket_start_ms?: number | null;
  group: (string | number | boolean | null)[];
  values: (number | null)[];
}

/** The answer to an aggregation (`AggregateResult.schema.json`). */
export interface AggregateResult {
  rows: AggregateRow[];
  truncated?: boolean;
}
