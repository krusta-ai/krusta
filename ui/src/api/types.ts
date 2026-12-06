// Wire types of the Krusta API v1, written by hand from spec/schemas and spec/openapi.
// They will be replaced by the generated client (`@krusta/client`, clients/ts) once it
// exists. Field names and shapes must match the JSON Schemas exactly.

export type RunStatus = "pending" | "running" | "suspended" | "completed" | "failed" | "cancelled";

type ErrorCode =
  | "invalid_input"
  | "not_found"
  | "conflict"
  | "unauthorized"
  | "timeout"
  | "cancelled"
  | "rate_limited"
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
  | { type: "message"; message: Message }
  | { type: "suspended"; reason: string; payload?: unknown }
  | { type: "run_finished"; status: RunStatus; usage: Usage; error?: ErrorBody | null };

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
