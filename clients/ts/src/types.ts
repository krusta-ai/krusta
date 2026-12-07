/**
 * Friendly names for the wire types generated from the OpenAPI spec and the JSON Schemas
 * in `spec/schemas` (see `src/generated/v1.ts`).
 *
 * Clients must ignore unknown fields, and open enums (`ErrorCode`, `FinishReason`,
 * `SpanKind`, `ContentPart`, `RunEvent`, `HealthStatus`) may carry values added after this
 * client was built: always keep a `default` branch when switching on them.
 *
 * @module
 */

import type { components, paths } from "./generated/v1.js";

type Schemas = components["schemas"];

export type { components, paths };

/** Body of `GET /v1/health`. */
export type HealthResponse = Schemas["HealthResponse.schema"];
/** An agent registered in the app. */
export type AgentInfo = Schemas["AgentInfo.schema"];
/** Body of `POST /v1/agents/{agent_id}/runs`. */
export type CreateRunRequest = Schemas["CreateRunRequest.schema"];
/** A finished or suspended run with the messages it produced. */
export type RunResult = Schemas["RunResult.schema"];
/** One run event with its `run_id` and `seq`. Switch on `type`; unknown types pass through. */
export type EventEnvelope = Schemas["EventEnvelope.schema"];
/** One execution. */
export type Run = Schemas["Run.schema"];
/** Body of `POST /v1/runs/{run_id}/resume`. */
export type ResumeRunRequest = Schemas["ResumeRunRequest.schema"];
/** A conversation thread. */
export type Thread = Schemas["Thread.schema"];
/** A stored message. */
export type Message = Schemas["Message.schema"];
/** A run in a listing, with what a suspended run waits on. */
export type RunInfo = Schemas["RunInfo.schema"];
/** Why a run is suspended. */
export type Suspension = Schemas["Suspension"];
/** A trace in a listing. Times are nanoseconds as decimal strings. */
export type TraceSummary = Schemas["TraceSummary.schema"];
/** Every span of one trace. */
export type TraceDetail = Schemas["TraceDetail.schema"];
/** Conditions on spans; every set field must hold. Times are nanoseconds as decimal strings. */
export type SpanFilter = Schemas["SpanFilter"];
/** Status of a span, as a filter value. */
export type StatusFilter = Schemas["StatusFilter"];
/** Conditions on traces: on the root span and, optionally, on some span of the trace. */
export type TraceFilter = Schemas["TraceFilter"];
/** One span as stored. */
export type SpanRecord = Schemas["SpanRecord.schema"];
/** Body of `POST /v1/traces/aggregate`. */
export type AggregateQuery = Schemas["AggregateQuery.schema"];
/** Answer of `POST /v1/traces/aggregate`. */
export type AggregateResult = Schemas["AggregateResult.schema"];
/** Error body as sent on the wire. */
export type ErrorBody = Schemas["ErrorBody.schema"];
/** Stable error code (open enum: unknown values are mapped to `unknown`). */
export type ErrorCode = Schemas["ErrorCode"];
/** Status of a run. */
export type RunStatus = Schemas["RunStatus"];

/** One page of a paginated listing. Pass `next_cursor` as `cursor` to get the next one. */
export interface Page<T> {
  /** Items of this page. */
  items: T[];
  /** Cursor of the next page; absent on the last page. */
  next_cursor?: string;
}
