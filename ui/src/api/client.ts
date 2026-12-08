// Small fetch client for the Krusta API. The server that serves the Studio names the API
// URLs it may call (its own origin, `/v1`, by default; see `lib/servers.ts`), and the user
// picks one in Settings or the connect form. The bearer token of each server comes from
// `?token=` in the URL (then removed from the address bar) or from the Settings form.

import { parseEnvelope, type StreamEvent } from "../lib/events";
import { apiPath, chooseServer, linkServer, parseConfig, tokenKey, type StudioConfig } from "../lib/servers";
import { SseParser } from "../lib/sse";
import type {
  AgentInfo,
  AggregateResult,
  AnnotationQueue,
  CreateQueueRequest,
  CreateRunRequest,
  Dataset,
  DatasetItem,
  ErrorBody,
  Experiment,
  ExperimentComparison,
  ItemResult,
  ItemWrite,
  NewDataset,
  Page,
  QueueEntry,
  ReviewAnswer,
  ReviewStatus,
  Run,
  RunInfo,
  SpanRecord,
  RunStatus,
  ScoreAggregateQuery,
  ScoreRecord,
  ScorerInfo,
  ToolDecision,
  TraceDetail,
  TraceSummary,
  VersionInfo,
} from "./types";

const SERVER_KEY = "krusta.studio.server";

function readConfig(): StudioConfig {
  // Unit tests import this module outside a browser.
  if (typeof document === "undefined") return parseConfig(null, null);
  const meta = (name: string) => document.querySelector<HTMLMetaElement>(`meta[name="${name}"]`)?.content;
  return parseConfig(meta("krusta-studio-base-path"), meta("krusta-studio-api-urls"));
}

/** The settings the server wrote into the page: base path and API URLs. */
export const studioConfig: StudioConfig = readConfig();

// Read once per page: another tab switching server must not move this tab, whose cached
// data belongs to the server it started with.
let currentServer: string | undefined;

/** The API URL in use: the one picked in this browser, or the server's default. */
export function getServer(): string {
  currentServer ??= chooseServer(
    studioConfig.apiUrls,
    typeof window === "undefined" ? null : window.localStorage.getItem(SERVER_KEY),
  );
  return currentServer;
}

/** Switches to another of the offered API URLs; an unknown one is ignored. */
export function setServer(apiUrl: string): void {
  if (!studioConfig.apiUrls.includes(apiUrl)) return;
  currentServer = apiUrl;
  window.localStorage.setItem(SERVER_KEY, apiUrl);
}

/**
 * Reads `?token=` and `?server=` once and removes them from the address bar. The token is
 * stored for the server the link names (the default without `?server=`) and the Studio
 * switches to it; a token for a server this Studio does not offer is dropped.
 */
export function captureTokenFromUrl(): void {
  const url = new URL(window.location.href);
  const token = url.searchParams.get("token");
  const server = url.searchParams.get("server");
  if (token === null && server === null) return;
  if (token !== null) {
    const target = linkServer(studioConfig.apiUrls, server);
    if (target !== null) {
      setServer(target);
      setToken(token);
    }
  }
  url.searchParams.delete("token");
  url.searchParams.delete("server");
  window.history.replaceState(window.history.state, "", url);
}

/** The stored bearer token of the server in use, if any. */
export function getToken(): string | null {
  return window.localStorage.getItem(tokenKey(getServer()));
}

/** Stores the bearer token of the server in use, or clears it when empty. */
export function setToken(token: string): void {
  const key = tokenKey(getServer());
  if (token.trim() === "") window.localStorage.removeItem(key);
  else window.localStorage.setItem(key, token.trim());
}

/** An error answered by the API (`{"error": ErrorBody}`) or a network failure. */
export class ApiError extends Error {
  readonly code: ErrorBody["code"] | "network";
  readonly status: number;

  constructor(status: number, body: ErrorBody | undefined, fallback: string) {
    super(body?.message ?? fallback);
    this.name = "ApiError";
    this.status = status;
    this.code = body?.code ?? (status === 0 ? "network" : "unknown");
  }
}

/** True when the server answered 404, for example an older server without an endpoint. */
export function isNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404;
}

/**
 * A TanStack Query `refetchInterval` that polls every `ms` until the server answers 404
 * (an endpoint this server does not have), then stops asking.
 */
export function pollUnlessNotFound(ms: number): (query: { state: { error: unknown } }) => number | false {
  return (query) => (isNotFound(query.state.error) ? false : ms);
}

function headers(extra: Record<string, string> = {}): Headers {
  const h = new Headers(extra);
  const token = getToken();
  if (token) h.set("Authorization", `Bearer ${token}`);
  return h;
}

async function errorFrom(response: Response): Promise<ApiError> {
  let body: ErrorBody | undefined;
  try {
    const json = (await response.json()) as { error?: ErrorBody };
    body = json.error;
  } catch {
    body = undefined;
  }
  return new ApiError(response.status, body, `${response.status} ${response.statusText}`);
}

async function send(path: string, init: RequestInit = {}): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(apiPath(getServer(), path), init);
  } catch (err) {
    if (err instanceof DOMException && err.name === "AbortError") throw err;
    throw new ApiError(0, undefined, "Cannot reach the Krusta server.");
  }
  if (!response.ok) throw await errorFrom(response);
  return response;
}

async function getJson<T>(path: string, signal?: AbortSignal): Promise<T> {
  const response = await send(path, { headers: headers({ Accept: "application/json" }), signal: signal ?? null });
  return (await response.json()) as T;
}

function query(params: Record<string, string | number | undefined>): string {
  const q = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) if (value !== undefined) q.set(key, String(value));
  const s = q.toString();
  return s ? `?${s}` : "";
}

/** `GET /v1/health` (paths below are relative to the API URL in use). */
export function health(signal?: AbortSignal): Promise<{ status: "ok"; wire_version: "v1" }> {
  return getJson("/health", signal);
}

/** `GET /v1/agents`. */
export function listAgents(signal?: AbortSignal): Promise<Page<AgentInfo>> {
  return getJson("/agents", signal);
}

/** `GET /v1/traces`, newest first. */
export function listTraces(
  params: { limit?: number; cursor?: string | undefined; agent_id?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<TraceSummary>> {
  return getJson(`/traces${query(params)}`, signal);
}

/** `GET /v1/traces/{trace_id}`. */
export function getTrace(traceId: string, signal?: AbortSignal): Promise<TraceDetail> {
  return getJson(`/traces/${encodeURIComponent(traceId)}`, signal);
}

/**
 * `GET /v1/traces/{trace_id}/scores`, newest first: every score to a tenant owner, only
 * the caller's own feedback to anyone else.
 */
export function listTraceScores(
  traceId: string,
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<ScoreRecord>> {
  return getJson(`/traces/${encodeURIComponent(traceId)}/scores${query(params)}`, signal);
}

/** Sends `body` as JSON with `method` and reads the JSON answer. */
async function sendJson<T>(method: string, path: string, body: unknown, signal?: AbortSignal): Promise<T> {
  const response = await send(path, {
    method,
    headers: headers(
      body === undefined ? { Accept: "application/json" } : { Accept: "application/json", "Content-Type": "application/json" },
    ),
    body: body === undefined ? null : JSON.stringify(body),
    signal: signal ?? null,
  });
  return (await response.json()) as T;
}

/** `GET /v1/datasets`, by name. Datasets need the tenant's owner. */
export function listDatasets(
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<Dataset>> {
  return getJson(`/datasets${query(params)}`, signal);
}

/** `POST /v1/datasets`; a name already in use is `conflict`. */
export function createDataset(dataset: NewDataset): Promise<Dataset> {
  return sendJson("POST", "/datasets", dataset);
}

/** `GET /v1/datasets/{dataset_id}`. */
export function getDataset(datasetId: string, signal?: AbortSignal): Promise<Dataset> {
  return getJson(`/datasets/${encodeURIComponent(datasetId)}`, signal);
}

/** `DELETE /v1/datasets/{dataset_id}`: the dataset, its items and its versions. */
export async function deleteDataset(datasetId: string): Promise<void> {
  await send(`/datasets/${encodeURIComponent(datasetId)}`, { method: "DELETE", headers: headers() });
}

/** `GET /v1/datasets/{dataset_id}/items` as of `version` (default: the latest), by id. */
export function listDatasetItems(
  datasetId: string,
  params: { version?: number | undefined; q?: string | undefined; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<DatasetItem>> {
  return getJson(`/datasets/${encodeURIComponent(datasetId)}/items${query(params)}`, signal);
}

/** `GET /v1/datasets/{dataset_id}/versions`, newest first. */
export function listDatasetVersions(
  datasetId: string,
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<VersionInfo>> {
  return getJson(`/datasets/${encodeURIComponent(datasetId)}/versions${query(params)}`, signal);
}

/** `POST /v1/datasets/{dataset_id}/items`: one new version, written whole or not at all. */
export function writeDatasetItems(datasetId: string, write: ItemWrite): Promise<{ version: number }> {
  return sendJson("POST", `/datasets/${encodeURIComponent(datasetId)}/items`, write);
}

/**
 * `POST /v1/datasets/{dataset_id}/snapshot`: imports a snapshot (JSON Lines, as exported)
 * into an empty dataset as one version, keeping its item ids.
 */
export async function importDatasetSnapshot(datasetId: string, snapshot: string): Promise<{ version: number }> {
  const response = await send(`/datasets/${encodeURIComponent(datasetId)}/snapshot`, {
    method: "POST",
    headers: headers({ Accept: "application/json", "Content-Type": "application/x-ndjson" }),
    body: snapshot,
  });
  return (await response.json()) as { version: number };
}

/** `GET /v1/experiments`, newest first, optionally of one dataset. */
export function listExperiments(
  params: { dataset_id?: string | undefined; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<Experiment>> {
  return getJson(`/experiments${query(params)}`, signal);
}

/** `GET /v1/experiments/{experiment_id}`. */
export function getExperiment(experimentId: string, signal?: AbortSignal): Promise<Experiment> {
  return getJson(`/experiments/${encodeURIComponent(experimentId)}`, signal);
}

/** `GET /v1/experiments/{experiment_id}/items`: item results by item id. */
export function listExperimentItems(
  experimentId: string,
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<ItemResult>> {
  return getJson(`/experiments/${encodeURIComponent(experimentId)}/items${query(params)}`, signal);
}

/** `POST /v1/experiments/{experiment_id}/cancel`: asks the running experiment to stop. */
export function cancelExperiment(experimentId: string): Promise<Experiment> {
  return sendJson("POST", `/experiments/${encodeURIComponent(experimentId)}/cancel`, undefined);
}

/** `DELETE /v1/experiments/{experiment_id}`, with its results and scores. */
export async function deleteExperiment(experimentId: string): Promise<void> {
  await send(`/experiments/${encodeURIComponent(experimentId)}`, { method: "DELETE", headers: headers() });
}

/** `POST /v1/experiments/compare`: a baseline and 1 to 9 others, one page of items. */
export function compareExperiments(
  request: { baseline: string; experiments: string[]; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<ExperimentComparison> {
  return sendJson("POST", "/experiments/compare", request, signal);
}

/**
 * `POST /v1/spans/query` for one trace's spans, newest first. Unlike `getTrace` and
 * `findTrace`, it answers the tenant owner for every run's trace, as reviewers need.
 */
export function listTraceSpans(
  traceId: string,
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<SpanRecord>> {
  return sendJson("POST", "/spans/query", { filter: { trace_id: traceId }, ...params }, signal);
}

/**
 * `POST /v1/traces/query` for one trace's summary (its root, times, span count), or
 * `undefined` when the caller may not list it (it lists traces of the caller's own runs)
 * or it is not stored.
 */
export async function findTrace(traceId: string, signal?: AbortSignal): Promise<TraceSummary | undefined> {
  const page = await sendJson<Page<TraceSummary>>("POST", "/traces/query", { filter: { root: { trace_id: traceId } }, limit: 1 }, signal);
  return page.items[0];
}

/** `GET /v1/scorers`: the scorers the server registered, online scorers included. */
export function listScorers(signal?: AbortSignal): Promise<Page<ScorerInfo>> {
  return getJson("/scorers", signal);
}

/** `POST /v1/scores/stats`: measures over the tenant's scores (tenant owners only). */
export function scoreStats(query: ScoreAggregateQuery, signal?: AbortSignal): Promise<AggregateResult> {
  return sendJson("POST", "/scores/stats", query, signal);
}

/** `GET /v1/annotation-queues`. */
export function listQueues(
  params: { limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<AnnotationQueue>> {
  return getJson(`/annotation-queues${query(params)}`, signal);
}

/** `POST /v1/annotation-queues`. */
export function createQueue(request: CreateQueueRequest): Promise<AnnotationQueue> {
  return sendJson("POST", "/annotation-queues", request);
}

/** `GET /v1/annotation-queues/{queue_id}`. */
export function getQueue(queueId: string, signal?: AbortSignal): Promise<AnnotationQueue> {
  return getJson(`/annotation-queues/${encodeURIComponent(queueId)}`, signal);
}

/** `DELETE /v1/annotation-queues/{queue_id}`: the queue and its entries (scores stay). */
export async function deleteQueue(queueId: string): Promise<void> {
  await send(`/annotation-queues/${encodeURIComponent(queueId)}`, { method: "DELETE", headers: headers() });
}

/** `GET /v1/annotation-queues/{queue_id}/entries`, optionally of one status. */
export function listQueueEntries(
  queueId: string,
  params: { status?: ReviewStatus | undefined; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<QueueEntry>> {
  return getJson(`/annotation-queues/${encodeURIComponent(queueId)}/entries${query(params)}`, signal);
}

/** `POST /v1/annotation-queues/{queue_id}/entries`: adds traces to review (204). */
export async function addQueueEntries(
  queueId: string,
  entries: { trace_id: string; span_id?: string }[],
): Promise<void> {
  await send(`/annotation-queues/${encodeURIComponent(queueId)}/entries`, {
    method: "POST",
    headers: headers({ "Content-Type": "application/json" }),
    body: JSON.stringify({ entries }),
  });
}

/** `PUT .../entries/{trace_id}/assignee`: assigns the entry, or clears it with `null` (204). */
export async function assignQueueEntry(queueId: string, traceId: string, assignedTo: string | null): Promise<void> {
  await send(
    `/annotation-queues/${encodeURIComponent(queueId)}/entries/${encodeURIComponent(traceId)}/assignee`,
    {
      method: "PUT",
      headers: headers({ "Content-Type": "application/json" }),
      body: JSON.stringify({ assigned_to: assignedTo }),
    },
  );
}

/** `POST .../entries/{trace_id}/review`: writes the answers as scores, marks it reviewed. */
export function reviewQueueEntry(queueId: string, traceId: string, answers: ReviewAnswer[]): Promise<QueueEntry> {
  return sendJson(
    "POST",
    `/annotation-queues/${encodeURIComponent(queueId)}/entries/${encodeURIComponent(traceId)}/review`,
    { answers },
  );
}

/** `GET /v1/runs`, newest first: runs live in the server process (for example suspended). */
export function listRuns(
  params: { status?: RunStatus | undefined; agent_id?: string | undefined; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<RunInfo>> {
  return getJson(`/runs${query(params)}`, signal);
}

/** `POST /v1/runs/{run_id}/resume` with tool decisions. */
export async function resumeRun(runId: string, decisions: ToolDecision[]): Promise<Run> {
  const response = await send(`/runs/${encodeURIComponent(runId)}/resume`, {
    method: "POST",
    headers: headers({ "Content-Type": "application/json" }),
    body: JSON.stringify({ payload: { decisions } }),
  });
  return (await response.json()) as Run;
}

/** `POST /v1/runs/{run_id}/cancel`. */
export async function cancelRun(runId: string): Promise<void> {
  await send(`/runs/${encodeURIComponent(runId)}/cancel`, { method: "POST", headers: headers() });
}

/** Response header that carries the run id before any event arrives. */
const RUN_ID_HEADER = "Krusta-Run-Id";

/**
 * `POST /v1/agents/{agent_id}/runs` with `Accept: text/event-stream`. Calls `onRunId` once
 * the response headers arrive, then `onEvent` for every event until the stream ends or
 * `signal` aborts. Closing the stream does not stop the run: use `cancelRun`.
 */
export async function streamRun(
  agentId: string,
  request: CreateRunRequest,
  handlers: { onRunId: (runId: string) => void; onEvent: (event: StreamEvent) => void },
  signal: AbortSignal,
): Promise<void> {
  const response = await send(`/agents/${encodeURIComponent(agentId)}/runs`, {
    method: "POST",
    headers: headers({ Accept: "text/event-stream", "Content-Type": "application/json" }),
    body: JSON.stringify(request),
    signal,
  });
  const runId = response.headers.get(RUN_ID_HEADER);
  if (runId) handlers.onRunId(runId);
  if (!response.body) throw new ApiError(response.status, undefined, "The server sent no stream.");
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  const parser = new SseParser();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    for (const message of parser.push(value)) {
      const event = parseEnvelope(message.data);
      if (event) handlers.onEvent(event);
    }
  }
}
