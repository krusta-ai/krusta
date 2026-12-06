// Small fetch client for the Krusta API. The Studio is served by the same server as the
// API, so requests use relative URLs. The bearer token comes from `?token=` in the URL
// (then removed from the address bar) or from the Settings form.

import { parseEnvelope, type StreamEvent } from "../lib/events";
import { SseParser } from "../lib/sse";
import type {
  AgentInfo,
  CreateRunRequest,
  ErrorBody,
  Page,
  Run,
  RunInfo,
  RunStatus,
  ToolDecision,
  TraceDetail,
  TraceSummary,
} from "./types";

const TOKEN_KEY = "krusta.studio.token";

/** Reads `?token=` once, stores it and removes it from the address bar. */
export function captureTokenFromUrl(): void {
  const url = new URL(window.location.href);
  const token = url.searchParams.get("token");
  if (token === null) return;
  setToken(token);
  url.searchParams.delete("token");
  window.history.replaceState(window.history.state, "", url);
}

/** The stored bearer token, if any. */
export function getToken(): string | null {
  return window.localStorage.getItem(TOKEN_KEY);
}

/** Stores the bearer token, or clears it when empty. */
export function setToken(token: string): void {
  if (token.trim() === "") window.localStorage.removeItem(TOKEN_KEY);
  else window.localStorage.setItem(TOKEN_KEY, token.trim());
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
    response = await fetch(path, init);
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

/** `GET /v1/health`. */
export function health(signal?: AbortSignal): Promise<{ status: "ok"; wire_version: "v1" }> {
  return getJson("/v1/health", signal);
}

/** `GET /v1/agents`. */
export function listAgents(signal?: AbortSignal): Promise<Page<AgentInfo>> {
  return getJson("/v1/agents", signal);
}

/** `GET /v1/traces`, newest first. */
export function listTraces(
  params: { limit?: number; cursor?: string | undefined; agent_id?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<TraceSummary>> {
  return getJson(`/v1/traces${query(params)}`, signal);
}

/** `GET /v1/traces/{trace_id}`. */
export function getTrace(traceId: string, signal?: AbortSignal): Promise<TraceDetail> {
  return getJson(`/v1/traces/${encodeURIComponent(traceId)}`, signal);
}

/** `GET /v1/runs`, newest first: runs live in the server process (for example suspended). */
export function listRuns(
  params: { status?: RunStatus | undefined; agent_id?: string | undefined; limit?: number; cursor?: string | undefined },
  signal?: AbortSignal,
): Promise<Page<RunInfo>> {
  return getJson(`/v1/runs${query(params)}`, signal);
}

/** `POST /v1/runs/{run_id}/resume` with tool decisions. */
export async function resumeRun(runId: string, decisions: ToolDecision[]): Promise<Run> {
  const response = await send(`/v1/runs/${encodeURIComponent(runId)}/resume`, {
    method: "POST",
    headers: headers({ "Content-Type": "application/json" }),
    body: JSON.stringify({ payload: { decisions } }),
  });
  return (await response.json()) as Run;
}

/** `POST /v1/runs/{run_id}/cancel`. */
export async function cancelRun(runId: string): Promise<void> {
  await send(`/v1/runs/${encodeURIComponent(runId)}/cancel`, { method: "POST", headers: headers() });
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
  const response = await send(`/v1/agents/${encodeURIComponent(agentId)}/runs`, {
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
