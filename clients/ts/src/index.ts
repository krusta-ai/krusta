/**
 * TypeScript client for the Krusta HTTP API v1.
 *
 * ```ts
 * import { createKrustaClient } from "@krusta/client";
 *
 * const krusta = createKrustaClient({ baseUrl: "http://localhost:4111", token: "secret" });
 * for await (const event of krusta.streamRun("support", {
 *   messages: [{ role: "user", content: [{ type: "text", text: "Hi" }] }],
 * })) {
 *   if (event.type === "text_delta") process.stdout.write(event.text);
 * }
 * ```
 *
 * @module
 */

import createClient from "openapi-fetch";
import { KrustaError } from "./errors.js";
import type { paths } from "./generated/v1.js";
import { type ReconnectOptions, resumableEvents } from "./sse.js";
import type {
  AgentInfo,
  CreateRunRequest,
  EventEnvelope,
  HealthResponse,
  Message,
  Page,
  ResumeRunRequest,
  Run,
  RunInfo,
  RunResult,
  RunStatus,
  Thread,
  TraceDetail,
  TraceSummary,
} from "./types.js";

export { KrustaError } from "./errors.js";
export { parseSse, resumableEvents } from "./sse.js";
export type { ReconnectOptions, ResumableEventsOptions, SseMessage } from "./sse.js";
export type * from "./types.js";

/** Options of {@link createKrustaClient}. */
export interface KrustaClientOptions {
  /** Server URL, for example `http://localhost:4111` (without `/v1`). */
  baseUrl: string;
  /** Bearer token, sent as `Authorization: Bearer <token>` when set. */
  token?: string;
  /** `fetch` implementation; defaults to the global one. */
  fetch?: typeof globalThis.fetch;
  /** Reconnection policy of event streams. */
  reconnect?: ReconnectOptions;
}

/** Options accepted by every call. */
export interface RequestOptions {
  /** Aborts the request (and, for streams, stops reading and reconnecting). */
  signal?: AbortSignal;
}

/** Options of the streaming calls. */
export interface StreamOptions extends RequestOptions {
  /** Overrides the client's reconnection policy for this stream. */
  reconnect?: ReconnectOptions;
}

/** Options of {@link KrustaClient.streamRunEvents}. */
export interface StreamRunEventsOptions extends StreamOptions {
  /** Resume after this `seq`: only events with a greater `seq` are returned. */
  lastEventId?: number;
}

/** Pagination options. */
export interface PageOptions extends RequestOptions {
  /** Page size, 1 to 1000 (server default 50). */
  limit?: number;
  /** `next_cursor` of the previous page. */
  cursor?: string;
}

/** A typed client for one Krusta server. Every method throws {@link KrustaError} on errors. */
export interface KrustaClient {
  /** `GET /v1/health`. Needs no token. */
  health(options?: RequestOptions): Promise<HealthResponse>;
  /** `GET /v1/agents`. */
  listAgents(options?: RequestOptions): Promise<AgentInfo[]>;
  /** `POST /v1/agents/{agent_id}/runs`, waiting until the run finishes or suspends. */
  createRun(agentId: string, request: CreateRunRequest, options?: RequestOptions): Promise<RunResult>;
  /**
   * `POST /v1/agents/{agent_id}/runs` as a stream of events. Ends after `run_finished`
   * or `suspended`. A dropped connection is resumed transparently, without gaps or
   * duplicates. The run starts when iteration starts.
   */
  streamRun(agentId: string, request: CreateRunRequest, options?: StreamOptions): AsyncIterable<EventEnvelope>;
  /** `GET /v1/runs/{run_id}`. */
  getRun(runId: string, options?: RequestOptions): Promise<Run>;
  /**
   * `GET /v1/runs`: runs the server keeps in memory, newest first. Suspended runs carry
   * their `suspension` (reason and payload), e.g. for an approvals screen.
   */
  listRuns(options?: PageOptions & { status?: RunStatus; agentId?: string }): Promise<Page<RunInfo>>;
  /** `GET /v1/runs/{run_id}/events`: (re)attaches to a run's event stream. */
  streamRunEvents(runId: string, options?: StreamRunEventsOptions): AsyncIterable<EventEnvelope>;
  /** `POST /v1/runs/{run_id}/resume`. Follow progress with {@link streamRunEvents}. */
  resumeRun(runId: string, request: ResumeRunRequest, options?: RequestOptions): Promise<Run>;
  /** `POST /v1/runs/{run_id}/cancel`. */
  cancelRun(runId: string, options?: RequestOptions): Promise<Run>;
  /** `GET /v1/threads`: threads of a resource, newest first. */
  listThreads(resourceId: string, options?: PageOptions): Promise<Page<Thread>>;
  /** `GET /v1/threads/{thread_id}`. */
  getThread(threadId: string, options?: RequestOptions): Promise<Thread>;
  /** `DELETE /v1/threads/{thread_id}`. Succeeds also when the thread does not exist. */
  deleteThread(threadId: string, options?: RequestOptions): Promise<void>;
  /** `GET /v1/threads/{thread_id}/messages`: oldest first. */
  listMessages(threadId: string, options?: PageOptions): Promise<Page<Message>>;
  /** `GET /v1/traces`: newest first, optionally of one agent. */
  listTraces(options?: PageOptions & { agentId?: string }): Promise<Page<TraceSummary>>;
  /** `GET /v1/traces/{trace_id}`. */
  getTrace(traceId: string, options?: RequestOptions): Promise<TraceDetail>;
  /** The underlying `openapi-fetch` client, for calls not wrapped here. */
  readonly raw: ReturnType<typeof createClient<paths>>;
}

interface FetchResult<T> {
  data?: T;
  error?: unknown;
  response: Response;
}

/** Returns `data` of a successful call or throws the mapped {@link KrustaError}. */
/**
 * Rejects ids that are only dots: URL normalization would turn `/v1/runs/../events` into
 * `/v1/events`. The server rejects them too; this stops the request from going elsewhere.
 */
function safeId(value: string): string {
  if (/^\.+$/.test(value)) {
    throw new KrustaError("invalid_input", "ids must not consist only of dots", 0);
  }
  return value;
}

function unwrap<T>({ data, error, response }: FetchResult<T>): T {
  if (!response.ok || error !== undefined) {
    throw KrustaError.fromResponse(response.status, response.statusText, error);
  }
  return data as T;
}

/** Creates a client. Nothing is sent until a method is called. */
export function createKrustaClient(options: KrustaClientOptions): KrustaClient {
  const fetchImpl = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init));
  const headers: Record<string, string> = {};
  if (options.token !== undefined) {
    headers.Authorization = `Bearer ${options.token}`;
  }
  const client = createClient<paths>({
    baseUrl: options.baseUrl.replace(/\/+$/, ""),
    fetch: fetchImpl,
    headers,
  });

  const SSE = { Accept: "text/event-stream" } as const;

  // Returns the 2xx streaming response, or throws the mapped error.
  const streamResponse = (result: FetchResult<unknown>): Response => {
    unwrap(result);
    return result.response;
  };

  const openEvents = (runId: string, lastSeq: number | undefined, signal?: AbortSignal) =>
    client
      .GET("/v1/runs/{run_id}/events", {
        params: {
          path: { run_id: safeId(runId) },
          header: lastSeq === undefined ? {} : { "Last-Event-ID": lastSeq },
        },
        headers: SSE,
        parseAs: "stream",
        signal,
      })
      .then(streamResponse);

  return {
    raw: client,

    async health({ signal } = {}) {
      return unwrap(await client.GET("/v1/health", { signal }));
    },

    async listAgents({ signal } = {}) {
      return unwrap(await client.GET("/v1/agents", { signal })).items;
    },

    async createRun(agentId, request, { signal } = {}) {
      return unwrap(
        await client.POST("/v1/agents/{agent_id}/runs", {
          params: { path: { agent_id: safeId(agentId) } },
          body: request,
          headers: { Accept: "application/json" },
          signal,
        }),
      ) as RunResult;
    },

    streamRun(agentId, request, { signal, reconnect } = {}) {
      return resumableEvents({
        open: () =>
          client
            .POST("/v1/agents/{agent_id}/runs", {
              params: { path: { agent_id: safeId(agentId) } },
              body: request,
              headers: SSE,
              parseAs: "stream",
              signal,
            })
            .then(streamResponse),
        reconnect: (runId, lastSeq) => openEvents(runId, lastSeq, signal),
        reconnectOptions: reconnect ?? options.reconnect,
        signal,
      });
    },

    async getRun(runId, { signal } = {}) {
      return unwrap(await client.GET("/v1/runs/{run_id}", { params: { path: { run_id: safeId(runId) } }, signal }));
    },

    streamRunEvents(runId, { signal, reconnect, lastEventId } = {}) {
      return resumableEvents({
        open: () => openEvents(runId, lastEventId, signal),
        reconnect: (id, lastSeq) => openEvents(id, lastSeq, signal),
        runId,
        lastSeq: lastEventId,
        reconnectOptions: reconnect ?? options.reconnect,
        signal,
      });
    },

    async resumeRun(runId, request, { signal } = {}) {
      return unwrap(
        await client.POST("/v1/runs/{run_id}/resume", {
          params: { path: { run_id: safeId(runId) } },
          body: request,
          signal,
        }),
      );
    },

    async cancelRun(runId, { signal } = {}) {
      return unwrap(await client.POST("/v1/runs/{run_id}/cancel", { params: { path: { run_id: safeId(runId) } }, signal }));
    },

    async listThreads(resourceId, { signal, limit, cursor } = {}) {
      return unwrap(
        await client.GET("/v1/threads", {
          params: { query: { resource_id: resourceId, limit, cursor } },
          signal,
        }),
      );
    },

    async getThread(threadId, { signal } = {}) {
      return unwrap(
        await client.GET("/v1/threads/{thread_id}", { params: { path: { thread_id: safeId(threadId) } }, signal }),
      );
    },

    async deleteThread(threadId, { signal } = {}) {
      unwrap(await client.DELETE("/v1/threads/{thread_id}", { params: { path: { thread_id: safeId(threadId) } }, signal }));
    },

    async listMessages(threadId, { signal, limit, cursor } = {}) {
      return unwrap(
        await client.GET("/v1/threads/{thread_id}/messages", {
          params: { path: { thread_id: safeId(threadId) }, query: { limit, cursor } },
          signal,
        }),
      );
    },

    async listRuns({ signal, limit, cursor, status, agentId } = {}) {
      return unwrap(
        await client.GET("/v1/runs", {
          params: { query: { status, agent_id: agentId, limit, cursor } },
          signal,
        }),
      );
    },

    async listTraces({ signal, limit, cursor, agentId } = {}) {
      return unwrap(
        await client.GET("/v1/traces", {
          params: { query: { agent_id: agentId, limit, cursor } },
          signal,
        }),
      );
    },

    async getTrace(traceId, { signal } = {}) {
      return unwrap(await client.GET("/v1/traces/{trace_id}", { params: { path: { trace_id: safeId(traceId) } }, signal }));
    },
  };
}
