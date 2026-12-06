/**
 * Server-Sent Events: a parser over a fetch `ReadableStream`, and the resumable stream of
 * run events built on it.
 *
 * Parsing follows the WHATWG "event stream" interpretation rules: lines end with CRLF, LF
 * or CR; `:` starts a comment (keep-alives); `data:` lines are joined with `\n`; one
 * leading space after the colon is removed; an event is dispatched on an empty line; an
 * incomplete event at the end of the stream is discarded. Chunk boundaries may fall
 * anywhere, including inside a UTF-8 sequence or between the CR and LF of a CRLF.
 *
 * @module
 */

import { KrustaError } from "./errors.js";
import type { EventEnvelope } from "./types.js";

/** One event as read from the stream, before its `data` is interpreted. */
export interface SseMessage {
  /** Value of the last `id:` field seen so far in the stream, if any. */
  id: string | undefined;
  /** Value of the `event:` field, `message` when absent. */
  event: string;
  /** The `data:` lines joined with `\n`. */
  data: string;
}

/**
 * Reads SSE messages from a byte stream.
 *
 * Stops (and releases the stream) when the consumer stops iterating. Errors from the
 * underlying stream, such as a dropped connection, are thrown to the consumer.
 */
export async function* parseSse(stream: ReadableStream<Uint8Array>): AsyncGenerator<SseMessage> {
  const reader = stream.getReader();
  const decoder = new TextDecoder("utf-8");
  let buffer = "";
  let first = true;
  let lastId: string | undefined;
  let eventType = "";
  let data: string[] = [];

  // Applies one complete line; returns a message when the line dispatches one.
  const processLine = (line: string): SseMessage | undefined => {
    if (line === "") {
      const message =
        data.length > 0 ? { id: lastId, event: eventType || "message", data: data.join("\n") } : undefined;
      eventType = "";
      data = [];
      return message;
    }
    if (line.startsWith(":")) {
      return undefined;
    }
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }
    switch (field) {
      case "data":
        data.push(value);
        break;
      case "event":
        eventType = value;
        break;
      case "id":
        if (!value.includes("\u0000")) {
          lastId = value;
        }
        break;
      default:
        // `retry` and unknown fields are ignored: reconnection is driven by the client.
        break;
    }
    return undefined;
  };

  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) {
        buffer += decoder.decode();
      } else {
        buffer += decoder.decode(value, { stream: true });
      }
      if (first && buffer.length > 0) {
        if (buffer.charCodeAt(0) === 0xfeff) {
          buffer = buffer.slice(1);
        }
        first = false;
      }
      let start = 0;
      for (;;) {
        const lf = buffer.indexOf("\n", start);
        const cr = buffer.indexOf("\r", start);
        let end: number;
        let next: number;
        if (cr !== -1 && (lf === -1 || cr < lf)) {
          // A CR at the very end may be the first half of a CRLF split across chunks.
          if (cr === buffer.length - 1 && !done) {
            break;
          }
          end = cr;
          next = buffer[cr + 1] === "\n" ? cr + 2 : cr + 1;
        } else if (lf !== -1) {
          end = lf;
          next = lf + 1;
        } else {
          break;
        }
        const message = processLine(buffer.slice(start, end));
        start = next;
        if (message) {
          yield message;
        }
      }
      buffer = buffer.slice(start);
      if (done) {
        // Per the spec, an event not terminated by an empty line is discarded.
        return;
      }
    }
  } finally {
    // Runs on normal end, on error, and when the consumer stops early (`break`).
    reader.cancel().catch(() => undefined);
    reader.releaseLock();
  }
}

/** How a dropped event stream is reconnected. */
export interface ReconnectOptions {
  /** Reconnection attempts in a row without receiving a new event. Default 5. */
  maxRetries?: number;
  /** Delay before the first attempt, doubled after each failed one. Default 250 ms. */
  initialDelayMs?: number;
  /** Upper bound of the delay. Default 5000 ms. */
  maxDelayMs?: number;
}

/** Inputs of {@link resumableEvents}; built by the client. */
export interface ResumableEventsOptions {
  /**
   * Makes the first request (POST that starts the run, or GET of its events). Resolves to
   * a 2xx response or rejects, with a {@link KrustaError} for an HTTP error answer.
   */
  open: () => Promise<Response>;
  /**
   * Makes a reconnection request: GET /v1/runs/{runId}/events after `lastSeq`. Same
   * contract as `open`.
   */
  reconnect: (runId: string, lastSeq: number | undefined) => Promise<Response>;
  /** Run id, when known before the first response. */
  runId?: string;
  /** Last `seq` already seen: events up to and including it are skipped. */
  lastSeq?: number;
  reconnectOptions?: ReconnectOptions;
  signal?: AbortSignal;
}

const TERMINAL_EVENTS = new Set(["run_finished", "suspended"]);

/** HTTP statuses worth retrying when reconnecting: the server or a proxy is struggling. */
function isRetryableStatus(status: number): boolean {
  return status === 408 || status === 429 || status >= 500;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Yields the run's events from an SSE response and, when the connection drops before a
 * `run_finished` or `suspended` event, reconnects with `Last-Event-ID` so the consumer sees
 * every event exactly once, in order.
 *
 * The first request is never retried (starting a run is not idempotent). Reconnections are
 * retried with exponential backoff on network errors and on 408, 429 and 5xx answers; the
 * retry budget resets whenever a new event arrives. Other error answers (for example 409
 * when the events left the server's retention window) are thrown.
 *
 * Events with an unknown `type` are passed through unchanged.
 */
export async function* resumableEvents(options: ResumableEventsOptions): AsyncGenerator<EventEnvelope> {
  const { signal } = options;
  const maxRetries = options.reconnectOptions?.maxRetries ?? 5;
  const initialDelay = options.reconnectOptions?.initialDelayMs ?? 250;
  const maxDelay = options.reconnectOptions?.maxDelayMs ?? 5000;

  let runId = options.runId;
  let lastSeq = options.lastSeq;
  let failures = 0;
  let lastFailure: unknown;

  let response: Response | undefined = await options.open();
  runId ??= response.headers.get("Krusta-Run-Id") ?? undefined;

  for (;;) {
    if (response?.body) {
      try {
        for await (const message of parseSse(response.body)) {
          const envelope = parseEnvelope(message.data, response.status);
          runId ??= envelope.run_id;
          if (lastSeq !== undefined && envelope.seq <= lastSeq) {
            continue;
          }
          lastSeq = envelope.seq;
          failures = 0;
          yield envelope;
          if (TERMINAL_EVENTS.has(envelope.type)) {
            return;
          }
        }
        lastFailure = new Error("event stream ended before run_finished or suspended");
      } catch (error) {
        // A KrustaError here is a protocol violation, not a broken connection.
        if (signal?.aborted) {
          throw signal.reason ?? error;
        }
        if (error instanceof KrustaError) {
          throw error;
        }
        lastFailure = error;
      }
    } else if (response) {
      lastFailure = new Error("response has no body");
    }

    if (runId === undefined) {
      throw new KrustaError(
        "unknown",
        "event stream dropped before the run id was known; cannot reconnect",
        0,
        { cause: lastFailure },
      );
    }
    failures += 1;
    if (failures > maxRetries) {
      throw new KrustaError(
        "unknown",
        `event stream of run ${runId} dropped; gave up after ${maxRetries} reconnection attempts`,
        0,
        { cause: lastFailure },
      );
    }
    await sleep(Math.min(maxDelay, initialDelay * 2 ** (failures - 1)), signal);

    response = undefined;
    try {
      response = await options.reconnect(runId, lastSeq);
    } catch (error) {
      if (signal?.aborted) {
        throw signal.reason ?? error;
      }
      if (error instanceof KrustaError && !isRetryableStatus(error.status)) {
        throw error;
      }
      lastFailure = error;
    }
  }
}

function parseEnvelope(data: string, status: number): EventEnvelope {
  let value: unknown;
  try {
    value = JSON.parse(data);
  } catch (cause) {
    throw new KrustaError("unknown", "event stream sent data that is not JSON", status, { cause });
  }
  if (
    typeof value !== "object" ||
    value === null ||
    typeof (value as { seq?: unknown }).seq !== "number" ||
    typeof (value as { type?: unknown }).type !== "string"
  ) {
    throw new KrustaError("unknown", "event stream sent an event without a numeric seq and a type", status);
  }
  return value as EventEnvelope;
}
