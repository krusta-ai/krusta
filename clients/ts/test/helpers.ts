/** Test helpers: byte streams split into arbitrary chunks, and a scripted `fetch`. */

const encoder = new TextEncoder();

/**
 * A byte stream that yields `chunks` (strings or raw bytes), then either closes or, with
 * `drop`, errors like a broken connection.
 */
export function byteStream(chunks: (string | Uint8Array)[], drop = false): ReadableStream<Uint8Array> {
  let i = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      const chunk = chunks[i++];
      if (chunk !== undefined) {
        controller.enqueue(typeof chunk === "string" ? encoder.encode(chunk) : chunk);
      } else if (drop) {
        controller.error(new TypeError("network error: connection reset"));
      } else {
        controller.close();
      }
    },
  });
}

/** Splits `text` into chunks of `size` bytes (cutting through UTF-8 sequences too). */
export function bytesInChunks(text: string, size: number): Uint8Array[] {
  const bytes = encoder.encode(text);
  const out: Uint8Array[] = [];
  for (let i = 0; i < bytes.length; i += size) {
    out.push(bytes.slice(i, i + size));
  }
  return out;
}

/** One SSE frame for an envelope, as the server writes it. */
export function frame(envelope: { seq: number; type: string; [k: string]: unknown }): string {
  return `id: ${envelope.seq}\nevent: ${envelope.type}\ndata: ${JSON.stringify(envelope)}\n\n`;
}

/** Envelope factory for run `run-1`. */
export function env(seq: number, type: string, extra: Record<string, unknown> = {}) {
  return { run_id: "run-1", seq, type, ...extra };
}

export const finished = (seq: number) =>
  env(seq, "run_finished", { status: "completed", usage: { input_tokens: 1, output_tokens: 2 } });

export function sseResponse(body: ReadableStream<Uint8Array>, headers: Record<string, string> = {}): Response {
  return new Response(body, { status: 200, headers: { "Content-Type": "text/event-stream", ...headers } });
}

export function jsonResponse(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json", ...headers },
  });
}

/** A `fetch` that answers with `responses` in order and records every request. */
export function scriptedFetch(responses: (Response | Error | ((req: Request) => Response))[]) {
  const requests: Request[] = [];
  const fetch = async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const request = input instanceof Request ? input : new Request(input, init);
    requests.push(request);
    const next = responses.shift();
    if (next === undefined) {
      throw new Error(`unexpected request ${request.method} ${request.url}`);
    }
    if (next instanceof Error) {
      throw next;
    }
    return typeof next === "function" ? next(request) : next;
  };
  return { fetch, requests };
}

export async function collect<T>(iterable: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const item of iterable) {
    out.push(item);
  }
  return out;
}
