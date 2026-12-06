/** Test helpers: a scripted fake of `KrustaClient` and envelope factories. */

import { type EventEnvelope, KrustaError, type KrustaClient } from "@krusta/client";

/** Envelope factory for run `run-1`. */
export function env(seq: number, type: string, extra: Record<string, unknown> = {}): EventEnvelope {
  return { run_id: "run-1", seq, type, ...extra } as EventEnvelope;
}

export const finished = (seq: number, status = "completed") =>
  env(seq, "run_finished", { status, usage: { input_tokens: 1, output_tokens: 2 } });

export const suspended = (seq: number, payload: unknown = { calls: [{ call_id: "c1", name: "refund", arguments: { amount: 10 } }] }) =>
  env(seq, "suspended", { reason: "approve refund", payload });

/** A stream step: an event, an error to throw, or a promise to wait on (to hold the stream open). */
type Step = EventEnvelope | Error | Promise<unknown>;

async function* play(steps: Step[], signal?: AbortSignal): AsyncGenerator<EventEnvelope> {
  for (const step of steps) {
    if (signal?.aborted) return;
    if (step instanceof Error) throw step;
    if (step instanceof Promise) {
      await step;
      continue;
    }
    yield step;
  }
}

/** Records every call; each stream call takes the next script from `streams`. */
export function fakeClient(streams: Step[][] = [], overrides: Partial<KrustaClient> = {}) {
  const calls: { method: string; args: unknown[] }[] = [];
  const next = (method: string, args: unknown[]) => {
    calls.push({ method, args });
    const script = streams.shift();
    if (script === undefined) throw new Error(`unexpected ${method}`);
    const options = args.at(-1) as { signal?: AbortSignal } | undefined;
    return play(script, options?.signal);
  };
  const client = {
    streamRun: (...args: unknown[]) => next("streamRun", args),
    streamRunEvents: (...args: unknown[]) => next("streamRunEvents", args),
    resumeRun: async (...args: unknown[]) => {
      calls.push({ method: "resumeRun", args });
      return {};
    },
    getRun: async (...args: unknown[]) => {
      calls.push({ method: "getRun", args });
      return { id: args[0], status: "running" };
    },
    cancelRun: async (...args: unknown[]) => {
      calls.push({ method: "cancelRun", args });
      return {};
    },
    ...overrides,
  } as unknown as KrustaClient;
  return { client, calls };
}

export const notFound = () => new KrustaError("not_found", "run `run-1` not found", 404);

/** A promise with its resolver, to hold a stream open until the test releases it. */
export function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

/** An in-memory `Storage`. */
export function memoryStorage() {
  const items = new Map<string, string>();
  return {
    items,
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => void items.set(key, value),
    removeItem: (key: string) => void items.delete(key),
  };
}

/** Waits until pending promises and microtasks have run. */
export const flush = () => new Promise((resolve) => setTimeout(resolve, 0));
