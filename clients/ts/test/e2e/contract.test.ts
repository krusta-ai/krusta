/// <reference types="vite/client" />
/**
 * Contract tests: every operation of `spec/openapi/v1.yaml` is called through this client
 * against the dev server, and every response (status, headers, JSON body, each SSE event)
 * is validated against the spec and the JSON Schemas in `spec/schemas/`.
 *
 * Every request goes through a recording `fetch`, so validation does not depend on what a
 * test chooses to check. The last test fails if an operation was never answered with 2xx,
 * or if a protected one was never answered with 401.
 */
import { Ajv2020, type ValidateFunction } from "ajv/dist/2020.js";
import { describe, expect, it } from "vitest";
import { parse } from "yaml";
import specText from "../../../../spec/openapi/v1.yaml?raw";
import { KrustaError, parseSse } from "../../src/index.js";
import { client } from "./context.js";

type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
type JsonObject = { [key: string]: Json };

const schemaFiles = import.meta.glob<JsonObject>("../../../../spec/schemas/*.json", {
  eager: true,
  import: "default",
});
const spec = parse(specText) as JsonObject;

// ---------------------------------------------------------------------------------------
// Schemas

const SCHEMA_BASE = "https://krusta.ai/spec/v1/schemas/";
const COMPONENTS_ID = "urn:krusta:openapi:components";
const METHODS = ["get", "put", "post", "delete", "patch", "head", "options"] as const;

const ajv = new Ajv2020({ allErrors: true, strict: true });
// Numeric formats emitted by schemars.
const integerFormat = (min: number, max: number) => ({
  type: "number" as const,
  validate: (n: number) => Number.isInteger(n) && n >= min && n <= max,
});
ajv.addFormat("int64", integerFormat(Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER));
ajv.addFormat("uint64", integerFormat(0, Number.MAX_SAFE_INTEGER));
ajv.addFormat("uint32", integerFormat(0, 2 ** 32 - 1));
ajv.addFormat("double", { type: "number", validate: (n: number) => Number.isFinite(n) });

for (const [path, schema] of Object.entries(schemaFiles)) {
  const file = path.split("/").at(-1)!;
  if (schema.$id !== `${SCHEMA_BASE}${file}`) throw new Error(`${file}: unexpected $id ${String(schema.$id)}`);
  ajv.addSchema(schema);
}

/** Rewrites the spec's relative `$ref`s to ids Ajv knows. */
function rewriteRefs(value: Json): Json {
  if (Array.isArray(value)) return value.map(rewriteRefs);
  if (value === null || typeof value !== "object") return value;
  const out: JsonObject = {};
  for (const [key, v] of Object.entries(value)) {
    if (key === "$ref" && typeof v === "string") {
      if (v.startsWith("../schemas/")) out[key] = SCHEMA_BASE + v.slice("../schemas/".length);
      else if (v.startsWith("#/components/schemas/"))
        out[key] = `${COMPONENTS_ID}#/$defs/${v.slice("#/components/schemas/".length)}`;
      else throw new Error(`unsupported $ref ${v}`);
    } else {
      out[key] = rewriteRefs(v);
    }
  }
  return out;
}

const components = spec.components as JsonObject;
ajv.addSchema({ $id: COMPONENTS_ID, $defs: rewriteRefs(components.schemas!) as JsonObject });

const compiled = new Map<string, ValidateFunction>();
function validator(schema: Json): ValidateFunction {
  const key = JSON.stringify(schema);
  let validate = compiled.get(key);
  if (!validate) {
    validate = ajv.compile(rewriteRefs(schema) as JsonObject);
    compiled.set(key, validate);
  }
  return validate;
}

/** Follows a local `$ref` such as `#/components/responses/Error`. */
function deref(value: Json): JsonObject {
  let current = value as JsonObject;
  while (typeof current.$ref === "string") {
    const ref: string = current.$ref;
    if (!ref.startsWith("#/")) throw new Error(`unsupported $ref ${ref}`);
    current = ref
      .slice(2)
      .split("/")
      .reduce<JsonObject>((node, part) => node[part] as JsonObject, spec);
    if (current === undefined) throw new Error(`dangling $ref ${ref}`);
  }
  return current;
}

// ---------------------------------------------------------------------------------------
// Operations of the spec

interface Operation {
  /** For example `GET /v1/runs/{run_id}`. */
  key: string;
  method: string;
  pattern: RegExp;
  responses: JsonObject;
  /** Needs a bearer token (no `security: []` override). */
  protected: boolean;
}

const operations: Operation[] = Object.entries(spec.paths as JsonObject).flatMap(([path, item]) =>
  METHODS.filter((m) => (item as JsonObject)[m] !== undefined).map((method) => {
    const op = (item as JsonObject)[method] as JsonObject;
    const security = (op.security ?? spec.security) as Json[];
    return {
      key: `${method.toUpperCase()} ${path}`,
      method: method.toUpperCase(),
      pattern: new RegExp(`^${path.replace(/\{[^}]+\}/g, "[^/]+")}$`),
      responses: op.responses as JsonObject,
      protected: security.length > 0,
    };
  }),
);

function operationOf(method: string, pathname: string): Operation | undefined {
  return operations.find((op) => op.method === method && op.pattern.test(pathname));
}

// ---------------------------------------------------------------------------------------
// Recording fetch

/** Status codes seen per operation key. */
const seen = new Map<string, Set<number>>();
/** Validation problems, as `METHOD path status: message`. */
const problems: string[] = [];
/** Validations still reading a body (SSE streams end with the run). */
const pending: Promise<void>[] = [];

function schemaErrors(validate: ValidateFunction): string {
  return ajv.errorsText(validate.errors, { separator: "; " });
}

/** Checks one response against the operation's spec; returns problems. */
async function check(op: Operation, response: Response): Promise<string[]> {
  const out: string[] = [];
  const declared = op.responses[String(response.status)] ?? op.responses.default;
  if (declared === undefined) return [`status ${response.status} is not in the spec`];
  const spec = deref(declared);

  for (const [name, header] of Object.entries((spec.headers ?? {}) as JsonObject)) {
    const schema = (header as JsonObject).schema as JsonObject;
    const value = response.headers.get(name);
    if (value === null) {
      if (schema.const !== undefined) out.push(`missing header ${name}`);
    } else if (!validator(schema)(value)) {
      out.push(`header ${name}=${value}: ${schemaErrors(validator(schema))}`);
    }
  }

  const content = spec.content as JsonObject | undefined;
  if (content === undefined) {
    const text = await response.text();
    if (text !== "") out.push(`expected no body, got ${text.slice(0, 200)}`);
    return out;
  }
  const mediaType = (response.headers.get("content-type") ?? "").split(";")[0]!.trim();
  const media = content[mediaType] as JsonObject | undefined;
  if (media === undefined) return [...out, `content type ${mediaType} is not in the spec`];
  const validate = validator(media.schema!);

  if (mediaType === "text/event-stream") {
    let events = 0;
    for await (const message of parseSse(response.body!)) {
      const data = JSON.parse(message.data) as JsonObject;
      events += 1;
      if (!validate(data)) out.push(`event ${message.data}: ${schemaErrors(validate)}`);
      // Run events carry `seq`; an experiment's results carry it in `result`, and its
      // `experiment_finished` has no id of its own.
      const seq = data.type === "item_completed" ? (data.result as JsonObject).seq : data.seq;
      if (seq !== undefined && message.id !== String(seq)) out.push(`SSE id ${message.id} != seq ${String(seq)}`);
      if (message.event !== data.type) out.push(`SSE event ${message.event} != type ${String(data.type)}`);
    }
    if (events === 0) out.push("empty event stream");
  } else if (mediaType === "application/x-ndjson") {
    // A dataset snapshot: a header line, then one item per line.
    const lines = (await response.text()).split("\n").filter((line) => line !== "");
    if (lines.length === 0) out.push("empty snapshot");
    const header = validator({ $ref: "../schemas/SnapshotHeader.schema.json" });
    const item = validator({ $ref: "../schemas/DatasetItem.schema.json" });
    lines.forEach((line, index) => {
      const check = index === 0 ? header : item;
      if (!check(JSON.parse(line))) out.push(`line ${index + 1} ${line.slice(0, 200)}: ${schemaErrors(check)}`);
    });
  } else {
    const body = (await response.json()) as Json;
    if (!validate(body)) out.push(`body ${JSON.stringify(body).slice(0, 500)}: ${schemaErrors(validate)}`);
  }
  return out;
}

const recordingFetch: typeof globalThis.fetch = async (input, init) => {
  const request = input instanceof Request ? input : new Request(input, init);
  const response = await globalThis.fetch(request);
  const { pathname } = new URL(request.url);
  const op = operationOf(request.method, pathname);
  if (op === undefined) {
    problems.push(`${request.method} ${pathname}: no operation in the spec`);
    return response;
  }
  if (!seen.has(op.key)) seen.set(op.key, new Set());
  seen.get(op.key)!.add(response.status);
  const copy = response.clone();
  pending.push(
    check(op, copy).then(
      (found) => {
        problems.push(...found.map((p) => `${op.key} ${response.status}: ${p}`));
      },
      (error: unknown) => {
        problems.push(`${op.key} ${response.status}: ${String(error)}`);
      },
    ),
  );
  return response;
};

// ---------------------------------------------------------------------------------------
// Tests

const krusta = client({ fetch: recordingFetch });
const anonymous = client({ fetch: recordingFetch, token: undefined });
const unique = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
const resourceId = `contract-resource-${unique}`;
const threadId = `contract-thread-${unique}`;
const input = (text: string) => ({
  thread_id: threadId,
  resource_id: resourceId,
  messages: [{ role: "user" as const, content: [{ type: "text" as const, text }] }],
});

async function rejects(promise: Promise<unknown>, status: number, code: string): Promise<void> {
  const error = await promise.then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(error).toBeInstanceOf(KrustaError);
  expect((error as KrustaError).status).toBe(status);
  expect((error as KrustaError).code).toBe(code);
}

/** The body of a successful `raw` call, or throws the mapped {@link KrustaError}. */
async function ok<T>(call: Promise<{ data?: T; error?: unknown; response: Response }>): Promise<T> {
  const { data, error, response } = await call;
  if (!response.ok || error !== undefined) {
    throw KrustaError.fromResponse(response.status, response.statusText, error);
  }
  return data as T;
}

async function drain<T>(events: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const event of events) out.push(event);
  return out;
}

describe("contract: spec/openapi/v1.yaml against the dev server", () => {
  let completedRun = "";

  it("health is public", async () => {
    expect((await anonymous.health()).status).toBe("ok");
  });

  it("agents", async () => {
    expect((await krusta.listAgents()).map((a) => a.id)).toContain("echo");
  });

  it("scorers", async () => {
    const scorers = await ok(krusta.raw.GET("/v1/scorers"));
    expect(scorers.items.map((s) => s.name)).toContain("equals_expected");
  });

  it("runs: create (JSON and SSE), get, replay events", async () => {
    const result = await krusta.createRun("echo", input("first"));
    expect(result.run.status).toBe("completed");
    completedRun = result.run.id;

    const events = await drain(krusta.streamRun("echo", input("second")));
    expect(events.at(-1)?.type).toBe("run_finished");

    expect((await krusta.getRun(completedRun)).id).toBe(completedRun);
    const replay = await drain(krusta.streamRunEvents(completedRun));
    expect(replay.map((e) => e.seq)).toEqual(replay.map((_, i) => i));
  });

  it("runs: suspend, resume", async () => {
    const result = await krusta.createRun("echo", input("suspend"));
    expect(result.run.status).toBe("suspended");
    const waiting = await krusta.listRuns({ status: "suspended", agentId: "echo", limit: 100 });
    const listed = waiting.items.find((info) => info.run.id === result.run.id);
    expect(listed?.suspension?.reason).toBeTruthy();
    const resumed = await krusta.raw.POST("/v1/runs/{run_id}/resume", {
      params: { path: { run_id: result.run.id } },
      body: { payload: { approved: true } },
    });
    expect(resumed.response.status).toBe(202);
    // From the start, the stream ends at `suspended`; resuming after it continues the run.
    const upToSuspend = await drain(krusta.streamRunEvents(result.run.id));
    const suspended = upToSuspend.at(-1)!;
    expect(suspended.type).toBe("suspended");
    const rest = await drain(krusta.streamRunEvents(result.run.id, { lastEventId: suspended.seq }));
    expect(rest[0]?.seq).toBe(suspended.seq + 1);
    expect(rest.at(-1)?.type).toBe("run_finished");
  });

  it("runs: cancel", async () => {
    const result = await krusta.createRun("echo", input("suspend"));
    const cancelled = await krusta.cancelRun(result.run.id);
    expect(cancelled.status).toBe("cancelled");
  });

  it("threads and messages", async () => {
    const threads = await krusta.listThreads(resourceId);
    expect(threads.items.map((t) => t.id)).toEqual([threadId]);
    expect((await krusta.getThread(threadId)).resource_id).toBe(resourceId);

    const first = await krusta.listMessages(threadId, { limit: 1 });
    expect(first.items).toHaveLength(1);
    expect(first.next_cursor).toBeDefined();
    const all = await krusta.listMessages(threadId);
    expect(all.items.length).toBeGreaterThan(4);

    await krusta.deleteThread(threadId);
    await rejects(krusta.getThread(threadId), 404, "not_found");
  });

  it("traces", async () => {
    const traces = await krusta.listTraces({ agentId: "echo", limit: 10 });
    expect(traces.items.length).toBeGreaterThan(0);
    const traceId = traces.items[0]!.trace_id;
    const detail = await krusta.getTrace(traceId);
    expect(detail.spans.length).toBeGreaterThan(0);
    const start = traces.items[0]!.start_time_unix_nano;
    const end = String(BigInt(start) + 1n);
    const filtered = await krusta.listTraces({ agentId: "echo", start, end });
    expect(filtered.items.map((t) => t.trace_id)).toContain(traceId);

    const queried = await krusta.queryTraces({ filter: { root: { agent_id: "echo" } }, limit: 10 });
    expect(queried.items.map((t) => t.trace_id)).toContain(traceId);
    const spans = await krusta.querySpans({ filter: { trace_id: traceId }, limit: 100 });
    expect(spans.items.length).toBe(detail.spans.length);
    const now = BigInt(Date.now()) * 1_000_000n;
    const hour = 3_600_000_000_000n;
    const time = { start_unix_nano: String(now - hour), end_unix_nano: String(now + hour) };
    const counted = await krusta.aggregateTraces({ time, measures: [{ type: "count" }], group_by: [{ type: "kind" }] });
    expect(counted.rows.length).toBeGreaterThan(0);
  });

  it("feedback and scores: send, list, aggregate, read, delete", async () => {
    const raw = krusta.raw;
    const result = await krusta.createRun("echo", input("hello"));
    const runId = result.run.id;
    const sent = await ok(
      raw.POST("/v1/feedback", {
        body: { run_id: runId, name: "thumbs", value: { type: "boolean", value: true }, comment: "Contract test." },
      }),
    );
    const record = sent.scores[0]!;
    expect(record.source).toEqual({ type: "feedback" });
    expect(record.score.value).toBe(1);
    const batch = await ok(
      raw.POST("/v1/feedback", {
        body: [{ run_id: runId, name: "stars", value: { type: "scale", value: 4, min: 1, max: 5 } }],
      }),
    );
    expect(batch.scores[0]!.score.value).toBe(0.75);

    const ofRun = await ok(raw.GET("/v1/runs/{run_id}/scores", { params: { path: { run_id: runId } } }));
    expect(ofRun.items.map((s) => s.id).sort()).toEqual([record.id, batch.scores[0]!.id].sort());
    const traces = await krusta.listTraces({ agentId: "echo", limit: 1 });
    const tracePath = { trace_id: traces.items[0]!.trace_id };
    const ofTrace = await ok(raw.GET("/v1/traces/{trace_id}/scores", { params: { path: tracePath } }));
    expect(Array.isArray(ofTrace.items)).toBe(true);
    const listed = await ok(raw.GET("/v1/scores", { params: { query: { run_id: runId, scorer: "thumbs" } } }));
    expect(listed.items.map((s) => s.id)).toEqual([record.id]);
    const now = Date.now();
    const stats = await ok(
      raw.POST("/v1/scores/stats", {
        body: {
          filter: { run_id: runId, from: now - 3_600_000, to: now + 60_000 },
          group_by: [{ type: "scorer" }],
          measures: [{ type: "count" }, { type: "value", agg: { type: "avg" } }],
        },
      }),
    );
    expect(stats.rows.map((r) => r.group)).toEqual([["stars"], ["thumbs"]]);
    expect(stats.rows.map((r) => r.values[0])).toEqual([1, 1]);
    const path = { score_id: record.id };
    expect((await ok(raw.GET("/v1/scores/{score_id}", { params: { path } }))).comment).toBe("Contract test.");
    const changed = await ok(
      raw.PUT("/v1/scores/{score_id}", {
        params: { path },
        body: { value: { type: "boolean", value: false }, comment: "Changed.", metadata: {} },
      }),
    );
    expect(changed.score.value).toBe(0);
    await ok(raw.DELETE("/v1/scores/{score_id}", { params: { path } }));
    const gone = await raw.GET("/v1/scores/{score_id}", { params: { path } });
    expect(gone.response.status).toBe(404);
  });

  it("annotation queues: create, add traces, assign, review, list, delete", async () => {
    const raw = krusta.raw;
    await krusta.createRun("echo", input("review me"));
    const traces = await krusta.listTraces({ agentId: "echo", limit: 1 });
    const traceId = traces.items[0]!.trace_id;
    const rubric = [
      { name: "correct", kind: { type: "boolean" as const }, required: true },
      { name: "tone", kind: { type: "scale" as const, min: 1, max: 5 }, required: false },
    ];
    const queue = await ok(raw.POST("/v1/annotation-queues", { body: { name: `contract-${unique}`, rubric } }));
    const path = { queue_id: queue.id };
    expect((await ok(raw.GET("/v1/annotation-queues/{queue_id}", { params: { path } }))).name).toBe(queue.name);
    const listed = await ok(raw.GET("/v1/annotation-queues", { params: { query: { limit: 100 } } }));
    expect(listed.items.map((q) => q.id)).toContain(queue.id);
    const entries = { entries: [{ trace_id: traceId }] };
    await ok(raw.POST("/v1/annotation-queues/{queue_id}/entries", { params: { path }, body: entries }));
    const entryPath = { ...path, trace_id: traceId };
    await ok(
      raw.PUT("/v1/annotation-queues/{queue_id}/entries/{trace_id}/assignee", {
        params: { path: entryPath },
        body: { assigned_to: "user:ana" },
      }),
    );
    const answers = [
      { field: "correct", value: { type: "boolean" as const, value: true } },
      { field: "tone", value: { type: "scale" as const, value: 4 }, comment: "Contract test." },
    ];
    const reviewed = await ok(
      raw.POST("/v1/annotation-queues/{queue_id}/entries/{trace_id}/review", {
        params: { path: entryPath },
        body: { answers },
      }),
    );
    expect(reviewed.status).toBe("reviewed");
    expect(reviewed.assigned_to).toBe("user:ana");
    const query = { status: "reviewed" as const };
    const done = await ok(raw.GET("/v1/annotation-queues/{queue_id}/entries", { params: { path, query } }));
    expect(done.items.map((e) => e.trace_id)).toEqual([traceId]);
    const scores = await ok(raw.GET("/v1/scores", { params: { query: { queue_id: queue.id } } }));
    expect(scores.items.map((s) => s.score.scorer).sort()).toEqual(["correct", "tone"]);
    await ok(raw.DELETE("/v1/annotation-queues/{queue_id}", { params: { path } }));
    const gone = await raw.GET("/v1/annotation-queues/{queue_id}", { params: { path } });
    expect(gone.response.status).toBe(404);
  });

  it("datasets: create, update, write items, read at a version, history, delete", async () => {
    const raw = krusta.raw;
    const dataset = await ok(raw.POST("/v1/datasets", { body: { name: `contract-${unique}` } }));
    const path = { dataset_id: dataset.id };
    expect((await ok(raw.GET("/v1/datasets/{dataset_id}", { params: { path } }))).name).toBe(dataset.name);
    const listed = await ok(raw.GET("/v1/datasets", { params: { query: { limit: 100 } } }));
    expect(listed.items.map((d) => d.id)).toContain(dataset.id);
    const renamed = await ok(
      raw.PATCH("/v1/datasets/{dataset_id}", { params: { path }, body: { description: "Contract test." } }),
    );
    expect(renamed.description).toBe("Contract test.");

    const first = await ok(
      raw.POST("/v1/datasets/{dataset_id}/items", {
        params: { path },
        body: { expected_version: 0, upsert: [{ input: "What is the refund window?", ground_truth: "30 days", source: { type: "manual" } }] },
      }),
    );
    expect(first.version).toBe(1);
    const items = await ok(raw.GET("/v1/datasets/{dataset_id}/items", { params: { path, query: { q: "refund" } } }));
    const itemId = items.items[0]!.id;
    await ok(
      raw.POST("/v1/datasets/{dataset_id}/items", {
        params: { path },
        body: { expected_version: 1, upsert: [{ id: itemId, input: "What is the refund window now?", source: { type: "manual" } }] },
      }),
    );
    const itemPath = { ...path, item_id: itemId };
    const old = await ok(
      raw.GET("/v1/datasets/{dataset_id}/items/{item_id}", { params: { path: itemPath, query: { version: 1 } } }),
    );
    expect(old.input).toBe("What is the refund window?");
    const history = await ok(raw.GET("/v1/datasets/{dataset_id}/items/{item_id}/history", { params: { path: itemPath } }));
    expect(history.items.map((r) => r.version)).toEqual([1, 2]);
    const versions = await ok(raw.GET("/v1/datasets/{dataset_id}/versions", { params: { path } }));
    expect(versions.items.map((v) => v.version)).toEqual([2, 1]);

    const snapshot = await ok(
      raw.GET("/v1/datasets/{dataset_id}/snapshot", { params: { path, query: { version: 1 } }, parseAs: "text" }),
    );
    expect(snapshot.split("\n").filter((line) => line !== "")).toHaveLength(2);
    const copy = await ok(raw.POST("/v1/datasets", { body: { name: `contract-copy-${unique}` } }));
    const imported = await ok(
      raw.POST("/v1/datasets/{dataset_id}/snapshot", {
        params: { path: { dataset_id: copy.id } },
        body: snapshot,
        bodySerializer: (body) => body,
        headers: { "Content-Type": "application/x-ndjson" },
      }),
    );
    expect(imported.version).toBe(1);
    await ok(raw.DELETE("/v1/datasets/{dataset_id}", { params: { path: { dataset_id: copy.id } } }));

    await ok(raw.DELETE("/v1/datasets/{dataset_id}", { params: { path } }));
    await rejects(ok(raw.GET("/v1/datasets/{dataset_id}", { params: { path } })), 404, "not_found");
  });

  it("experiments: list, read, items, compare, cancel, delete", async () => {
    const raw = krusta.raw;
    // The dev server preloads three experiments on `ds_preloaded`.
    const listed = await ok(raw.GET("/v1/experiments", { params: { query: { dataset_id: "ds_preloaded" } } }));
    expect(listed.items.map((e) => e.id)).toEqual(
      expect.arrayContaining(["exp_preloaded_baseline", "exp_preloaded_candidate", "exp_preloaded_running"]),
    );
    const path = { experiment_id: "exp_preloaded_baseline" };
    const baseline = await ok(raw.GET("/v1/experiments/{experiment_id}", { params: { path } }));
    expect(baseline.status).toBe("completed");
    const items = await ok(raw.GET("/v1/experiments/{experiment_id}/items", { params: { path } }));
    expect(items.items.map((r) => r.item_id)).toEqual(["dsi_1"]);
    // A finished experiment's stream sends its results, then the end.
    const stream = await ok(raw.GET("/v1/experiments/{experiment_id}/events", { params: { path }, parseAs: "stream" }));
    const sent: string[] = [];
    for await (const message of parseSse(stream!)) sent.push(message.event);
    expect(sent).toEqual(["item_completed", "experiment_finished"]);
    const comparison = await ok(
      raw.POST("/v1/experiments/compare", {
        body: { baseline: "exp_preloaded_baseline", experiments: ["exp_preloaded_candidate"] },
      }),
    );
    expect(comparison.baseline).toBe("exp_preloaded_baseline");
    expect(comparison.experiments.map((e) => e.id)).toEqual(["exp_preloaded_baseline", "exp_preloaded_candidate"]);
    expect(comparison.items.items.map((i) => i.item_id)).toEqual(["dsi_1"]);
    // Nothing runs it, so it stays running with the flag set, and the test can run again.
    const running = { experiment_id: "exp_preloaded_running" };
    const cancelled = await ok(raw.POST("/v1/experiments/{experiment_id}/cancel", { params: { path: running } }));
    expect(cancelled.cancel_requested).toBe(true);
    await rejects(ok(raw.POST("/v1/experiments/{experiment_id}/cancel", { params: { path } })), 409, "conflict");
    // An experiment started on the server: `echo` over a dataset of one item.
    const dataset = await ok(raw.POST("/v1/datasets", { body: { name: `contract-experiment-${unique}` } }));
    await ok(
      raw.POST("/v1/datasets/{dataset_id}/items", {
        params: { path: { dataset_id: dataset.id } },
        body: { upsert: [{ input: "hi", ground_truth: "hi", source: { type: "manual" } }] },
      }),
    );
    const started = await ok(
      raw.POST("/v1/experiments", {
        body: {
          name: "contract",
          dataset_id: dataset.id,
          target: { type: "agent", agent_id: "echo" },
          scorers: ["equals_expected"],
          config: {
            concurrency: 4,
            item_timeout_ms: 300_000,
            scorer_timeout_ms: 60_000,
            hook_timeout_ms: 60_000,
            max_retries: 1,
            persistence: "full",
            unmocked_tool_policy: "allow",
          },
        },
      }),
    );
    expect(started.dataset_version).toBe(1);
    expect(started.target).toEqual({ type: "agent", agent_id: "echo" });
    // A delete is idempotent: an unknown experiment answers 204.
    await ok(raw.DELETE("/v1/experiments/{experiment_id}", { params: { path: { experiment_id: "no-such-experiment" } } }));
    await rejects(
      ok(raw.GET("/v1/experiments/{experiment_id}", { params: { path: { experiment_id: "no-such-experiment" } } })),
      404,
      "not_found",
    );
  });

  it("errors use the Error response of each route family", async () => {
    await rejects(krusta.createRun("no-such-agent", input("x")), 404, "not_found");
    await rejects(krusta.getRun("no-such-run"), 404, "not_found");
    await rejects(krusta.resumeRun(completedRun, { payload: {} }), 409, "conflict");
    await rejects(krusta.listThreads(resourceId, { limit: 0 }), 400, "invalid_input");
    await rejects(krusta.listMessages("no-such-thread"), 404, "not_found");
    await rejects(krusta.getTrace("0".repeat(32)), 404, "not_found");
  });

  it("protected operations answer 401 without a token", async () => {
    const run = "no-such-run";
    const calls: (() => Promise<unknown>)[] = [
      () => anonymous.listAgents(),
      () => anonymous.createRun("echo", input("x")),
      () => anonymous.getRun(run),
      () => drain(anonymous.streamRunEvents(run)),
      () => anonymous.resumeRun(run, {}),
      () => anonymous.cancelRun(run),
      () => anonymous.listThreads(resourceId),
      () => anonymous.getThread(threadId),
      () => anonymous.deleteThread(threadId),
      () => anonymous.listMessages(threadId),
      () => anonymous.listTraces(),
      () => anonymous.listRuns(),
      () => anonymous.getTrace("0".repeat(32)),
    ];
    const time = { start_unix_nano: "0", end_unix_nano: "1000" };
    calls.push(
      () => anonymous.queryTraces(),
      () => anonymous.querySpans(),
      () => anonymous.aggregateTraces({ time, measures: [{ type: "count" }] }),
    );
    const raw = anonymous.raw;
    const path = { dataset_id: "no-such-dataset" };
    const itemPath = { ...path, item_id: "no-such-item" };
    calls.push(
      () => ok(raw.GET("/v1/datasets")),
      () => ok(raw.POST("/v1/datasets", { body: { name: "x" } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}", { params: { path } })),
      () => ok(raw.PATCH("/v1/datasets/{dataset_id}", { params: { path }, body: {} })),
      () => ok(raw.DELETE("/v1/datasets/{dataset_id}", { params: { path } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}/versions", { params: { path } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}/items", { params: { path } })),
      () => ok(raw.POST("/v1/datasets/{dataset_id}/items", { params: { path }, body: { delete: ["x"] } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}/items/{item_id}", { params: { path: itemPath } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}/items/{item_id}/history", { params: { path: itemPath } })),
      () => ok(raw.GET("/v1/datasets/{dataset_id}/snapshot", { params: { path }, parseAs: "text" })),
      () =>
        ok(
          raw.POST("/v1/datasets/{dataset_id}/snapshot", {
            params: { path },
            body: "",
            bodySerializer: (body) => body,
            headers: { "Content-Type": "application/x-ndjson" },
          }),
        ),
    );
    const scorePath = { score_id: "no-such-score" };
    const feedback = { run_id: run, name: "thumbs", value: { type: "boolean" as const, value: true } };
    calls.push(
      () => ok(raw.POST("/v1/feedback", { body: feedback })),
      () => ok(raw.GET("/v1/runs/{run_id}/scores", { params: { path: { run_id: run } } })),
      () => ok(raw.GET("/v1/traces/{trace_id}/scores", { params: { path: { trace_id: "0".repeat(32) } } })),
      () => ok(raw.GET("/v1/scores")),
      () =>
        ok(
          raw.POST("/v1/scores/stats", {
            body: { filter: { from: 0, to: 1000 }, measures: [{ type: "count" }] },
          }),
        ),
      () => ok(raw.GET("/v1/scores/{score_id}", { params: { path: scorePath } })),
      () => ok(raw.PUT("/v1/scores/{score_id}", { params: { path: scorePath }, body: { metadata: {} } })),
      () => ok(raw.DELETE("/v1/scores/{score_id}", { params: { path: scorePath } })),
    );
    const queuePath = { queue_id: "no-such-queue" };
    const entryPath = { ...queuePath, trace_id: "0".repeat(32) };
    calls.push(
      () => ok(raw.GET("/v1/annotation-queues")),
      () => ok(raw.POST("/v1/annotation-queues", { body: { name: "x", rubric: [] } })),
      () => ok(raw.GET("/v1/annotation-queues/{queue_id}", { params: { path: queuePath } })),
      () => ok(raw.DELETE("/v1/annotation-queues/{queue_id}", { params: { path: queuePath } })),
      () => ok(raw.GET("/v1/annotation-queues/{queue_id}/entries", { params: { path: queuePath } })),
      () =>
        ok(raw.POST("/v1/annotation-queues/{queue_id}/entries", { params: { path: queuePath }, body: { entries: [] } })),
      () =>
        ok(
          raw.PUT("/v1/annotation-queues/{queue_id}/entries/{trace_id}/assignee", {
            params: { path: entryPath },
            body: { assigned_to: null },
          }),
        ),
      () =>
        ok(
          raw.POST("/v1/annotation-queues/{queue_id}/entries/{trace_id}/review", {
            params: { path: entryPath },
            body: { answers: [] },
          }),
        ),
    );
    const experimentPath = { experiment_id: "no-such-experiment" };
    calls.push(
      () => ok(raw.GET("/v1/scorers")),
      () => ok(raw.GET("/v1/experiments")),
      () =>
        ok(
          raw.POST("/v1/experiments", {
            body: { name: "x", dataset_id: "d", target: { type: "agent", agent_id: "echo" }, scorers: ["s"] },
          }),
        ),
      () => ok(raw.POST("/v1/experiments/compare", { body: { baseline: "a", experiments: ["b"] } })),
      () => ok(raw.GET("/v1/experiments/{experiment_id}", { params: { path: experimentPath } })),
      () => ok(raw.DELETE("/v1/experiments/{experiment_id}", { params: { path: experimentPath } })),
      () => ok(raw.POST("/v1/experiments/{experiment_id}/cancel", { params: { path: experimentPath } })),
      () => ok(raw.GET("/v1/experiments/{experiment_id}/items", { params: { path: experimentPath } })),
      () =>
        ok(raw.GET("/v1/experiments/{experiment_id}/events", { params: { path: experimentPath }, parseAs: "stream" })),
    );
    for (const call of calls) await rejects(call(), 401, "unauthorized");
  });

  it("every operation was exercised and every response matched the spec", async () => {
    await Promise.all(pending);
    expect(problems).toEqual([]);
    const statuses = (op: Operation) => [...(seen.get(op.key) ?? [])];
    const without2xx = operations.filter((op) => !statuses(op).some((s) => s >= 200 && s < 300));
    expect(without2xx.map((op) => op.key)).toEqual([]);
    const without401 = operations.filter((op) => op.protected && !statuses(op).includes(401));
    expect(without401.map((op) => op.key)).toEqual([]);
  });
});
