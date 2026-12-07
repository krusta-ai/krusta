import { describe, expect, it } from "vitest";
import { createKrustaClient, KrustaError } from "../src/index.js";
import {
  byteStream,
  collect,
  env,
  finished,
  frame,
  jsonResponse,
  scriptedFetch,
  sseResponse,
} from "./helpers.js";

const BASE = "http://krusta.test";
const NO_DELAY = { initialDelayMs: 0, maxDelayMs: 0 };
const input = { messages: [{ role: "user" as const, content: [{ type: "text" as const, text: "hi" }] }] };

function client(responses: Parameters<typeof scriptedFetch>[0], token?: string) {
  const { fetch, requests } = scriptedFetch(responses);
  const krusta = createKrustaClient({ baseUrl: `${BASE}/`, token, fetch, reconnect: NO_DELAY });
  return { krusta, requests };
}

describe("requests", () => {
  it("sends the bearer token when set", async () => {
    const { krusta, requests } = client([jsonResponse(200, { items: [] })], "s3cret");
    expect(await krusta.listAgents()).toEqual([]);
    expect(requests[0]?.headers.get("Authorization")).toBe("Bearer s3cret");
    expect(requests[0]?.url).toBe(`${BASE}/v1/agents`);
  });

  it("sends no Authorization header without a token", async () => {
    const { krusta, requests } = client([jsonResponse(200, { status: "ok", wire_version: "v1" })]);
    expect(await krusta.health()).toEqual({ status: "ok", wire_version: "v1" });
    expect(requests[0]?.headers.has("Authorization")).toBe(false);
  });

  it("ignores unknown fields", async () => {
    const { krusta } = client([jsonResponse(200, { status: "ok", wire_version: "v1", extra: { x: 1 } })]);
    expect((await krusta.health()).status).toBe("ok");
  });

  it("posts createRun as JSON and returns the RunResult", async () => {
    const result = { run: { id: "run-1" }, messages: [] };
    const { krusta, requests } = client([jsonResponse(200, result)]);
    expect(await krusta.createRun("support", input)).toEqual(result);
    const req = requests[0]!;
    expect(req.method).toBe("POST");
    expect(req.url).toBe(`${BASE}/v1/agents/support/runs`);
    expect(req.headers.get("Accept")).toBe("application/json");
    expect(await req.json()).toEqual(input);
  });

  it("builds query strings and omits unset parameters", async () => {
    const { krusta, requests } = client([
      jsonResponse(200, { items: [], next_cursor: "c2" }),
      jsonResponse(200, { items: [] }),
      jsonResponse(200, { items: [] }),
    ]);
    expect(await krusta.listThreads("user-1", { limit: 10, cursor: "c1" })).toEqual({ items: [], next_cursor: "c2" });
    await krusta.listTraces();
    await krusta.listMessages("t-1", { limit: 5 });
    expect(requests.map((r) => r.url)).toEqual([
      `${BASE}/v1/threads?resource_id=user-1&limit=10&cursor=c1`,
      `${BASE}/v1/traces`,
      `${BASE}/v1/threads/t-1/messages?limit=5`,
    ]);
  });

  it("filters trace listings on the root span", async () => {
    const { krusta, requests } = client([jsonResponse(200, { items: [] })]);
    await krusta.listTraces({ agentId: "echo", status: "error", runId: "r-1", threadId: "t-1", start: "10", end: "20", limit: 5 });
    expect(requests[0]?.url).toBe(
      `${BASE}/v1/traces?agent_id=echo&status=error&run_id=r-1&thread_id=t-1&start=10&end=20&limit=5`,
    );
  });

  it("posts trace queries and aggregations with only the fields set", async () => {
    const result = { rows: [], truncated: false };
    const { krusta, requests } = client([
      jsonResponse(200, { items: [] }),
      jsonResponse(200, { items: [] }),
      jsonResponse(200, { items: [], next_cursor: "c" }),
      jsonResponse(200, result),
    ]);
    await krusta.queryTraces();
    await krusta.queryTraces({ filter: { has_span: { kinds: ["tool"] } }, limit: 10 });
    expect(await krusta.querySpans({ filter: { trace_id: "a".repeat(32) }, cursor: "c0" })).toEqual({ items: [], next_cursor: "c" });
    const time = { start_unix_nano: "0", end_unix_nano: "100" };
    expect(await krusta.aggregateTraces({ time, measures: [{ type: "count" }] })).toEqual(result);
    expect(requests.map((r) => `${r.method} ${r.url}`)).toEqual([
      `POST ${BASE}/v1/traces/query`,
      `POST ${BASE}/v1/traces/query`,
      `POST ${BASE}/v1/spans/query`,
      `POST ${BASE}/v1/traces/aggregate`,
    ]);
    const bodies = await Promise.all(requests.map((r) => r.json()));
    expect(bodies).toEqual([
      {},
      { filter: { has_span: { kinds: ["tool"] } }, limit: 10 },
      { filter: { trace_id: "a".repeat(32) }, cursor: "c0" },
      { time, measures: [{ type: "count" }] },
    ]);
  });

  it("deletes a thread (204)", async () => {
    const { krusta, requests } = client([new Response(null, { status: 204 })]);
    await expect(krusta.deleteThread("t-1")).resolves.toBeUndefined();
    expect(requests[0]?.method).toBe("DELETE");
  });

  it("calls resume and cancel", async () => {
    const run = { id: "run-1", status: "running" };
    const { krusta, requests } = client([jsonResponse(202, run), jsonResponse(200, run)]);
    expect(await krusta.resumeRun("run-1", { payload: { approved: true } })).toEqual(run);
    expect(await krusta.cancelRun("run-1")).toEqual(run);
    expect(requests.map((r) => `${r.method} ${new URL(r.url).pathname}`)).toEqual([
      "POST /v1/runs/run-1/resume",
      "POST /v1/runs/run-1/cancel",
    ]);
  });
});

describe("errors", () => {
  it("maps the error body to KrustaError", async () => {
    const { krusta } = client([jsonResponse(404, { error: { code: "not_found", message: "no thread t-9" } })]);
    const error = await krusta.getThread("t-9").catch((e: unknown) => e);
    expect(error).toBeInstanceOf(KrustaError);
    expect(error).toMatchObject({ code: "not_found", message: "no thread t-9", status: 404, name: "KrustaError" });
  });

  it("keeps route_not_found apart from not_found", async () => {
    const { krusta } = client([jsonResponse(404, { error: { code: "route_not_found", message: "no such route" } })]);
    await expect(krusta.getRun("r")).rejects.toMatchObject({ code: "route_not_found", status: 404 });
  });

  it("maps unknown codes to unknown (open enum)", async () => {
    const { krusta } = client([jsonResponse(418, { error: { code: "teapot", message: "short and stout" } })]);
    await expect(krusta.getRun("r")).rejects.toMatchObject({ code: "unknown", message: "short and stout", status: 418 });
  });

  it("derives the code from the status when the body is not an error body", async () => {
    const { krusta } = client([
      new Response("upstream timed out", { status: 504 }),
      new Response(null, { status: 401, statusText: "Unauthorized" }),
    ]);
    await expect(krusta.listAgents()).rejects.toMatchObject({ code: "timeout", status: 504, message: "upstream timed out" });
    await expect(krusta.listAgents()).rejects.toMatchObject({ code: "unauthorized", status: 401 });
  });

  it("maps errors of the streaming POST", async () => {
    const { krusta } = client([jsonResponse(400, { error: { code: "invalid_input", message: "empty input" } })]);
    await expect(collect(krusta.streamRun("a", input))).rejects.toMatchObject({ code: "invalid_input", status: 400 });
  });
});

describe("streamRun", () => {
  it("streams envelopes until run_finished, with the SSE Accept header", async () => {
    const events = [env(0, "run_started"), env(1, "text_delta", { text: "Hel" }), env(2, "text_delta", { text: "lo" }), finished(3)];
    const { krusta, requests } = client([sseResponse(byteStream([": hi\n\n", ...events.map(frame)]))], "tok");
    expect(await collect(krusta.streamRun("support", input))).toEqual(events);
    expect(requests).toHaveLength(1);
    expect(requests[0]?.headers.get("Accept")).toBe("text/event-stream");
    expect(requests[0]?.headers.get("Authorization")).toBe("Bearer tok");
  });

  it("passes unknown event types through", async () => {
    const events = [env(0, "run_started"), env(1, "brand_new_event", { foo: 1 }), finished(2)];
    const { krusta } = client([sseResponse(byteStream(events.map(frame)))]);
    expect(await collect(krusta.streamRun("a", input))).toEqual(events);
  });

  it("stops at suspended", async () => {
    const events = [env(0, "run_started"), env(1, "suspended", { reason: "approval" })];
    const { krusta, requests } = client([sseResponse(byteStream(events.map(frame)), {})]);
    expect(await collect(krusta.streamRun("a", input))).toEqual(events);
    expect(requests).toHaveLength(1);
  });

  it("resumes after a drop with Last-Event-ID, without gaps or duplicates", async () => {
    const all = [
      env(0, "run_started"),
      env(1, "text_delta", { text: "a" }),
      env(2, "text_delta", { text: "b" }),
      env(3, "text_delta", { text: "c" }),
      finished(4),
    ];
    const { krusta, requests } = client([
      // Drops in the middle of the frame of seq 2.
      sseResponse(byteStream([frame(all[0]!), frame(all[1]!), frame(all[2]!).slice(0, 10)], true)),
      // The server replays seq 1 again (it must not reach the consumer twice).
      sseResponse(byteStream([frame(all[1]!), frame(all[2]!), frame(all[3]!)], true)),
      sseResponse(byteStream([frame(all[4]!)])),
    ]);
    expect(await collect(krusta.streamRun("a", input))).toEqual(all);
    expect(requests.map((r) => `${r.method} ${new URL(r.url).pathname} ${r.headers.get("Last-Event-ID")}`)).toEqual([
      "POST /v1/agents/a/runs null",
      "GET /v1/runs/run-1/events 1",
      "GET /v1/runs/run-1/events 3",
    ]);
    expect(requests[1]?.headers.get("Accept")).toBe("text/event-stream");
  });

  it("reconnects when the stream ends cleanly before a terminal event", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([frame(env(0, "run_started"))])),
      sseResponse(byteStream([frame(finished(1))])),
    ]);
    expect((await collect(krusta.streamRun("a", input))).map((e) => e.seq)).toEqual([0, 1]);
    expect(requests[1]?.headers.get("Last-Event-ID")).toBe("0");
  });

  it("uses the Krusta-Run-Id header when the stream drops before the first event", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([": keep-alive\n\n"], true), { "Krusta-Run-Id": "run-7" }),
      sseResponse(byteStream([frame({ ...env(0, "run_started"), run_id: "run-7" }), frame({ ...finished(1), run_id: "run-7" })])),
    ]);
    expect((await collect(krusta.streamRun("a", input))).map((e) => e.seq)).toEqual([0, 1]);
    expect(new URL(requests[1]!.url).pathname).toBe("/v1/runs/run-7/events");
    expect(requests[1]?.headers.has("Last-Event-ID")).toBe(false);
  });

  it("fails when it cannot know the run id", async () => {
    const { krusta } = client([sseResponse(byteStream([": keep-alive\n\n"], true))]);
    await expect(collect(krusta.streamRun("a", input))).rejects.toMatchObject({ code: "unknown", status: 0 });
  });

  it("retries network errors and 503 with a bounded budget", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([frame(env(0, "run_started"))], true)),
      new TypeError("fetch failed"),
      jsonResponse(503, { error: { code: "internal", message: "busy" } }),
      sseResponse(byteStream([frame(finished(1))])),
    ]);
    expect((await collect(krusta.streamRun("a", input))).map((e) => e.seq)).toEqual([0, 1]);
    expect(requests).toHaveLength(4);
  });

  it("gives up after maxRetries attempts without progress", async () => {
    const { fetch, requests } = scriptedFetch([
      sseResponse(byteStream([frame(env(0, "run_started"))], true)),
      new TypeError("fetch failed"),
      new TypeError("fetch failed"),
      new TypeError("fetch failed"),
    ]);
    const krusta = createKrustaClient({ baseUrl: BASE, fetch, reconnect: { ...NO_DELAY, maxRetries: 2 } });
    const seen: number[] = [];
    const error = await (async () => {
      for await (const e of krusta.streamRun("a", input)) seen.push(e.seq);
    })().catch((e: unknown) => e);
    expect(seen).toEqual([0]);
    expect(error).toBeInstanceOf(KrustaError);
    expect(error).toMatchObject({ code: "unknown", status: 0 });
    expect(requests).toHaveLength(3);
  });

  it("does not retry a 409 (events outside the retention window)", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([frame(env(0, "run_started"))], true)),
      jsonResponse(409, { error: { code: "conflict", message: "events expired" } }),
    ]);
    await expect(collect(krusta.streamRun("a", input))).rejects.toMatchObject({ code: "conflict", status: 409 });
    expect(requests).toHaveLength(2);
  });

  it("rejects data that is not JSON without reconnecting", async () => {
    const { krusta, requests } = client([sseResponse(byteStream(["data: nope\n\n"]))]);
    await expect(collect(krusta.streamRun("a", input))).rejects.toMatchObject({ name: "KrustaError" });
    expect(requests).toHaveLength(1);
  });

  it("stops reconnecting when aborted", async () => {
    const controller = new AbortController();
    const { fetch, requests } = scriptedFetch([sseResponse(byteStream([frame(env(0, "run_started"))], true))]);
    const krusta = createKrustaClient({ baseUrl: BASE, fetch, reconnect: { initialDelayMs: 60_000 } });
    const iterator = krusta.streamRun("a", input, { signal: controller.signal })[Symbol.asyncIterator]();
    expect((await iterator.next()).value).toMatchObject({ seq: 0 });
    const pending = iterator.next();
    controller.abort(new Error("stop"));
    await expect(pending).rejects.toThrow("stop");
    expect(requests).toHaveLength(1);
  });
});

describe("streamRunEvents", () => {
  it("sends Last-Event-ID and skips events up to it", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([frame(env(4, "text_delta", { text: "x" })), frame(env(5, "text_delta", { text: "y" })), frame(finished(6))])),
    ]);
    expect((await collect(krusta.streamRunEvents("run-1", { lastEventId: 4 }))).map((e) => e.seq)).toEqual([5, 6]);
    expect(requests[0]?.url).toBe(`${BASE}/v1/runs/run-1/events`);
    expect(requests[0]?.headers.get("Last-Event-ID")).toBe("4");
  });

  it("starts from the beginning without lastEventId and resumes after a drop", async () => {
    const { krusta, requests } = client([
      sseResponse(byteStream([], true)),
      sseResponse(byteStream([frame(env(0, "run_started")), frame(finished(1))])),
    ]);
    expect((await collect(krusta.streamRunEvents("run-1"))).map((e) => e.seq)).toEqual([0, 1]);
    expect(requests.map((r) => r.headers.has("Last-Event-ID"))).toEqual([false, false]);
  });
});

describe("ids", () => {
  it("rejects dot-only ids before sending anything", async () => {
    const { krusta, requests } = client([]);
    for (const bad of [".", ".."]) {
      await expect(krusta.deleteThread(bad)).rejects.toMatchObject({ code: "invalid_input" });
      await expect(krusta.getRun(bad)).rejects.toBeInstanceOf(KrustaError);
    }
    expect(requests).toHaveLength(0);
  });
});
