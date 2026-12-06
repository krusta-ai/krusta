import { KrustaError } from "@krusta/client";
import { describe, expect, it } from "vitest";
import { createChat } from "../src/index.js";
import { env, fakeClient, finished, flush, gate, memoryStorage, notFound, suspended } from "./helpers.js";

const lastTurn = (chat: ReturnType<typeof createChat>) => chat.getState().turns.at(-1);

describe("createChat", () => {
  it("sends the message to the agent and streams the answer", async () => {
    const { client, calls } = fakeClient([[env(0, "run_started"), env(1, "text_delta", { text: "Hello" }), finished(2)]]);
    const chat = createChat({ client, agentId: "support", threadId: "t1", resourceId: "u1" });
    const statuses: string[] = [];
    chat.subscribe(() => statuses.push(chat.getState().status));

    await chat.send("  Hi  ");

    expect(calls[0]?.method).toBe("streamRun");
    expect(calls[0]?.args.slice(0, 2)).toEqual([
      "support",
      { messages: [{ role: "user", content: [{ type: "text", text: "Hi" }] }], thread_id: "t1", resource_id: "u1" },
    ]);
    const [user, assistant] = chat.getState().turns;
    expect(user).toMatchObject({ role: "user", text: "Hi" });
    expect(assistant).toMatchObject({ role: "assistant", status: "completed", parts: [{ type: "text", text: "Hello" }] });
    expect(statuses[0]).toBe("ready");
    expect(statuses).toContain("streaming");
    expect(chat.getState().status).toBe("ready");
  });

  it("ignores blank messages and messages sent while a run is busy", async () => {
    const hold = gate();
    const { client, calls } = fakeClient([[env(0, "run_started"), hold.promise, finished(1)]]);
    const chat = createChat({ client, agentId: "a" });
    await chat.send("   ");
    const first = chat.send("one");
    await chat.send("two");
    hold.open();
    await first;
    expect(calls.filter((c) => c.method === "streamRun")).toHaveLength(1);
    expect(chat.getState().turns.filter((t) => t.role === "user")).toHaveLength(1);
  });

  it("waits for approval, then resumes the run and continues after the suspension", async () => {
    const { client, calls } = fakeClient([
      [env(0, "run_started"), suspended(1)],
      [env(2, "tool_result", { call_id: "c1", output: "refunded" }), env(3, "text_delta", { text: "Done" }), finished(4)],
    ]);
    const chat = createChat({ client, agentId: "a" });
    await chat.send("refund me");

    expect(chat.getState()).toMatchObject({
      status: "awaiting_approval",
      pendingApproval: { runId: "run-1", reason: "approve refund", toolCalls: [{ callId: "c1", name: "refund", arguments: { amount: 10 } }] },
    });

    await chat.approve();

    expect(calls[1]).toMatchObject({ method: "resumeRun", args: ["run-1", { payload: { approved: true } }] });
    expect(calls[2]).toMatchObject({ method: "streamRunEvents", args: ["run-1", { lastEventId: 1 }] });
    expect(chat.getState().status).toBe("ready");
    expect(chat.getState().pendingApproval).toBeUndefined();
    const turn = lastTurn(chat);
    expect(turn).toMatchObject({ status: "completed" });
    expect(turn?.role === "assistant" && turn.parts.map((p) => p.type)).toEqual(["suspended", "text"]);
    expect(turn?.role === "assistant" && turn.parts[0]).toMatchObject({ decision: "approved" });
  });

  it("sends a rejection with its reason", async () => {
    const { client, calls } = fakeClient([[suspended(0)], [finished(1)]]);
    const chat = createChat({ client, agentId: "a" });
    await chat.send("go");
    await chat.reject("too expensive");
    expect(calls[1]).toMatchObject({ method: "resumeRun", args: ["run-1", { payload: { approved: false, reason: "too expensive" } }] });
    const turn = lastTurn(chat);
    expect(turn?.role === "assistant" && turn.parts[0]).toMatchObject({ decision: "rejected" });
  });

  it("keeps the approval pending when the resume request fails", async () => {
    const failure = new KrustaError("conflict", "already resuming", 409);
    const { client } = fakeClient([[suspended(0)]], {
      resumeRun: async () => {
        throw failure;
      },
    });
    const chat = createChat({ client, agentId: "a" });
    await chat.send("go");
    await chat.approve();
    expect(chat.getState()).toMatchObject({ status: "awaiting_approval", error: failure, pendingApproval: { runId: "run-1" } });
    const turn = lastTurn(chat);
    expect(turn?.role === "assistant" && turn.parts[0]).toMatchObject({ type: "suspended", decision: undefined });
  });

  it("reports a stream that could not be resumed and marks the turn failed", async () => {
    const failure = new KrustaError("conflict", "events no longer retained", 0);
    const { client } = fakeClient([[env(0, "run_started"), failure]]);
    const chat = createChat({ client, agentId: "a" });
    await chat.send("hi");
    expect(chat.getState()).toMatchObject({ status: "ready", error: failure });
    expect(lastTurn(chat)).toMatchObject({ status: "failed" });
  });

  it("wraps errors that are not KrustaError", async () => {
    const { client } = fakeClient([[new TypeError("network down")]]);
    const chat = createChat({ client, agentId: "a" });
    await chat.send("hi");
    expect(chat.getState().error).toBeInstanceOf(KrustaError);
    expect(chat.getState().error?.message).toBe("network down");
  });

  it("stops a run: closes the stream and cancels it on the server", async () => {
    const hold = gate();
    const { client, calls } = fakeClient([[env(0, "run_started"), hold.promise, env(1, "text_delta", { text: "late" })]]);
    const chat = createChat({ client, agentId: "a" });
    const sending = chat.send("hi");
    await flush();
    await chat.stop();
    hold.open();
    await sending;
    expect(calls.at(-1)).toMatchObject({ method: "cancelRun", args: ["run-1"] });
    expect(chat.getState().status).toBe("ready");
    expect(lastTurn(chat)).toMatchObject({ status: "cancelled", parts: [] });
  });

  it("remembers the run in storage and reattaches to it after a reload", async () => {
    const storage = memoryStorage();
    const hold = gate();
    const first = fakeClient([[env(0, "run_started"), env(1, "text_delta", { text: "Hel" }), hold.promise]]);
    const before = createChat({ client: first.client, agentId: "a", threadId: "t", storage });
    void before.send("hi");
    await flush();
    expect(storage.items.get("krusta-chat:a:t")).toBe("run-1");
    before.detach(); // The page goes away.
    hold.open();

    const second = fakeClient([[env(0, "run_started"), env(1, "text_delta", { text: "Hel" }), env(2, "text_delta", { text: "lo" }), finished(3)]]);
    const after = createChat({ client: second.client, agentId: "a", threadId: "t", storage });
    await after.restore();

    expect(second.calls.find((c) => c.method === "streamRunEvents")).toMatchObject({ args: ["run-1", { lastEventId: undefined }] });
    expect(after.getState().turns).toHaveLength(1);
    expect(lastTurn(after)).toMatchObject({ status: "completed", parts: [{ type: "text", text: "Hello" }] });
    expect(storage.items.has("krusta-chat:a:t")).toBe(false);
  });

  it("continues the same turn when restored after a detach", async () => {
    const hold = gate();
    const { client, calls } = fakeClient([
      [env(0, "run_started"), env(1, "text_delta", { text: "a" }), hold.promise],
      [env(2, "text_delta", { text: "b" }), finished(3)],
    ]);
    const chat = createChat({ client, agentId: "a" });
    void chat.send("hi");
    await flush();
    chat.detach();
    hold.open();
    await flush();
    await chat.restore("run-1");
    expect(calls.filter((c) => c.method === "streamRunEvents")).toMatchObject([{ args: ["run-1", { lastEventId: 1 }] }]);
    expect(chat.getState().turns).toHaveLength(2);
    expect(lastTurn(chat)).toMatchObject({ status: "completed", parts: [{ type: "text", text: "ab" }] });
  });

  it("restores a suspended run as a pending approval", async () => {
    const storage = memoryStorage();
    storage.setItem("krusta-chat:a:t", "run-1");
    const { client } = fakeClient([[env(0, "run_started"), suspended(1)]]);
    const chat = createChat({ client, agentId: "a", threadId: "t", storage });
    await chat.restore();
    expect(chat.getState()).toMatchObject({ status: "awaiting_approval", pendingApproval: { runId: "run-1" } });
  });

  it("forgets a remembered run the server no longer knows", async () => {
    const storage = memoryStorage();
    storage.setItem("krusta-chat:a:t", "run-1");
    const { client } = fakeClient([[notFound()]]);
    const chat = createChat({ client, agentId: "a", threadId: "t", storage });
    await chat.restore();
    expect(chat.getState()).toMatchObject({ status: "ready", turns: [], error: undefined });
    expect(storage.items.size).toBe(0);
  });

  it("does nothing to restore without a run", async () => {
    const { client, calls } = fakeClient();
    const chat = createChat({ client, agentId: "a", storage: memoryStorage() });
    await chat.restore();
    expect(calls).toHaveLength(0);
  });

  it("keeps working when storage throws", async () => {
    const storage = {
      getItem: () => {
        throw new Error("blocked");
      },
      setItem: () => {
        throw new Error("quota");
      },
      removeItem: () => {
        throw new Error("blocked");
      },
    };
    const { client } = fakeClient([[env(0, "run_started"), finished(1)]]);
    const chat = createChat({ client, agentId: "a", threadId: "t", storage });
    await chat.restore();
    await chat.send("hi");
    expect(lastTurn(chat)).toMatchObject({ status: "completed" });
  });

  it("shows the initial history", () => {
    const { client } = fakeClient();
    const chat = createChat({
      client,
      agentId: "a",
      initialMessages: [{ id: "m1", role: "user", content: [{ type: "text", text: "earlier" }], created_at: 0 } as never],
    });
    expect(chat.getState().turns).toEqual([{ id: "m1", role: "user", text: "earlier" }]);
  });

  it("cancels a run stopped before its first event, once its id is known", async () => {
    const hold = gate();
    const { client, calls } = fakeClient([[hold.promise, env(0, "run_started"), env(1, "text_delta", { text: "x" })]]);
    const chat = createChat({ client, agentId: "a" });
    const sending = chat.send("hi");
    await flush();
    await chat.stop();
    expect(chat.getState().status).toBe("ready");
    hold.open();
    await sending;
    await flush();
    expect(calls.filter((c) => c.method === "cancelRun")).toMatchObject([{ args: ["run-1"] }]);
    expect(lastTurn(chat)).toMatchObject({ status: "cancelled", parts: [] });
  });

  it("does not let a stopped resume take over a newer run", async () => {
    const resumed = gate();
    const { client, calls } = fakeClient(
      [[suspended(0)], [env(0, "run_started", { run_id: "run-2" }), env(1, "text_delta", { run_id: "run-2", text: "new" }), env(2, "run_finished", { run_id: "run-2", status: "completed", usage: { input_tokens: 0, output_tokens: 0 } })]],
      {
        resumeRun: async () => {
          await resumed.promise;
          return {} as never;
        },
      },
    );
    const chat = createChat({ client, agentId: "a" });
    await chat.send("go");
    const approving = chat.approve();
    await chat.stop();
    await chat.send("again");
    resumed.open();
    await approving;
    expect(calls.filter((c) => c.method === "streamRunEvents")).toHaveLength(0);
    expect(chat.getState().status).toBe("ready");
    expect(lastTurn(chat)).toMatchObject({ runId: "run-2", status: "completed", parts: [{ type: "text", text: "new" }] });
  });

  it("keeps the run remembered when the stream fails for another reason than a gone run", async () => {
    const storage = memoryStorage();
    const { client } = fakeClient([[env(0, "run_started"), new KrustaError("unknown", "network", 0)]]);
    const chat = createChat({ client, agentId: "a", threadId: "t", storage });
    await chat.send("hi");
    expect(storage.items.get("krusta-chat:a:t")).toBe("run-1");
  });

  it("does not replay a run that ended while the page was away when history is given", async () => {
    const storage = memoryStorage();
    storage.setItem("krusta-chat:a:t", "run-1");
    const { client, calls } = fakeClient([], { getRun: (async () => ({ id: "run-1", status: "completed" })) as never });
    const chat = createChat({ client, agentId: "a", threadId: "t", storage, initialMessages: [] });
    await chat.restore();
    expect(calls.filter((c) => c.method === "streamRunEvents")).toHaveLength(0);
    expect(chat.getState().turns).toHaveLength(0);
    expect(storage.items.size).toBe(0);
  });

  it("uses one thread for every message when only the owner is given", async () => {
    const { client, calls } = fakeClient([[finished(0)], [finished(0)]]);
    const chat = createChat({ client, agentId: "a", resourceId: "u1" });
    await chat.send("one");
    await chat.send("two");
    const threads = calls.filter((c) => c.method === "streamRun").map((c) => (c.args[1] as { thread_id?: string }).thread_id);
    expect(threads[0]).toMatch(/^[A-Za-z0-9_.:-]+$/);
    expect(threads[1]).toBe(threads[0]);
    expect(chat.getState().threadId).toBe(threads[0]);
  });

  it("does not use storage without a thread id or key", async () => {
    const storage = memoryStorage();
    const { client } = fakeClient([[env(0, "run_started"), finished(1)]]);
    const chat = createChat({ client, agentId: "a", resourceId: "u1", storage });
    const writes: string[] = [];
    storage.setItem = (key: string) => void writes.push(key);
    await chat.send("hi");
    expect(writes).toEqual([]);
  });
});
