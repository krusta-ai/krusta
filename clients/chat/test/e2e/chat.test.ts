/**
 * End-to-end tests of the chat controller against the dev server (agent `echo`), through
 * the real `@krusta/client`. Run with `npm run test:e2e`.
 */
import { createKrustaClient } from "@krusta/client";
import { describe, expect, inject, it } from "vitest";
import { createChat } from "../../src/index.js";
import { memoryStorage } from "../helpers.js";

declare module "vitest" {
  export interface ProvidedContext {
    e2eUrl: string;
    e2eToken: string;
  }
}

const client = createKrustaClient({ baseUrl: inject("e2eUrl"), token: inject("e2eToken") });
const unique = (prefix: string) => `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;

describe("chat e2e", () => {
  it("streams an answer", async () => {
    const chat = createChat({ client, agentId: "echo" });
    await chat.send("hello");
    expect(chat.getState()).toMatchObject({ status: "ready", error: undefined });
    expect(chat.getState().turns.at(-1)).toMatchObject({ status: "completed", parts: [{ type: "text", text: "hello" }] });
  });

  it("suspends, is approved and finishes the run", async () => {
    const chat = createChat({ client, agentId: "echo" });
    await chat.send("suspend");
    expect(chat.getState()).toMatchObject({
      status: "awaiting_approval",
      pendingApproval: { reason: "waiting for approval", payload: { question: "continue?" } },
    });

    await chat.approve();

    expect(chat.getState()).toMatchObject({ status: "ready", error: undefined });
    const turn = chat.getState().turns.at(-1);
    expect(turn).toMatchObject({ status: "completed" });
    expect(turn?.role === "assistant" && turn.parts).toEqual([
      { type: "suspended", reason: "waiting for approval", payload: { question: "continue?" }, toolCalls: [], decision: "approved" },
      { type: "text", text: "resumed" },
    ]);
  });

  it("reattaches to a suspended run after a reload", async () => {
    const storage = memoryStorage();
    const options = { client, agentId: "echo", threadId: unique("thread"), resourceId: "user-1", storage };
    await createChat(options).send("suspend");

    const reloaded = createChat(options);
    await reloaded.restore();
    expect(reloaded.getState()).toMatchObject({ status: "awaiting_approval", pendingApproval: { reason: "waiting for approval" } });
    await reloaded.approve();
    expect(reloaded.getState().turns.at(-1)).toMatchObject({ status: "completed" });
    expect(storage.items.size).toBe(0);
  });

  it("shows a thread's stored history", async () => {
    const threadId = unique("thread");
    await createChat({ client, agentId: "echo", threadId, resourceId: "user-1" }).send("remember me");
    const { items } = await client.listMessages(threadId);

    const chat = createChat({ client, agentId: "echo", threadId, resourceId: "user-1", initialMessages: items });
    expect(chat.getState().turns).toMatchObject([
      { role: "user", text: "remember me" },
      { role: "assistant", status: "completed", parts: [{ type: "text", text: "remember me" }] },
    ]);
  });
});
