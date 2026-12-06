import type { Message } from "@krusta/client";
import { describe, expect, it } from "vitest";
import { applyEvent, emptyAssistantTurn, toolCallsFromPayload, turnsFromMessages } from "../src/index.js";
import { env, finished, suspended } from "./helpers.js";

const apply = (events: ReturnType<typeof env>[]) => events.reduce(applyEvent, emptyAssistantTurn("a"));

describe("applyEvent", () => {
  it("joins deltas and attaches tool results to their call", () => {
    const turn = apply([
      env(0, "run_started"),
      env(1, "text_delta", { text: "Hel" }),
      env(2, "text_delta", { text: "lo" }),
      env(3, "tool_call", { call_id: "c1", name: "lookup", arguments: { q: "x" } }),
      env(4, "tool_result", { call_id: "c1", output: { ok: true } }),
      env(5, "reasoning_delta", { text: "hmm" }),
      finished(6),
    ]);
    expect(turn.parts).toEqual([
      { type: "text", text: "Hello" },
      { type: "tool_call", callId: "c1", name: "lookup", arguments: { q: "x" }, result: { output: { ok: true }, isError: false } },
      { type: "reasoning", text: "hmm" },
    ]);
    expect(turn).toMatchObject({ status: "completed", runId: "run-1", lastSeq: 6, usage: { input_tokens: 1 } });
  });

  it("ignores replayed events, so a stream can be read again from the start", () => {
    const events = [env(0, "run_started"), env(1, "text_delta", { text: "Hi" })];
    const once = apply(events);
    expect(apply([...events, ...events])).toEqual(once);
  });

  it("skips event types it does not know", () => {
    const turn = apply([env(0, "run_started"), env(1, "brand_new_event", { x: 1 }), env(2, "text_delta", { text: "ok" })]);
    expect(turn.parts).toEqual([{ type: "text", text: "ok" }]);
    expect(turn.lastSeq).toBe(2);
  });

  it("keeps a suspension that is not a tool approval, with no calls", () => {
    const turn = apply([env(0, "run_started"), suspended(1, { question: "continue?" })]);
    expect(turn.parts).toEqual([{ type: "suspended", reason: "approve refund", payload: { question: "continue?" }, toolCalls: [] }]);
  });

  it("reads the tool call a suspension waits on", () => {
    const turn = apply([env(0, "run_started"), suspended(1)]);
    expect(turn.status).toBe("suspended");
    expect(turn.parts).toEqual([
      {
        type: "suspended",
        reason: "approve refund",
        payload: { calls: [{ call_id: "c1", name: "refund", arguments: { amount: 10 } }] },
        toolCalls: [{ callId: "c1", name: "refund", arguments: { amount: 10 } }],
      },
    ]);
  });

  it("keeps a run error", () => {
    const turn = apply([env(0, "run_finished", { status: "failed", usage: { input_tokens: 0, output_tokens: 0 }, error: { code: "model", message: "boom" } })]);
    expect(turn).toMatchObject({ status: "failed", error: { code: "model", message: "boom" } });
  });
});

describe("toolCallsFromPayload", () => {
  it("reads every pending call, in order", () => {
    const payload = {
      calls: [
        { call_id: "c1", name: "refund", arguments: { amount: 10 } },
        { call_id: "c2", name: "email" },
      ],
    };
    expect(toolCallsFromPayload(payload)).toEqual([
      { callId: "c1", name: "refund", arguments: { amount: 10 } },
      { callId: "c2", name: "email", arguments: null },
    ]);
  });

  it("skips malformed entries", () => {
    const payload = { calls: [null, { call_id: 1, name: "n" }, { call_id: "c", name: "n", arguments: [1] }] };
    expect(toolCallsFromPayload(payload)).toEqual([{ callId: "c", name: "n", arguments: [1] }]);
  });

  it("returns no calls for anything else", () => {
    const call = { call_id: "c", name: "n", arguments: [1] };
    for (const payload of [null, "x", [1], { question: "continue?" }, { calls: "x" }, call, { tool_call: call }]) {
      expect(toolCallsFromPayload(payload)).toEqual([]);
    }
  });
});

describe("turnsFromMessages", () => {
  const msg = (id: string, role: Message["role"], content: Message["content"]): Message =>
    ({ id, role, content, created_at: 0 }) as Message;

  it("merges assistant messages and tool results into one turn and hides system messages", () => {
    const turns = turnsFromMessages([
      msg("s", "system", [{ type: "text", text: "be nice" }]),
      msg("u1", "user", [{ type: "text", text: "Hi" }]),
      msg("a1", "assistant", [{ type: "tool_call", call_id: "c1", name: "lookup", arguments: {} }]),
      msg("t1", "tool", [{ type: "tool_result", call_id: "c1", output: 42, is_error: true }]),
      msg("a2", "assistant", [{ type: "text", text: "Done" }]),
    ]);
    expect(turns).toEqual([
      { id: "u1", role: "user", text: "Hi" },
      {
        id: "a1",
        role: "assistant",
        status: "completed",
        lastSeq: -1,
        parts: [
          { type: "tool_call", callId: "c1", name: "lookup", arguments: {}, result: { output: 42, isError: true } },
          { type: "text", text: "Done" },
        ],
      },
    ]);
  });
});
