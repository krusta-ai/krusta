import { describe, expect, it } from "vitest";
import { applyEvent, emptyAssistantTurn } from "./chat";
import { parseEnvelope, type StreamEvent } from "./events";

function run(events: object[]) {
  return events
    .map((e, seq) => parseEnvelope(JSON.stringify({ run_id: "run_1", seq, ...e })))
    .filter((e): e is StreamEvent => e !== undefined)
    .reduce(applyEvent, emptyAssistantTurn());
}

describe("applyEvent", () => {
  it("does not show trace, journal step and version events as raw events", () => {
    const turn = run([
      { type: "run_started" },
      { type: "trace_started", trace_id: "0af7651916cd43dd8448eb211c80319c", root_span_id: "b7ad6b7169203331" },
      { type: "step_started", step_seq: 0, kind: "model_call" },
      { type: "text_delta", text: "Oi" },
      { type: "step_retracted", step_seq: 0 },
      { type: "agent_version_changed", from: "sha256:a", to: "sha256:b" },
    ]);
    expect(turn.parts).toEqual([{ type: "text", text: "Oi" }]);
  });

  it("merges text deltas and attaches tool results to their call", () => {
    const turn = run([
      { type: "run_started" },
      { type: "text_delta", text: "Ol" },
      { type: "text_delta", text: "á" },
      { type: "tool_call", call_id: "c1", name: "weather", arguments: { city: "Recife" } },
      { type: "tool_result", call_id: "c1", output: { temp: 30 } },
      { type: "text_delta", text: "30°C" },
      { type: "run_finished", status: "completed", usage: { input_tokens: 3, output_tokens: 4 } },
    ]);
    expect(turn.status).toBe("completed");
    expect(turn.run_id).toBe("run_1");
    expect(turn.usage).toEqual({ input_tokens: 3, output_tokens: 4 });
    expect(turn.parts).toEqual([
      { type: "text", text: "Olá" },
      {
        type: "tool",
        call_id: "c1",
        name: "weather",
        arguments: { city: "Recife" },
        result: { output: { temp: 30 }, is_error: false },
      },
      { type: "text", text: "30°C" },
    ]);
  });

  it("does not repeat a turn when its complete message arrives", () => {
    const turn = run([
      { type: "text_delta", text: "Oi" },
      {
        type: "message",
        message: { id: "msg_1", role: "assistant", content: [{ type: "text", text: "Oi" }], created_at: 1 },
      },
      { type: "run_finished", status: "completed", usage: {} },
    ]);
    expect(turn.parts).toEqual([{ type: "text", text: "Oi" }]);
    expect(turn.last_seq).toBe(2);
  });

  it("sums per-call usage and lets run_finished set the total", () => {
    const partial = run([
      { type: "usage", usage: { input_tokens: 10, output_tokens: 2 } },
      { type: "usage", usage: { input_tokens: 5, output_tokens: 3 } },
    ]);
    expect(partial.usage).toEqual({ input_tokens: 15, output_tokens: 5 });
    expect(partial.parts).toEqual([]);
  });

  it("keeps unknown event types instead of failing", () => {
    const turn = run([{ type: "factory_step", step: 2 }, { type: "text_delta", text: "ok" }]);
    expect(turn.parts).toEqual([
      { type: "event", event_type: "factory_step", raw: { run_id: "run_1", seq: 0, type: "factory_step", step: 2 } },
      { type: "text", text: "ok" },
    ]);
  });

  it("ignores events already applied (replay after reconnect)", () => {
    const first = parseEnvelope('{"run_id":"r","seq":0,"type":"text_delta","text":"a"}');
    if (!first) throw new Error("parse failed");
    const once = applyEvent(emptyAssistantTurn(), first);
    expect(applyEvent(once, first)).toBe(once);
  });

  it("records suspension and failure", () => {
    const turn = run([
      { type: "suspended", reason: "approve tool call" },
      {
        type: "run_finished",
        status: "failed",
        usage: {},
        error: { code: "model", message: "boom" },
      },
    ]);
    expect(turn.parts).toEqual([{ type: "suspended", reason: "approve tool call", payload: null }]);
    expect(turn.error).toEqual({ code: "model", message: "boom" });
    expect(turn.status).toBe("failed");
  });
});

describe("parseEnvelope", () => {
  it("rejects data that is not an envelope", () => {
    expect(parseEnvelope("not json")).toBeUndefined();
    expect(parseEnvelope('{"type":"text_delta"}')).toBeUndefined();
  });
});
