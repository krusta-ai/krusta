import { describe, expect, it } from "vitest";
import { parseEnvelope, type StreamEvent } from "./events";
import { finishTimeline, recordEvent, runDuration, startTimeline, timelineSpans, toolDuration } from "./playground-timeline";

function ev(seq: number, e: object): StreamEvent {
  const event = parseEnvelope(JSON.stringify({ run_id: "run_1", seq, ...e }));
  if (!event) throw new Error("bad event");
  return event;
}

/** Records `[time, event]` pairs on a timeline started at 0. */
function play(events: [number, object][]) {
  return events.reduce((t, [at, e], seq) => recordEvent(t, ev(seq, e), at), startTimeline(0));
}

const weather: [number, object][] = [
  [10, { type: "run_started" }],
  [100, { type: "text_delta", text: "Let me check. " }],
  [200, { type: "tool_call", call_id: "c1", name: "get_weather", arguments: {} }],
  [210, { type: "usage", usage: { input_tokens: 1 } }],
  [500, { type: "tool_result", call_id: "c1", output: {} }],
  [700, { type: "text_delta", text: "29 °C" }],
  [800, { type: "run_finished", status: "completed" }],
];

describe("timeline", () => {
  it("measures first token, tools and model steps", () => {
    const t = play(weather);
    expect(t.first_token_at).toBe(100);
    expect(runDuration(t, 9999)).toBe(800);
    expect(toolDuration(t, "c1")).toBe(300);
    const spans = timelineSpans(t, 9999);
    expect(spans.map((s) => [s.kind, s.name, s.duration_ms, s.live])).toEqual([
      ["run", "run", 800, false],
      ["model", "model", 210, false],
      ["tool", "get_weather", 300, false],
      ["model", "model", 200, false],
    ]);
    expect(spans[2]?.offset).toBe(25);
    expect(spans[2]?.width).toBe(37.5);
  });

  it("shows the current phase as live while running", () => {
    const t = play(weather.slice(0, 3));
    expect(toolDuration(t, "c1")).toBeUndefined();
    const spans = timelineSpans(t, 400);
    expect(spans.map((s) => [s.kind, s.live])).toEqual([
      ["run", true],
      ["model", false],
      ["tool", true],
    ]);
    expect(spans[2]?.duration_ms).toBe(200);
  });

  it("ignores duplicates and events after the end", () => {
    const t = play(weather);
    expect(recordEvent(t, ev(3, { type: "text_delta", text: "x" }), 900)).toBe(t);
    const cut = finishTimeline(play(weather.slice(0, 2)), 150);
    expect(cut.finished_at).toBe(150);
    expect(finishTimeline(t, 5000).finished_at).toBe(800);
    expect(recordEvent(cut, ev(9, { type: "text_delta", text: "x" }), 160)).toBe(cut);
  });

  it("drops a model step with no output once the run ends", () => {
    const t = finishTimeline(startTimeline(0), 50);
    expect(timelineSpans(t, 60).map((s) => s.kind)).toEqual(["run"]);
  });

  it("groups consecutive reasoning deltas into one phase", () => {
    const t = play([
      [10, { type: "run_started" }],
      [50, { type: "reasoning_delta", text: "a" }],
      [80, { type: "usage", usage: {} }],
      [90, { type: "reasoning_delta", text: "b" }],
      [100, { type: "text_delta", text: "c" }],
      [150, { type: "reasoning_delta", text: "d" }],
    ]);
    expect(t.reasoning).toEqual([
      { start: 10, end: 90 },
      { start: 100, end: 150 },
    ]);
  });
});
