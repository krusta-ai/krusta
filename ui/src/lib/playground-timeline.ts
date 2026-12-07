// Client-side timing of a playground run. The server's trace is the reference, but it is
// only exported once the run ends; this timeline is measured in the browser as events
// arrive, so the side panel can show phases and durations live.

import type { StreamEvent } from "./events";

/** One model call: from when the model starts working until its last output. */
interface ModelStep {
  start: number;
  /** Time of the last event the model produced in this step, if any. */
  last: number | undefined;
}

/** One tool call: from `tool_call` to `tool_result`. */
interface ToolTiming {
  call_id: string;
  name: string;
  start: number;
  end: number | undefined;
  is_error: boolean;
}

/** One stretch of consecutive reasoning deltas (matches one reasoning part of the turn). */
interface ReasoningPhase {
  start: number;
  end: number;
}

/** Timing of one run, in milliseconds since the Unix epoch (browser clock). */
export interface Timeline {
  /** When the message was sent. */
  started_at: number;
  /** First text or reasoning delta. */
  first_token_at: number | undefined;
  /** `run_finished`, or when the stream stopped. */
  finished_at: number | undefined;
  steps: ModelStep[];
  tools: ToolTiming[];
  reasoning: ReasoningPhase[];
  /** Kind of the last event that added a part to the turn, to group reasoning deltas. */
  last_part: "text" | "reasoning" | "other" | undefined;
  last_event_at: number;
  last_seq: number;
}

/** A new timeline for a message sent at `now`. */
export function startTimeline(now: number): Timeline {
  return {
    started_at: now,
    first_token_at: undefined,
    finished_at: undefined,
    steps: [{ start: now, last: undefined }],
    tools: [],
    reasoning: [],
    last_part: undefined,
    last_event_at: now,
    last_seq: -1,
  };
}

/** Marks the latest model step as active at `now`. */
function touchStep(steps: ModelStep[], now: number): ModelStep[] {
  const last = steps.at(-1);
  return last ? [...steps.slice(0, -1), { ...last, last: now }] : [{ start: now, last: now }];
}

/** Returns the timeline with one event recorded at `now`. Pure; duplicates are ignored. */
export function recordEvent(t: Timeline, event: StreamEvent, now: number): Timeline {
  if (event.seq <= t.last_seq || t.finished_at !== undefined) return t;
  const next: Timeline = { ...t, last_seq: event.seq, last_event_at: now };
  switch (event.type) {
    case "text_delta":
      return { ...next, first_token_at: t.first_token_at ?? now, steps: touchStep(t.steps, now), last_part: "text" };
    case "reasoning_delta": {
      const last = t.reasoning.at(-1);
      const reasoning =
        t.last_part === "reasoning" && last
          ? [...t.reasoning.slice(0, -1), { ...last, end: now }]
          : [...t.reasoning, { start: t.last_event_at, end: now }];
      return {
        ...next,
        first_token_at: t.first_token_at ?? now,
        steps: touchStep(t.steps, now),
        reasoning,
        last_part: "reasoning",
      };
    }
    case "tool_call":
      return {
        ...next,
        steps: touchStep(t.steps, now),
        tools: [...t.tools, { call_id: event.call_id, name: event.name, start: now, end: undefined, is_error: false }],
        last_part: "other",
      };
    case "usage":
      return { ...next, steps: touchStep(t.steps, now) };
    case "tool_result": {
      const tools = t.tools.map((tool) =>
        tool.call_id === event.call_id && tool.end === undefined
          ? { ...tool, end: now, is_error: event.is_error ?? false }
          : tool,
      );
      // Once every tool has answered, the model works again.
      const allDone = tools.every((tool) => tool.end !== undefined);
      return { ...next, tools, steps: allDone ? [...t.steps, { start: now, last: undefined }] : t.steps };
    }
    case "suspended":
    case "step_started":
    case "step_retracted":
    case "agent_version_changed":
    case "unknown":
      return { ...next, last_part: "other" };
    case "run_finished":
      return { ...next, finished_at: now };
    case "run_started":
    case "message":
    case "trace_started":
      return next;
  }
}

/** Ends the timeline at `now` unless `run_finished` already did. */
export function finishTimeline(t: Timeline, now: number): Timeline {
  return t.finished_at === undefined ? { ...t, finished_at: now } : t;
}

/** Milliseconds from the start to the end (or `now`, at least the last event, while running). */
export function runDuration(t: Timeline, now: number): number {
  return (t.finished_at ?? Math.max(now, t.last_event_at)) - t.started_at;
}

/** Duration of a tool call, `undefined` while it runs. */
export function toolDuration(t: Timeline | undefined, callId: string): number | undefined {
  const tool = t?.tools.find((x) => x.call_id === callId);
  return tool?.end === undefined ? undefined : tool.end - tool.start;
}

/** A phase of the run placed on a shared time axis. */
export interface TimelineSpan {
  key: string;
  kind: "run" | "model" | "tool";
  name: string;
  depth: number;
  /** Start offset from the run start, in percent of the run duration. */
  offset: number;
  /** Width in percent of the run duration (never below 1 so it stays visible). */
  width: number;
  duration_ms: number;
  /** Still running. */
  live: boolean;
  is_error: boolean;
}

/**
 * The run, its model steps and tool calls, in start order. A model step without output
 * is left out once the run ends (for example after a cancel).
 */
export function timelineSpans(t: Timeline, clock: number): TimelineSpan[] {
  // The clock may lag behind the last event: never draw a negative duration.
  const now = Math.max(clock, t.last_event_at);
  const finished = t.finished_at !== undefined;
  const end = t.finished_at ?? now;
  const total = Math.max(end - t.started_at, 1);
  const place = (start: number, stop: number) => {
    const offset = Math.min(((start - t.started_at) / total) * 100, 99);
    return { offset, width: Math.min(Math.max(((stop - start) / total) * 100, 1), 100 - offset) };
  };
  const pending = t.tools.some((tool) => tool.end === undefined);

  const steps = t.steps.flatMap((step, i): TimelineSpan[] => {
    const current = i === t.steps.length - 1;
    const live = current && !finished && !pending;
    if (!live && step.last === undefined) return [];
    const stop = live ? now : (step.last ?? end);
    return [
      {
        key: `model-${i}`,
        kind: "model",
        name: "model",
        depth: 1,
        ...place(step.start, stop),
        duration_ms: stop - step.start,
        live,
        is_error: false,
      },
    ];
  });
  const tools = t.tools.map((tool): TimelineSpan => {
    const live = tool.end === undefined && !finished;
    const stop = tool.end ?? end;
    return {
      key: `tool-${tool.call_id}`,
      kind: "tool",
      name: tool.name,
      depth: 1,
      ...place(tool.start, stop),
      duration_ms: stop - tool.start,
      live,
      is_error: tool.is_error,
    };
  });
  const children = [...steps, ...tools].sort((a, b) => a.offset - b.offset);
  return [
    {
      key: "run",
      kind: "run",
      name: "run",
      depth: 0,
      offset: 0,
      width: 100,
      duration_ms: end - t.started_at,
      live: !finished,
      is_error: false,
    },
    ...children,
  ];
}
