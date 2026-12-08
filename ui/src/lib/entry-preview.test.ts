import { describe, expect, it } from "vitest";
import type { Page, SpanRecord, TraceSummary } from "../api/types";
import { headerFromSpans, loadEntryPreview } from "./entry-preview";

const span = (id: string, parent: string | null, start: number, end: number): SpanRecord => ({
  trace_id: "t".repeat(32),
  span_id: id,
  parent_span_id: parent,
  name: `span ${id}`,
  kind: "custom",
  start_time_unix_nano: String(start),
  end_time_unix_nano: String(end),
  status: { type: "ok" },
});

describe("headerFromSpans", () => {
  it("takes the earliest span without a parent, and the whole time range", () => {
    expect(headerFromSpans([span("c", "a", 5, 20), span("a", null, 1, 9), span("b", null, 3, 4)], false)).toEqual({
      name: "span a",
      status: { type: "ok" },
      start: "1",
      end: "20",
      spanCount: 3,
      more: false,
    });
    // No root among them: the earliest; on a tie the first listed.
    expect(headerFromSpans([span("y", "x", 2, 5), span("z", "x", 2, 3)], true)?.name).toBe("span y");
    expect(headerFromSpans([], false)).toBeUndefined();
  });
});

describe("loadEntryPreview", () => {
  const summary: TraceSummary = {
    trace_id: "t".repeat(32),
    name: "invoke_agent",
    start_time_unix_nano: "1",
    end_time_unix_nano: "9",
    status: { type: "ok" },
    span_count: 5000,
  };
  const pages = (all: SpanRecord[][]) => {
    const asked: (string | undefined)[] = [];
    const list = (cursor: string | undefined): Promise<Page<SpanRecord>> => {
      asked.push(cursor);
      const i = cursor === undefined ? 0 : Number(cursor);
      const items = all[i] ?? [];
      return Promise.resolve(i + 1 < all.length ? { items, next_cursor: String(i + 1) } : { items });
    };
    return { list, asked };
  };

  it("uses the summary when the caller may list the trace", async () => {
    const { list, asked } = pages([[span("b", "a", 5, 6)], [span("a", null, 1, 9)]]);
    const preview = await loadEntryPreview(() => Promise.resolve(summary), list);
    expect(preview.header).toMatchObject({ name: "invoke_agent", spanCount: 5000, more: false });
    expect(preview.names.get("b")).toBe("span b");
    expect(asked).toEqual([undefined]);
  });

  it("builds the header from every span page when the trace is not listed", async () => {
    // Another user's run: no summary, but the span query answers, newest first.
    const { list, asked } = pages([[span("b", "a", 5, 6)], [span("a", null, 1, 9)]]);
    const preview = await loadEntryPreview(() => Promise.resolve(undefined), list);
    expect(preview.header).toMatchObject({ name: "span a", spanCount: 2, more: false, start: "1", end: "9" });
    expect(asked).toEqual([undefined, "1"]);
  });

  it("has no header when the trace is not stored", async () => {
    const { list } = pages([]);
    expect((await loadEntryPreview(() => Promise.resolve(undefined), list)).header).toBeUndefined();
  });

  it("stops at the store's cap and says more spans exist", async () => {
    const all = Array.from({ length: 12 }, (_, i) => [span(`s${i}`, "root", 100 - i, 101 - i)]);
    const { list, asked } = pages(all);
    const preview = await loadEntryPreview(() => Promise.resolve(undefined), list);
    expect(asked).toHaveLength(10);
    expect(preview.header?.more).toBe(true);
  });
});
