import { describe, expect, it } from "vitest";
import type { Page } from "@/api/types";
import { fillPage } from "./paging";

/** A server whose pages, after filtering, hold the given items. */
function server(pages: number[][]) {
  const asked: { cursor: string | undefined; limit: number }[] = [];
  const fetchPage = (cursor: string | undefined, limit: number): Promise<Page<number>> => {
    asked.push({ cursor, limit });
    const index = cursor === undefined ? 0 : Number(cursor);
    const items = pages[index] ?? [];
    return Promise.resolve(index + 1 < pages.length ? { items, next_cursor: String(index + 1) } : { items });
  };
  return { fetchPage, asked };
}

describe("fillPage", () => {
  it("follows the cursor past short and empty pages", async () => {
    const { fetchPage, asked } = server([[], [1], [], [2, 3]]);
    expect(await fillPage(fetchPage, 3)).toEqual({ items: [1, 2, 3] });
    expect(asked.map((a) => a.limit)).toEqual([3, 3, 2, 2]);
  });

  it("stops once it has enough and keeps the cursor", async () => {
    const { fetchPage } = server([[1, 2], [3], [4]]);
    expect(await fillPage(fetchPage, 2)).toEqual({ items: [1, 2], next_cursor: "1" });
  });

  it("returns what it has after the request budget, with the cursor to go on", async () => {
    const { fetchPage } = server([[], [], [], [1]]);
    expect(await fillPage(fetchPage, 5, undefined, 2)).toEqual({ items: [], next_cursor: "2" });
  });

  it("starts at the given cursor", async () => {
    const { fetchPage } = server([[1], [2], [3]]);
    expect(await fillPage(fetchPage, 5, "1")).toEqual({ items: [2, 3] });
  });
});
