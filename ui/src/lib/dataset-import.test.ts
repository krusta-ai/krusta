import { describe, expect, it } from "vitest";
import { ApiError } from "../api/client";
import {
  batches,
  checkRows,
  columnNames,
  csvItems,
  datasetProblem,
  guessRole,
  ImportError,
  importItems,
  MAX_ITEM_BYTES,
  parseFile,
  preview,
} from "./dataset-import";

const source = (file: string) => ({ type: "import", file_name: file });

describe("dataset import", () => {
  it("guesses roles from headers", () => {
    expect(guessRole("Question")).toBe("input");
    expect(guessRole("expected output")).toBe("ground_truth");
    expect(guessRole("topic")).toBe("metadata");
  });

  it("names empty and repeated columns", () => {
    expect(columnNames(["a", "", "a", " a "])).toEqual(["a", "column_2", "a_2", "a_3"]);
  });

  it("maps CSV columns to items, with their row", () => {
    const file = parseFile("faq.csv", "question,answer,topic\nHow to refund?,Billing page,billing\n,skipped,x\nHi,,greeting\n");
    if (file.kind !== "csv") throw new Error("expected csv");
    expect(csvItems(file, ["input", "ground_truth", "metadata"])).toEqual([
      {
        at: "row 2",
        item: { input: "How to refund?", ground_truth: "Billing page", metadata: { topic: "billing" }, source: source("faq.csv") },
      },
      { at: "row 4", item: { input: "Hi", metadata: { topic: "greeting" }, source: source("faq.csv") } },
    ]);
    const two = csvItems(file, ["input", "ignore", "input"]);
    expect(two[0]?.item.input).toEqual({ question: "How to refund?", topic: "billing" });
    expect(() => csvItems(file, ["metadata", "ignore", "ignore"])).toThrow(ImportError);
    expect(() => parseFile("x.csv", "a\n1,2\n")).toThrow(/Row 2 has more fields/);
  });

  it("reads JSON arrays and JSON Lines", () => {
    const json = parseFile(
      "items.json",
      JSON.stringify([{ input: "a", expected: "b", tag: "x" }, "plain", { messages: [] }]),
    );
    expect(json.kind === "json" && json.rows).toEqual([
      { at: "item 1", item: { input: "a", ground_truth: "b", metadata: { tag: "x" }, source: source("items.json") } },
      { at: "item 2", item: { input: "plain", source: source("items.json") } },
      { at: "item 3", item: { input: { messages: [] }, source: source("items.json") } },
    ]);
    const lines = parseFile("items.jsonl", '{"input":"a","metadata":{"k":1}}\n\n"b"\n');
    expect(lines.kind === "json" && lines.rows.map((r) => [r.at, r.item.input])).toEqual([
      ["line 1", "a"],
      ["line 3", "b"],
    ]);
    expect(() => parseFile("x.json", '{"input":"a"}')).toThrow(/array/);
    expect(() => parseFile("x.jsonl", "{bad")).toThrow(/Line 1/);
    expect(() => parseFile("x.csv", "only,header\n")).toThrow(ImportError);
  });

  it("keeps an exported item's settings and drops what the server sets", () => {
    const exported = {
      id: "dsi_1",
      dataset_id: "ds_1",
      version: 3,
      created_at: 1,
      source: { type: "manual" },
      input: "q",
      ground_truth: "a",
      expected: "kept",
      scorers: ["exact"],
      tool_mocks: [{ tool: "search" }],
      unmocked_tool_policy: "allow",
      metadata: { k: 1 },
    };
    const file = parseFile("items.json", JSON.stringify([exported]));
    expect(file.kind === "json" && file.rows[0]?.item).toEqual({
      id: "dsi_1",
      input: "q",
      ground_truth: "a",
      scorers: ["exact"],
      tool_mocks: [{ tool: "search" }],
      unmocked_tool_policy: "allow",
      metadata: { k: 1, expected: "kept" },
      source: source("items.json"),
    });
  });

  it("recognizes a snapshot", () => {
    const text = '{"format":"krusta.dataset","format_version":1}\n{"input":"a"}\n{"input":"b"}\n';
    expect(parseFile("export.jsonl", text)).toEqual({ kind: "snapshot", fileName: "export.jsonl", text, items: 2 });
    expect(() => parseFile("export.json", '[{"format":"krusta.dataset"}]')).toThrow(/JSON Lines/);
  });

  it("cuts a long file name to what the server keeps", () => {
    const name = `${"n".repeat(300)}.json`;
    const file = parseFile(name, '["a"]');
    const kept = file.kind === "json" ? file.rows[0]?.item.source : undefined;
    expect(kept && "file_name" in kept && typeof kept.file_name === "string" ? kept.file_name.length : 0).toBe(200);
  });

  it("checks sizes and the item cap before writing", () => {
    const big = { item: { input: "x".repeat(MAX_ITEM_BYTES) }, at: "row 7" };
    expect(() => {
      checkRows([{ item: { input: 1 }, at: "row 2" }, big], 0);
    }).toThrow(/row 7 is larger than 1 MiB/);
    expect(() => {
      checkRows([{ item: { input: 1 }, at: "row 2" }], 100_000);
    }).toThrow(/at most 100000/);
    expect(() => {
      checkRows([{ item: { id: "dsi_1", input: 1 }, at: "row 2" }], 100_000);
    }).not.toThrow();
    expect(() => {
      checkRows([], 0);
    }).toThrow(ImportError);
  });

  it("splits writes by count and by size", () => {
    const items = [1, 2, 3].map((n) => ({ input: n }));
    expect(batches(items, 2)).toEqual([[items[0], items[1]], [items[2]]]);
    // `{"input":1}` is 11 bytes: two fit in 22, a third does not.
    expect(batches(items, 1000, 22).map((b) => b.length)).toEqual([2, 1]);
    expect(batches([{ input: "x".repeat(50) }], 1000, 10)).toHaveLength(1);
  });

  it("previews values", () => {
    expect(preview({ a: "x  y" })).toBe('{"a":"x y"}');
    expect(preview("x".repeat(200), 10)).toBe("xxxxxxxxx…");
    expect(preview(undefined)).toBe("");
  });

  it("sorts dataset errors", () => {
    const err = (status: number, code: string) => new ApiError(status, { code, message: "m" } as never, "f");
    expect(datasetProblem(err(501, "unsupported"))).toBe("no_store");
    expect(datasetProblem(err(404, "route_not_found"))).toBe("no_store");
    expect(datasetProblem(err(403, "policy_denied"))).toBe("not_owner");
    expect(datasetProblem(err(404, "not_found"))).toBe("not_found");
    expect(datasetProblem(err(500, "internal"))).toBe("other");
    expect(datasetProblem(new Error("x"))).toBe("other");
  });
});

describe("importItems", () => {
  it("chains the expected version through the batches", async () => {
    const sent: number[] = [];
    const progress: [number, number][] = [];
    const items = [1, 2, 3].map((n) => ({ input: n }));
    const last = await importItems(
      ({ expected_version }) => {
        sent.push(expected_version);
        return Promise.resolve({ version: expected_version + 1 });
      },
      items,
      4,
      (done, version) => progress.push([done, version]),
      2,
    );
    expect(sent).toEqual([4, 5]);
    expect(progress).toEqual([
      [2, 5],
      [3, 6],
    ]);
    expect(last).toBe(6);
  });

  it("stops at the first failed write", async () => {
    let calls = 0;
    const write = () => {
      calls++;
      return Promise.reject(new Error("conflict"));
    };
    await expect(importItems(write, [{ input: 1 }, { input: 2 }], 0, () => undefined, 1)).rejects.toThrow("conflict");
    expect(calls).toBe(1);
  });
});
