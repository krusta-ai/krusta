import { describe, expect, it } from "vitest";
import { batches, csvItems, guessRole, ImportError, importItems, parseFile, preview } from "./dataset-import";

describe("dataset import", () => {
  it("guesses roles from headers", () => {
    expect(guessRole("Question")).toBe("input");
    expect(guessRole("expected output")).toBe("ground_truth");
    expect(guessRole("topic")).toBe("metadata");
  });

  it("maps CSV columns to items", () => {
    const file = parseFile("faq.csv", "question,answer,topic\nHow to refund?,Billing page,billing\n,skipped,x\nHi,,greeting\n");
    if (file.kind !== "csv") throw new Error("expected csv");
    const items = csvItems(file, ["input", "ground_truth", "metadata"]);
    expect(items).toEqual([
      {
        input: "How to refund?",
        ground_truth: "Billing page",
        metadata: { topic: "billing" },
        source: { type: "import", file_name: "faq.csv" },
      },
      { input: "Hi", metadata: { topic: "greeting" }, source: { type: "import", file_name: "faq.csv" } },
    ]);
    const two = csvItems(file, ["input", "ignore", "input"]);
    expect(two[0]?.input).toEqual({ question: "How to refund?", topic: "billing" });
    expect(() => csvItems(file, ["metadata", "ignore", "ignore"])).toThrow(ImportError);
  });

  it("reads JSON arrays and JSON Lines", () => {
    const json = parseFile(
      "items.json",
      JSON.stringify([{ input: "a", expected: "b", tag: "x" }, "plain", { messages: [] }]),
    );
    expect(json.kind === "json" && json.items).toEqual([
      { input: "a", ground_truth: "b", metadata: { tag: "x" }, source: { type: "import", file_name: "items.json" } },
      { input: "plain", source: { type: "import", file_name: "items.json" } },
      { input: { messages: [] }, source: { type: "import", file_name: "items.json" } },
    ]);
    const lines = parseFile("items.jsonl", '{"input":"a","metadata":{"k":1}}\n\n"b"\n');
    expect(lines.kind === "json" && lines.items.map((i) => i.input)).toEqual(["a", "b"]);
    expect(() => parseFile("x.json", '{"input":"a"}')).toThrow(/array/);
    expect(() => parseFile("x.jsonl", "{bad")).toThrow(/Line 1/);
    expect(() => parseFile("x.csv", "only,header\n")).toThrow(ImportError);
  });

  it("splits writes and previews values", () => {
    expect(batches([1, 2, 3], 2)).toEqual([[1, 2], [3]]);
    expect(preview({ a: "x  y" })).toBe('{"a":"x y"}');
    expect(preview("x".repeat(200), 10)).toBe("xxxxxxxxx…");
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
