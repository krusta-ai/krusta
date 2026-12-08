import { describe, expect, it } from "vitest";
import { datasetSearch, firstChars } from "./dataset-search";

describe("datasetSearch", () => {
  it("keeps a valid version and search", () => {
    expect(datasetSearch({ version: 3, q: " refund " })).toEqual({ version: 3, q: "refund" });
    expect(datasetSearch({ version: "4" })).toEqual({ version: 4 });
  });

  it("drops what the server would refuse", () => {
    expect(datasetSearch({ version: 0, q: "" })).toEqual({});
    expect(datasetSearch({ version: 1.5, q: 7 })).toEqual({});
    expect(datasetSearch({ q: "x".repeat(300) }).q).toHaveLength(200);
    expect(firstChars("a😀b", 2)).toBe("a😀");
  });
});
