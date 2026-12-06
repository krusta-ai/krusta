import { describe, expect, it } from "vitest";
import { jsonLines, jsonText } from "./playground-json";

describe("jsonLines", () => {
  it("colors keys, strings, numbers and literals", () => {
    const lines = jsonLines({ city: "Recife", temp: -1.5e2, ok: true, none: null, list: [1] });
    expect(lines[0]).toEqual([{ kind: "punct", text: "{" }]);
    expect(lines[1]).toEqual([
      { kind: "plain", text: "  " },
      { kind: "key", text: '"city"' },
      { kind: "punct", text: ":" },
      { kind: "plain", text: " " },
      { kind: "string", text: '"Recife"' },
      { kind: "punct", text: "," },
    ]);
    expect(lines[2]?.find((t) => t.kind === "number")?.text).toBe("-150");
    expect(lines[3]?.find((t) => t.kind === "literal")?.text).toBe("true");
    expect(lines[4]?.find((t) => t.kind === "literal")?.text).toBe("null");
  });

  it("keeps escaped quotes inside one string token", () => {
    const [, line] = jsonLines({ a: 'say "hi": now' });
    expect(line?.filter((t) => t.kind === "string")).toEqual([{ kind: "string", text: '"say \\"hi\\": now"' }]);
  });

  it("shows strings as plain lines", () => {
    expect(jsonLines("one\ntwo")).toEqual([[{ kind: "plain", text: "one" }], [{ kind: "plain", text: "two" }]]);
  });

  it("joins back to the original text", () => {
    const value = { nested: { list: [1, "x", false] } };
    const joined = jsonLines(value)
      .map((line) => line.map((t) => t.text).join(""))
      .join("\n");
    expect(joined).toBe(jsonText(value));
  });

  it("handles undefined", () => {
    expect(jsonText(undefined)).toBe("undefined");
  });
});
