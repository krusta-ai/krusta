import { describe, expect, it } from "vitest";
import { isName, NAME_PATTERN } from "./names";

describe("isName", () => {
  it.each(["a", "support_v2", "tone-check", "A".repeat(64), "0"])("takes %s", (name) => {
    expect(isName(name)).toBe(true);
  });

  it.each(["", "A".repeat(65), "has space", "dot.name", "ünïcode", "slash/name", "tab\t", "new\nline"])(
    "refuses %j",
    (name) => {
      expect(isName(name)).toBe(false);
    },
  );

  it("matches the input pattern the browser checks", () => {
    // The browser compiles `pattern` with the `v` flag and anchors it; `isName` does not
    // use `v`, so this compares two different compilations.
    const browser = new RegExp(`^(?:${NAME_PATTERN})$`, "v");
    for (const name of ["ok_1", "-", "a-b", "_", "bad name", "", "x".repeat(65), "a+b"]) {
      expect(browser.test(name)).toBe(isName(name));
    }
  });
});
