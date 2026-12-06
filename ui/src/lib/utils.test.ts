import { describe, expect, it } from "vitest";
import { serverLabel } from "./utils";

describe("serverLabel", () => {
  it.each([
    ["127.0.0.1:4111", "127.0.0.1", "local"],
    ["localhost:4111", "localhost", "local"],
    ["[::1]:4111", "[::1]", "local"],
    ["studio.example.com:8080", "studio.example.com", "studio.example.com:8080"],
  ])("%s → %s", (host, hostname, label) => {
    expect(serverLabel(host, hostname)).toBe(label);
  });
});
