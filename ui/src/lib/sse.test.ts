import { describe, expect, it } from "vitest";
import { SseParser } from "./sse";

describe("SseParser", () => {
  it("parses messages split across chunks", () => {
    const p = new SseParser();
    expect(p.push('id: 0\ndata: {"a"')).toEqual([]);
    expect(p.push(":1}\n\nid: 1\ndata: x\n")).toEqual([{ event: "message", data: '{"a":1}', id: "0" }]);
    expect(p.push("\n")).toEqual([{ event: "message", data: "x", id: "1" }]);
  });

  it("joins multi-line data and reads the event name", () => {
    const p = new SseParser();
    expect(p.push("event: ping\ndata: a\ndata:b\n\n")).toEqual([{ event: "ping", data: "a\nb", id: undefined }]);
  });

  it("handles CRLF split between chunks and CR-only line endings", () => {
    const p = new SseParser();
    expect(p.push("data: a\r")).toEqual([]);
    expect(p.push("\n\r\n")).toEqual([{ event: "message", data: "a", id: undefined }]);
    expect(p.push("data: b\r\r")).toEqual([{ event: "message", data: "b", id: undefined }]);
  });

  it("ignores comments and empty events", () => {
    const p = new SseParser();
    expect(p.push(": keep-alive\n\n\nevent: x\n\n")).toEqual([]);
  });
});
