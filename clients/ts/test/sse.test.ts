import { describe, expect, it } from "vitest";
import { parseSse, type SseMessage } from "../src/sse.js";
import { byteStream, bytesInChunks, collect } from "./helpers.js";

const parse = (chunks: (string | Uint8Array)[]) => collect(parseSse(byteStream(chunks)));
const msg = (data: string, event = "message", id?: string): SseMessage => ({ id, event, data });

describe("parseSse", () => {
  it("reads id, event and data", async () => {
    expect(await parse(["id: 3\nevent: text_delta\ndata: {\"a\":1}\n\n"])).toEqual([
      msg('{"a":1}', "text_delta", "3"),
    ]);
  });

  it("joins multi-line data with LF and strips one leading space only", async () => {
    expect(await parse(["data: a\ndata:  b\ndata:c\ndata\n\n"])).toEqual([msg("a\n b\nc\n")]);
  });

  it("ignores comments and keep-alives", async () => {
    expect(await parse([": keep-alive\n\n:\n", "data: x\n: in between\n\n", ": ping\n\n"])).toEqual([msg("x")]);
  });

  it("accepts CRLF, CR and LF line endings", async () => {
    expect(await parse(["data: a\r\n\r\ndata: b\r\rdata: c\n\n"])).toEqual([msg("a"), msg("b"), msg("c")]);
  });

  it("handles a CRLF split across chunks without seeing an extra empty line", async () => {
    expect(await parse(["data: a\r", "\ndata: b\r", "\n\r", "\n"])).toEqual([msg("a\nb")]);
  });

  it("handles chunk boundaries anywhere, including inside UTF-8 characters", async () => {
    const text = 'id: 1\r\nevent: text_delta\r\ndata: {"text":"olá 🦀"}\r\n\r\n: ka\n\nid: 2\ndata: z\n\n';
    const expected = [msg('{"text":"olá 🦀"}', "text_delta", "1"), msg("z", "message", "2")];
    for (const size of [1, 2, 3, 5, 7, 13]) {
      expect(await parse(bytesInChunks(text, size))).toEqual(expected);
    }
  });

  it("keeps the last id for later events and ignores ids with NUL", async () => {
    expect(await parse(["id: 7\ndata: a\n\ndata: b\n\nid: x\u0000y\ndata: c\n\n"])).toEqual([
      msg("a", "message", "7"),
      msg("b", "message", "7"),
      msg("c", "message", "7"),
    ]);
  });

  it("does not dispatch events without data and resets the event type", async () => {
    expect(await parse(["event: foo\n\ndata: a\n\n"])).toEqual([msg("a")]);
  });

  it("discards an unterminated event at the end of the stream", async () => {
    expect(await parse(["data: a\n\ndata: partial\n"])).toEqual([msg("a")]);
  });

  it("strips a leading BOM and ignores unknown fields and retry", async () => {
    expect(await parse(["\uFEFFretry: 10\nfoo: bar\ndata: a\n\n"])).toEqual([msg("a")]);
  });

  it("throws when the connection drops", async () => {
    await expect(collect(parseSse(byteStream(["data: a\n\ndata: b"], true)))).rejects.toThrow(/connection reset/);
  });

  it("cancels the stream when the consumer stops early", async () => {
    let cancelled = false;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("data: a\n\ndata: b\n\n"));
      },
      cancel() {
        cancelled = true;
      },
    });
    for await (const m of parseSse(stream)) {
      expect(m.data).toBe("a");
      break;
    }
    expect(cancelled).toBe(true);
  });
});
