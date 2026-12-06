// Incremental parser for Server-Sent Events (the `text/event-stream` format), following
// the WHATWG HTML spec. `EventSource` cannot send a POST body or headers, so the Studio
// reads the stream with `fetch` and parses it here.

/** One dispatched SSE message. */
export interface SseMessage {
  /** `event:` field, `"message"` when absent. */
  event: string;
  /** `data:` lines joined with `\n`. */
  data: string;
  /** Last `id:` seen on the stream so far, if any. */
  id: string | undefined;
}

/** Feeds text chunks in, gets complete messages out. Chunks may split lines anywhere. */
export class SseParser {
  #buffer = "";
  #data: string[] = [];
  #event = "";
  #lastId: string | undefined;
  #sawCr = false;

  /** Parses a chunk and returns the messages it completed. */
  push(chunk: string): SseMessage[] {
    let text = chunk;
    // A `\r\n` pair may be split across chunks: drop the `\n` that ends a line already
    // closed by `\r`.
    if (this.#sawCr && text.startsWith("\n")) text = text.slice(1);
    this.#sawCr = false;
    this.#buffer += text;

    const out: SseMessage[] = [];
    for (;;) {
      const match = /\r\n|\r|\n/.exec(this.#buffer);
      if (!match) break;
      const line = this.#buffer.slice(0, match.index);
      const end = match.index + match[0].length;
      // A lone `\r` at the very end might be the first half of `\r\n`.
      if (match[0] === "\r" && end === this.#buffer.length) this.#sawCr = true;
      this.#buffer = this.#buffer.slice(end);
      const message = this.#line(line);
      if (message) out.push(message);
    }
    return out;
  }

  #line(line: string): SseMessage | undefined {
    if (line === "") return this.#dispatch();
    if (line.startsWith(":")) return undefined;
    const colon = line.indexOf(":");
    const field = colon === -1 ? line : line.slice(0, colon);
    let value = colon === -1 ? "" : line.slice(colon + 1);
    if (value.startsWith(" ")) value = value.slice(1);
    switch (field) {
      case "data":
        this.#data.push(value);
        break;
      case "event":
        this.#event = value;
        break;
      case "id":
        if (!value.includes("\0")) this.#lastId = value;
        break;
      default:
        // `retry` and unknown fields are ignored.
        break;
    }
    return undefined;
  }

  #dispatch(): SseMessage | undefined {
    const event = this.#event || "message";
    const data = this.#data;
    this.#event = "";
    this.#data = [];
    if (data.length === 0) return undefined;
    return { event, data: data.join("\n"), id: this.#lastId };
  }
}
