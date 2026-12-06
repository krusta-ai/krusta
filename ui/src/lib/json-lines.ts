/** Kind of a JSON token, for syntax colors. */
export type JsonTokenKind = "key" | "string" | "number" | "literal" | "punct" | "plain";

/** A piece of one line of pretty-printed JSON. */
export interface JsonToken {
  kind: JsonTokenKind;
  text: string;
}

const TOKEN = /("(?:[^"\\]|\\.)*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b|([{}[\],:])/g;

/** The text shown for a value: strings as they are, anything else as indented JSON. */
export function jsonText(value: unknown): string {
  if (typeof value === "string") return value;
  if (value === undefined || typeof value === "function") return String(value);
  return JSON.stringify(value, null, 2);
}

function tokenizeLine(line: string): JsonToken[] {
  const tokens: JsonToken[] = [];
  let at = 0;
  for (const match of line.matchAll(TOKEN)) {
    if (match.index > at) tokens.push({ kind: "plain", text: line.slice(at, match.index) });
    const [whole, str, colon, num, literal] = match;
    if (str !== undefined && colon !== undefined) {
      tokens.push({ kind: "key", text: str }, { kind: "punct", text: colon });
    } else if (str !== undefined) tokens.push({ kind: "string", text: str });
    else if (num !== undefined) tokens.push({ kind: "number", text: num });
    else if (literal !== undefined) tokens.push({ kind: "literal", text: literal });
    else tokens.push({ kind: "punct", text: whole });
    at = match.index + whole.length;
  }
  if (at < line.length) tokens.push({ kind: "plain", text: line.slice(at) });
  return tokens;
}

/**
 * Lines of tokens for a value. Strings are shown as plain text (tool outputs are often
 * plain strings); other values are pretty-printed and colored as JSON.
 */
export function jsonLines(value: unknown): JsonToken[][] {
  const text = jsonText(value);
  const lines = text.split("\n");
  if (typeof value === "string") return lines.map((line) => [{ kind: "plain", text: line }]);
  return lines.map(tokenizeLine);
}
