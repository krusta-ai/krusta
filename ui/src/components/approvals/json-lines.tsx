import type { ReactNode } from "react";

const KEY_LINE = /^(\s*)("(?:[^"\\]|\\.)*")(: ?)(.*)$/;

function Value({ text }: { text: string }) {
  // Keep punctuation (brackets, trailing comma) in the base color.
  const match = /^(.*?)(,?)$/.exec(text);
  const value = match?.[1] ?? text;
  const comma = match?.[2] ?? "";
  const plain = /^[[\]{}]*$/.test(value);
  return (
    <>
      {plain ? value : <span className="text-[#ffb380]">{value}</span>}
      {comma}
    </>
  );
}

function Line({ text }: { text: string }): ReactNode {
  const match = KEY_LINE.exec(text);
  if (!match) {
    const indent = /^\s*/.exec(text)?.[0] ?? "";
    return (
      <>
        {indent}
        <Value text={text.slice(indent.length)} />
      </>
    );
  }
  const [, indent = "", key = "", colon = "", rest = ""] = match;
  return (
    <>
      {indent}
      <span className="text-info">{key}</span>
      {colon}
      <Value text={rest} />
    </>
  );
}

/** Pretty-printed JSON with line numbers and colored keys and values. */
export function JsonLines({ value }: { value: unknown }) {
  const lines = (JSON.stringify(value, null, 2) as string | undefined)?.split("\n") ?? ["undefined"];
  return (
    <pre className="m-0 max-h-90 overflow-auto py-2.5 font-mono text-xs leading-[1.7] text-soft">
      {lines.map((line, i) => (
        // Lines have no identity besides their position.
        <div key={`${String(i)}:${line}`}>
          <span className="inline-block w-10 pr-3 text-right text-faint select-none">{i + 1}</span>
          <Line text={line} />
        </div>
      ))}
    </pre>
  );
}
