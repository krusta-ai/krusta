import type { ReactNode } from "react";

// Keys, strings, numbers and literals of pretty-printed JSON, one line at a time.
const TOKEN = /("(?:[^"\\]|\\.)*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b/g;

function highlight(line: string): ReactNode[] {
  const out: ReactNode[] = [];
  let last = 0;
  for (const m of line.matchAll(TOKEN)) {
    const at = m.index;
    if (at > last) out.push(line.slice(last, at));
    const [whole, str, colon, num, lit] = m;
    if (str !== undefined && colon !== undefined) {
      out.push(
        <span key={at} className="text-info">
          {str}
        </span>,
        colon,
      );
    } else {
      out.push(
        <span key={at} className={str !== undefined || num !== undefined ? "text-[#ffb380]" : "text-ember-soft"}>
          {str ?? num ?? lit}
        </span>,
      );
    }
    last = at + whole.length;
  }
  if (last < line.length) out.push(line.slice(last));
  return out;
}

/** Pretty-printed, highlighted JSON with line numbers, in a titled frame. */
export function JsonCode({ title, value }: { title?: ReactNode; value: unknown }) {
  const lines = JSON.stringify(value, null, 2).split("\n");
  return (
    <div className="overflow-hidden rounded-[10px] border border-border bg-[#0e0e10]">
      {title && (
        <div className="flex items-center gap-1.5 border-b border-border px-2.5 py-1.5 text-xs text-subtle">{title}</div>
      )}
      <pre className="max-h-[420px] overflow-auto py-2.5 font-mono text-xs leading-[1.7] text-soft">
        {lines.map((line, i) => (
          // Lines have no identity besides their position.
          <div key={i} className="whitespace-pre">
            <span className="inline-block w-7 pr-3 text-right text-faint select-none">{i + 1}</span>
            {highlight(line)}
          </div>
        ))}
      </pre>
    </div>
  );
}
