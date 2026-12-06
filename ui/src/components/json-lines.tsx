import { jsonLines, type JsonTokenKind } from "@/lib/json-lines";
import { cn } from "@/lib/utils";

const TOKEN_CLASS = {
  key: "text-[#7cb3ff]",
  string: "text-[#ffb380]",
  number: "text-[#c4b5fd]",
  literal: "text-[#c4b5fd]",
  punct: "text-soft",
  plain: "text-soft",
} as const satisfies Record<JsonTokenKind, string>;

/**
 * Pretty-printed, colored JSON with line numbers. Strings are shown as plain text. The
 * default maximum height can be changed with `className`.
 */
export function JsonLines({ value, className }: { value: unknown; className?: string }) {
  const lines = jsonLines(value);
  return (
    <pre className={cn("m-0 max-h-80 overflow-auto py-2.5 font-mono text-xs leading-[1.7] text-soft", className)}>
      {lines.map((line, i) => (
        // Lines have no identity besides their position.
        <div key={i} className="flex">
          <span className="w-8 shrink-0 pr-3 text-right text-faint select-none" aria-hidden>
            {i + 1}
          </span>
          <span className="min-w-0 pr-3 break-words whitespace-pre-wrap">
            {line.map((token, j) => (
              <span key={j} className={TOKEN_CLASS[token.kind]}>
                {token.text}
              </span>
            ))}
          </span>
        </div>
      ))}
    </pre>
  );
}
