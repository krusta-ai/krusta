import type { ReactNode } from "react";
import { JsonLines } from "@/components/json-lines";

/** Pretty-printed, highlighted JSON with line numbers, in a titled frame. */
export function JsonCode({ title, value }: { title?: ReactNode; value: unknown }) {
  return (
    <div className="overflow-hidden rounded-[10px] border border-border bg-[#0e0e10]">
      {title && (
        <div className="flex items-center gap-1.5 border-b border-border px-2.5 py-1.5 text-xs text-subtle">{title}</div>
      )}
      <JsonLines value={value} className="max-h-[420px]" />
    </div>
  );
}
