import { Check, Copy } from "lucide-react";
import { useState } from "react";
import { JsonLines } from "@/components/json-lines";
import { copyText } from "@/lib/clipboard";
import { jsonText } from "@/lib/json-lines";
import { cn } from "@/lib/utils";

/** Copies text to the clipboard, with a check mark for a moment. */
function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      aria-label={copied ? "Copied" : "Copy"}
      title="Copy"
      className="grid size-6 place-items-center rounded-md text-subtle hover:bg-accent hover:text-foreground"
      onClick={() => {
        void copyText(text).then((ok) => {
          if (!ok) return;
          setCopied(true);
          window.setTimeout(() => {
            setCopied(false);
          }, 1200);
        });
      }}
    >
      {copied ? <Check className="size-[13px]" aria-hidden /> : <Copy className="size-[13px]" aria-hidden />}
    </button>
  );
}

/** A labelled value shown in the tabbed code panel. */
export interface CodeTab {
  label: string;
  value: unknown;
  /** Shown instead of the value while it is not there yet. */
  placeholder?: string | undefined;
  tone?: "error" | undefined;
}

/** A dark panel with tabs (for example Arguments / Output), a copy button and colored JSON. */
export function CodePanel({ tabs, className }: { tabs: CodeTab[]; className?: string }) {
  const [selected, setSelected] = useState(0);
  const tab = tabs[selected] ?? tabs[0];
  if (!tab) return null;
  return (
    <div className={cn("overflow-hidden rounded-[10px] border border-border bg-sidebar", className)}>
      <div className="flex items-center gap-0.5 border-b border-border p-1.5" role="tablist">
        {tabs.map((t, i) => (
          <button
            key={t.label}
            type="button"
            role="tab"
            aria-selected={i === selected}
            className={cn(
              "rounded-md px-2 py-[3px] text-xs text-subtle hover:text-foreground",
              i === selected && "bg-accent text-foreground",
              t.tone === "error" && "text-error hover:text-error",
            )}
            onClick={() => {
              setSelected(i);
            }}
          >
            {t.label}
          </button>
        ))}
        <span className="grow" />
        {tab.placeholder === undefined && <CopyButton text={jsonText(tab.value)} />}
      </div>
      {tab.placeholder === undefined ? (
        <JsonLines value={tab.value} />
      ) : (
        <p className="px-3 py-2.5 text-xs text-subtle">{tab.placeholder}</p>
      )}
    </div>
  );
}
