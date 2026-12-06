import type { ReactNode } from "react";
import type { SpanRecord, SpanStatus } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

type Kind = SpanRecord["kind"];

const KIND_TONE = {
  agent: "brand",
  model: "info",
  tool: "ok",
  workflow: "warn",
  step: "muted",
  custom: "muted",
} as const satisfies Record<Kind, string>;

const KIND_BAR = {
  agent: "bg-ember",
  model: "bg-[#7cb3ff]",
  tool: "bg-ok",
  workflow: "bg-warn",
  step: "bg-subtle",
  custom: "bg-subtle",
} as const satisfies Record<Kind, string>;

/** Badge with a span's kind (`agent`, `model`, `tool`, ...). */
export function KindBadge({ kind }: { kind: Kind }) {
  return <Badge tone={KIND_TONE[kind]}>{kind}</Badge>;
}

/** Background class of a waterfall bar: red on error, otherwise by kind. */
export function barColor(kind: Kind, status: SpanStatus): string {
  return status.type === "error" ? "bg-error" : KIND_BAR[kind];
}

/** Text color class for a status. */
export function statusText(status: SpanStatus): string {
  return status.type === "error" ? "text-error" : status.type === "ok" ? "text-ok" : "text-muted-foreground";
}

/** Background class for a status (duration bars in the list). */
export function statusBar(status: SpanStatus): string {
  return status.type === "error" ? "bg-error" : status.type === "ok" ? "bg-ok" : "bg-subtle";
}

/** A small card with a label and a big number. */
export function StatCard({ label, value, children }: { label: string; value: ReactNode; children?: ReactNode }) {
  return (
    <div className="rounded-xl border border-border bg-card p-3.5">
      <div className="text-xs text-subtle">{label}</div>
      <div className="mt-1 text-[22px] font-semibold tracking-[-0.02em]">{value}</div>
      {children && <div className="mt-2">{children}</div>}
    </div>
  );
}

/** A label / value line of the span panel. */
export function DetailRow({ label, children, mono = true }: { label: string; children: ReactNode; mono?: boolean }) {
  return (
    <div className="flex items-center justify-between gap-4 border-t border-border py-2">
      <span className="shrink-0 text-subtle">{label}</span>
      <span className={cn("min-w-0 truncate text-right", mono && "font-mono text-xs")}>{children}</span>
    </div>
  );
}

/** Integer with thousands separators. */
export function formatCount(n: number): string {
  return n.toLocaleString("en-US");
}
