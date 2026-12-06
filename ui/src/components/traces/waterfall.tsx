import { ChevronDown, ChevronRight } from "lucide-react";
import { useState } from "react";
import { formatDuration, type WaterfallRow } from "@/lib/trace";
import { axisTicks, parentIds, visibleRows } from "@/lib/traces";
import { cn } from "@/lib/utils";
import { barColor, KindBadge } from "./parts";

const grid = "grid grid-cols-[minmax(200px,300px)_1fr_64px] items-center px-3";

/** The span tree on a shared time axis. Parents fold; clicking a row selects its span. */
export function Waterfall({
  rows,
  totalMs,
  selected,
  onSelect,
}: {
  rows: readonly WaterfallRow[];
  totalMs: number;
  selected: string | undefined;
  onSelect: (spanId: string) => void;
}) {
  const [collapsed, setCollapsed] = useState<ReadonlySet<string>>(new Set());
  const parents = parentIds(rows);
  const toggle = (id: string) => {
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (!next.delete(id)) next.add(id);
      return next;
    });
  };

  return (
    <section
      aria-label="Span waterfall"
      className="min-w-0 flex-[999_1_560px] overflow-hidden rounded-xl border border-border bg-sidebar"
    >
      <div className="overflow-x-auto">
        <div className="min-w-[640px]">
          <div className={cn(grid, "h-9 bg-[#121214] font-mono text-[11px] text-subtle")}>
            <span>Span</span>
            <div className="flex justify-between">
              {axisTicks(totalMs).map((t, i) => (
                <span key={i}>{t}</span>
              ))}
            </div>
            <span className="text-right">Time</span>
          </div>
          <ol aria-label="Spans">
            {visibleRows(rows, collapsed).map((row) => {
              const id = row.span.span_id;
              const isParent = parents.has(id);
              const isOpen = !collapsed.has(id);
              const isSelected = id === selected;
              // Keep the bar inside the track: a late span starts at most at 99.5%.
              const left = Math.min(row.offset, 99.5);
              return (
                <li
                  key={id}
                  className={cn(
                    grid,
                    "h-10 cursor-pointer border-t border-border hover:bg-[#141417]",
                    isSelected && "bg-[#16161a] shadow-[inset_2px_0_0_var(--color-ember)] hover:bg-[#16161a]",
                  )}
                  onClick={() => {
                    onSelect(id);
                  }}
                >
                  <div className="flex min-w-0 items-center gap-2" style={{ paddingLeft: `${row.depth * 18}px` }}>
                    {isParent ? (
                      <button
                        type="button"
                        aria-label={isOpen ? `Collapse ${row.span.name}` : `Expand ${row.span.name}`}
                        aria-expanded={isOpen}
                        className="grid size-3 shrink-0 place-items-center text-subtle hover:text-foreground"
                        onClick={(e) => {
                          e.stopPropagation();
                          toggle(id);
                        }}
                      >
                        {isOpen ? <ChevronDown className="size-3" /> : <ChevronRight className="size-3" />}
                      </button>
                    ) : (
                      <span className="w-3 shrink-0" />
                    )}
                    <KindBadge kind={row.span.kind} />
                    <button
                      type="button"
                      aria-current={isSelected}
                      className="truncate text-left hover:text-ember-soft"
                      onClick={(e) => {
                        e.stopPropagation();
                        onSelect(id);
                      }}
                    >
                      {row.span.name}
                    </button>
                  </div>
                  <div className="relative h-full">
                    <span
                      className={cn(
                        "absolute top-3.5 h-3 rounded opacity-90",
                        barColor(row.span.kind, row.span.status),
                      )}
                      style={{ left: `${left}%`, width: `${Math.min(row.width, 100 - left)}%` }}
                    />
                  </div>
                  <span className="text-right font-mono text-xs text-muted-foreground">
                    {formatDuration(row.duration_ms)}
                  </span>
                </li>
              );
            })}
          </ol>
        </div>
      </div>
    </section>
  );
}
