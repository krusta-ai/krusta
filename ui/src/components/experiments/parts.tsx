import type { ExperimentStatus, ScoreAggregate, ScoreDirection } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { type ItemScore } from "@/lib/experiments";
import { formatScore, valueTone } from "@/lib/scores";
import { cn } from "@/lib/utils";

// A status added by a newer server arrives as its own name: it falls back to `muted`.
const STATUS_TONE: Partial<Record<string, "muted" | "info" | "ok" | "error">> = {
  running: "info",
  completed: "ok",
  failed: "error",
};

/** Badge for an experiment's status; a running one pulses. */
export function ExperimentBadge({ status, cancelling = false }: { status: ExperimentStatus; cancelling?: boolean }) {
  return (
    <Badge tone={STATUS_TONE[status] ?? "muted"} dot live={status === "running"}>
      {cancelling && status === "running" ? "cancelling" : status}
    </Badge>
  );
}

/** A scorer's mean in an experiment, with its count in the tooltip. */
export function MeanChip({
  scorer,
  aggregate,
  direction,
}: {
  scorer: string;
  aggregate: ScoreAggregate | null | undefined;
  /** Colors the mean by how good it is; without it (not known yet) the chip stays plain. */
  direction?: ScoreDirection | undefined;
}) {
  const mean = aggregate?.mean;
  return (
    <Badge
      tone={mean == null || direction === undefined ? "muted" : valueTone(mean, direction)}
      title={`${scorer}: ${aggregate?.count ?? 0} scored${aggregate?.not_scorable ? `, ${aggregate.not_scorable} not scorable` : ""}`}
    >
      <span className="font-normal opacity-80">{scorer}</span>
      {mean == null ? "—" : formatScore(mean)}
    </Badge>
  );
}

/** One scorer's outcome on one item: its value, "n/a" when not scorable, or a dash. */
export function ItemScoreCell({ score, className }: { score: ItemScore; className?: string }) {
  if (score.type === "none") return <span className={cn("text-faint", className)}>—</span>;
  if (score.type === "not_scorable") {
    return (
      <span className={cn("text-subtle", className)} title={score.reason}>
        n/a
      </span>
    );
  }
  const tone = valueTone(score.value, score.direction);
  return (
    <span
      className={cn(
        "font-mono",
        tone === "ok" ? "text-ok" : tone === "error" ? "text-error" : "text-warn",
        className,
      )}
      title={score.note || undefined}
    >
      {formatScore(score.value)}
    </span>
  );
}
