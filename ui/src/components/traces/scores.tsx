import { useQuery } from "@tanstack/react-query";
import { ApiError, isNotFound, listTraceScores } from "@/api/client";
import type { ScoreRecord } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { Badge, Chip } from "@/components/ui/badge";
import { averages, formatScore, scoreSpan, scoreTone, sourceKind, type SourceKind } from "@/lib/scores";

/** Scores shown on one trace page; more are left out (and said so). */
const SCORES_PAGE = 100;

const SOURCE_TONE = {
  experiment: "info",
  online: "muted",
  feedback: "brand",
  annotation: "warn",
  other: "muted",
} as const satisfies Record<SourceKind, string>;

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});

/**
 * Whether the server keeps no scores the panel can show: no score store (`501
 * unsupported`) or an older server without the route (404, the trace itself loaded). The
 * panel then hides.
 */
function noScores(error: unknown): boolean {
  return isNotFound(error) || (error instanceof ApiError && error.code === "unsupported");
}

/**
 * The scores of a trace (RFC 0017): online and experiment scores, users' feedback and
 * reviews, newest first. A tenant owner sees every record, anyone else only the feedback
 * they wrote. A score about a span of the trace (`spanNames`, by span id) selects it with
 * `onSelectSpan`.
 */
export function TraceScores({
  traceId,
  spanNames,
  onSelectSpan,
}: {
  traceId: string;
  spanNames: ReadonlyMap<string, string>;
  onSelectSpan: (spanId: string) => void;
}) {
  const scores = useQuery({
    queryKey: ["traces", "scores", traceId],
    queryFn: ({ signal }) => listTraceScores(traceId, { limit: SCORES_PAGE }, signal),
    retry: (failures, error) =>
      !(error instanceof ApiError && error.status >= 400 && error.status < 500) && !noScores(error) && failures < 2,
  });
  if (scores.isError && noScores(scores.error)) return null;
  const records = scores.data?.items ?? [];
  const partial = scores.data?.next_cursor !== undefined;

  return (
    <section aria-labelledby="trace-scores" className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4">
      <div className="flex flex-wrap items-center gap-2">
        <h2 id="trace-scores" className="font-medium">
          Scores
        </h2>
        {averages(records).map((a) => (
          <Badge
            key={a.scorer}
            tone={a.tone}
            title={`Average of ${a.count} shown score${a.count === 1 ? "" : "s"}${a.lowerIsBetter ? ", lower is better" : ""}`}
          >
            {a.scorer} {formatScore(a.mean)}
            {a.lowerIsBetter && " ↓"}
          </Badge>
        ))}
      </div>
      {scores.isPending && <p className="text-subtle">Loading scores…</p>}
      {scores.isError && <ErrorNotice error={scores.error} />}
      {scores.isSuccess && records.length === 0 && (
        <p className="text-subtle">
          No scores you can see yet. Tenant owners see every score; anyone else sees the feedback they sent.
        </p>
      )}
      {records.length > 0 && (
        <ul className="flex flex-col">
          {records.map((record) => (
            <ScoreRow key={record.id} record={record} spanNames={spanNames} onSelectSpan={onSelectSpan} />
          ))}
        </ul>
      )}
      {partial && (
        <p className="text-xs text-subtle">Showing the newest {SCORES_PAGE} scores; the averages cover these only.</p>
      )}
    </section>
  );
}

function ScoreRow({
  record,
  spanNames,
  onSelectSpan,
}: {
  record: ScoreRecord;
  spanNames: ReadonlyMap<string, string>;
  onSelectSpan: (spanId: string) => void;
}) {
  const kind = sourceKind(record.source);
  const span = scoreSpan(record);
  const spanName = span === undefined ? undefined : spanNames.get(span);
  const note = record.comment ?? record.score.reason;
  return (
    <li className="flex flex-col gap-1 border-t border-border py-2.5 first:border-t-0">
      <div className="flex flex-wrap items-center gap-2">
        <span className="font-medium">{record.score.scorer}</span>
        <Badge tone={scoreTone(record)}>{formatScore(record.score.value)}</Badge>
        {record.score.label !== undefined && <Chip>{record.score.label}</Chip>}
        <Badge tone={SOURCE_TONE[kind]}>{kind === "other" ? record.source.type : kind}</Badge>
        {record.score.direction === "lower_is_better" && <span className="text-xs text-subtle">lower is better</span>}
        <span className="ml-auto text-xs text-subtle">
          {record.author !== undefined && <span className="font-mono">{record.author} · </span>}
          {timeFormat.format(record.created_at)}
        </span>
      </div>
      {note !== undefined && <p className="text-muted-foreground">{note}</p>}
      {span !== undefined && spanName !== undefined && (
        <button
          type="button"
          aria-label={`Select span ${spanName}`}
          className="self-start text-xs text-ember-soft hover:text-[#ffb380]"
          onClick={() => {
            onSelectSpan(span);
          }}
        >
          on span <span className="font-mono">{spanName}</span>
        </button>
      )}
    </li>
  );
}
