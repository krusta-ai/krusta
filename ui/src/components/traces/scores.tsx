import { useQuery } from "@tanstack/react-query";
import { ApiError, listTraceScores } from "@/api/client";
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

/** Whether the server has no score store (`501 unsupported`): the panel then hides. */
function noScoreStore(error: unknown): boolean {
  return error instanceof ApiError && error.code === "unsupported";
}

/**
 * The scores of a trace (RFC 0017): online and experiment scores, users' feedback and
 * reviews, newest first. A tenant owner sees every record, anyone else only the feedback
 * they wrote. A score about a span selects it with `onSelectSpan`.
 */
export function TraceScores({ traceId, onSelectSpan }: { traceId: string; onSelectSpan: (spanId: string) => void }) {
  const scores = useQuery({
    queryKey: ["traces", "scores", traceId],
    queryFn: ({ signal }) => listTraceScores(traceId, { limit: SCORES_PAGE }, signal),
    retry: (failures, error) =>
      !(error instanceof ApiError && error.status >= 400 && error.status < 500) &&
      !noScoreStore(error) &&
      failures < 3,
  });
  if (scores.isError && noScoreStore(scores.error)) return null;
  const records = scores.data?.items ?? [];

  return (
    <section aria-labelledby="trace-scores" className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4">
      <div className="flex flex-wrap items-center gap-2">
        <h2 id="trace-scores" className="font-medium">
          Scores
        </h2>
        {averages(records).map((a) => (
          <Chip key={a.scorer} title={`${a.count} score${a.count === 1 ? "" : "s"}`}>
            {a.scorer} {formatScore(a.mean)}
          </Chip>
        ))}
      </div>
      {scores.isPending && <p className="text-subtle">Loading scores…</p>}
      {scores.isError && <ErrorNotice error={scores.error} />}
      {scores.isSuccess && records.length === 0 && (
        <p className="text-subtle">No scores yet. Feedback, reviews and online scorers write them here.</p>
      )}
      {records.length > 0 && (
        <ul className="flex flex-col">
          {records.map((record) => (
            <ScoreRow key={record.id} record={record} onSelectSpan={onSelectSpan} />
          ))}
        </ul>
      )}
      {scores.data?.next_cursor !== undefined && (
        <p className="text-xs text-subtle">Showing the newest {SCORES_PAGE} scores.</p>
      )}
    </section>
  );
}

function ScoreRow({ record, onSelectSpan }: { record: ScoreRecord; onSelectSpan: (spanId: string) => void }) {
  const kind = sourceKind(record.source);
  const span = scoreSpan(record);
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
      {span !== undefined && (
        <button
          type="button"
          className="self-start font-mono text-xs text-ember-soft hover:text-[#ffb380]"
          onClick={() => {
            onSelectSpan(span);
          }}
        >
          span {span}
        </button>
      )}
    </li>
  );
}
