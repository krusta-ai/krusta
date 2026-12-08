import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate, useParams, useSearch } from "@tanstack/react-router";
import { ExternalLink, ListPlus, Trash2 } from "lucide-react";
import { useState } from "react";
import {
  addQueueEntries,
  assignQueueEntry,
  deleteQueue,
  findTrace,
  getQueue,
  listQueueEntries,
  listTraceSpans,
} from "@/api/client";
import { QUEUES_KEY } from "@/api/queries";
import type { AnnotationQueue, QueueEntry } from "@/api/types";
import { ErrorNotice, SpanBadge } from "@/components/common";
import { CrumbSep, EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { ReviewForm } from "@/components/queues/review-form";
import { StoreError } from "@/components/store-error";
import { TraceScores } from "@/components/traces/scores";
import { Chip } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input, Textarea } from "@/components/ui/input";
import { isPrincipal, kindLabel, parseTraceIds } from "@/lib/rubric";
import { durationMs, formatDuration } from "@/lib/trace";
import { relativeTime } from "@/lib/traces";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";

const PAGE_SIZE = 50;
/** Spans read for an entry's span names. */
const PREVIEW_SPANS = 100;

/** One annotation queue: its entries to review, and the review form of the one picked. */
export function QueuePage() {
  const { queueId } = useParams({ from: "/annotation-queues/$queueId" });
  const status = useSearch({ from: "/annotation-queues/$queueId" }).status ?? "needs_review";
  const navigate = useNavigate({ from: "/annotation-queues/$queueId" });
  const queryClient = useQueryClient();
  const now = useNow(30_000);
  const [adding, setAdding] = useState(false);
  // The entry shown on the right; pinned until the person picks another or reviews it.
  const [pinned, setPinned] = useState<string | null>(null);

  const queue = useQuery({
    queryKey: [...QUEUES_KEY, "get", queueId],
    queryFn: ({ signal }) => getQueue(queueId, signal),
  });
  const entries = useInfiniteQuery({
    queryKey: [...QUEUES_KEY, "entries", queueId, status],
    queryFn: ({ pageParam, signal }) => listQueueEntries(queueId, { status, limit: PAGE_SIZE, cursor: pageParam }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    enabled: queue.isSuccess,
  });
  // An entry just reviewed from "To review" leaves that list on the next refetch: skip it
  // until then, so its form never shows again.
  const [done, setDone] = useState<ReadonlySet<string>>(new Set());
  const rows = (entries.data?.pages.flatMap((p) => p.items) ?? []).filter(
    (e) => !(status === "needs_review" && done.has(e.trace_id)),
  );
  const selected = rows.find((e) => e.trace_id === pinned) ?? (pinned === null ? rows[0] : undefined);

  const setStatus = (next: "needs_review" | "reviewed") => {
    setPinned(null);
    void navigate({ search: next === "reviewed" ? { status: next } : {}, replace: true });
  };
  const afterReview = (reviewed: QueueEntry) => {
    // Move on to the next entry still listed, then refresh the lists.
    const index = rows.findIndex((e) => e.trace_id === reviewed.trace_id);
    const next = rows[index + 1] ?? rows[index - 1];
    if (status === "needs_review") setDone((prev) => new Set(prev).add(reviewed.trace_id));
    setPinned(status === "needs_review" ? (next?.trace_id ?? null) : reviewed.trace_id);
    void queryClient.invalidateQueries({ queryKey: [...QUEUES_KEY, "entries", queueId] });
    void queryClient.invalidateQueries({ queryKey: ["traces", "scores", reviewed.trace_id] });
  };

  return (
    <>
      <TopBar
        crumbs={
          <>
            <Link to="/annotation-queues" className="hover:text-foreground">
              Annotation queues
            </Link>
            <CrumbSep />
            <span className="truncate">{queue.data?.name ?? queueId}</span>
          </>
        }
      >
        {queue.isSuccess && <DeleteQueue queue={queue.data} />}
      </TopBar>
      <PageBody>
        {queue.isPending && <p className="text-subtle">Loading queue…</p>}
        {queue.isError && <StoreError error={queue.error} noun="queue" />}
        {queue.isSuccess && (
          <>
            <PageTitle title={queue.data.name} subtitle={queue.data.description}>
              {!adding && (
                <Button
                  variant="primary"
                  onClick={() => {
                    setAdding(true);
                  }}
                >
                  <ListPlus aria-hidden />
                  Add traces
                </Button>
              )}
            </PageTitle>
            <div className="flex flex-wrap items-center gap-1.5">
              <span className="mr-1 text-xs text-subtle">Rubric</span>
              {queue.data.rubric.map((f) => (
                <Chip key={f.name} title={f.description ?? undefined}>
                  {f.name} · {kindLabel(f.kind)}
                  {f.required ? " · required" : ""}
                </Chip>
              ))}
            </div>
            {adding && (
              <AddTraces
                queueId={queueId}
                onClose={() => {
                  setAdding(false);
                }}
              />
            )}
            <div className="flex gap-5 border-b border-border" role="tablist" aria-label="Entries">
              {(
                [
                  ["needs_review", "To review"],
                  ["reviewed", "Reviewed"],
                ] as const
              ).map(([value, label]) => (
                <button
                  key={value}
                  type="button"
                  role="tab"
                  aria-selected={status === value}
                  onClick={() => {
                    setStatus(value);
                  }}
                  className={cn(
                    "h-10 px-0.5 text-[13px] text-muted-foreground hover:text-foreground",
                    status === value && "text-foreground shadow-[inset_0_-2px_0_var(--color-ember)]",
                  )}
                >
                  {label}
                </button>
              ))}
            </div>
            {entries.isPending && <p className="text-subtle">Loading entries…</p>}
            {entries.isError && <ErrorNotice error={entries.error} />}
            {entries.isSuccess && rows.length === 0 && (
              <EmptyState title={status === "needs_review" ? "Nothing to review." : "No reviewed traces yet."}>
                {status === "needs_review" ? "Add traces to this queue by id or trace link." : undefined}
              </EmptyState>
            )}
            {rows.length > 0 && (
              <div className="flex flex-wrap items-start gap-4">
                <div className="flex min-w-0 flex-[1_1_300px] flex-col gap-2">
                  <ul className="flex flex-col gap-1.5" aria-label="Queue entries">
                    {rows.map((e) => (
                      <li key={e.trace_id}>
                        <button
                          type="button"
                          aria-current={e.trace_id === selected?.trace_id}
                          onClick={() => {
                            setPinned(e.trace_id);
                          }}
                          className={cn(
                            "flex w-full flex-col gap-0.5 rounded-lg border border-border bg-card px-3 py-2 text-left hover:bg-accent",
                            e.trace_id === selected?.trace_id && "border-ember/50 bg-accent",
                          )}
                        >
                          <span className="truncate font-mono text-xs">{e.trace_id}</span>
                          <span className="text-[11px] text-subtle">
                            {e.status === "reviewed" && e.reviewed_at != null
                              ? `reviewed ${relativeTime(e.reviewed_at, now)}${e.reviewed_by ? ` by ${e.reviewed_by}` : ""}`
                              : `added ${relativeTime(e.added_at, now)}`}
                            {e.assigned_to ? ` · for ${e.assigned_to}` : ""}
                          </span>
                        </button>
                      </li>
                    ))}
                  </ul>
                  {entries.hasNextPage && (
                    <Button
                      disabled={entries.isFetchingNextPage}
                      onClick={() => {
                        void entries.fetchNextPage();
                      }}
                    >
                      {entries.isFetchingNextPage ? "Loading…" : "Load more"}
                    </Button>
                  )}
                </div>
                {selected !== undefined ? (
                  <EntryPanel key={selected.trace_id} queue={queue.data} entry={selected} onReviewed={afterReview} />
                ) : (
                  <p className="flex-[2_1_420px] text-subtle">Pick an entry to review it.</p>
                )}
              </div>
            )}
          </>
        )}
      </PageBody>
    </>
  );
}

/** One entry: a preview of its trace, its scores so far, the assignee and the rubric. */
function EntryPanel({
  queue,
  entry,
  onReviewed,
}: {
  queue: AnnotationQueue;
  entry: QueueEntry;
  onReviewed: (entry: QueueEntry) => void;
}) {
  const navigate = useNavigate();
  // Through the trace and span queries, which the tenant owner may run on every run's
  // trace; the trace page reads one trace for its run's owner only (#867).
  const trace = useQuery({
    queryKey: [...QUEUES_KEY, "trace", entry.trace_id],
    queryFn: ({ signal }) => findTrace(entry.trace_id, signal),
  });
  // The newest spans, for the names of the spans scores are about.
  const spans = useQuery({
    queryKey: [...QUEUES_KEY, "spans", entry.trace_id],
    queryFn: ({ signal }) => listTraceSpans(entry.trace_id, { limit: PREVIEW_SPANS }, signal),
  });
  const names = new Map((spans.data?.items ?? []).map((s) => [s.span_id, s.name]));
  const summary = trace.data;
  const focus = entry.span_id ? (names.get(entry.span_id) ?? entry.span_id) : undefined;
  return (
    <section
      aria-label={`Review of trace ${entry.trace_id}`}
      className="flex min-w-0 flex-[2_1_420px] flex-col gap-4 rounded-xl border border-border bg-card p-4"
    >
      <div className="flex flex-wrap items-start justify-between gap-2">
        <div className="min-w-0">
          <div className="truncate font-medium">{summary?.name ?? "Trace"}</div>
          <div className="flex flex-wrap items-center gap-2 text-xs text-subtle">
            {summary && <SpanBadge status={summary.status} />}
            {summary && (
              <span>{formatDuration(durationMs(summary.start_time_unix_nano, summary.end_time_unix_nano))}</span>
            )}
            {summary && <span>{summary.span_count} spans</span>}
            {focus !== undefined && <span>about span {focus}</span>}
          </div>
        </div>
        <Button variant="secondary" size="sm" asChild>
          <Link to="/traces/$traceId" params={{ traceId: entry.trace_id }}>
            <ExternalLink aria-hidden />
            Open trace
          </Link>
        </Button>
      </div>
      {trace.isError && <ErrorNotice error={trace.error} />}
      {trace.isSuccess && summary === undefined && (
        <p className="text-subtle">This trace is no longer stored: its spans may have expired.</p>
      )}
      <TraceScores
        traceId={entry.trace_id}
        spanNames={names}
        onSelectSpan={() => {
          void navigate({ to: "/traces/$traceId", params: { traceId: entry.trace_id } });
        }}
      />
      <Assignee queueId={queue.id} entry={entry} />
      <ReviewForm queueId={queue.id} rubric={queue.rubric} entry={entry} onReviewed={onReviewed} />
    </section>
  );
}

/** Who should review the entry: a principal key, or nobody. */
function Assignee({ queueId, entry }: { queueId: string; entry: QueueEntry }) {
  const queryClient = useQueryClient();
  const [value, setValue] = useState(entry.assigned_to ?? "");
  const assign = useMutation({
    mutationFn: (to: string | null) => assignQueueEntry(queueId, entry.trace_id, to),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: [...QUEUES_KEY, "entries", queueId] }),
  });
  const text = value.trim();
  const valid = text === "" || isPrincipal(text);
  const changed = text !== (entry.assigned_to ?? "");
  return (
    <form
      className="flex flex-wrap items-center gap-2"
      onSubmit={(e) => {
        e.preventDefault();
        assign.mutate(text === "" ? null : text);
      }}
    >
      <label className="flex items-center gap-2">
        <span className="text-xs text-subtle">Assigned to</span>
        <Input
          className="w-64"
          placeholder="user:alice (empty: nobody)"
          value={value}
          aria-invalid={!valid}
          onChange={(e) => {
            setValue(e.target.value);
          }}
        />
      </label>
      <Button type="submit" size="sm" disabled={!valid || !changed || assign.isPending}>
        {assign.isPending ? "Saving…" : "Assign"}
      </Button>
      {!valid && <span className="text-xs text-error">Use user:&lt;id&gt; or service_account:&lt;id&gt;.</span>}
      {assign.isError && <span className="text-xs text-error">{assign.error.message}</span>}
    </form>
  );
}

/** Adds traces by id (or Studio trace URL) to the queue as entries to review. */
function AddTraces({ queueId, onClose }: { queueId: string; onClose: () => void }) {
  const [text, setText] = useState("");
  const [problem, setProblem] = useState<string | null>(null);
  const [added, setAdded] = useState<number | null>(null);
  const queryClient = useQueryClient();
  const add = useMutation({
    mutationFn: (ids: string[]) => addQueueEntries(queueId, ids.map((trace_id) => ({ trace_id }))),
    onSuccess: async (_, ids) => {
      setText("");
      setAdded(ids.length);
      await queryClient.invalidateQueries({ queryKey: [...QUEUES_KEY, "entries", queueId] });
    },
  });
  return (
    <form
      aria-label="Add traces"
      className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4"
      onSubmit={(e) => {
        e.preventDefault();
        const parsed = parseTraceIds(text);
        if ("error" in parsed) {
          setProblem(parsed.error);
          return;
        }
        setProblem(null);
        setAdded(null);
        add.mutate(parsed.ids);
      }}
    >
      <div className="flex items-center justify-between gap-2">
        <h2 className="font-medium">Add traces</h2>
        <Button type="button" variant="ghost" size="sm" onClick={onClose}>
          Close
        </Button>
      </div>
      <label className="flex flex-col gap-1.5">
        <span className="text-xs text-subtle">
          Trace ids or trace links, separated by spaces, commas or lines. A trace already in the queue stays as it is.
        </span>
        <Textarea
          rows={3}
          value={text}
          className="font-mono text-xs"
          onChange={(e) => {
            setText(e.target.value);
          }}
        />
      </label>
      {problem !== null && <ErrorNotice error={new Error(problem)} />}
      {add.isError && <ErrorNotice error={add.error} />}
      <div className="flex items-center gap-3">
        <Button type="submit" variant="primary" disabled={text.trim() === "" || add.isPending}>
          {add.isPending ? "Adding…" : "Add to queue"}
        </Button>
        {added !== null && (
          <span role="status" className="text-xs text-ok">
            Added {added} {added === 1 ? "trace" : "traces"}.
          </span>
        )}
      </div>
    </form>
  );
}

/** Delete with an inline confirmation; the scores written by reviews stay. */
function DeleteQueue({ queue }: { queue: AnnotationQueue }) {
  const [confirming, setConfirming] = useState(false);
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const remove = useMutation({
    mutationFn: () => deleteQueue(queue.id),
    onSuccess: async () => {
      await navigate({ to: "/annotation-queues" });
      queryClient.removeQueries({ queryKey: QUEUES_KEY, predicate: (q) => q.queryKey[2] === queue.id });
      await queryClient.invalidateQueries({ queryKey: [...QUEUES_KEY, "list"] });
    },
  });
  if (!confirming) {
    return (
      <Button
        variant="ghost"
        onClick={() => {
          setConfirming(true);
        }}
      >
        <Trash2 aria-hidden />
        Delete
      </Button>
    );
  }
  return (
    <div className="flex flex-wrap items-center gap-2" role="group" aria-label="Confirm delete">
      <span className="text-xs text-subtle">Delete this queue and its entries? Review scores stay.</span>
      <Button
        variant="destructive"
        size="sm"
        disabled={remove.isPending}
        onClick={() => {
          remove.mutate();
        }}
      >
        {remove.isPending ? "Deleting…" : "Delete"}
      </Button>
      <Button
        variant="ghost"
        size="sm"
        disabled={remove.isPending}
        onClick={() => {
          setConfirming(false);
          remove.reset();
        }}
      >
        Cancel
      </Button>
      {remove.isError && <span className="text-xs text-error">{remove.error.message}</span>}
    </div>
  );
}
