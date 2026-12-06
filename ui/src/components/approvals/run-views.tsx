import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { Check, CircleStop, PauseCircle, ShieldCheck, Wrench, X } from "lucide-react";
import { useState, type ReactNode } from "react";
import { cancelRun, resumeRun } from "@/api/client";
import type { PendingToolCall, RunInfo } from "@/api/types";
import { ErrorNotice, Json } from "@/components/common";
import { JsonLines } from "@/components/json-lines";
import { Badge, Chip } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/input";
import { decideAll, formatWaiting, pendingToolCalls } from "@/lib/approvals";
import { cn } from "@/lib/utils";

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});

/** What a waiting run is about, in a few words. */
function runTitle(info: RunInfo, calls: PendingToolCall[] | null): string {
  if (calls) {
    if (calls.length === 1) return `Call ${calls[0]?.name ?? "a tool"}`;
    return `${calls.length} tool calls`;
  }
  return info.suspension ? `Suspended: ${info.suspension.reason}` : "Suspended";
}

function IconTile({ tone, children }: { tone: "warn" | "muted"; children: ReactNode }) {
  return (
    <span
      className={cn(
        "grid size-[34px] shrink-0 place-items-center rounded-lg border border-[#26262b] bg-muted [&_svg]:size-[17px]",
        tone === "warn" ? "text-warn" : "text-muted-foreground",
      )}
    >
      {children}
    </span>
  );
}

/** A waiting run in the list on the left. */
export function RunListItem({
  info,
  selected,
  now,
  onSelect,
}: {
  info: RunInfo;
  selected: boolean;
  now: number;
  onSelect: () => void;
}) {
  const calls = pendingToolCalls(info);
  return (
    <button
      type="button"
      aria-pressed={selected}
      onClick={onSelect}
      className={cn(
        "flex w-full gap-3 rounded-xl border p-3.5 text-left",
        selected ? "border-[#5a3214] bg-[#15110e]" : "border-border bg-card hover:bg-surface",
      )}
    >
      <IconTile tone={calls ? "warn" : "muted"}>
        {calls ? <ShieldCheck aria-hidden /> : <PauseCircle aria-hidden />}
      </IconTile>
      <span className="flex min-w-0 grow flex-col">
        <span className="flex justify-between gap-2">
          <span className="truncate font-medium">{runTitle(info, calls)}</span>
          <span
            className="shrink-0 text-xs text-subtle"
            title={`Waiting since ${timeFormat.format(info.run.updated_at)}`}
          >
            {formatWaiting(info.run.updated_at, now)}
          </span>
        </span>
        <span className="mt-2 flex flex-wrap gap-1.5">
          <Badge>{info.run.target.agent_id}</Badge>
          {calls ? (
            calls.map((c) => (
              <Badge key={c.call_id} tone="warn">
                {c.name}
              </Badge>
            ))
          ) : (
            <Badge tone="muted">{info.suspension?.reason ?? "no reason"}</Badge>
          )}
        </span>
      </span>
    </button>
  );
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-3 border-b border-border py-2 last:border-b-0">
      <dt className="shrink-0 text-subtle">{label}</dt>
      <dd className="min-w-0 truncate text-right">{children}</dd>
    </div>
  );
}

function RunFacts({ info, now }: { info: RunInfo; now: number }) {
  const { run } = info;
  return (
    <div className="flex min-w-0 flex-[1_1_260px] flex-col">
      <div className="text-xs text-subtle">Run</div>
      <dl className="mt-2">
        <Fact label="Agent">
          <Chip>{run.target.agent_id}</Chip>
        </Fact>
        <Fact label="Run id">
          <span className="font-mono text-xs text-soft" title={run.id}>
            {run.id}
          </span>
        </Fact>
        <Fact label="Thread">
          {run.thread_id ? (
            <span className="font-mono text-xs text-soft">{run.thread_id}</span>
          ) : (
            <span className="text-subtle">—</span>
          )}
        </Fact>
        <Fact label="Started">{timeFormat.format(run.created_at)}</Fact>
        <Fact label="Waiting">
          <span className="text-warn">{formatWaiting(run.updated_at, now)}</span>
          <span className="text-subtle"> · since {timeFormat.format(run.updated_at)}</span>
        </Fact>
      </dl>
    </div>
  );
}

function ToolCallBox({ call }: { call: PendingToolCall }) {
  return (
    <div className="overflow-hidden rounded-[10px] border border-border bg-[#0e0e10]">
      <div className="flex items-center gap-1.5 border-b border-border px-2.5 py-2 font-mono text-xs">
        <Wrench className="size-3 text-warn" aria-hidden />
        {call.name}
        <span className="grow" />
        <span className="text-faint">{call.call_id}</span>
      </div>
      <JsonLines value={call.arguments} className="max-h-90" />
    </div>
  );
}

/** Shown in place of the detail pane when the run the person was looking at left the list. */
export function RunGone({
  runId,
  failure,
  hasOthers,
  onNext,
}: {
  runId: string;
  /** The error of the decision sent from here for this run, when it failed. */
  failure: Error | null;
  hasOthers: boolean;
  onNext: () => void;
}) {
  return (
    <section
      aria-label="Run no longer waiting"
      className="flex min-w-0 flex-[999_1_540px] flex-col items-start gap-3 rounded-xl border border-border bg-card p-5"
    >
      <h2 className="text-[17px] font-semibold">This run is no longer waiting.</h2>
      {failure ? (
        <>
          <p className="text-muted-foreground">
            Your decision for run <span className="font-mono text-xs text-soft">{runId}</span> was not accepted, and
            the run has left the waiting list.
          </p>
          <ErrorNotice error={failure} />
        </>
      ) : (
        <p className="text-muted-foreground">
          Run <span className="font-mono text-xs text-soft">{runId}</span> was decided, cancelled or finished
          elsewhere. Nothing was sent from here.
        </p>
      )}
      {hasOthers && (
        <Button variant="secondary" onClick={onNext}>
          Show the next waiting run
        </Button>
      )}
    </section>
  );
}

/** A decision for one run, sent only to the run it was made on. */
interface Decision {
  runId: string;
  calls: readonly PendingToolCall[];
  approved: boolean;
  note: string;
}

/**
 * The selected run: what it waits on and the decision buttons. `onSending` runs when a
 * decision or cancel is sent (the server drops the run from the waiting list while it
 * handles it, so the page must keep this pane until the answer comes back), `onFailed`
 * when it is refused (after the list is refreshed, so the page knows whether the run is
 * back), and `onDecided` once it is accepted and the list is refreshed. Each
 * gets the run's id: they can fire after the person moved on to another run.
 */
export function RunDetail({
  info,
  now,
  onSending,
  onFailed,
  onDecided,
}: {
  info: RunInfo;
  now: number;
  onSending: (info: RunInfo) => void;
  onFailed: (runId: string, error: Error) => void;
  onDecided: (runId: string) => void;
}) {
  const queryClient = useQueryClient();
  const [note, setNote] = useState("");
  const calls = pendingToolCalls(info);
  const runId = info.run.id;
  const sending = () => {
    onSending(info);
  };
  // Refresh the list before reporting a failure: the server lists a run again once a
  // refused resume puts it back to suspended, and this pane stays mounted (and keeps its
  // error) while the refresh runs, because the mutation is still pending.
  const failed = async (error: Error) => {
    await queryClient.invalidateQueries({ queryKey: ["runs"] });
    onFailed(runId, error);
  };
  const done = async () => {
    setNote("");
    await queryClient.invalidateQueries({ queryKey: ["runs"] });
    onDecided(runId);
  };

  const decide = useMutation({
    mutationFn: (d: Decision) => resumeRun(d.runId, decideAll(d.calls, d.approved, d.note)),
    onMutate: () => {
      cancel.reset();
      sending();
    },
    onError: failed,
    onSuccess: done,
  });
  const cancel = useMutation({
    mutationFn: (id: string) => cancelRun(id),
    onMutate: () => {
      decide.reset();
      sending();
    },
    onError: failed,
    onSuccess: done,
  });
  const busy = decide.isPending || cancel.isPending;
  const error = decide.error ?? cancel.error;

  return (
    <section
      aria-label="Run awaiting approval"
      className="flex min-w-0 flex-[999_1_540px] flex-col gap-[18px] rounded-xl border border-border bg-card p-5"
    >
      <div className="flex flex-wrap items-center gap-2.5">
        <Badge tone="warn" dot>
          suspended
        </Badge>
        <h2 className="text-[17px] font-semibold">{runTitle(info, calls)}</h2>
        <span className="grow" />
        <Link
          to="/traces"
          search={{ agent: info.run.target.agent_id }}
          className="text-ember-soft hover:text-[#ffb380]"
        >
          Agent traces
        </Link>
      </div>
      <div className="flex flex-wrap gap-5">
        <RunFacts info={info} now={now} />
        <div className="flex min-w-0 flex-[1_1_280px] flex-col gap-2">
          {calls ? (
            <>
              <div className="text-xs text-subtle">
                {calls.length === 1 ? "The agent wants to call" : `The agent wants to make ${calls.length} calls`}
              </div>
              {calls.map((c) => (
                <ToolCallBox key={c.call_id} call={c} />
              ))}
            </>
          ) : (
            <>
              <div className="text-xs text-subtle">
                Reason: <span className="font-mono text-soft">{info.suspension?.reason ?? "unknown"}</span>
              </div>
              {info.suspension?.payload === undefined ? (
                <p className="text-subtle">The run gave no payload.</p>
              ) : (
                <Json value={info.suspension.payload} className="bg-[#0e0e10]" />
              )}
              <p className="text-subtle">The Studio cannot answer this kind of suspension. You can cancel the run.</p>
            </>
          )}
        </div>
      </div>
      {error && <ErrorNotice error={error} />}
      {calls ? (
        <>
          <div className="flex flex-col gap-2">
            <label htmlFor={`note-${runId}`} className="text-xs text-subtle">
              Note for the agent (optional)
            </label>
            <Textarea
              id={`note-${runId}`}
              rows={2}
              placeholder="Sent back to the run with your decision"
              className="resize-y rounded-[10px] bg-[#0e0e10] px-3 py-2.5"
              value={note}
              onChange={(e) => {
                setNote(e.target.value);
              }}
            />
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-xs text-subtle">
              {calls.length > 1 ? "Your decision applies to every call above." : "The run resumes with your decision."}
            </span>
            <span className="grow" />
            <Button
              variant="destructive"
              disabled={busy}
              onClick={() => {
                decide.mutate({ runId, calls, approved: false, note });
              }}
            >
              <X aria-hidden />
              Reject
            </Button>
            <Button
              variant="primary"
              className="font-semibold text-background"
              disabled={busy}
              onClick={() => {
                decide.mutate({ runId, calls, approved: true, note });
              }}
            >
              <Check aria-hidden />
              Approve and resume
            </Button>
          </div>
        </>
      ) : (
        <div className="flex items-center gap-2">
          <span className="grow" />
          <Button
            variant="destructive"
            disabled={busy}
            onClick={() => {
              cancel.mutate(runId);
            }}
          >
            <CircleStop aria-hidden />
            Cancel run
          </Button>
        </div>
      )}
    </section>
  );
}
