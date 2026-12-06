import { useState } from "react";
import { isNotFound } from "@/api/client";
import { useSuspendedRuns } from "@/api/queries";
import { RunDetail, RunGone, RunListItem } from "@/components/approvals/run-views";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { selectRun, shownRun } from "@/lib/approvals";
import type { SentDecision } from "@/lib/approvals";
import { useNow } from "@/lib/use-now";

/** Runs paused until a person approves or rejects the next step. */
export function ApprovalsPage() {
  const now = useNow(30_000);
  const runs = useSuspendedRuns(5_000);
  // The run shown on the right. Pinned once shown, so that a run arriving at the top of
  // the list on the next poll never replaces it behind the person's back.
  const [pinnedId, setPinnedId] = useState<string | null>(null);
  const items = runs.data?.items ?? [];
  const selection = selectRun(items, pinnedId);
  if (pinnedId === null && selection.type === "run") setPinnedId(selection.info.run.id);
  const selectedId = selection.type === "run" ? selection.info.run.id : pinnedId;
  // The last decision sent from here. The server drops a run from the waiting list while
  // it handles a resume or cancel, so a poll can land before the answer: keep showing the
  // run while the request is pending, and its error if it fails.
  const [sent, setSent] = useState<SentDecision | null>(null);
  const shown = shownRun(selection, sent);
  // Callbacks for one run can fire after the person picked another: only clear state that
  // still belongs to that run.
  const clearSent = (runId: string) => {
    setSent((s) => (s?.info.run.id === runId ? null : s));
  };

  return (
    <>
      <TopBar crumbs={<span>Approvals</span>} />
      <PageBody>
        <PageTitle title="Approvals" subtitle="Runs paused until a person approves or rejects the next step." />
        <div className="flex gap-5 border-b border-border">
          <h2 className="h-10 px-0.5 text-[13px] leading-10 font-normal shadow-[inset_0_-2px_0_var(--color-ember)]">
            Pending
            {runs.isSuccess && (
              <span className="ml-1.5 text-subtle">
                {items.length}
                {runs.data.next_cursor ? "+" : ""}
              </span>
            )}
          </h2>
        </div>
        {runs.isPending && <p className="text-subtle">Loading runs…</p>}
        {runs.isError &&
          (isNotFound(runs.error) ? (
            <EmptyState title="Approvals are not available on this server yet.">
              This server cannot list waiting runs (<code className="font-mono">GET /v1/runs</code>). Update Krusta to
              approve tool calls from the Studio.
            </EmptyState>
          ) : (
            <ErrorNotice error={runs.error} />
          ))}
        {runs.isSuccess && selection.type === "none" && shown === null && (
          <EmptyState title="No runs are waiting for approval.">
            When an agent calls a tool that needs a person&apos;s approval, its run pauses and shows up here.
          </EmptyState>
        )}
        {(selection.type !== "none" || shown !== null) && (
          <div className="flex flex-wrap items-start gap-4">
            {items.length > 0 && (
              <ul className="flex min-w-0 flex-[1_1_320px] flex-col gap-2.5" aria-label="Waiting runs">
                {items.map((info) => (
                  <li key={info.run.id}>
                    <RunListItem
                      info={info}
                      now={now}
                      selected={info.run.id === selectedId}
                      onSelect={() => {
                        setPinnedId(info.run.id);
                      }}
                    />
                  </li>
                ))}
              </ul>
            )}
            {shown !== null ? (
              <RunDetail
                key={shown.run.id}
                info={shown}
                now={now}
                onSending={(info) => {
                  setSent({ type: "pending", info });
                }}
                onFailed={(runId, error) => {
                  setSent((s) => (s?.info.run.id === runId ? { type: "failed", info: s.info, error } : s));
                }}
                onDecided={(runId) => {
                  // The decided run left the list: move on to the run now at the top,
                  // unless the person already picked another one.
                  clearSent(runId);
                  setPinnedId((p) => (p === runId ? null : p));
                }}
              />
            ) : (
              selection.type === "gone" && (
                <RunGone
                  runId={selection.runId}
                  failure={sent?.type === "failed" && sent.info.run.id === selection.runId ? sent.error : null}
                  hasOthers={items.length > 0}
                  onNext={() => {
                    clearSent(selection.runId);
                    setPinnedId(null);
                  }}
                />
              )
            )}
          </div>
        )}
      </PageBody>
    </>
  );
}
