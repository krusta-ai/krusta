import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { ApiError, listRuns } from "@/api/client";
import { RunDetail, RunListItem } from "@/components/approvals/run-views";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";

/** The current time, refreshed every `everyMs` so "waiting for" labels move. */
function useNow(everyMs: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const id = window.setInterval(() => {
      setNow(Date.now());
    }, everyMs);
    return () => {
      window.clearInterval(id);
    };
  }, [everyMs]);
  return now;
}

/** True when the server does not have `GET /v1/runs` (older servers). */
function notAvailable(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404;
}

/** Runs paused until a person approves or rejects the next step. */
export function ApprovalsPage() {
  const now = useNow(30_000);
  const runs = useQuery({
    queryKey: ["runs", "suspended"],
    queryFn: ({ signal }) => listRuns({ status: "suspended", limit: 100 }, signal),
    refetchInterval: 5_000,
    retry: (failures, error) =>
      !(error instanceof ApiError && error.status >= 400 && error.status < 500) && failures < 3,
  });
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const items = runs.data?.items ?? [];
  const selected = items.find((i) => i.run.id === selectedId) ?? items[0];

  return (
    <>
      <TopBar crumbs={<span>Approvals</span>} />
      <PageBody>
        <PageTitle title="Approvals" subtitle="Runs paused until a person approves or rejects the next step." />
        <div className="flex gap-5 border-b border-border">
          <h2 className="h-10 px-0.5 text-[13px] leading-10 font-normal shadow-[inset_0_-2px_0_var(--color-ember)]">
            Pending{runs.isSuccess && <span className="ml-1.5 text-subtle">{items.length}</span>}
          </h2>
        </div>
        {runs.isPending && <p className="text-subtle">Loading runs…</p>}
        {runs.isError &&
          (notAvailable(runs.error) ? (
            <EmptyState title="Approvals are not available on this server yet.">
              This server cannot list waiting runs (<code className="font-mono">GET /v1/runs</code>). Update Krusta to
              approve tool calls from the Studio.
            </EmptyState>
          ) : (
            <ErrorNotice error={runs.error} />
          ))}
        {runs.isSuccess && items.length === 0 && (
          <EmptyState title="No runs are waiting for approval.">
            When an agent calls a tool that needs a person&apos;s approval, its run pauses and shows up here.
          </EmptyState>
        )}
        {selected && (
          <div className="flex flex-wrap items-start gap-4">
            <ul className="flex min-w-0 flex-[1_1_320px] flex-col gap-2.5" aria-label="Waiting runs">
              {items.map((info) => (
                <li key={info.run.id}>
                  <RunListItem
                    info={info}
                    now={now}
                    selected={info.run.id === selected.run.id}
                    onSelect={() => {
                      setSelectedId(info.run.id);
                    }}
                  />
                </li>
              ))}
            </ul>
            <RunDetail key={selected.run.id} info={selected} now={now} />
          </div>
        )}
      </PageBody>
    </>
  );
}
