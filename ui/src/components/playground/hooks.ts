import { useQuery } from "@tanstack/react-query";
import { listTraces } from "@/api/client";
import { fillPage } from "@/lib/paging";
import { untilFound } from "@/lib/retry";

/** How many times to look for a run's trace before giving up (the exporter may lag). */
const TRACE_ATTEMPTS = 10;

/** How many of the agent's latest traces to search for the run's trace. */
const RECENT_TRACES = 20;

/** Where the lookup of a run's trace stands. */
export type RunTrace = { type: "searching" } | { type: "found"; traceId: string } | { type: "missing" };

/**
 * The trace recorded for a finished run, found among the agent's latest traces. Looked up
 * once per run, retried while the exporter catches up, then kept: the key is outside
 * `["traces"]`, so refreshing trace lists does not lose it once newer traces push it out.
 * `searching` while the run is going or the lookup runs; `missing` when the server keeps
 * no trace for it, or when the run finished without ever getting a run id (it failed to
 * start or was stopped first), so there is nothing to look for.
 */
export function useRunTrace(agentId: string, runId: string | undefined, finished: boolean): RunTrace {
  const lookup = useQuery({
    queryKey: ["run-trace", agentId, runId],
    queryFn: ({ signal }) =>
      untilFound(
        async () => {
          const page = await fillPage(
            (cursor, limit) => listTraces({ agent_id: agentId, limit, cursor }, signal),
            RECENT_TRACES,
          );
          return page.items.find((t) => t.run_id === runId)?.trace_id;
        },
        TRACE_ATTEMPTS,
        1000,
        signal,
      ),
    enabled: finished && runId !== undefined,
    staleTime: Infinity,
    retry: false,
  });
  return runTraceState(runId, finished, lookup.isError, lookup.data);
}

/** Where the trace lookup stands, from the run and the lookup's result (`null`: gave up). */
export function runTraceState(
  runId: string | undefined,
  finished: boolean,
  failed: boolean,
  traceId: string | null | undefined,
): RunTrace {
  // A run that finished without a run id never started on the server: nothing to find.
  if (finished && runId === undefined) return { type: "missing" };
  if (failed || traceId === null) return { type: "missing" };
  if (traceId !== undefined) return { type: "found", traceId };
  return { type: "searching" };
}
