import { useQuery } from "@tanstack/react-query";
import { listTraces } from "@/api/client";
import { untilFound } from "@/lib/retry";

/** How many times to look for a run's trace before giving up (the exporter may lag). */
const TRACE_ATTEMPTS = 10;

/** Where the lookup of a run's trace stands. */
export type RunTrace = { type: "searching" } | { type: "found"; traceId: string } | { type: "missing" };

/**
 * The trace recorded for a finished run, found among the agent's latest traces. Looked up
 * once per run, retried while the exporter catches up, then kept: the key is outside
 * `["traces"]`, so refreshing trace lists does not lose it once newer traces push it out.
 * `searching` while the run is going or the lookup runs; `missing` when the server keeps
 * no trace for it.
 */
export function useRunTrace(agentId: string, runId: string | undefined, finished: boolean): RunTrace {
  const lookup = useQuery({
    queryKey: ["run-trace", agentId, runId],
    queryFn: ({ signal }) =>
      untilFound(
        async () => {
          const page = await listTraces({ agent_id: agentId, limit: 20 }, signal);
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
  if (lookup.isError || lookup.data === null) return { type: "missing" };
  if (lookup.data !== undefined) return { type: "found", traceId: lookup.data };
  return { type: "searching" };
}
