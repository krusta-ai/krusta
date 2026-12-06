import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { listTraces } from "@/api/client";

/**
 * The current time, refreshed every `interval` ms while `active`. It can lag behind by one
 * interval, so callers clamp it to the times they know.
 */
export function useNow(active: boolean, interval = 100): number {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    if (!active) return;
    const id = window.setInterval(() => {
      setNow(Date.now());
    }, interval);
    return () => {
      window.clearInterval(id);
    };
  }, [active, interval]);
  return now;
}

/** How many times to look for a run's trace before giving up (the exporter may lag). */
const TRACE_ATTEMPTS = 10;

/**
 * The id of the trace recorded for a finished run, found among the agent's latest traces.
 * `undefined` while the run is going, while the trace is not exported yet, or when the
 * server keeps no traces.
 */
export function useRunTrace(agentId: string, runId: string | undefined, finished: boolean): string | undefined {
  const traces = useQuery({
    queryKey: ["traces", "playground", agentId, runId],
    queryFn: ({ signal }) => listTraces({ agent_id: agentId, limit: 20 }, signal),
    enabled: finished && runId !== undefined,
    retry: false,
    refetchInterval: (query) =>
      query.state.data?.items.some((t) => t.run_id === runId) || query.state.dataUpdateCount >= TRACE_ATTEMPTS
        ? false
        : 1000,
  });
  return traces.data?.items.find((t) => t.run_id === runId)?.trace_id;
}
