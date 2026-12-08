import { useQuery } from "@tanstack/react-query";
import { ApiError, health, listRuns, pollUnlessNotFound } from "./client";

/**
 * Key prefix of the Traces page's infinite lists (`[...TRACE_LIST_KEY, agent]`). Other
 * trace queries live under `["traces", …]` too, with other shapes: read lists by this
 * prefix only. Invalidating `["traces"]` still refreshes them all.
 */
export const TRACE_LIST_KEY = ["traces", "list"] as const;

/** Query key prefix of every dataset query, invalidated after a dataset changes. */
export const DATASETS_KEY = ["datasets"] as const;

/** Query key prefix of every experiment query. */
export const EXPERIMENTS_KEY = ["experiments"] as const;

/** Query key prefix of every annotation queue query. */
export const QUEUES_KEY = ["annotation-queues"] as const;

/** Query key of the shared "runs waiting for a decision" list. */
const SUSPENDED_RUNS_KEY = ["runs", "suspended"] as const;

/**
 * Runs waiting for a decision (`GET /v1/runs?status=suspended`), shared by the sidebar
 * badge, the agent cards and the Approvals page: one request, polled every `intervalMs`
 * until the server answers 404 (it cannot list runs). Client errors are not retried.
 */
export function useSuspendedRuns(intervalMs: number) {
  return useQuery({
    queryKey: SUSPENDED_RUNS_KEY,
    queryFn: ({ signal }) => listRuns({ status: "suspended", limit: 100 }, signal),
    refetchInterval: pollUnlessNotFound(intervalMs),
    retry: (failures, error) =>
      !(error instanceof ApiError && error.status >= 400 && error.status < 500) && failures < 3,
  });
}

/**
 * `GET /v1/health` of the server in use, polled every 10 s and never retried, shared by
 * the sidebar status and the connect form.
 */
export function useHealth() {
  return useQuery({
    queryKey: ["health"],
    queryFn: ({ signal }) => health(signal),
    refetchInterval: 10_000,
    retry: false,
  });
}
