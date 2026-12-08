// Sorts the errors of the evaluation pages (datasets, experiments), whose routes need a
// store on the server and the tenant owner role (RFC 0017).

import { ApiError } from "../api/client";

/** Why a request failed, as the pages explain it. */
export type StoreProblem = "no_store" | "not_owner" | "not_found" | "other";

/**
 * Sorts a request's error: the server keeps no such records (`501 unsupported`, or an
 * older server without the routes, `route_not_found`), the caller is not the tenant
 * owner (403), or the record does not exist (`not_found`).
 */
export function storeProblem(error: unknown): StoreProblem {
  if (!(error instanceof ApiError)) return "other";
  if (error.code === "unsupported" || error.code === "route_not_found") return "no_store";
  if (error.status === 403) return "not_owner";
  if (error.code === "not_found") return "not_found";
  return "other";
}
