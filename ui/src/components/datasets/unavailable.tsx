import { ApiError, isNotFound } from "@/api/client";
import { ErrorNotice } from "@/components/common";
import { EmptyState } from "@/components/page";

/**
 * The error of a dataset request. Datasets need a dataset store (`501 unsupported`, or 404
 * from an older server without the routes) and the tenant owner role (403): both get a
 * plain explanation instead of an error box.
 */
export function DatasetError({ error }: { error: unknown }) {
  if (isNotFound(error) || (error instanceof ApiError && error.code === "unsupported")) {
    return (
      <EmptyState title="This server keeps no datasets.">
        Give the server a dataset store (for example <code className="font-mono">Server::datasets</code>) to build
        datasets from the Studio.
      </EmptyState>
    );
  }
  if (error instanceof ApiError && error.status === 403) {
    return (
      <EmptyState title="Only the tenant owner can see datasets.">
        Sign in with a token that has the owner role to manage datasets.
      </EmptyState>
    );
  }
  return <ErrorNotice error={error} />;
}
