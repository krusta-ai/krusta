import { Link } from "@tanstack/react-router";
import { ErrorNotice } from "@/components/common";
import { EmptyState } from "@/components/page";
import { datasetProblem } from "@/lib/dataset-import";

/**
 * The error of a dataset request. A server without a dataset store, a caller who is not
 * the tenant owner and a dataset that does not exist get a plain explanation instead of
 * an error box.
 */
export function DatasetError({ error }: { error: unknown }) {
  switch (datasetProblem(error)) {
    case "no_store":
      return (
        <EmptyState title="This server keeps no datasets.">
          Give the server a dataset store (for example <code className="font-mono">Server::datasets</code>) to build
          datasets from the Studio.
        </EmptyState>
      );
    case "not_owner":
      return (
        <EmptyState title="Only the tenant owner can see datasets.">
          Sign in with a token that has the owner role to manage datasets.
        </EmptyState>
      );
    case "not_found":
      return (
        <EmptyState title="This dataset does not exist.">
          It may have been deleted.{" "}
          <Link to="/datasets" className="text-ember-soft hover:text-[#ffb380]">
            Back to datasets
          </Link>
        </EmptyState>
      );
    case "other":
      return <ErrorNotice error={error} />;
  }
}
