import { Link } from "@tanstack/react-router";
import { ErrorNotice } from "@/components/common";
import { EmptyState } from "@/components/page";
import { storeProblem } from "@/lib/store-problem";

const NOUNS = {
  dataset: { singular: "dataset", plural: "datasets", store: "ServerBuilder::datasets", list: "/datasets" },
  experiment: { singular: "experiment", plural: "experiments", store: "ServerBuilder::experiments", list: "/experiments" },
  queue: {
    singular: "annotation queue",
    plural: "annotation queues",
    store: "ServerBuilder::scores",
    list: "/annotation-queues",
  },
  score: { singular: "score", plural: "score stats", store: "ServerBuilder::scores", list: "/scorers" },
} as const;

/**
 * The error of a dataset, experiment, annotation queue or score request. A server without the store, a caller who
 * is not the tenant owner and a record that does not exist get a plain explanation
 * instead of an error box.
 */
export function StoreError({ error, noun }: { error: unknown; noun: keyof typeof NOUNS }) {
  const { singular, plural, store, list } = NOUNS[noun];
  switch (storeProblem(error)) {
    case "no_store":
      return (
        <EmptyState title={`This server keeps no ${plural}.`}>
          Give the server a store for them (<code className="font-mono">{store}</code>) to see {plural} in the
          Studio.
        </EmptyState>
      );
    case "not_owner":
      return (
        <EmptyState title={`Only the tenant owner can see ${plural}.`}>
          Sign in with a token that has the owner role.
        </EmptyState>
      );
    case "not_found":
      return (
        <EmptyState title={`This ${singular} does not exist.`}>
          It may have been deleted.{" "}
          <Link to={list} className="text-ember-soft hover:text-[#ffb380]">
            Back to {plural}
          </Link>
        </EmptyState>
      );
    case "other":
      return <ErrorNotice error={error} />;
  }
}
