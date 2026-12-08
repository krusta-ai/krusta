// Cache cleanup after a dataset, an experiment or a queue is deleted: the record leaves
// every cached list at once, and every other cached query that names it is dropped so
// none refetches into a 404.

import type {
  InfiniteData,
  QueryClient,
  QueryKey,
} from "@tanstack/react-query";
import type { Page } from "../api/types";

/**
 * Whether `key` (a query under a kind's prefix, such as `["experiments", "get", id]`)
 * names the record `id`: one of its parts is the id, or a list of ids that holds it
 * (a comparison's `others`). List queries never do: the record is filtered out of them.
 */
export function namesRecord(key: QueryKey, id: string): boolean {
  if (key[1] === "list") return false;
  return key.some(
    (part) => part === id || (Array.isArray(part) && part.includes(id)),
  );
}

/** `data` without the record `id`, in every loaded page. */
export function withoutRecord<T extends { id: string }>(
  data: InfiniteData<Page<T>> | undefined,
  id: string,
): InfiniteData<Page<T>> | undefined {
  return (
    data && {
      ...data,
      pages: data.pages.map((p) => ({
        ...p,
        items: p.items.filter((r) => r.id !== id),
      })),
    }
  );
}

/**
 * Takes the record out of every cached list under `prefix`, so it never flashes there
 * while the list refreshes.
 */
export function dropFromLists(
  client: QueryClient,
  prefix: QueryKey,
  id: string,
): void {
  client.setQueriesData<InfiniteData<Page<{ id: string }>>>(
    { queryKey: [...prefix, "list"] },
    (data) => withoutRecord(data, id),
  );
}

/** Drops every cached query under `prefix` that names the record, then refreshes the lists. */
export async function forgetRecord(
  client: QueryClient,
  prefix: QueryKey,
  id: string,
): Promise<void> {
  client.removeQueries({
    queryKey: prefix,
    predicate: (q) => namesRecord(q.queryKey, id),
  });
  await client.invalidateQueries({ queryKey: [...prefix, "list"] });
}
