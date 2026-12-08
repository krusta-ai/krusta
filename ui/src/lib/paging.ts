import type { Page } from "@/api/types";

/** Most requests `fillPage` makes before it returns what it has. */
const MAX_REQUESTS = 10;

/**
 * Up to `limit` items, starting at `cursor`, from an endpoint whose pages can hold fewer
 * items than asked for while more exist. The server's own listings now fill their pages
 * (RFC 0006, "Listing pages"), so this mostly matters when the page after a full one is
 * empty. Follows `next_cursor` until it has `limit` items, the list ends,
 * or `maxRequests` requests were made. The result's `next_cursor` continues after the
 * last item returned, and is absent only when the list ended.
 */
export async function fillPage<T>(
  fetchPage: (cursor: string | undefined, limit: number) => Promise<Page<T>>,
  limit: number,
  cursor?: string,
  maxRequests = MAX_REQUESTS,
): Promise<Page<T>> {
  const items: T[] = [];
  let next = cursor;
  for (let request = 0; request < maxRequests; request++) {
    const page = await fetchPage(next, limit - items.length);
    items.push(...page.items);
    next = page.next_cursor;
    if (next === undefined || items.length >= limit) break;
  }
  return next === undefined ? { items } : { items, next_cursor: next };
}
