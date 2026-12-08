/**
 * The first `max` characters of `text`, counted as Unicode code points like the server
 * does, so a character outside the Basic Multilingual Plane is never cut in half.
 */
export function firstChars(text: string, max: number): string {
  return Array.from(text).slice(0, max).join("");
}

/** The URL search of a dataset page: the version shown and the item search. */
export interface DatasetSearch {
  version?: number;
  q?: string;
}

/** Reads the dataset page's search, dropping values the server would refuse. */
export function datasetSearch(search: Record<string, unknown>): DatasetSearch {
  const out: DatasetSearch = {};
  const version = typeof search.version === "string" ? Number(search.version) : search.version;
  if (typeof version === "number" && Number.isSafeInteger(version) && version >= 1) out.version = version;
  if (typeof search.q === "string") {
    const q = firstChars(search.q.trim(), 200);
    if (q !== "") out.q = q;
  }
  return out;
}
