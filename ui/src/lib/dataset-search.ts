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
    const q = search.q.trim().slice(0, 200);
    if (q !== "") out.q = q;
  }
  return out;
}
