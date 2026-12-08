// Turns a CSV, JSON or JSON Lines file into dataset items in the browser (RFC 0017,
// "Datasets": Studio maps the columns and sends `NewItem` batches, so the server parses
// one format only).

import { ApiError } from "../api/client";
import type { ItemSource, NewItem } from "../api/types";
import { parseCsv } from "./csv";

/** Most items one write may hold (the server's `MAX_WRITE_ITEMS`). */
const WRITE_BATCH = 1000;

/** Most bytes of items in one write: half the server's 64 MiB body cap, for headroom. */
const WRITE_BYTES = 32 * 1024 * 1024;

/**
 * Most bytes of one serialized item. The server caps a stored item at 1 MiB with its id,
 * dataset id, version and timestamp included: leave room for those.
 */
export const MAX_ITEM_BYTES = 1024 * 1024 - 1024;

/** Most items a dataset holds (the server's `MAX_ITEMS`). */
const MAX_DATASET_ITEMS = 100_000;

/** Longest file name an item's source keeps (the server's `MAX_NAME_CHARS`). */
const MAX_FILE_NAME_CHARS = 200;

/** The `format` of the header line of a Krusta snapshot. */
const SNAPSHOT_FORMAT = "krusta.dataset";

/** What a CSV column becomes. */
export type ColumnRole = "input" | "ground_truth" | "metadata" | "ignore";

/** An item read from a file, with where it is in the file ("row 4", "line 2"). */
export interface ImportRow {
  item: NewItem;
  at: string;
}

/**
 * A file read for import: CSV keeps its columns for mapping, JSON is items already, and a
 * Krusta snapshot is sent as is to the snapshot route.
 */
export type ParsedFile =
  | { kind: "csv"; fileName: string; header: string[]; rows: string[][] }
  | { kind: "json"; fileName: string; rows: ImportRow[] }
  | { kind: "snapshot"; fileName: string; text: string; items: number };

/** A file that cannot be imported, with a message for the user. */
export class ImportError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "ImportError";
  }
}

const INPUT_NAMES = new Set(["input", "inputs", "question", "prompt", "query", "message"]);
const EXPECTED_NAMES = new Set(["ground_truth", "expected", "expected_output", "answer", "output", "reference"]);

/** The role a CSV column likely has, from its header. */
export function guessRole(header: string): ColumnRole {
  const name = header.trim().toLowerCase().replace(/[\s-]+/g, "_");
  if (INPUT_NAMES.has(name)) return "input";
  if (EXPECTED_NAMES.has(name)) return "ground_truth";
  return "metadata";
}

/**
 * Column names usable as object keys: an empty header becomes `column_N`, and a repeated
 * one gets `_2`, `_3`, ... so no column overwrites another.
 */
export function columnNames(header: string[]): string[] {
  const seen = new Set<string>();
  return header.map((raw, i) => {
    const base = raw.trim() === "" ? `column_${i + 1}` : raw.trim();
    let name = base;
    for (let n = 2; seen.has(name); n++) name = `${base}_${n}`;
    seen.add(name);
    return name;
  });
}

/**
 * Reads a file's text by its extension: `.csv` as CSV, `.jsonl` or `.ndjson` as JSON
 * Lines, anything else as a JSON array. JSON Lines that start with a snapshot header are a
 * snapshot. `datasetId` is the dataset imported into (see `jsonItem`).
 */
export function parseFile(fileName: string, text: string, datasetId: string): ParsedFile {
  const lower = fileName.toLowerCase();
  if (lower.endsWith(".csv")) {
    const [header, ...rows] = parseCsv(text);
    if (header === undefined || rows.length === 0) throw new ImportError("The CSV file has no rows below its header.");
    const wide = rows.findIndex((row) => row.length > header.length);
    if (wide !== -1) throw new ImportError(`Row ${wide + 2} has more fields than the header.`);
    return { kind: "csv", fileName, header: columnNames(header), rows };
  }
  const lines = lower.endsWith(".jsonl") || lower.endsWith(".ndjson");
  const values = lines ? jsonLines(text) : jsonArray(text);
  const first = values[0]?.value;
  if (isObject(first) && first.format === SNAPSHOT_FORMAT) {
    if (!lines) throw new ImportError("A snapshot is JSON Lines: save it with a .jsonl extension.");
    return { kind: "snapshot", fileName, text, items: values.length - 1 };
  }
  if (values.length === 0) throw new ImportError("The file holds no items.");
  return {
    kind: "json",
    fileName,
    rows: values.map(({ value, at }) => ({ item: jsonItem(value, at, fileName, datasetId), at })),
  };
}

function jsonArray(text: string): { value: unknown; at: string }[] {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (err) {
    throw new ImportError(`The file is not valid JSON: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!Array.isArray(value)) throw new ImportError("A JSON file must hold an array of items.");
  return value.map((v: unknown, i) => ({ value: v, at: `item ${i + 1}` }));
}

function jsonLines(text: string): { value: unknown; at: string }[] {
  return text
    .split(/\r?\n/)
    .map((line, i) => [line.trim(), i + 1] as const)
    .filter(([line]) => line !== "")
    .map(([line, number]) => {
      try {
        return { value: JSON.parse(line) as unknown, at: `line ${number}` };
      } catch {
        throw new ImportError(`Line ${number} is not valid JSON.`);
      }
    });
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The source of an imported item; a long file name is cut to what the server keeps. */
function importSource(fileName: string): ItemSource {
  // The server counts characters as Unicode code points, as `Array.from` splits them.
  return { type: "import", file_name: Array.from(fileName).slice(0, MAX_FILE_NAME_CHARS).join("") };
}

/**
 * Keys of an exported item that the server sets itself (or that this import sets): left
 * out instead of landing in the metadata.
 */
const SERVER_KEYS = new Set(["dataset_id", "version", "created_at", "source"]);

/** Scorer names the server takes (`ScorerName`). */
const SCORER_NAME = /^[A-Za-z0-9_-]{1,64}$/;

/** Most scorers, and most tool mocks, an item names (the server's `MAX_LIST_ENTRIES`). */
const MAX_LIST_ENTRIES = 100;

/**
 * One JSON value as an item. An object with `input` gives its `input`, `ground_truth`
 * (or `expected`, kept in the metadata when both are present), `metadata`, `scorers`,
 * `tool_mocks` and `unmocked_tool_policy`; any other key joins the metadata, and the keys
 * the server sets (an exported item's version, ...) are dropped. Any other value is the
 * input itself.
 *
 * An `id` updates that item, so it is kept only for an item exported from this same
 * dataset (`dataset_id` is `datasetId`); any other `id` (a test case's own name, an item
 * of another dataset) is metadata, and the item is created. Settings the server would
 * refuse throw `ImportError` naming the item, before anything is written.
 */
function jsonItem(value: unknown, at: string, fileName: string, datasetId: string): NewItem {
  const source = importSource(fileName);
  if (!isObject(value) || !("input" in value)) {
    if (value === null || value === undefined) throw new ImportError(`The ${at} is empty.`);
    return { input: value, source };
  }
  const { input, ground_truth, expected, metadata, id, scorers, tool_mocks, unmocked_tool_policy, ...others } = value;
  const item: NewItem = { input, source };
  const rest: Record<string, unknown> = others;
  if (ground_truth !== undefined && ground_truth !== null) {
    item.ground_truth = ground_truth;
    // Both given: `ground_truth` wins, and `expected` is kept as metadata.
    if (expected !== undefined) rest.expected = expected;
  } else if (expected !== undefined && expected !== null) {
    item.ground_truth = expected;
  }
  if (typeof id === "string" && value.dataset_id === datasetId) item.id = id;
  else if (id !== undefined) rest.id = id;
  if (scorers !== undefined && scorers !== null) {
    if (!Array.isArray(scorers) || scorers.length > MAX_LIST_ENTRIES) {
      throw new ImportError(`The ${at}: \`scorers\` is a list of at most ${MAX_LIST_ENTRIES} names.`);
    }
    const names: unknown[] = scorers;
    const bad = names.find((s) => typeof s !== "string" || !SCORER_NAME.test(s));
    if (bad !== undefined) {
      throw new ImportError(`The ${at}: scorer ${JSON.stringify(bad)} is not 1 to 64 letters, digits, - or _.`);
    }
    item.scorers = scorers as string[];
  }
  if (tool_mocks !== undefined && tool_mocks !== null) {
    if (!Array.isArray(tool_mocks) || tool_mocks.length > MAX_LIST_ENTRIES) {
      throw new ImportError(`The ${at}: \`tool_mocks\` is a list of at most ${MAX_LIST_ENTRIES} mocks.`);
    }
    item.tool_mocks = tool_mocks;
  }
  if (unmocked_tool_policy !== undefined && unmocked_tool_policy !== null) {
    if (unmocked_tool_policy !== "allow" && unmocked_tool_policy !== "deny") {
      throw new ImportError(`The ${at}: \`unmocked_tool_policy\` is "allow" or "deny".`);
    }
    item.unmocked_tool_policy = unmocked_tool_policy;
  }
  if (metadata !== undefined && metadata !== null && !isObject(metadata)) {
    throw new ImportError(`The ${at}: \`metadata\` is an object.`);
  }
  const kept = Object.entries(rest).filter(([key]) => !SERVER_KEYS.has(key));
  // The item's own `metadata` wins over a top-level key of the same name.
  const meta = { ...Object.fromEntries(kept), ...(metadata ?? {}) };
  if (Object.keys(meta).length > 0) item.metadata = meta;
  return item;
}

/** The value of the cells of one role: one column gives its text, several an object. */
function cells(header: string[], row: string[], columns: number[]): unknown {
  if (columns.length === 1) return row[columns[0] ?? 0] ?? "";
  return Object.fromEntries(columns.map((c) => [header[c] ?? "", row[c] ?? ""]));
}

/**
 * The items of a CSV file under `roles` (one per column). Every row becomes an item;
 * rows whose input cells are all empty are skipped. Empty ground truth is left out.
 */
export function csvItems(file: Extract<ParsedFile, { kind: "csv" }>, roles: ColumnRole[]): ImportRow[] {
  const of = (role: ColumnRole) => roles.flatMap((r, i) => (r === role ? [i] : []));
  const inputs = of("input");
  if (inputs.length === 0) throw new ImportError("Choose at least one input column.");
  const truths = of("ground_truth");
  const metas = of("metadata");
  const source = importSource(file.fileName);
  return file.rows.flatMap((row, i) => {
    if (!inputs.some((c) => (row[c] ?? "") !== "")) return [];
    const item: NewItem = { input: cells(file.header, row, inputs), source };
    if (truths.length > 0 && truths.some((c) => (row[c] ?? "") !== "")) {
      item.ground_truth = cells(file.header, row, truths);
    }
    if (metas.length > 0) item.metadata = Object.fromEntries(metas.map((c) => [file.header[c] ?? "", row[c] ?? ""]));
    // Row 1 is the header.
    return [{ item, at: `row ${i + 2}` }];
  });
}

const encoder = new TextEncoder();

/** Size of an item as JSON, in UTF-8 bytes. */
function itemBytes(item: NewItem): number {
  return encoder.encode(JSON.stringify(item)).length;
}

/**
 * Checks `rows` before anything is written: each item fits the server's size cap, and the
 * dataset (`itemCount` items now) stays within its item cap. Throws `ImportError` naming
 * the first row that does not fit, so a bad file writes nothing.
 *
 * The dataset's 256 MiB cap on the bytes of its items is not checked: the server does not
 * report a dataset's size, so a large file into a large dataset can still stop part-way.
 */
export function checkRows(rows: ImportRow[], itemCount: number): void {
  if (rows.length === 0) throw new ImportError("The file gives no items.");
  for (const { item, at } of rows) {
    if (itemBytes(item) > MAX_ITEM_BYTES) throw new ImportError(`The ${at} is larger than 1 MiB.`);
  }
  // One write refuses an id twice; across batches the second would silently win.
  const ids = new Set<string>();
  for (const { item, at } of rows) {
    if (item.id === undefined) continue;
    if (ids.has(item.id)) throw new ImportError(`The ${at} repeats item id ${item.id}.`);
    ids.add(item.id);
  }
  // Items with an id may update existing ones: only new items count against the cap.
  const added = rows.filter((r) => r.item.id === undefined).length;
  if (itemCount + added > MAX_DATASET_ITEMS) {
    throw new ImportError(
      `A dataset holds at most ${MAX_DATASET_ITEMS} items: this one has ${itemCount}, the file adds ${added}.`,
    );
  }
}

/** `items` in writes of at most `count` items and `bytes` bytes of JSON. */
export function batches(items: NewItem[], count = WRITE_BATCH, bytes = WRITE_BYTES): NewItem[][] {
  const out: NewItem[][] = [];
  let batch: NewItem[] = [];
  let size = 0;
  for (const item of items) {
    const n = itemBytes(item);
    if (batch.length > 0 && (batch.length === count || size + n > bytes)) {
      out.push(batch);
      batch = [];
      size = 0;
    }
    batch.push(item);
    size += n;
  }
  if (batch.length > 0) out.push(batch);
  return out;
}

/**
 * Sends `items` in batches (see `batches`), each a new version. Every write expects the
 * version the previous one made (`latest` first, `0` for a dataset with no version yet),
 * so a concurrent change stops the import with a conflict instead of interleaving. The
 * items written so far are reported through `onBatch`; the last version is returned.
 */
export async function importItems(
  write: (batch: { upsert: NewItem[]; expected_version: number }) => Promise<{ version: number }>,
  items: NewItem[],
  latest: number,
  onBatch: (done: number, version: number) => void,
  count = WRITE_BATCH,
  bytes = WRITE_BYTES,
): Promise<number> {
  let version = latest;
  let done = 0;
  for (const batch of batches(items, count, bytes)) {
    ({ version } = await write({ upsert: batch, expected_version: version }));
    done += batch.length;
    onBatch(done, version);
  }
  return version;
}

/** A short one-line preview of any JSON value (empty for `undefined`). */
export function preview(value: unknown, max = 120): string {
  if (value === undefined) return "";
  const text = typeof value === "string" ? value : JSON.stringify(value);
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max - 1)}…` : flat;
}

/** Why a dataset request failed, as the pages explain it. */
export type DatasetProblem = "no_store" | "not_owner" | "not_found" | "other";

/**
 * Sorts a dataset request's error: the server keeps no datasets (`501 unsupported`, or
 * an older server without the routes, `route_not_found`), the caller is not the tenant
 * owner (403), or the dataset does not exist (`not_found`).
 */
export function datasetProblem(error: unknown): DatasetProblem {
  if (!(error instanceof ApiError)) return "other";
  if (error.code === "unsupported" || error.code === "route_not_found") return "no_store";
  if (error.status === 403) return "not_owner";
  if (error.code === "not_found") return "not_found";
  return "other";
}
