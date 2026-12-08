// Turns a CSV, JSON or JSON Lines file into dataset items in the browser (RFC 0017,
// "Datasets": Studio maps the columns and sends `NewItem` batches, so the server parses
// one format only).

import type { NewItem } from "../api/types";
import { parseCsv } from "./csv";

/** Most items one write may hold (the server's `MAX_WRITE_ITEMS`). */
const WRITE_BATCH = 1000;

/** What a CSV column becomes. */
export type ColumnRole = "input" | "ground_truth" | "metadata" | "ignore";

/** A file read for import: CSV keeps its columns for mapping, JSON is items already. */
export type ParsedFile =
  | { kind: "csv"; fileName: string; header: string[]; rows: string[][] }
  | { kind: "json"; fileName: string; items: NewItem[] };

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

/** Reads a file's text by its extension: `.csv` as CSV, `.jsonl` or `.ndjson` as JSON Lines, anything else as a JSON array. */
export function parseFile(fileName: string, text: string): ParsedFile {
  const lower = fileName.toLowerCase();
  if (lower.endsWith(".csv")) {
    const [header, ...rows] = parseCsv(text);
    if (header === undefined || rows.length === 0) throw new ImportError("The CSV file has no rows below its header.");
    return { kind: "csv", fileName, header, rows };
  }
  const values = lower.endsWith(".jsonl") || lower.endsWith(".ndjson") ? jsonLines(text) : jsonArray(text);
  if (values.length === 0) throw new ImportError("The file holds no items.");
  return { kind: "json", fileName, items: values.map((v, i) => jsonItem(v, i, fileName)) };
}

function jsonArray(text: string): unknown[] {
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch (err) {
    throw new ImportError(`The file is not valid JSON: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (!Array.isArray(value)) throw new ImportError("A JSON file must hold an array of items.");
  return value;
}

function jsonLines(text: string): unknown[] {
  return text
    .split(/\r?\n/)
    .map((line, i) => [line.trim(), i + 1] as const)
    .filter(([line]) => line !== "")
    .map(([line, number]) => {
      try {
        return JSON.parse(line) as unknown;
      } catch {
        throw new ImportError(`Line ${number} is not valid JSON.`);
      }
    });
}

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * One JSON value as an item. An object with `input` gives its `input`, its
 * `ground_truth` (or `expected`) and its `metadata`, and any other key joins the
 * metadata. Any other value is the input itself.
 */
function jsonItem(value: unknown, index: number, fileName: string): NewItem {
  const source = { type: "import", file_name: fileName };
  if (!isObject(value) || !("input" in value)) {
    if (value === null || value === undefined) throw new ImportError(`Item ${index + 1} is empty.`);
    return { input: value, source };
  }
  const { input, ground_truth, expected, metadata, ...rest } = value;
  const item: NewItem = { input, source };
  const truth = ground_truth ?? expected;
  if (truth !== undefined && truth !== null) item.ground_truth = truth;
  const meta = { ...(isObject(metadata) ? metadata : {}), ...rest };
  if (Object.keys(meta).length > 0) item.metadata = meta;
  return item;
}

/** The value of the cells of one role: one column gives its text, several an object. */
function cells(header: string[], row: string[], columns: number[]): unknown {
  if (columns.length === 1) return row[columns[0] ?? 0] ?? "";
  return Object.fromEntries(columns.map((c) => [header[c] ?? `column_${c + 1}`, row[c] ?? ""]));
}

/**
 * The items of a CSV file under `roles` (one per column). Every row becomes an item;
 * rows whose input cells are all empty are skipped. Empty ground truth is left out.
 */
export function csvItems(file: Extract<ParsedFile, { kind: "csv" }>, roles: ColumnRole[]): NewItem[] {
  const of = (role: ColumnRole) => roles.flatMap((r, i) => (r === role ? [i] : []));
  const inputs = of("input");
  if (inputs.length === 0) throw new ImportError("Choose at least one input column.");
  const truths = of("ground_truth");
  const metas = of("metadata");
  return file.rows
    .filter((row) => inputs.some((c) => (row[c] ?? "") !== ""))
    .map((row) => {
      const item: NewItem = { input: cells(file.header, row, inputs), source: { type: "import", file_name: file.fileName } };
      if (truths.length > 0 && truths.some((c) => (row[c] ?? "") !== "")) {
        item.ground_truth = cells(file.header, row, truths);
      }
      if (metas.length > 0) {
        item.metadata = Object.fromEntries(metas.map((c) => [file.header[c] ?? `column_${c + 1}`, row[c] ?? ""]));
      }
      return item;
    });
}

/** `items` in writes of at most `size`. */
export function batches<T>(items: T[], size = WRITE_BATCH): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

/** A short one-line preview of any JSON value. */
export function preview(value: unknown, max = 120): string {
  const text = typeof value === "string" ? value : JSON.stringify(value);
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max - 1)}…` : flat;
}

/**
 * Sends `items` in writes of at most `size`, each a new version. Every write expects the
 * version the previous one made (`latest` first, `0` for a dataset with no version yet),
 * so a concurrent change stops the import with a conflict instead of interleaving. The
 * versions made so far are reported through `onBatch`; the last one is returned.
 */
export async function importItems(
  write: (batch: { upsert: NewItem[]; expected_version: number }) => Promise<{ version: number }>,
  items: NewItem[],
  latest: number,
  onBatch: (done: number, version: number) => void,
  size = WRITE_BATCH,
): Promise<number> {
  let version = latest;
  let done = 0;
  for (const batch of batches(items, size)) {
    ({ version } = await write({ upsert: batch, expected_version: version }));
    done += batch.length;
    onBatch(done, version);
  }
  return version;
}
