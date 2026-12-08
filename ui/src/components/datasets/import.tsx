import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Upload } from "lucide-react";
import { useMemo, useRef, useState } from "react";
import { importDatasetSnapshot, writeDatasetItems } from "@/api/client";
import { DATASETS_KEY } from "@/api/queries";
import { ErrorNotice } from "@/components/common";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/input";
import {
  checkRows,
  csvItems,
  guessRole,
  importItems,
  parseFile,
  preview,
  type ColumnRole,
  type ImportRow,
  type ParsedFile,
} from "@/lib/dataset-import";

const ROLES: { value: ColumnRole; label: string }[] = [
  { value: "input", label: "Input" },
  { value: "ground_truth", label: "Ground truth" },
  { value: "metadata", label: "Metadata" },
  { value: "ignore", label: "Ignore" },
];

/** Largest CSV or JSON file read (the server's cap on one write's body). */
const MAX_FILE_BYTES = 64 * 1024 * 1024;

/** Largest JSON Lines file read: a snapshot may be as large as the dataset's 256 MiB of items. */
const MAX_LINES_BYTES = 260 * 1024 * 1024;

/** What an import wrote, for the page to report. */
export interface Imported {
  items: number;
  version: number;
}

/**
 * Imports a CSV, JSON or JSON Lines file into a dataset. The file is read and mapped in
 * the browser (CSV columns get a role each) and checked before anything is written, then
 * sent in batches, each a new version. A Krusta snapshot goes to the snapshot route
 * instead, which takes it only into an empty dataset.
 */
export function ImportPanel({
  datasetId,
  latestVersion,
  itemCount,
  onClose,
  onImported,
}: {
  datasetId: string;
  /** `null` while the dataset has no version. */
  latestVersion: number | null;
  itemCount: number;
  onClose: () => void;
  onImported: (imported: Imported) => void;
}) {
  const [file, setFile] = useState<ParsedFile | null>(null);
  const [roles, setRoles] = useState<ColumnRole[]>([]);
  const [readError, setReadError] = useState<unknown>(null);
  const [done, setDone] = useState(0);
  // Counts file picks, so a slow read of an earlier file never replaces a later one.
  const picks = useRef(0);
  const queryClient = useQueryClient();

  // The items the file gives under the chosen roles, or why it gives none.
  const { rows, mapError } = useMemo((): { rows: ImportRow[] | null; mapError: unknown } => {
    if (file === null || file.kind === "snapshot") return { rows: null, mapError: null };
    try {
      const rows = file.kind === "csv" ? csvItems(file, roles) : file.rows;
      checkRows(rows, itemCount);
      return { rows, mapError: null };
    } catch (err) {
      return { rows: null, mapError: err };
    }
  }, [file, roles, itemCount]);

  const send = useMutation({
    mutationFn: async (picked: ParsedFile): Promise<Imported> => {
      if (picked.kind === "snapshot") {
        const { version } = await importDatasetSnapshot(datasetId, picked.text);
        return { items: picked.items, version };
      }
      const items = (rows ?? []).map((r) => r.item);
      const version = await importItems(
        (write) => writeDatasetItems(datasetId, write),
        items,
        latestVersion ?? 0,
        (n) => {
          setDone(n);
        },
      );
      return { items: items.length, version };
    },
    // Earlier batches stay even when a later one fails: refresh either way.
    onSettled: () => queryClient.invalidateQueries({ queryKey: DATASETS_KEY }),
    onSuccess: onImported,
  });

  const choose = async (picked: File | undefined) => {
    const pick = ++picks.current;
    setFile(null);
    setReadError(null);
    setDone(0);
    send.reset();
    if (picked === undefined) return;
    try {
      const lines = /\.(jsonl|ndjson)$/i.test(picked.name);
      if (picked.size > (lines ? MAX_LINES_BYTES : MAX_FILE_BYTES)) {
        throw new Error(`The file is larger than ${lines ? 260 : 64} MiB.`);
      }
      const text = await picked.text();
      if (pick !== picks.current) return;
      const parsed = parseFile(picked.name, text, datasetId);
      setFile(parsed);
      setRoles(parsed.kind === "csv" ? parsed.header.map(guessRole) : []);
    } catch (err) {
      if (pick === picks.current) setReadError(err);
    }
  };

  const snapshotBlocked = file?.kind === "snapshot" && latestVersion !== null;
  const ready = file !== null && (file.kind === "snapshot" ? !snapshotBlocked : rows !== null);
  const total = file?.kind === "snapshot" ? file.items : (rows?.length ?? 0);
  const partial = send.isError && done > 0;

  return (
    <section aria-label="Import items" className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="font-medium">Import items</h2>
        <Button variant="ghost" size="sm" onClick={onClose} disabled={send.isPending}>
          Close
        </Button>
      </div>
      <p className="text-subtle">
        A CSV file with a header row, a JSON array, or JSON Lines (<code className="font-mono">.jsonl</code>). A JSON
        object with an <code className="font-mono">input</code> key gives its{" "}
        <code className="font-mono">ground_truth</code> (or <code className="font-mono">expected</code>),{" "}
        <code className="font-mono">metadata</code>, scorers and tool mocks; any other value is the input itself. A
        Krusta snapshot imports into an empty dataset as is.
      </p>
      <input
        type="file"
        accept=".csv,.json,.jsonl,.ndjson,text/csv,application/json"
        aria-label="File to import"
        disabled={send.isPending}
        onChange={(e) => {
          const picked = e.target.files?.[0];
          // Cleared so that picking the same file again (after fixing it) reads it again.
          e.target.value = "";
          void choose(picked);
        }}
        className="text-[13px] file:mr-3 file:h-8 file:rounded-lg file:border file:border-input file:bg-surface file:px-3 file:text-foreground"
      />
      {file !== null && <p className="text-xs text-subtle">File: {file.fileName}</p>}
      {readError !== null && <ErrorNotice error={readError} />}
      {file?.kind === "csv" && (
        <div className="flex flex-col gap-2">
          <p className="text-xs text-subtle">
            Map each column. Several input columns make an object input; metadata columns are kept by name.
          </p>
          <div className="grid grid-cols-[repeat(auto-fill,minmax(200px,1fr))] gap-2">
            {file.header.map((name, i) => (
              <label key={name} className="flex flex-col gap-1">
                <span className="truncate font-mono text-xs" title={name}>
                  {name}
                </span>
                <Select
                  value={roles[i] ?? "metadata"}
                  disabled={send.isPending}
                  onChange={(e) => {
                    const role = e.target.value as ColumnRole;
                    setRoles((prev) => prev.map((r, j) => (j === i ? role : r)));
                  }}
                >
                  {ROLES.map((r) => (
                    <option key={r.value} value={r.value}>
                      {r.label}
                    </option>
                  ))}
                </Select>
              </label>
            ))}
          </div>
        </div>
      )}
      {mapError !== null && <ErrorNotice error={mapError} />}
      {snapshotBlocked && (
        <ErrorNotice error={new Error("This is a Krusta snapshot: it imports only into an empty dataset.")} />
      )}
      {ready && (
        <>
          <div className="text-xs text-subtle">
            {file.kind === "snapshot" ? "Snapshot with " : ""}
            {total} {total === 1 ? "item" : "items"} to import
            {rows?.[0] !== undefined && (
              <>
                , first input: <span className="font-mono text-soft">{preview(rows[0].item.input, 80)}</span>
              </>
            )}
          </div>
          {send.isError && <ErrorNotice error={send.error} />}
          {partial && (
            <p className="text-xs text-subtle">
              The first {done} items were saved before the error, each batch as its own version. To import the rest,
              pick a file without those rows: importing this one again would add them twice.
            </p>
          )}
          <div className="flex items-center gap-3">
            <Button
              variant="primary"
              disabled={send.isPending || partial}
              onClick={() => {
                setDone(0);
                send.mutate(file);
              }}
            >
              <Upload aria-hidden />
              {send.isPending
                ? file.kind === "snapshot"
                  ? "Importing…"
                  : `Importing… ${done} / ${total}`
                : "Import"}
            </Button>
          </div>
        </>
      )}
    </section>
  );
}
