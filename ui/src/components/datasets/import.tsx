import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Upload } from "lucide-react";
import { useMemo, useState } from "react";
import { writeDatasetItems } from "@/api/client";
import { DATASETS_KEY } from "@/api/queries";
import type { NewItem } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/input";
import {
  csvItems,
  guessRole,
  importItems,
  parseFile,
  preview,
  type ColumnRole,
  type ParsedFile,
} from "@/lib/dataset-import";

const ROLES: { value: ColumnRole; label: string }[] = [
  { value: "input", label: "Input" },
  { value: "ground_truth", label: "Ground truth" },
  { value: "metadata", label: "Metadata" },
  { value: "ignore", label: "Ignore" },
];

/** Largest file read in the browser. */
const MAX_FILE_BYTES = 64 * 1024 * 1024;

/**
 * Imports a CSV, JSON or JSON Lines file into a dataset. The file is read and mapped in
 * the browser (CSV columns get a role each), then sent in writes of 1000 items; each write
 * is a new version.
 */
export function ImportPanel({
  datasetId,
  latestVersion,
  onClose,
}: {
  datasetId: string;
  latestVersion: number;
  onClose: () => void;
}) {
  const [file, setFile] = useState<ParsedFile | null>(null);
  const [roles, setRoles] = useState<ColumnRole[]>([]);
  const [readError, setReadError] = useState<unknown>(null);
  const [done, setDone] = useState(0);
  const queryClient = useQueryClient();

  // The items the file gives under the chosen roles, or why it gives none.
  const { items, mapError } = useMemo((): { items: NewItem[] | null; mapError: unknown } => {
    if (file === null) return { items: null, mapError: null };
    try {
      return { items: file.kind === "csv" ? csvItems(file, roles) : file.items, mapError: null };
    } catch (err) {
      return { items: null, mapError: err };
    }
  }, [file, roles]);

  const send = useMutation({
    mutationFn: (all: NewItem[]) =>
      importItems((write) => writeDatasetItems(datasetId, write), all, latestVersion, (n) => {
        setDone(n);
      }),
    // Earlier writes stay even when a later one fails: refresh either way.
    onSettled: () => queryClient.invalidateQueries({ queryKey: DATASETS_KEY }),
    onSuccess: onClose,
  });

  const choose = async (picked: File | undefined) => {
    setFile(null);
    setReadError(null);
    send.reset();
    if (picked === undefined) return;
    try {
      if (picked.size > MAX_FILE_BYTES) throw new Error("The file is larger than 64 MiB.");
      const parsed = parseFile(picked.name, await picked.text());
      setFile(parsed);
      setRoles(parsed.kind === "csv" ? parsed.header.map(guessRole) : []);
    } catch (err) {
      setReadError(err);
    }
  };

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
        <code className="font-mono">ground_truth</code> (or <code className="font-mono">expected</code>) and{" "}
        <code className="font-mono">metadata</code>; any other value is the input itself.
      </p>
      <input
        type="file"
        accept=".csv,.json,.jsonl,.ndjson,text/csv,application/json"
        aria-label="File to import"
        disabled={send.isPending}
        onChange={(e) => {
          void choose(e.target.files?.[0]);
        }}
        className="text-[13px] file:mr-3 file:h-8 file:rounded-lg file:border file:border-input file:bg-surface file:px-3 file:text-foreground"
      />
      {readError !== null && <ErrorNotice error={readError} />}
      {file?.kind === "csv" && (
        <div className="flex flex-col gap-2">
          <p className="text-xs text-subtle">
            Map each column. Several input columns make an object input; metadata columns are kept by name.
          </p>
          <div className="grid grid-cols-[repeat(auto-fill,minmax(200px,1fr))] gap-2">
            {file.header.map((name, i) => (
              <label key={`${i}-${name}`} className="flex flex-col gap-1">
                <span className="truncate font-mono text-xs" title={name}>
                  {name || `column ${i + 1}`}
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
      {items !== null && (
        <>
          <div className="text-xs text-subtle">
            {items.length} {items.length === 1 ? "item" : "items"} to import
            {items[0] !== undefined && (
              <>
                , first input: <span className="font-mono text-soft">{preview(items[0].input, 80)}</span>
              </>
            )}
          </div>
          {send.isError && <ErrorNotice error={send.error} />}
          {send.isError && done > 0 && (
            <p className="text-xs text-subtle">
              The first {done} items were saved before the error, each batch as its own version.
            </p>
          )}
          <div className="flex items-center gap-3">
            <Button
              variant="primary"
              disabled={items.length === 0 || send.isPending || (send.isError && done > 0)}
              onClick={() => {
                setDone(0);
                send.mutate(items);
              }}
            >
              <Upload aria-hidden />
              {send.isPending ? `Importing… ${done} / ${items.length}` : "Import"}
            </Button>
          </div>
        </>
      )}
    </section>
  );
}
