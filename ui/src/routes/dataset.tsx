import { useInfiniteQuery, useQuery } from "@tanstack/react-query";
import {
  Link,
  useNavigate,
  useParams,
  useSearch,
} from "@tanstack/react-router";
import { ChevronDown, ChevronRight, Search, Upload } from "lucide-react";
import { Fragment, useState } from "react";
import {
  deleteDataset,
  getDataset,
  listDatasetItems,
  listDatasetVersions,
} from "@/api/client";
import { DATASETS_KEY } from "@/api/queries";
import type { DatasetItem, ItemSource } from "@/api/types";
import { ErrorNotice, Json } from "@/components/common";
import { type Imported, ImportPanel } from "@/components/datasets/import";
import { StoreError } from "@/components/store-error";
import {
  CrumbSep,
  EmptyState,
  PageBody,
  PageTitle,
  TopBar,
} from "@/components/page";
import { StatCard } from "@/components/traces/parts";
import { Badge } from "@/components/ui/badge";
import { DeleteRecord } from "@/components/delete-record";
import { Button } from "@/components/ui/button";
import { Select } from "@/components/ui/input";
import { preview } from "@/lib/dataset-import";
import { firstChars } from "@/lib/dataset-search";
import { cn } from "@/lib/utils";

const PAGE_SIZE = 50;

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[42px] border-t border-border px-3";

const dateFormat = new Intl.DateTimeFormat(undefined, {
  year: "numeric",
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
});

/** One dataset: its items at a chosen version, search, import and delete. */
export function DatasetPage() {
  const { datasetId } = useParams({ from: "/datasets/$datasetId" });
  // Keyed by the dataset, so nothing typed on one dataset's page carries over to another.
  return <DatasetView key={datasetId} datasetId={datasetId} />;
}

function DatasetView({ datasetId }: { datasetId: string }) {
  // The version and search live in the URL, so a filtered view can be linked and reloaded.
  const { version, q } = useSearch({ from: "/datasets/$datasetId" });
  const navigate = useNavigate({ from: "/datasets/$datasetId" });
  const [search, setSearch] = useState(q ?? "");
  const [importing, setImporting] = useState(false);
  const [imported, setImported] = useState<Imported | null>(null);
  // Sets the given filters (`undefined` clears one) and keeps the others.
  const setFilter = (next: {
    version?: number | undefined;
    q?: string | undefined;
  }) => {
    void navigate({
      search: (prev) => {
        const merged = { ...prev, ...next };
        return {
          ...(merged.version === undefined ? {} : { version: merged.version }),
          ...(merged.q === undefined ? {} : { q: merged.q }),
        };
      },
      replace: true,
    });
  };

  const dataset = useQuery({
    queryKey: [...DATASETS_KEY, "get", datasetId],
    queryFn: ({ signal }) => getDataset(datasetId, signal),
  });
  const versions = useInfiniteQuery({
    queryKey: [...DATASETS_KEY, "versions", datasetId],
    queryFn: ({ pageParam, signal }) =>
      listDatasetVersions(datasetId, { limit: 100, cursor: pageParam }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    enabled: dataset.isSuccess,
  });
  const items = useInfiniteQuery({
    queryKey: [...DATASETS_KEY, "items", datasetId, version ?? null, q ?? null],
    queryFn: ({ pageParam, signal }) =>
      listDatasetItems(
        datasetId,
        { version, q, limit: PAGE_SIZE, cursor: pageParam },
        signal,
      ),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
    enabled: dataset.isSuccess && dataset.data.latest_version != null,
  });
  const rows = items.data?.pages.flatMap((p) => p.items) ?? [];
  const name = dataset.data?.name ?? datasetId;
  const latest = dataset.data?.latest_version ?? null;

  return (
    <>
      <TopBar
        crumbs={
          <>
            <Link to="/datasets" className="hover:text-foreground">
              Datasets
            </Link>
            <CrumbSep />
            <span className="truncate">{name}</span>
          </>
        }
      >
        {dataset.isSuccess && (
          <DeleteDataset datasetId={datasetId} name={name} />
        )}
      </TopBar>
      <PageBody>
        {dataset.isPending && <p className="text-subtle">Loading dataset…</p>}
        {dataset.isError && <StoreError error={dataset.error} noun="dataset" />}
        {dataset.isSuccess && (
          <>
            <PageTitle
              title={dataset.data.name}
              subtitle={dataset.data.description}
            >
              {!importing && (
                <Button
                  variant="primary"
                  onClick={() => {
                    setImporting(true);
                    setImported(null);
                  }}
                >
                  <Upload aria-hidden />
                  Import
                </Button>
              )}
            </PageTitle>
            <div className="grid grid-cols-[repeat(auto-fill,minmax(200px,1fr))] gap-3">
              <StatCard
                label="Items (latest)"
                value={dataset.data.item_count}
              />
              <StatCard
                label="Latest version"
                value={latest === null ? "—" : `v${latest}`}
              />
              <StatCard
                label="Dataset id"
                value={
                  <span className="font-mono text-xs break-all">
                    {datasetId}
                  </span>
                }
              />
            </div>
            {importing && (
              <ImportPanel
                datasetId={datasetId}
                latestVersion={latest}
                itemCount={dataset.data.item_count}
                onClose={() => {
                  setImporting(false);
                }}
                onImported={(result) => {
                  setImporting(false);
                  setImported(result);
                  setFilter({ version: undefined });
                }}
              />
            )}
            {imported !== null && !importing && (
              <div
                role="status"
                className="flex items-center justify-between gap-3 rounded-xl border border-ok/35 bg-ok/10 px-4 py-2.5"
              >
                <span>
                  Imported {imported.items}{" "}
                  {imported.items === 1 ? "item" : "items"}, now at v
                  {imported.version}.
                </span>
                <Button
                  variant="ghost"
                  size="sm"
                  onClick={() => {
                    setImported(null);
                  }}
                >
                  Dismiss
                </Button>
              </div>
            )}
            {latest === null ? (
              !importing && (
                <EmptyState title="This dataset has no items yet.">
                  Import a CSV or JSON file, or add items from your code with{" "}
                  <code className="font-mono">DatasetStore::write_items</code>.
                </EmptyState>
              )
            ) : (
              <>
                <div className="flex flex-wrap items-center gap-2">
                  <label className="flex items-center gap-2">
                    <span className="text-xs text-subtle">Version</span>
                    <Select
                      className="w-auto"
                      value={version ?? ""}
                      onChange={(e) => {
                        setFilter({
                          version:
                            e.target.value === ""
                              ? undefined
                              : Number(e.target.value),
                        });
                      }}
                    >
                      <option value="">Latest (v{latest})</option>
                      {versions.data?.pages
                        .flatMap((p) => p.items)
                        .filter((v) => v.version !== latest)
                        .map((v) => (
                          <option key={v.version} value={v.version}>
                            v{v.version} · {dateFormat.format(v.created_at)} ·{" "}
                            {v.changed} changed
                          </option>
                        ))}
                      {/* A linked version not loaded yet still shows as selected. */}
                      {version !== undefined &&
                        version !== latest &&
                        !versions.data?.pages.some((p) =>
                          p.items.some((v) => v.version === version),
                        ) && <option value={version}>v{version}</option>}
                    </Select>
                  </label>
                  {versions.hasNextPage && (
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={versions.isFetchingNextPage}
                      onClick={() => {
                        void versions.fetchNextPage();
                      }}
                    >
                      {versions.isFetchingNextPage
                        ? "Loading…"
                        : "Older versions"}
                    </Button>
                  )}
                  <form
                    className="relative inline-flex flex-[0_1_300px] items-center"
                    onSubmit={(e) => {
                      e.preventDefault();
                      const text = search.trim();
                      setFilter({
                        q: text === "" ? undefined : firstChars(text, 200),
                      });
                    }}
                  >
                    <Search
                      className="pointer-events-none absolute left-2.5 size-3.5 text-subtle"
                      aria-hidden
                    />
                    <input
                      type="search"
                      aria-label="Search items"
                      placeholder="Search items (Enter)"
                      maxLength={200}
                      value={search}
                      onChange={(e) => {
                        setSearch(e.target.value);
                        if (e.target.value === "") setFilter({ q: undefined });
                      }}
                      className="h-8 w-full rounded-lg border border-input bg-surface pr-2.5 pl-8 text-[13px] text-foreground placeholder:text-subtle focus:border-ring focus:outline-none"
                    />
                  </form>
                </div>
                {items.isPending && (
                  <p className="text-subtle">Loading items…</p>
                )}
                {items.isError && <ErrorNotice error={items.error} />}
                {items.isSuccess && rows.length === 0 && (
                  <EmptyState
                    title={
                      q === undefined
                        ? "No items in this version."
                        : "No item matches the search."
                    }
                  />
                )}
                {rows.length > 0 && <ItemTable items={rows} />}
                {items.hasNextPage && (
                  <Button
                    className="self-center"
                    disabled={items.isFetchingNextPage}
                    onClick={() => {
                      void items.fetchNextPage();
                    }}
                  >
                    {items.isFetchingNextPage ? "Loading…" : "Load more"}
                  </Button>
                )}
              </>
            )}
          </>
        )}
      </PageBody>
    </>
  );
}

/** Where an item came from, in a few words. */
function sourceLabel(source: ItemSource): string {
  switch (source.type) {
    case "manual":
      return "manual";
    case "trace":
      return "trace";
    case "import":
      return "file_name" in source && typeof source.file_name === "string"
        ? source.file_name
        : "import";
    default:
      return source.type;
  }
}

/** The items, each row opening to its full input, ground truth and metadata. */
function ItemTable({ items }: { items: DatasetItem[] }) {
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  const toggle = (id: string) => {
    setOpen((prev) => {
      const next = new Set(prev);
      if (!next.delete(id)) next.add(id);
      return next;
    });
  };
  return (
    <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
      <div className="overflow-x-auto">
        <table className="w-full min-w-[760px] table-fixed border-collapse">
          <thead>
            <tr className="bg-[#121214]">
              <th className={cn(th, "w-[220px] text-left")}>Item</th>
              <th className={cn(th, "text-left")}>Input</th>
              <th className={cn(th, "text-left")}>Ground truth</th>
              <th className={cn(th, "w-[150px] text-left")}>Source</th>
              <th className={cn(th, "w-[70px] text-right")}>Version</th>
            </tr>
          </thead>
          <tbody>
            {items.map((item) => {
              const expanded = open.has(item.id);
              return (
                <Fragment key={item.id}>
                  <tr className="hover:bg-accent/50">
                    <td className={td}>
                      <button
                        type="button"
                        aria-expanded={expanded}
                        aria-label={`${expanded ? "Hide" : "Show"} item ${item.id}`}
                        onClick={() => {
                          toggle(item.id);
                        }}
                        className="flex w-full items-center gap-1.5 text-left font-mono text-xs hover:text-ember-soft"
                      >
                        {expanded ? (
                          <ChevronDown
                            className="size-3.5 shrink-0"
                            aria-hidden
                          />
                        ) : (
                          <ChevronRight
                            className="size-3.5 shrink-0"
                            aria-hidden
                          />
                        )}
                        <span className="truncate">{item.id}</span>
                      </button>
                    </td>
                    <td
                      className={cn(td, "truncate font-mono text-xs text-soft")}
                    >
                      {preview(item.input)}
                    </td>
                    <td
                      className={cn(
                        td,
                        "truncate font-mono text-xs text-muted-foreground",
                      )}
                    >
                      {item.ground_truth == null
                        ? "—"
                        : preview(item.ground_truth)}
                    </td>
                    <td className={cn(td, "truncate")}>
                      <Badge
                        tone={item.source.type === "trace" ? "info" : "muted"}
                      >
                        {sourceLabel(item.source)}
                      </Badge>
                    </td>
                    <td
                      className={cn(
                        td,
                        "text-right font-mono text-xs text-muted-foreground",
                      )}
                    >
                      v{item.version}
                    </td>
                  </tr>
                  {expanded && (
                    <tr>
                      <td
                        colSpan={5}
                        className="border-t border-border bg-background/40 px-3 py-3"
                      >
                        <div className="grid gap-3 md:grid-cols-2">
                          <ItemField label="Input" value={item.input} />
                          <ItemField
                            label="Ground truth"
                            value={item.ground_truth}
                          />
                          <ItemField label="Metadata" value={item.metadata} />
                          {item.source.type === "trace" &&
                            "trace_id" in item.source && (
                              <div className="flex flex-col gap-1">
                                <span className="text-xs text-subtle">
                                  Source trace
                                </span>
                                <Link
                                  to="/traces/$traceId"
                                  params={{ traceId: item.source.trace_id }}
                                  className="font-mono text-xs text-ember-soft hover:text-[#ffb380]"
                                >
                                  {item.source.trace_id}
                                </Link>
                              </div>
                            )}
                        </div>
                      </td>
                    </tr>
                  )}
                </Fragment>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function ItemField({ label, value }: { label: string; value: unknown }) {
  if (value === undefined || value === null) return null;
  return (
    <div className="flex min-w-0 flex-col gap-1">
      <span className="text-xs text-subtle">{label}</span>
      <Json value={value} />
    </div>
  );
}

/** Delete with an inline confirmation (no browser dialog), then back to the list. */
function DeleteDataset({
  datasetId,
  name,
}: {
  datasetId: string;
  name: string;
}) {
  return (
    <DeleteRecord
      id={datasetId}
      queryKey={DATASETS_KEY}
      listPath="/datasets"
      question={`Delete ${name} and every version?`}
      remove={() => deleteDataset(datasetId)}
    />
  );
}
