import { useInfiniteQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import { Plus } from "lucide-react";
import { useState } from "react";
import { createDataset, listDatasets } from "@/api/client";
import { DATASETS_KEY } from "@/api/queries";
import { ErrorNotice } from "@/components/common";
import { StoreError } from "@/components/store-error";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { Button } from "@/components/ui/button";
import { Input, Textarea } from "@/components/ui/input";
import { relativeTime } from "@/lib/traces";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[46px] border-t border-border px-3";

/** Datasets of the tenant (RFC 0017): named, versioned collections of test cases. */
export function DatasetsPage() {
  const now = useNow(30_000);
  const [creating, setCreating] = useState(false);
  const datasets = useInfiniteQuery({
    queryKey: [...DATASETS_KEY, "list"],
    queryFn: ({ pageParam, signal }) => listDatasets({ limit: 50, cursor: pageParam }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
  });
  const rows = datasets.data?.pages.flatMap((p) => p.items) ?? [];

  return (
    <>
      <TopBar crumbs={<span>Datasets</span>}>
        {datasets.isSuccess && !creating && (
          <Button
            variant="primary"
            onClick={() => {
              setCreating(true);
            }}
          >
            <Plus aria-hidden />
            New dataset
          </Button>
        )}
      </TopBar>
      <PageBody>
        <PageTitle
          title="Datasets"
          subtitle="Versioned test cases for experiments: an input, and what a good answer looks like."
        />
        {creating && (
          <CreateDataset
            onCancel={() => {
              setCreating(false);
            }}
          />
        )}
        {datasets.isPending && <p className="text-subtle">Loading datasets…</p>}
        {datasets.isError && <StoreError error={datasets.error} noun="dataset" />}
        {datasets.isSuccess && rows.length === 0 && !creating && (
          <EmptyState title="No datasets yet.">
            Create one, then import items from a CSV or JSON file, or add them from your code.
          </EmptyState>
        )}
        {rows.length > 0 && (
          <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[640px] border-collapse">
                <thead>
                  <tr className="bg-[#121214]">
                    <th className={cn(th, "text-left")}>Name</th>
                    <th className={cn(th, "text-right")}>Items</th>
                    <th className={cn(th, "text-right")}>Version</th>
                    <th className={cn(th, "text-right")}>Updated</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((d) => (
                    <tr key={d.id} className="hover:bg-accent/50">
                      <td className={td}>
                        <Link
                          to="/datasets/$datasetId"
                          params={{ datasetId: d.id }}
                          className="font-medium hover:text-ember-soft"
                        >
                          {d.name}
                        </Link>
                        {d.description && <div className="truncate text-xs text-subtle">{d.description}</div>}
                      </td>
                      <td className={cn(td, "text-right font-mono text-xs")}>{d.item_count}</td>
                      <td className={cn(td, "text-right font-mono text-xs text-muted-foreground")}>
                        {d.latest_version == null ? "—" : `v${d.latest_version}`}
                      </td>
                      <td className={cn(td, "text-right text-xs whitespace-nowrap text-muted-foreground")}>
                        {relativeTime(d.updated_at, now)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
        {datasets.hasNextPage && (
          <Button
            className="self-center"
            disabled={datasets.isFetchingNextPage}
            onClick={() => {
              void datasets.fetchNextPage();
            }}
          >
            {datasets.isFetchingNextPage ? "Loading…" : "Load more"}
          </Button>
        )}
      </PageBody>
    </>
  );
}

/** Whether `name` is a dataset name the server takes (`DatasetName`). */
function validName(name: string): boolean {
  return /^[A-Za-z0-9_-]{1,64}$/.test(name);
}

/** The form that creates a dataset, then opens it. */
function CreateDataset({ onCancel }: { onCancel: () => void }) {
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const create = useMutation({
    mutationFn: () =>
      createDataset({ name: name.trim(), ...(description.trim() === "" ? {} : { description: description.trim() }) }),
    onSuccess: async (dataset) => {
      await queryClient.invalidateQueries({ queryKey: DATASETS_KEY });
      await navigate({ to: "/datasets/$datasetId", params: { datasetId: dataset.id } });
    },
  });
  return (
    <form
      className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4"
      onSubmit={(e) => {
        e.preventDefault();
        create.mutate();
      }}
    >
      <label className="flex flex-col gap-1.5">
        <span className="text-xs text-subtle">Name</span>
        <Input
          required
          autoFocus
          maxLength={64}
          pattern="[A-Za-z0-9_\-]+"
          aria-describedby="dataset-name-hint"
          value={name}
          placeholder="support-faq"
          onChange={(e) => {
            setName(e.target.value);
          }}
        />
        <span id="dataset-name-hint" className="text-xs text-subtle">
          Up to 64 letters, digits, <code className="font-mono">-</code> and <code className="font-mono">_</code>.
        </span>
      </label>
      <label className="flex flex-col gap-1.5">
        <span className="text-xs text-subtle">Description (optional)</span>
        <Textarea
          rows={2}
          maxLength={4096}
          value={description}
          onChange={(e) => {
            setDescription(e.target.value);
          }}
        />
      </label>
      {create.isError && <ErrorNotice error={create.error} />}
      <div className="flex gap-2">
        <Button type="submit" variant="primary" disabled={!validName(name.trim()) || create.isPending}>
          {create.isPending ? "Creating…" : "Create dataset"}
        </Button>
        <Button type="button" variant="ghost" onClick={onCancel}>
          Cancel
        </Button>
      </div>
    </form>
  );
}
