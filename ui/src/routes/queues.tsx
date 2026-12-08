import { useInfiniteQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "@tanstack/react-router";
import { Plus } from "lucide-react";
import { useState } from "react";
import { createQueue, listQueues } from "@/api/client";
import { QUEUES_KEY } from "@/api/queries";
import { ErrorNotice } from "@/components/common";
import { EmptyState, PageBody, PageTitle, TopBar } from "@/components/page";
import { RubricBuilder } from "@/components/queues/rubric-builder";
import { StoreError } from "@/components/store-error";
import { Chip } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input, Textarea } from "@/components/ui/input";
import { buildRubric, emptyField, MAX_TEXT_CHARS, type DraftField } from "@/lib/rubric";
import { relativeTime } from "@/lib/traces";
import { useNow } from "@/lib/use-now";
import { cn } from "@/lib/utils";

const th = "h-[38px] px-3 text-xs font-medium whitespace-nowrap text-subtle";
const td = "h-[50px] border-t border-border px-3";

/** Annotation queues (RFC 0017): traces for people to review with a rubric. */
export function QueuesPage() {
  const now = useNow(30_000);
  const [creating, setCreating] = useState(false);
  const queues = useInfiniteQuery({
    queryKey: [...QUEUES_KEY, "list"],
    queryFn: ({ pageParam, signal }) => listQueues({ limit: 50, cursor: pageParam }, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.next_cursor,
  });
  const rows = queues.data?.pages.flatMap((p) => p.items) ?? [];

  return (
    <>
      <TopBar crumbs={<span>Annotation queues</span>}>
        {queues.isSuccess && !creating && (
          <Button
            variant="primary"
            onClick={() => {
              setCreating(true);
            }}
          >
            <Plus aria-hidden />
            New queue
          </Button>
        )}
      </TopBar>
      <PageBody>
        <PageTitle
          title="Annotation queues"
          subtitle="Traces for people to review. Each answer to the rubric is saved as a score on the trace."
        />
        {creating && (
          <CreateQueue
            onCancel={() => {
              setCreating(false);
            }}
          />
        )}
        {queues.isPending && <p className="text-subtle">Loading queues…</p>}
        {queues.isError && <StoreError error={queues.error} noun="queue" />}
        {queues.isSuccess && rows.length === 0 && !creating && (
          <EmptyState title="No annotation queues yet.">
            Create one with a rubric, then add the traces people should review.
          </EmptyState>
        )}
        {rows.length > 0 && (
          <div className="overflow-hidden rounded-xl border border-border bg-sidebar">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[640px] border-collapse">
                <thead>
                  <tr className="bg-[#121214]">
                    <th className={cn(th, "text-left")}>Name</th>
                    <th className={cn(th, "text-left")}>Rubric</th>
                    <th className={cn(th, "text-right")}>Created</th>
                  </tr>
                </thead>
                <tbody>
                  {rows.map((q) => (
                    <tr key={q.id} className="hover:bg-accent/50">
                      <td className={td}>
                        <Link
                          to="/annotation-queues/$queueId"
                          params={{ queueId: q.id }}
                          className="font-medium hover:text-ember-soft"
                        >
                          {q.name}
                        </Link>
                        {q.description && <div className="truncate text-xs text-subtle">{q.description}</div>}
                      </td>
                      <td className={td}>
                        <div className="flex flex-wrap gap-1">
                          {q.rubric.map((f) => (
                            <Chip key={f.name}>{f.name}</Chip>
                          ))}
                        </div>
                      </td>
                      <td className={cn(td, "text-right text-xs whitespace-nowrap text-muted-foreground")}>
                        {relativeTime(q.created_at, now)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )}
        {queues.hasNextPage && (
          <Button
            className="self-center"
            disabled={queues.isFetchingNextPage}
            onClick={() => {
              void queues.fetchNextPage();
            }}
          >
            {queues.isFetchingNextPage ? "Loading…" : "Load more"}
          </Button>
        )}
      </PageBody>
    </>
  );
}

/** The form that creates a queue with its rubric, then opens it. */
function CreateQueue({ onCancel }: { onCancel: () => void }) {
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [fields, setFields] = useState<DraftField[]>([emptyField()]);
  const [problem, setProblem] = useState<string | null>(null);
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const create = useMutation({
    mutationFn: createQueue,
    onSuccess: async (queue) => {
      await queryClient.invalidateQueries({ queryKey: [...QUEUES_KEY, "list"] });
      await navigate({ to: "/annotation-queues/$queueId", params: { queueId: queue.id } });
    },
  });
  return (
    <form
      className="flex flex-col gap-3 rounded-xl border border-border bg-card p-4"
      onSubmit={(e) => {
        e.preventDefault();
        const built = buildRubric(fields);
        if ("error" in built) {
          setProblem(built.error);
          return;
        }
        setProblem(null);
        const text = description.trim();
        create.mutate({ name: name.trim(), rubric: built.rubric, ...(text === "" ? {} : { description: text }) });
      }}
    >
      <label className="flex flex-col gap-1.5">
        <span className="text-xs text-subtle">Name</span>
        <Input
          required
          autoFocus
          maxLength={200}
          value={name}
          placeholder="Support answers, week 12"
          onChange={(e) => {
            setName(e.target.value);
          }}
        />
      </label>
      <label className="flex flex-col gap-1.5">
        <span className="text-xs text-subtle">Description (optional)</span>
        <Textarea
          rows={2}
          maxLength={MAX_TEXT_CHARS}
          value={description}
          onChange={(e) => {
            setDescription(e.target.value);
          }}
        />
      </label>
      <RubricBuilder fields={fields} onChange={setFields} disabled={create.isPending} />
      {problem !== null && <ErrorNotice error={new Error(problem)} />}
      {create.isError && <ErrorNotice error={create.error} />}
      <div className="flex gap-2">
        <Button type="submit" variant="primary" disabled={name.trim() === "" || create.isPending}>
          {create.isPending ? "Creating…" : "Create queue"}
        </Button>
        <Button type="button" variant="ghost" onClick={onCancel}>
          Cancel
        </Button>
      </div>
    </form>
  );
}
