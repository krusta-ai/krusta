import {
  useMutation,
  useQueryClient,
  type QueryKey,
} from "@tanstack/react-query";
import { useNavigate } from "@tanstack/react-router";
import { Trash2 } from "lucide-react";
import { useState, type ReactNode } from "react";
import { Button } from "@/components/ui/button";
import { dropFromLists, forgetRecord } from "@/lib/delete-record";

/** What `DeleteRecord` deletes and where it goes after. */
interface DeleteRecordProps {
  /** The record's id. */
  id: string;
  /** The query key prefix of its kind, such as `EXPERIMENTS_KEY`. */
  queryKey: QueryKey;
  /** The list page to open once it is deleted. */
  listPath: "/datasets" | "/experiments" | "/annotation-queues";
  /** What the confirmation asks, such as "Delete this queue and its entries?". */
  question: ReactNode;
  /** Deletes the record on the server. */
  remove: () => Promise<unknown>;
  /** Shown next to the Delete button while not confirming, such as a Cancel run button. */
  children?: ReactNode;
}

/**
 * A Delete button that asks first. Once the server deletes the record, it leaves every
 * cached list, the page goes to `listPath`, and every cached query that names the record
 * is dropped so none refetches into a 404.
 */
export function DeleteRecord({
  id,
  queryKey,
  listPath,
  question,
  remove,
  children,
}: DeleteRecordProps) {
  const [confirming, setConfirming] = useState(false);
  const queryClient = useQueryClient();
  const navigate = useNavigate();
  const mutation = useMutation({
    mutationFn: remove,
    onSuccess: async () => {
      dropFromLists(queryClient, queryKey, id);
      await navigate({ to: listPath });
      await forgetRecord(queryClient, queryKey, id);
    },
  });
  if (!confirming) {
    return (
      <div className="flex items-center gap-2">
        {children}
        <Button
          variant="ghost"
          onClick={() => {
            setConfirming(true);
          }}
        >
          <Trash2 aria-hidden />
          Delete
        </Button>
      </div>
    );
  }
  return (
    <div
      className="flex flex-wrap items-center gap-2"
      role="group"
      aria-label="Confirm delete"
    >
      <span className="text-xs text-subtle">{question}</span>
      <Button
        variant="destructive"
        size="sm"
        disabled={mutation.isPending}
        onClick={() => {
          mutation.mutate();
        }}
      >
        {mutation.isPending ? "Deleting…" : "Delete"}
      </Button>
      <Button
        variant="ghost"
        size="sm"
        disabled={mutation.isPending}
        onClick={() => {
          setConfirming(false);
          mutation.reset();
        }}
      >
        Cancel
      </Button>
      {mutation.isError && (
        <span className="text-xs text-error">{mutation.error.message}</span>
      )}
    </div>
  );
}
