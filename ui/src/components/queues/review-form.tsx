import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { reviewQueueEntry } from "@/api/client";
import type { QueueEntry, RubricField } from "@/api/types";
import { ErrorNotice } from "@/components/common";
import { Button } from "@/components/ui/button";
import { Input, Textarea } from "@/components/ui/input";
import { buildAnswers, type DraftAnswer, isKnownKind, MAX_TEXT_CHARS } from "@/lib/rubric";
import { cn } from "@/lib/utils";

const choice =
  "h-8 rounded-lg border border-input bg-surface px-3 text-[13px] text-soft hover:bg-accent data-[on=true]:border-ember data-[on=true]:bg-primary/15 data-[on=true]:text-foreground";

/**
 * The rubric of a queue as a form for one entry. Sending it writes one score per answer
 * (a second review by the same reviewer replaces the first) and marks the entry reviewed.
 */
export function ReviewForm({
  queueId,
  rubric,
  entry,
  onReviewed,
}: {
  queueId: string;
  rubric: RubricField[];
  entry: QueueEntry;
  onReviewed: (entry: QueueEntry) => void;
}) {
  const [answers, setAnswers] = useState<Record<string, DraftAnswer>>({});
  const [comments, setComments] = useState<Record<string, string>>({});
  const [problem, setProblem] = useState<string | null>(null);
  const review = useMutation({
    mutationFn: (built: Parameters<typeof reviewQueueEntry>[2]) => reviewQueueEntry(queueId, entry.trace_id, built),
    onSuccess: onReviewed,
  });
  const blocked = rubric.some((f) => f.required === true && !isKnownKind(f.kind));
  const set = (field: string, value: DraftAnswer) => {
    review.reset();
    setAnswers((prev) => ({ ...prev, [field]: value }));
  };

  return (
    <form
      className="flex flex-col gap-4"
      onSubmit={(e) => {
        e.preventDefault();
        const built = buildAnswers(rubric, answers, comments);
        if ("error" in built) {
          setProblem(built.error);
          return;
        }
        setProblem(null);
        review.mutate(built.answers);
      }}
    >
      {rubric.map((field) => {
        const kind = field.kind;
        const value = answers[field.name];
        const labelId = `field-${field.name}`;
        return (
          <div key={field.name} role="group" aria-labelledby={labelId} className="flex flex-col gap-1.5">
            <div id={labelId} className="flex items-baseline gap-2">
              <span className="font-medium">{field.name}</span>
              {field.required && <span className="text-xs text-ember-soft">required</span>}
              {field.direction === "lower_is_better" && <span className="text-xs text-subtle">lower is better</span>}
            </div>
            {field.description && <p className="text-xs text-subtle">{field.description}</p>}
            {kind.type === "boolean" && (
              <div className="flex gap-2">
                {[true, false].map((v) => (
                  <button
                    key={String(v)}
                    type="button"
                    data-on={value === v}
                    aria-pressed={value === v}
                    className={choice}
                    onClick={() => {
                      set(field.name, value === v ? undefined : v);
                    }}
                  >
                    {v ? "Yes" : "No"}
                  </button>
                ))}
              </div>
            )}
            {kind.type === "scale" && "min" in kind && (
              <ScaleInput
                min={kind.min}
                max={kind.max}
                value={typeof value === "string" ? value : ""}
                label={field.name}
                onChange={(v) => {
                  set(field.name, v);
                }}
              />
            )}
            {kind.type === "label" && "options" in kind && (
              <div className="flex flex-wrap gap-2">
                {kind.options.map((o) => (
                  <button
                    key={o}
                    type="button"
                    data-on={value === o}
                    aria-pressed={value === o}
                    className={choice}
                    onClick={() => {
                      set(field.name, value === o ? undefined : o);
                    }}
                  >
                    {o}
                  </button>
                ))}
              </div>
            )}
            {kind.type === "text" && (
              <Textarea
                rows={3}
                maxLength={MAX_TEXT_CHARS}
                aria-label={field.name}
                value={typeof value === "string" ? value : ""}
                onChange={(e) => {
                  set(field.name, e.target.value);
                }}
              />
            )}
            {!isKnownKind(kind) && (
              <p className="text-xs text-subtle">This kind of field ({kind.type}) cannot be answered in this Studio.</p>
            )}
            {kind.type !== "text" && value !== undefined && (
              <Input
                placeholder="Note (optional)"
                aria-label={`Note on ${field.name}`}
                maxLength={MAX_TEXT_CHARS}
                value={comments[field.name] ?? ""}
                onChange={(e) => {
                  review.reset();
                  setComments((prev) => ({ ...prev, [field.name]: e.target.value }));
                }}
              />
            )}
          </div>
        );
      })}
      {problem !== null && <ErrorNotice error={new Error(problem)} />}
      {review.isError && <ErrorNotice error={review.error} />}
      {blocked && (
        <p className="text-xs text-subtle">
          A required field of this queue cannot be answered in this Studio: review it through the API.
        </p>
      )}
      <div className="flex items-center gap-3">
        <Button type="submit" variant="primary" disabled={review.isPending || blocked}>
          {review.isPending ? "Saving…" : entry.status === "reviewed" ? "Save new review" : "Submit review"}
        </Button>
        {review.isSuccess ? (
          <span role="status" className="text-xs text-ok">
            Saved.
          </span>
        ) : (
          entry.status === "reviewed" && (
            <span className="text-xs text-subtle">A new review replaces your earlier answers.</span>
          )
        )}
      </div>
    </form>
  );
}

/** A number on a scale: buttons for a short integer scale, a number input otherwise. */
function ScaleInput({
  min,
  max,
  value,
  label,
  onChange,
}: {
  min: number;
  max: number;
  value: string;
  label: string;
  onChange: (value: string | undefined) => void;
}) {
  const steps = Number.isInteger(min) && Number.isInteger(max) && max - min <= 10;
  if (steps) {
    return (
      <div className="flex flex-wrap gap-1.5">
        {Array.from({ length: max - min + 1 }, (_, i) => String(min + i)).map((v) => (
          <button
            key={v}
            type="button"
            data-on={value === v}
            aria-pressed={value === v}
            aria-label={`${label} ${v}`}
            className={cn(choice, "w-9 px-0")}
            onClick={() => {
              onChange(value === v ? undefined : v);
            }}
          >
            {v}
          </button>
        ))}
      </div>
    );
  }
  return (
    <Input
      type="number"
      step="any"
      min={min}
      max={max}
      aria-label={label}
      placeholder={`${min} to ${max}`}
      value={value}
      className="w-40"
      onChange={(e) => {
        onChange(e.target.value);
      }}
    />
  );
}
