import { Plus, X } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input, Select, Textarea } from "@/components/ui/input";
import { type DraftField, type DraftKind, emptyField } from "@/lib/rubric";

const KINDS: { value: DraftKind; label: string }[] = [
  { value: "boolean", label: "Yes / no" },
  { value: "scale", label: "Scale" },
  { value: "label", label: "Label" },
  { value: "text", label: "Text note" },
];

/** Edits the fields of a rubric: each a question reviewers answer, saved as a score. */
export function RubricBuilder({
  fields,
  onChange,
  disabled,
}: {
  fields: DraftField[];
  onChange: (fields: DraftField[]) => void;
  disabled: boolean;
}) {
  const update = (i: number, change: Partial<DraftField>) => {
    onChange(fields.map((f, j) => (j === i ? { ...f, ...change } : f)));
  };
  return (
    <fieldset className="flex flex-col gap-2" disabled={disabled}>
      <legend className="mb-1.5 text-xs text-subtle">Rubric: the questions reviewers answer</legend>
      {fields.map((f, i) => (
        <div
          // Fields have no id until saved: the position is their identity in the form.
          key={i}
          role="group"
          aria-label={`Field ${i + 1}`}
          className="flex flex-col gap-2 rounded-lg border border-border bg-background/40 p-3"
        >
          <div className="flex flex-wrap items-end gap-2">
            <label className="flex min-w-[180px] flex-1 flex-col gap-1">
              <span className="text-xs text-subtle">Name (the score&apos;s scorer name)</span>
              <Input
                value={f.name}
                maxLength={64}
                placeholder="helpful"
                onChange={(e) => {
                  update(i, { name: e.target.value });
                }}
              />
            </label>
            <label className="flex flex-col gap-1">
              <span className="text-xs text-subtle">Answer</span>
              <Select
                className="w-auto"
                value={f.kind}
                onChange={(e) => {
                  update(i, { kind: e.target.value as DraftKind });
                }}
              >
                {KINDS.map((k) => (
                  <option key={k.value} value={k.value}>
                    {k.label}
                  </option>
                ))}
              </Select>
            </label>
            {f.kind === "scale" && (
              <>
                <label className="flex w-20 flex-col gap-1">
                  <span className="text-xs text-subtle">Min</span>
                  <Input
                    inputMode="decimal"
                    value={f.min}
                    onChange={(e) => {
                      update(i, { min: e.target.value });
                    }}
                  />
                </label>
                <label className="flex w-20 flex-col gap-1">
                  <span className="text-xs text-subtle">Max</span>
                  <Input
                    inputMode="decimal"
                    value={f.max}
                    onChange={(e) => {
                      update(i, { max: e.target.value });
                    }}
                  />
                </label>
              </>
            )}
            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label={`Remove field ${i + 1}`}
              disabled={fields.length === 1}
              onClick={() => {
                onChange(fields.filter((_, j) => j !== i));
              }}
            >
              <X aria-hidden />
            </Button>
          </div>
          {f.kind === "label" && (
            <label className="flex flex-col gap-1">
              <span className="text-xs text-subtle">Options, one per line</span>
              <Textarea
                rows={3}
                value={f.options}
                placeholder={"correct\npartly correct\nwrong"}
                onChange={(e) => {
                  update(i, { options: e.target.value });
                }}
              />
            </label>
          )}
          <label className="flex flex-col gap-1">
            <span className="text-xs text-subtle">Guidance for reviewers (optional)</span>
            <Input
              value={f.description}
              maxLength={4096}
              onChange={(e) => {
                update(i, { description: e.target.value });
              }}
            />
          </label>
          <div className="flex flex-wrap gap-4 text-[13px]">
            <label className="flex items-center gap-2">
              <input
                type="checkbox"
                checked={f.required}
                onChange={(e) => {
                  update(i, { required: e.target.checked });
                }}
                className="size-3.5 accent-[var(--color-ember)]"
              />
              Required
            </label>
            {f.kind !== "text" && (
              <label className="flex items-center gap-2">
                <input
                  type="checkbox"
                  checked={f.lowerIsBetter}
                  onChange={(e) => {
                    update(i, { lowerIsBetter: e.target.checked });
                  }}
                  className="size-3.5 accent-[var(--color-ember)]"
                />
                Lower is better
              </label>
            )}
          </div>
        </div>
      ))}
      <Button
        type="button"
        variant="ghost"
        className="self-start"
        disabled={fields.length >= 50}
        onClick={() => {
          onChange([...fields, emptyField()]);
        }}
      >
        <Plus aria-hidden />
        Add field
      </Button>
    </fieldset>
  );
}
