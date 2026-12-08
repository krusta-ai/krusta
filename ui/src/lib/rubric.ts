// Annotation queues in the Studio (RFC 0017, "Annotation queues"): building a rubric,
// turning a reviewer's answers into a review, and reading trace ids to queue. Each check
// mirrors the server's, so a mistake shows before the request instead of after it.

import type { ReviewAnswer, RubricField } from "../api/types";

/** Most fields of a rubric (the server's `MAX_RUBRIC_FIELDS`). */
const MAX_FIELDS = 50;
/** Most options of a label field (the server's `MAX_LABEL_OPTIONS`). */
const MAX_OPTIONS = 100;
/** Longest text: a description, an option, a note or a text answer (`MAX_TEXT_CHARS`). */
export const MAX_TEXT_CHARS = 4096;
/** Most traces added at once (the server's `MAX_QUEUE_BATCH`). */
const MAX_BATCH = 1000;

/** A rubric field name is a scorer name: 1 to 64 of `A-Z a-z 0-9 _ -`. */
const FIELD_NAME = /^[A-Za-z0-9_-]{1,64}$/;
const TRACE_ID = /^[0-9a-f]{32}$/;

/** The kinds of field the Studio builds. */
export type DraftKind = "boolean" | "scale" | "label" | "text";

/** A rubric field as typed in the form: numbers and options are still text. */
export interface DraftField {
  name: string;
  kind: DraftKind;
  description: string;
  required: boolean;
  lowerIsBetter: boolean;
  min: string;
  max: string;
  /** One option per line. */
  options: string;
}

/** A new, empty field of the form. */
export function emptyField(): DraftField {
  return {
    name: "",
    kind: "boolean",
    description: "",
    required: false,
    lowerIsBetter: false,
    min: "1",
    max: "5",
    options: "",
  };
}

function chars(text: string): number {
  return Array.from(text).length;
}

/** The rubric of `drafts`, or the first problem the server would refuse. */
export function buildRubric(drafts: DraftField[]): { rubric: RubricField[] } | { error: string } {
  if (drafts.length === 0 || drafts.length > MAX_FIELDS) {
    return { error: `A rubric has 1 to ${MAX_FIELDS} fields.` };
  }
  const names = new Set<string>();
  const rubric: RubricField[] = [];
  for (const [i, d] of drafts.entries()) {
    const name = d.name.trim();
    const at = `Field ${i + 1}`;
    if (!FIELD_NAME.test(name)) return { error: `${at}: the name is 1 to 64 letters, digits, - or _.` };
    if (names.has(name)) return { error: `${at}: another field is already named ${name}.` };
    names.add(name);
    const description = d.description.trim();
    if (chars(description) > MAX_TEXT_CHARS) return { error: `${at}: the description is too long.` };
    let kind: RubricField["kind"];
    switch (d.kind) {
      case "boolean":
      case "text":
        kind = { type: d.kind };
        break;
      case "scale": {
        const min = Number(d.min);
        const max = Number(d.max);
        const blank = d.min.trim() === "" || d.max.trim() === "";
        if (blank || !Number.isFinite(min) || !Number.isFinite(max - min) || min >= max) {
          return { error: `${at}: a scale needs numbers with min below max.` };
        }
        kind = { type: "scale", min, max };
        break;
      }
      case "label": {
        const options = d.options
          .split("\n")
          .map((o) => o.trim())
          .filter((o) => o !== "");
        if (options.length === 0 || options.length > MAX_OPTIONS) {
          return { error: `${at}: a label field has 1 to ${MAX_OPTIONS} options, one per line.` };
        }
        if (new Set(options).size !== options.length) return { error: `${at}: an option is listed twice.` };
        if (options.some((o) => chars(o) > MAX_TEXT_CHARS)) return { error: `${at}: an option is too long.` };
        kind = { type: "label", options };
        break;
      }
    }
    rubric.push({
      name,
      kind,
      ...(description === "" ? {} : { description }),
      ...(d.required ? { required: true } : {}),
      // Text answers are notes, not scores: no direction.
      ...(d.lowerIsBetter && d.kind !== "text" ? { direction: "lower_is_better" as const } : {}),
    });
  }
  return { rubric };
}

/** Whether the Studio has an input for this kind of field. */
export function isKnownKind(kind: RubricField["kind"]): boolean {
  return ["boolean", "scale", "label", "text"].includes(kind.type);
}

/** A reviewer's answer to one field, as the form holds it (`undefined`: not answered). */
export type DraftAnswer = boolean | string | undefined;

/**
 * The answers of a review: one per answered field, with the field's kind. Refuses a
 * required field left empty, a scale value outside its range or not a number, and a
 * required field of a kind this Studio does not know (it cannot be answered here).
 */
export function buildAnswers(
  rubric: RubricField[],
  drafts: Record<string, DraftAnswer>,
  comments: Record<string, string>,
): { answers: ReviewAnswer[] } | { error: string } {
  const answers: ReviewAnswer[] = [];
  for (const field of rubric) {
    // A kind this Studio does not know has no input: it cannot be answered here.
    if (!isKnownKind(field.kind)) {
      if (field.required) return { error: `${field.name} is a kind of field this Studio cannot answer yet.` };
      continue;
    }
    const draft = drafts[field.name];
    const empty = draft === undefined || (typeof draft === "string" && draft.trim() === "");
    if (empty) {
      if (field.required) return { error: `${field.name} is required.` };
      continue;
    }
    const comment = comments[field.name]?.trim() ?? "";
    if (chars(comment) > MAX_TEXT_CHARS) return { error: `${field.name}: the note is too long.` };
    const note = comment === "" || field.kind.type === "text" ? {} : { comment };
    const kind = field.kind;
    if (kind.type === "boolean" && typeof draft === "boolean") {
      answers.push({ field: field.name, value: { type: "boolean", value: draft }, ...note });
    } else if (kind.type === "scale" && "min" in kind && typeof draft === "string") {
      const value = Number(draft);
      if (!Number.isFinite(value) || value < kind.min || value > kind.max) {
        return { error: `${field.name} is a number from ${kind.min} to ${kind.max}.` };
      }
      answers.push({ field: field.name, value: { type: "scale", value }, ...note });
    } else if (kind.type === "label" && "options" in kind && typeof draft === "string") {
      if (!kind.options.includes(draft)) return { error: `${field.name}: pick one of its options.` };
      answers.push({ field: field.name, value: { type: "label", label: draft }, ...note });
    } else if (kind.type === "text" && typeof draft === "string") {
      if (chars(draft) > MAX_TEXT_CHARS) return { error: `${field.name}: the text is too long.` };
      answers.push({ field: field.name, value: { type: "text", text: draft.trim() } });
    }
  }
  if (answers.length === 0) return { error: "Answer at least one field." };
  return { answers };
}

/**
 * Trace ids in `text`, separated by spaces, commas or line breaks; a trace URL of this
 * Studio gives its id. Refuses anything else, more than the server takes at once, and
 * drops repeats.
 */
export function parseTraceIds(text: string): { ids: string[] } | { error: string } {
  const tokens = text
    .split(/[\s,]+/)
    .map((t) => t.trim())
    .filter((t) => t !== "");
  const ids: string[] = [];
  for (const token of tokens) {
    const id = /\/traces\/([0-9a-f]{32})(?:[/?#]|$)/.exec(token)?.[1] ?? token.toLowerCase();
    if (!TRACE_ID.test(id)) return { error: `${token} is not a trace id (32 hex characters).` };
    if (!ids.includes(id)) ids.push(id);
  }
  if (ids.length === 0) return { error: "Paste at least one trace id." };
  if (ids.length > MAX_BATCH) return { error: `Add at most ${MAX_BATCH} traces at once.` };
  return { ids };
}

/** A rubric field's kind, in a few words. */
export function kindLabel(kind: RubricField["kind"]): string {
  if (kind.type === "scale" && "min" in kind) return `scale ${kind.min}–${kind.max}`;
  if (kind.type === "label" && "options" in kind) return `label (${kind.options.length} options)`;
  return kind.type;
}

/** A principal key the server takes: `user:<id>` (no control characters) or `service_account:<id>`. */
export function isPrincipal(text: string): boolean {
  // An id of the server's id rules: not only dots.
  if (text.startsWith("service_account:")) return /^service_account:[A-Za-z0-9_.:-]*[A-Za-z0-9_:-][A-Za-z0-9_.:-]*$/.test(text) && text.length <= 144;
  if (!text.startsWith("user:")) return false;
  const id = Array.from(text.slice(5));
  const control = id.some((c) => {
    const code = c.codePointAt(0) ?? 0;
    return code <= 0x1f || (code >= 0x7f && code <= 0x9f);
  });
  return id.length >= 1 && id.length <= 256 && !control;
}
