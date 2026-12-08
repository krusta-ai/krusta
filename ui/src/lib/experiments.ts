// Helpers of the experiment pages (RFC 0017, "Experiments"): labels, progress, and how an
// experiment's scores compare with a baseline's.

import { storeProblem } from "./store-problem";
import type { ExperimentStatus, ExperimentSummary, ExperimentTarget, ItemResult, ScoreDirection } from "../api/types";

/** Most experiments compared with one baseline (the server's limit). */
export const MAX_COMPARED = 9;

/** Why an experiment cannot be picked for comparison, or `null` when it can. */
export type PickBlock = "other_dataset" | "limit" | null;

/**
 * Whether `experiment` can join the comparison of `picked` (ids, baseline first), all of
 * `pickedDataset`: a picked one can always be unpicked; another must be of the same
 * dataset, and the baseline and `MAX_COMPARED` others is the most.
 */
export function pickBlock(
  experiment: { id: string; dataset_id: string },
  picked: readonly string[],
  pickedDataset: string | undefined,
): PickBlock {
  if (picked.includes(experiment.id)) return null;
  if (pickedDataset !== undefined && experiment.dataset_id !== pickedDataset) return "other_dataset";
  return picked.length > MAX_COMPARED ? "limit" : null;
}

/** The tooltip of a checkbox that `block` disables. */
export const PICK_BLOCK_TEXT: Record<Exclude<PickBlock, null>, string> = {
  other_dataset: "Only experiments of the same dataset compare",
  limit: `Compare at most ${MAX_COMPARED} experiments with a baseline`,
};

/** Two scores closer than this are the same (the server's `unchanged` tolerance). */
const SAME = 1e-9;

/**
 * Whether an experiment ended: it changes no more. A status this Studio does not know (a
 * newer server's) counts as ended, so a page never polls it forever.
 */
export function isTerminal(status: ExperimentStatus): boolean {
  return status !== "pending" && status !== "running";
}

/** What an experiment runs, in a few words: `agent echo`, `workflow triage`, ... */
export function targetLabel(target: ExperimentTarget): string {
  if ("agent_id" in target && typeof target.agent_id === "string") return `agent ${target.agent_id}`;
  if ("workflow_id" in target && typeof target.workflow_id === "string") return `workflow ${target.workflow_id}`;
  if ("scorer" in target && typeof target.scorer === "string") return `scorer ${target.scorer}`;
  if ("name" in target && typeof target.name === "string") return target.name;
  return target.type;
}

/** Items done (completed, failed or cancelled) out of the total, and those that failed. */
export function progress(summary: ExperimentSummary | undefined): { done: number; total: number; failed: number } {
  const completed = summary?.completed ?? 0;
  const failed = summary?.failed ?? 0;
  const cancelled = summary?.cancelled ?? 0;
  return { done: completed + failed + cancelled, total: summary?.total ?? 0, failed };
}

/** A scorer's outcome on one item result. */
export type ItemScore =
  /** `note` joins the score's label and reason (empty without them). */
  | { type: "value"; value: number; direction: ScoreDirection; note: string }
  | { type: "not_scorable"; reason: string }
  | { type: "none" };

/** The outcome of `scorer` on `result` (`none` when the item has no result or no score). */
export function itemScore(result: ItemResult | null | undefined, scorer: string): ItemScore {
  for (const s of result?.scores ?? []) {
    if (s.type === "scored" && s.scorer === scorer) {
      return { type: "value", value: s.value, direction: s.direction, note: [s.label, s.reason].filter(Boolean).join(": ") };
    }
    if (s.type === "not_scorable" && s.scorer === scorer) return { type: "not_scorable", reason: s.reason };
  }
  return { type: "none" };
}

/** How one value compares with the baseline's. */
export type Change = "improved" | "regressed" | "unchanged" | "none";

/**
 * How `value` compares with `baseline` in `direction`, like the server counts it: `none`
 * without both values, `unchanged` within the tolerance, and otherwise `none` when the
 * direction is `unknown` (RFC 0017: it counts no item as better or worse).
 */
export function change(baseline: number | undefined, value: number | undefined, direction: ScoreDirection): Change {
  if (baseline === undefined || value === undefined) return "none";
  const delta = value - baseline;
  if (Math.abs(delta) <= SAME) return "unchanged";
  if (direction === "unknown") return "none";
  return (delta > 0) === (direction === "higher_is_better") ? "improved" : "regressed";
}

/**
 * Whether polling may go on after a request answered `error` (`null` after a success): a
 * passing failure (a network blip, a 5xx) does not stop it, but an answer that will not
 * change does (the experiment was deleted, the server keeps none, the caller is not the
 * tenant owner).
 */
export function pollsAfter(error: unknown): boolean {
  return error === null || storeProblem(error) === "other";
}

/**
 * When to refetch an experiment's item results (`false`: not now). While the experiment
 * runs, poll every `ms`, with one page loaded only (a refetch reloads every page). Once
 * it ended, refetch until the items were *asked for* after the end was seen
 * (`experimentUpdatedAt`, both times from this browser's clock). Comparing when the items
 * request was sent, not when its answer arrived, matters: a request sent before the last
 * result was written can answer after the end was seen.
 */
export function itemsPoll(
  status: ExperimentStatus | undefined,
  experimentUpdatedAt: number,
  itemsAskedAt: number,
  pages: number,
  ms: number,
): number | false {
  if (status === undefined) return false;
  if (!isTerminal(status)) return pages <= 1 ? ms : false;
  return itemsAskedAt <= experimentUpdatedAt ? ms : false;
}

/** A tone for a change: better is `ok`, worse is `error`. */
export function changeTone(c: Change): "ok" | "error" | "muted" {
  return c === "improved" ? "ok" : c === "regressed" ? "error" : "muted";
}

/** A difference for display, signed, to two decimals at most: `+0.12`, `−0.5`, `0`. */
export function formatDelta(delta: number): string {
  const rounded = Number(delta.toFixed(2));
  if (rounded === 0) return "0";
  return rounded > 0 ? `+${rounded}` : `−${Math.abs(rounded)}`;
}

/** The comparison asked in the URL: a baseline and the others, distinct. */
export interface CompareSearch {
  baseline?: string;
  /** Comma-separated in the URL. */
  with?: string;
}

/** The ids of a comparison, or why it cannot run. */
export function comparedIds(search: CompareSearch): { baseline: string; others: string[] } | { error: string } {
  const baseline = search.baseline?.trim() ?? "";
  if (baseline === "") return { error: "Pick a baseline experiment." };
  const others = [...new Set((search.with ?? "").split(",").map((s) => s.trim()))].filter(
    (id) => id !== "" && id !== baseline,
  );
  if (others.length === 0) return { error: "Pick at least one experiment to compare with the baseline." };
  if (others.length > MAX_COMPARED) return { error: `Compare at most ${MAX_COMPARED} experiments with a baseline.` };
  return { baseline, others };
}

/** Reads the experiments page's search: a dataset filter, and an experiment picked first. */
export function experimentsSearch(search: Record<string, unknown>): { dataset?: string; pick?: string } {
  const out: { dataset?: string; pick?: string } = {};
  if (typeof search.dataset === "string" && search.dataset !== "") out.dataset = search.dataset;
  if (typeof search.pick === "string" && search.pick !== "") out.pick = search.pick;
  return out;
}

/** Reads the comparison page's search (strings only). */
export function compareSearch(search: Record<string, unknown>): CompareSearch {
  const out: CompareSearch = {};
  if (typeof search.baseline === "string" && search.baseline !== "") out.baseline = search.baseline;
  if (typeof search.with === "string" && search.with !== "") out.with = search.with;
  return out;
}
