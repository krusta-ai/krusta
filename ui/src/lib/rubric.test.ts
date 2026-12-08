import { describe, expect, it } from "vitest";
import type { RubricField } from "../api/types";
import { buildAnswers, buildRubric, emptyField, isPrincipal, kindLabel, parseTraceIds } from "./rubric";

const field = (over: Partial<ReturnType<typeof emptyField>>) => ({ ...emptyField(), ...over });

describe("buildRubric", () => {
  it("builds every kind", () => {
    expect(
      buildRubric([
        field({ name: "helpful", required: true }),
        field({ name: "quality", kind: "scale", min: "1", max: "5", description: " how good " }),
        field({ name: "tone", kind: "label", options: "calm\n\nrude \n" }),
        field({ name: "notes", kind: "text", lowerIsBetter: true }),
        field({ name: "toxicity", kind: "boolean", lowerIsBetter: true }),
      ]),
    ).toEqual({
      rubric: [
        { name: "helpful", kind: { type: "boolean" }, required: true },
        { name: "quality", kind: { type: "scale", min: 1, max: 5 }, description: "how good" },
        { name: "tone", kind: { type: "label", options: ["calm", "rude"] } },
        { name: "notes", kind: { type: "text" } },
        { name: "toxicity", kind: { type: "boolean" }, direction: "lower_is_better" },
      ],
    });
  });

  it("refuses what the server refuses", () => {
    expect(buildRubric([])).toHaveProperty("error");
    expect(buildRubric([field({ name: "has space" })])).toEqual({ error: expect.stringMatching(/Field 1: the name/) as string });
    expect(buildRubric([field({ name: "a" }), field({ name: "a" })])).toEqual({ error: expect.stringMatching(/Field 2/) as string });
    expect(buildRubric([field({ name: "s", kind: "scale", min: "5", max: "1" })])).toHaveProperty("error");
    expect(buildRubric([field({ name: "s", kind: "scale", min: "", max: "1" })])).toHaveProperty("error");
    expect(buildRubric([field({ name: "s", kind: "scale", min: "-1e308", max: "1e308" })])).toHaveProperty("error");
    expect(buildRubric([field({ name: "l", kind: "label", options: "" })])).toHaveProperty("error");
    expect(buildRubric([field({ name: "l", kind: "label", options: "a\na" })])).toEqual({ error: expect.stringMatching(/twice/) as string });
  });
});

describe("buildAnswers", () => {
  const rubric: RubricField[] = [
    { name: "helpful", kind: { type: "boolean" }, required: true },
    { name: "quality", kind: { type: "scale", min: 1, max: 5 } },
    { name: "tone", kind: { type: "label", options: ["calm", "rude"] } },
    { name: "notes", kind: { type: "text" } },
  ];

  it("answers the filled fields with their kind", () => {
    expect(
      buildAnswers(rubric, { helpful: false, quality: "4", tone: "calm", notes: " fine " }, { quality: " ok ", notes: "x" }),
    ).toEqual({
      answers: [
        { field: "helpful", value: { type: "boolean", value: false } },
        { field: "quality", value: { type: "scale", value: 4 }, comment: "ok" },
        { field: "tone", value: { type: "label", label: "calm" } },
        { field: "notes", value: { type: "text", text: "fine" } },
      ],
    });
    expect(buildAnswers(rubric, { helpful: true, quality: " " }, {})).toEqual({
      answers: [{ field: "helpful", value: { type: "boolean", value: true } }],
    });
  });

  it("refuses missing, out of range and unknown answers", () => {
    expect(buildAnswers(rubric, {}, {})).toEqual({ error: "helpful is required." });
    expect(buildAnswers(rubric, { helpful: true, quality: "9" }, {})).toEqual({ error: "quality is a number from 1 to 5." });
    expect(buildAnswers(rubric, { helpful: true, quality: "x" }, {})).toHaveProperty("error");
    expect(buildAnswers(rubric, { helpful: true, tone: "loud" }, {})).toHaveProperty("error");
    expect(buildAnswers([{ name: "v", kind: { type: "voice" }, required: true }], {}, {})).toEqual({
      error: "v is a kind of field this Studio cannot answer yet.",
    });
    expect(buildAnswers([{ name: "o", kind: { type: "boolean" } }], {}, {})).toEqual({ error: "Answer at least one field." });
  });
});

describe("parseTraceIds", () => {
  const id = "4bf92f3577b34da6a3ce929d0e0e4736";
  it("reads ids and trace URLs", () => {
    expect(parseTraceIds(`${id}, ${id.toUpperCase()}\nhttp://x/studio/traces/${"a".repeat(32)}?token=1`)).toEqual({
      ids: [id, "a".repeat(32)],
    });
  });
  it("refuses anything else", () => {
    expect(parseTraceIds("  ")).toHaveProperty("error");
    expect(parseTraceIds("abc")).toEqual({ error: "abc is not a trace id (32 hex characters)." });
    expect(parseTraceIds(Array.from({ length: 1001 }, (_, i) => i.toString(16).padStart(32, "0")).join(" "))).toHaveProperty("error");
  });
  it("labels kinds", () => {
    expect(kindLabel({ type: "scale", min: 1, max: 5 })).toBe("scale 1–5");
    expect(kindLabel({ type: "label", options: ["a", "b"] })).toBe("label (2 options)");
    expect(kindLabel({ type: "boolean" })).toBe("boolean");
  });
});

describe("isPrincipal", () => {
  it("takes user and service account keys only", () => {
    expect(isPrincipal("user:alice@example.com")).toBe(true);
    expect(isPrincipal("service_account:ci-bot")).toBe(true);
    expect(isPrincipal("user:")).toBe(false);
    expect(isPrincipal("user:a\u0007b")).toBe(false);
    expect(isPrincipal("service_account:has space")).toBe(false);
    expect(isPrincipal("service_account:..")).toBe(false);
    expect(isPrincipal(`user:${"😀".repeat(256)}`)).toBe(true);
    expect(isPrincipal(`user:${"a".repeat(257)}`)).toBe(false);
    expect(isPrincipal("alice")).toBe(false);
  });
});
