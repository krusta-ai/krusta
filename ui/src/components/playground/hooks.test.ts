import { describe, expect, it } from "vitest";
import { runTraceState } from "./hooks";

describe("runTraceState", () => {
  it("gives up on a finished run that never got a run id", () => {
    expect(runTraceState(undefined, true, false, undefined)).toEqual({ type: "missing" });
  });

  it("is searching while the run is going or the lookup runs", () => {
    expect(runTraceState(undefined, false, false, undefined)).toEqual({ type: "searching" });
    expect(runTraceState("r1", true, false, undefined)).toEqual({ type: "searching" });
  });

  it("reports a found trace, and missing after the lookup gave up or failed", () => {
    expect(runTraceState("r1", true, false, "t1")).toEqual({ type: "found", traceId: "t1" });
    expect(runTraceState("r1", true, false, null)).toEqual({ type: "missing" });
    expect(runTraceState("r1", true, true, undefined)).toEqual({ type: "missing" });
  });
});
