import { describe, expect, it } from "vitest";
import { ApiError } from "../api/client";
import { storeProblem } from "./store-problem";

describe("storeProblem", () => {
  it("sorts errors", () => {
    const err = (status: number, code: string) => new ApiError(status, { code, message: "m" } as never, "f");
    expect(storeProblem(err(501, "unsupported"))).toBe("no_store");
    expect(storeProblem(err(404, "route_not_found"))).toBe("no_store");
    expect(storeProblem(err(403, "policy_denied"))).toBe("not_owner");
    expect(storeProblem(err(404, "not_found"))).toBe("not_found");
    expect(storeProblem(err(500, "internal"))).toBe("other");
    expect(storeProblem(new Error("x"))).toBe("other");
  });
});
